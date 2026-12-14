/*
Copyright 2026 dapperdivers.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package knight

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	ghpkg "github.com/roundtable-k8s/roundtable/internal/github"
	"github.com/roundtable-k8s/roundtable/internal/util"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// knightToolPATH returns the container PATH for a knight, set as a pod-spec env
// var so EVERY process — kubectl exec shells, the agent, and any subprocess —
// resolves the knight's tools, not just the entrypoint's exec'd process tree.
// Missing dirs are ignored, so the list covers every tool source at once.
func knightToolPATH() string {
	return strings.Join([]string{
		"/home/node/.nix-profile/bin",
		"/data/nix-env/bin",
		ToolsImageProfilePath + "/bin",
		"/data/bin",
		"/data/.mise/shims",
		"/app/.mise/shims",
		"/usr/local/sbin", "/usr/local/bin", "/usr/sbin", "/usr/bin", "/sbin", "/bin",
	}, ":")
}

// PodBuilder provides a composable way to build Knight pod specs.
// Each With* method adds its own volumes, mounts, and/or containers.
type PodBuilder struct {
	knight     *aiv1alpha1.Knight
	volumes    []corev1.Volume
	mounts     []corev1.VolumeMount
	sidecars   []corev1.Container
	env        []corev1.EnvVar
	envFrom    []corev1.EnvFromSource
	telemetry  *Telemetry // nil: read from the operator environment
	defaultImg string
	// browserImg is the browser sidecar image; empty means DefaultBrowserImage.
	browserImg string
	security   PodSecurity
	reader     client.Reader
	// cardsBucket is the agent cards KV bucket (KNIGHT_CARDS_BUCKET).
	cardsBucket string
}

// NewPodBuilder creates a new PodBuilder for the given Knight.
func NewPodBuilder(k *aiv1alpha1.Knight, defaultImage string) *PodBuilder {
	return &PodBuilder{
		knight:     k,
		volumes:    []corev1.Volume{},
		mounts:     []corev1.VolumeMount{},
		sidecars:   []corev1.Container{},
		env:        []corev1.EnvVar{},
		defaultImg: defaultImage,
		security:   DefaultPodSecurity(),
	}
}

// WithSecurity sets the pod-level security context. Defaults to
// DefaultPodSecurity when not called.
func (b *PodBuilder) WithSecurity(s PodSecurity) *PodBuilder {
	b.security = s.OrDefault()
	return b
}

// WithTelemetry overrides the telemetry settings (default: the operator's
// OTEL_* environment, read once).
func (b *PodBuilder) WithTelemetry(t Telemetry) *PodBuilder {
	b.telemetry = &t
	return b
}

// WithCardsBucket sets the agent cards KV bucket the knight reads its roster
// from (KNIGHT_CARDS_BUCKET). Empty means natspkg.DefaultCardsBucket.
func (b *PodBuilder) WithCardsBucket(bucket string) *PodBuilder {
	b.cardsBucket = bucket
	return b
}

// WithReader sets the client reader for looking up resources.
func (b *PodBuilder) WithReader(r client.Reader) *PodBuilder {
	b.reader = r
	return b
}

// WithWorkspace adds the workspace PVC mount at /data.
//
// In ephemeral mode (workspace.mode: ephemeral) /data is a per-pod emptyDir
// limited to workspace.size, so several replicas can run side by side, and
// KNIGHT_WORKSPACE_MODE=ephemeral tells the runtime its /data doesn't persist.
func (b *PodBuilder) WithWorkspace() *PodBuilder {
	if EphemeralWorkspace(b.knight) {
		emptyDir := &corev1.EmptyDirVolumeSource{}
		if size := b.knight.Spec.Workspace.Size; size != nil && !size.IsZero() {
			emptyDir.SizeLimit = new(size.DeepCopy())
		}
		b.volumes = append(b.volumes, corev1.Volume{
			Name:         "data",
			VolumeSource: corev1.VolumeSource{EmptyDir: emptyDir},
		})
		b.mounts = append(b.mounts, corev1.VolumeMount{Name: "data", MountPath: "/data"})
		b.env = append(b.env, corev1.EnvVar{Name: "KNIGHT_WORKSPACE_MODE", Value: aiv1alpha1.WorkspaceModeEphemeral})
		return b
	}

	pvcName := b.knight.Name
	if b.knight.Spec.Workspace != nil && b.knight.Spec.Workspace.ExistingClaim != "" {
		pvcName = b.knight.Spec.Workspace.ExistingClaim
	}

	b.volumes = append(b.volumes, corev1.Volume{
		Name: "data",
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: pvcName,
			},
		},
	})
	b.mounts = append(b.mounts, corev1.VolumeMount{
		Name:      "data",
		MountPath: "/data",
	})
	return b
}

// WithConfig adds the config ConfigMap mount at /config.
func (b *PodBuilder) WithConfig(configMapName string) *PodBuilder {
	b.volumes = append(b.volumes, corev1.Volume{
		Name: "config",
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: configMapName},
			},
		},
	})
	b.mounts = append(b.mounts, corev1.VolumeMount{
		Name:      "config",
		MountPath: "/config",
		ReadOnly:  true,
	})
	return b
}

// WithNixStore mounts the knight's tools image (see tools_image.go) read-only
// at /nix as an image volume, when the knight has Nix tools and a tools image
// repository is configured. It mounts the image last published for the knight,
// so a changed tool list only rolls the pod once the new image exists; a
// knight with nothing published yet waits in image pull for its first image.
// Tools resolve via the image's profile bin dir, already on the container PATH
// (knightToolPATH).
func (b *PodBuilder) WithNixStore() *PodBuilder {
	if ref := MountedToolsImageRef(b.knight); ref != "" {
		b.volumes = append(b.volumes, corev1.Volume{
			Name: "nix",
			VolumeSource: corev1.VolumeSource{
				Image: &corev1.ImageVolumeSource{
					Reference:  ref,
					PullPolicy: corev1.PullIfNotPresent,
				},
			},
		})
		// The image holds /nix/store and /nix/profile; subPath "nix" lands
		// them at the paths the store's own symlinks expect.
		b.mounts = append(b.mounts, corev1.VolumeMount{
			Name:      "nix",
			MountPath: "/nix",
			SubPath:   "nix",
			ReadOnly:  true,
		})
		b.env = append(b.env, corev1.EnvVar{
			Name:  "KNIGHT_NIX_PROFILE",
			Value: ToolsImageProfilePath,
		})
	}
	return b
}

// WithVault adds the vault PVC with optional writable subpaths.
func (b *PodBuilder) WithVault() *PodBuilder {
	if b.knight.Spec.Vault == nil {
		return b
	}

	claimName := b.knight.Spec.Vault.ClaimName
	if claimName == "" {
		claimName = "obsidian-vault"
	}

	// PVC must be ReadOnly=false when writablePaths exist
	baseReadOnly := b.knight.Spec.Vault.ReadOnly == nil || *b.knight.Spec.Vault.ReadOnly
	pvcReadOnly := baseReadOnly
	if len(b.knight.Spec.Vault.WritablePaths) > 0 {
		pvcReadOnly = false
	}

	b.volumes = append(b.volumes, corev1.Volume{
		Name: "vault",
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: claimName,
				ReadOnly:  pvcReadOnly,
			},
		},
	})

	// Base mount
	b.mounts = append(b.mounts, corev1.VolumeMount{
		Name:      "vault",
		MountPath: "/vault",
		ReadOnly:  baseReadOnly,
	})

	// Writable subpaths override the read-only base
	for _, wp := range b.knight.Spec.Vault.WritablePaths {
		b.mounts = append(b.mounts, corev1.VolumeMount{
			Name:      "vault",
			MountPath: fmt.Sprintf("/vault/%s", strings.TrimSuffix(wp, "/")),
			SubPath:   strings.TrimSuffix(wp, "/"),
			ReadOnly:  false,
		})
	}

	return b
}

// MemoryRoot is where the knight's memory volume is mounted
// (KNIGHT_MEMORY_ROOT); the knight's own memory is MemoryDir.
const MemoryRoot = "/memory"

// MemoryDir returns the knight's own read-write memory directory,
// /memory/<knight> (KNIGHT_MEMORY_DIR).
func MemoryDir(k *aiv1alpha1.Knight) string {
	return MemoryRoot + "/" + k.Name
}

// MemoryClaimName returns the PVC the operator creates for a knight's memory
// when spec.memory has no existingClaim: <knight>-memory.
func MemoryClaimName(k *aiv1alpha1.Knight) string {
	return k.Name + "-memory"
}

// WithMemory mounts the knight's persistent memory volume (spec.memory) and
// sets KNIGHT_MEMORY_DIR=/memory/<knight> and KNIGHT_MEMORY_ROOT=/memory.
//
// Without existingClaim the per-knight PVC <knight>-memory is mounted
// read-write at /memory/<knight>. With existingClaim the shared claim is
// mounted read-only at /memory (every knight's memory) and its <knight>
// sub-directory read-write at /memory/<knight>; the kubelet creates the
// sub-directory. No spec.memory adds nothing.
func (b *PodBuilder) WithMemory() *PodBuilder {
	m := b.knight.Spec.Memory
	if m == nil {
		return b
	}
	dir := MemoryDir(b.knight)
	if m.ExistingClaim != "" {
		b.volumes = append(b.volumes, corev1.Volume{
			Name: "memory",
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.ExistingClaim},
			},
		})
		b.mounts = append(b.mounts,
			corev1.VolumeMount{Name: "memory", MountPath: MemoryRoot, ReadOnly: true},
			corev1.VolumeMount{Name: "memory", MountPath: dir, SubPath: b.knight.Name},
		)
	} else {
		b.volumes = append(b.volumes, corev1.Volume{
			Name: "memory",
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: MemoryClaimName(b.knight)},
			},
		})
		b.mounts = append(b.mounts, corev1.VolumeMount{Name: "memory", MountPath: dir})
	}
	b.env = append(b.env,
		corev1.EnvVar{Name: "KNIGHT_MEMORY_DIR", Value: dir},
		corev1.EnvVar{Name: "KNIGHT_MEMORY_ROOT", Value: MemoryRoot},
	)
	return b
}

// WithSharedWorkspace adds the RoundTable shared workspace PVC if configured.
func (b *PodBuilder) WithSharedWorkspace(ctx context.Context) *PodBuilder {
	if b.reader == nil {
		return b
	}

	rt := findTable(ctx, b.reader, b.knight, func(rt *aiv1alpha1.RoundTable) bool {
		return rt.Spec.SharedWorkspace != nil
	})
	if rt == nil {
		return b
	}

	mountPath := rt.Spec.SharedWorkspace.MountPath
	if mountPath == "" {
		mountPath = "/shared"
	}

	b.volumes = append(b.volumes, corev1.Volume{
		Name: "shared-workspace",
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: rt.Spec.SharedWorkspace.ClaimName,
			},
		},
	})
	b.mounts = append(b.mounts, corev1.VolumeMount{
		Name:      "shared-workspace",
		MountPath: mountPath,
	})

	return b
}

// FallbackImage is the knight image used when neither spec.image nor the
// operator's DEFAULT_KNIGHT_IMAGE is set.
const FallbackImage = "ghcr.io/roundtable-k8s/pi-knight:latest"

// EffectiveImage returns the image a knight pod runs: spec.image, else
// defaultImage, else FallbackImage.
func EffectiveImage(k *aiv1alpha1.Knight, defaultImage string) string {
	if k.Spec.Image != "" {
		return k.Spec.Image
	}
	if defaultImage != "" {
		return defaultImage
	}
	return FallbackImage
}

const (
	// GitHubTokenDir is where the GitHub token Secret is mounted in the knight.
	GitHubTokenDir = "/var/run/secrets/roundtable/github"
	// GitHubTokenFile is the token file inside GitHubTokenDir, exported to the
	// knight as GITHUB_TOKEN_FILE.
	GitHubTokenFile = GitHubTokenDir + "/token"
	// legacyTableLabel is the older knight-to-table label (read
	// alongside aiv1alpha1.LabelRoundTable by findTable, KnightTable and the
	// planner prompt).
	legacyTableLabel = "ai.roundtable.io/table"
)

// KnightTable returns the name of the table a knight belongs to, read from the
// ai.roundtable.io/round-table label, then the legacy ai.roundtable.io/table
// label. Empty when the knight has no table.
func KnightTable(k *aiv1alpha1.Knight) string {
	if t := k.Labels[aiv1alpha1.LabelRoundTable]; t != "" {
		return t
	}
	return k.Labels[legacyTableLabel]
}

// LegacyTableLabel is the older knight-to-table label, read alongside
// aiv1alpha1.LabelRoundTable when finding a knight's table.
const LegacyTableLabel = legacyTableLabel

// ResolveGitHubTokenSecretRef returns the GitHub token Secret for a knight:
// the knight's own spec.github.tokenSecretRef, else the one on its RoundTable
// (found via the ai.roundtable.io/round-table label, then the legacy
// ai.roundtable.io/table label). Returns nil when neither is set. An empty
// key falls back to "token".
func ResolveGitHubTokenSecretRef(ctx context.Context, r client.Reader, k *aiv1alpha1.Knight) *corev1.SecretKeySelector {
	var own *corev1.SecretKeySelector
	if k.Spec.GitHub != nil {
		own = k.Spec.GitHub.TokenSecretRef
	}
	if ref := ghpkg.ResolveTokenRef(own); ref != nil {
		return ref
	}
	rt := findTable(ctx, r, k, func(rt *aiv1alpha1.RoundTable) bool {
		return ghpkg.ResolveTokenRef(ghpkg.TableTokenRef(rt)) != nil
	})
	return ghpkg.ResolveTokenRef(ghpkg.TableTokenRef(rt))
}

// findTable looks up the RoundTable a knight belongs to via the
// ai.roundtable.io/round-table label, then the legacy ai.roundtable.io/table
// label, returning the first one for which accept is true (nil if none).
func findTable(ctx context.Context, r client.Reader, k *aiv1alpha1.Knight, accept func(*aiv1alpha1.RoundTable) bool) *aiv1alpha1.RoundTable {
	if r == nil {
		return nil
	}
	for _, label := range []string{aiv1alpha1.LabelRoundTable, legacyTableLabel} {
		tableName := k.Labels[label]
		if tableName == "" {
			continue
		}
		rt := &aiv1alpha1.RoundTable{}
		if err := r.Get(ctx, types.NamespacedName{Name: tableName, Namespace: k.Namespace}, rt); err != nil {
			continue
		}
		if accept(rt) {
			return rt
		}
	}
	return nil
}

// Operator defaults for knight fields that are unset on both the knight and
// its RoundTable. They used to be CRD defaults on the Knight, which made an
// unset field indistinguishable from an explicit one (#372).
const (
	DefaultModel                    = "openrouter/deepseek/deepseek-v3.2"
	DefaultConcurrency        int32 = 2
	DefaultTaskTimeoutSeconds int32 = 120
)

// tableHasDefaults reports whether a RoundTable has anything a knight can
// inherit through ApplyTableDefaults.
func tableHasDefaults(rt *aiv1alpha1.RoundTable) bool {
	if rt.Spec.Vault != nil {
		return true
	}
	d := rt.Spec.Defaults
	return d != nil && (d.Resources != nil || d.Egress != nil || d.Workspace != nil || d.Memory != nil || d.RuntimeClassName != nil ||
		hasScheduling(d.NodeSelector, d.Affinity, d.Tolerations, d.TopologySpreadConstraints, d.PriorityClassName) ||
		len(d.Arsenals) > 0 || d.Model != "" || d.Image != "" || d.TaskTimeoutSeconds > 0 || d.Concurrency > 0)
}

// knightInheritsNothing reports whether the knight sets every field a table can
// default, so no table lookup is needed.
func knightInheritsNothing(k *aiv1alpha1.Knight) bool {
	s := &k.Spec
	return s.Resources != nil && s.Egress != nil && s.Workspace != nil && s.Memory != nil && s.RuntimeClassName != nil &&
		s.Model != "" && s.Image != "" && s.TaskTimeoutSeconds > 0 && s.Concurrency > 0 &&
		s.Vault != nil && len(s.Arsenals) > 0 &&
		len(s.NodeSelector) > 0 && s.Affinity != nil && len(s.Tolerations) > 0 &&
		len(s.TopologySpreadConstraints) > 0 && s.PriorityClassName != ""
}

// hasScheduling reports whether any pod scheduling field is set.
func hasScheduling(ns map[string]string, a *corev1.Affinity, t []corev1.Toleration, tsc []corev1.TopologySpreadConstraint, pc string) bool {
	return len(ns) > 0 || a != nil || len(t) > 0 || len(tsc) > 0 || pc != ""
}

// ApplyTableDefaults fills the knight's unset spec fields in memory from its
// RoundTable (found via findTable): resources, nodeSelector, affinity, tolerations,
// topologySpreadConstraints, priorityClassName, egress, workspace, memory, arsenals,
// runtimeClassName, model, image, taskTimeoutSeconds and concurrency from
// spec.defaults, and vault from spec.vault. A value on the knight always wins;
// nothing is merged. A table's workspace existingClaim is not inherited; its
// memory existingClaim is (a shared memory claim is meant for the table). Afterwards model,
// concurrency and taskTimeoutSeconds still unset get the operator defaults
// (DefaultModel, DefaultConcurrency, DefaultTaskTimeoutSeconds); image keeps
// falling back to the operator's default image in EffectiveImage.
//
// Call it on the reconciler's working copy (or a copy, see WithTableDefaults)
// only; it is never persisted.
func ApplyTableDefaults(ctx context.Context, r client.Reader, k *aiv1alpha1.Knight) {
	if !knightInheritsNothing(k) {
		if rt := findTable(ctx, r, k, tableHasDefaults); rt != nil {
			inheritTable(k, rt)
		}
	}
	if k.Spec.Model == "" {
		k.Spec.Model = DefaultModel
	}
	if k.Spec.Concurrency <= 0 {
		k.Spec.Concurrency = DefaultConcurrency
	}
	if k.Spec.TaskTimeoutSeconds <= 0 {
		k.Spec.TaskTimeoutSeconds = DefaultTaskTimeoutSeconds
	}
}

// WithTableDefaults returns a copy of the knight with ApplyTableDefaults
// applied, for code that reads a knight from the API (chains, the gateway,
// plan-cap siblings) and needs its effective model, image or concurrency.
func WithTableDefaults(ctx context.Context, r client.Reader, k *aiv1alpha1.Knight) *aiv1alpha1.Knight {
	out := k.DeepCopy()
	ApplyTableDefaults(ctx, r, out)
	return out
}

func inheritTable(k *aiv1alpha1.Knight, rt *aiv1alpha1.RoundTable) {
	if k.Spec.Vault == nil && rt.Spec.Vault != nil {
		k.Spec.Vault = rt.Spec.Vault.DeepCopy()
	}
	d := rt.Spec.Defaults
	if d == nil {
		return
	}
	if len(k.Spec.Arsenals) == 0 && len(d.Arsenals) > 0 {
		k.Spec.Arsenals = make([]aiv1alpha1.KnightArsenal, len(d.Arsenals))
		for i := range d.Arsenals {
			d.Arsenals[i].DeepCopyInto(&k.Spec.Arsenals[i])
		}
	}
	if k.Spec.Resources == nil && d.Resources != nil {
		k.Spec.Resources = d.Resources.DeepCopy()
	}
	if len(k.Spec.NodeSelector) == 0 && len(d.NodeSelector) > 0 {
		k.Spec.NodeSelector = maps.Clone(d.NodeSelector)
	}
	if k.Spec.Affinity == nil && d.Affinity != nil {
		k.Spec.Affinity = d.Affinity.DeepCopy()
	}
	if len(k.Spec.Tolerations) == 0 && len(d.Tolerations) > 0 {
		k.Spec.Tolerations = make([]corev1.Toleration, len(d.Tolerations))
		for i := range d.Tolerations {
			d.Tolerations[i].DeepCopyInto(&k.Spec.Tolerations[i])
		}
	}
	if len(k.Spec.TopologySpreadConstraints) == 0 && len(d.TopologySpreadConstraints) > 0 {
		k.Spec.TopologySpreadConstraints = make([]corev1.TopologySpreadConstraint, len(d.TopologySpreadConstraints))
		for i := range d.TopologySpreadConstraints {
			d.TopologySpreadConstraints[i].DeepCopyInto(&k.Spec.TopologySpreadConstraints[i])
		}
	}
	if k.Spec.PriorityClassName == "" && d.PriorityClassName != "" {
		k.Spec.PriorityClassName = d.PriorityClassName
	}
	if k.Spec.Egress == nil && d.Egress != nil {
		k.Spec.Egress = d.Egress.DeepCopy()
	}
	if k.Spec.RuntimeClassName == nil && d.RuntimeClassName != nil {
		k.Spec.RuntimeClassName = new(string)
		*k.Spec.RuntimeClassName = *d.RuntimeClassName
	}
	if k.Spec.Workspace == nil && d.Workspace != nil {
		ws := d.Workspace.DeepCopy()
		ws.ExistingClaim = ""
		// A table-wide snapshot would make every knight clone one snapshot.
		ws.FromSnapshot = ""
		k.Spec.Workspace = ws
	}
	if k.Spec.Memory == nil && d.Memory != nil {
		k.Spec.Memory = d.Memory.DeepCopy()
	}
	if k.Spec.Model == "" {
		k.Spec.Model = d.Model
	}
	if k.Spec.Image == "" {
		k.Spec.Image = d.Image
	}
	if k.Spec.TaskTimeoutSeconds <= 0 {
		k.Spec.TaskTimeoutSeconds = d.TaskTimeoutSeconds
	}
	if k.Spec.Concurrency <= 0 {
		k.Spec.Concurrency = d.Concurrency
	}
}

// WithTableSecrets appends the knight's RoundTable spec.secrets (found via
// findTable) to the container's envFrom, skipping Secrets already referenced
// by the knight's own envFrom. The Knight object itself is not modified.
func (b *PodBuilder) WithTableSecrets(ctx context.Context) *PodBuilder {
	rt := findTable(ctx, b.reader, b.knight, func(rt *aiv1alpha1.RoundTable) bool {
		return len(rt.Spec.Secrets) > 0
	})
	if rt == nil {
		return b
	}
	seen := map[string]bool{}
	for _, e := range b.knight.Spec.EnvFrom {
		if e.SecretRef != nil {
			seen[e.SecretRef.Name] = true
		}
	}
	for _, ref := range rt.Spec.Secrets {
		if ref.Name == "" || seen[ref.Name] {
			continue
		}
		seen[ref.Name] = true
		b.envFrom = append(b.envFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{LocalObjectReference: ref},
		})
	}
	return b
}

// WithGitHubToken mounts the knight's GitHub token Secret (see
// ResolveGitHubTokenSecretRef) read-only at GitHubTokenDir and sets
// GITHUB_TOKEN_FILE. The whole directory is mounted (no subPath) so the
// kubelet refreshes the file in place when the Secret is rotated; the token is
// never put in the environment.
func (b *PodBuilder) WithGitHubToken(ctx context.Context) *PodBuilder {
	ref := ResolveGitHubTokenSecretRef(ctx, b.reader, b.knight)
	if ref == nil {
		return b
	}
	b.volumes = append(b.volumes, corev1.Volume{
		Name: "github-token",
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName: ref.Name,
				Items:      []corev1.KeyToPath{{Key: ref.Key, Path: "token"}},
				Optional:   ref.Optional,
			},
		},
	})
	b.mounts = append(b.mounts, corev1.VolumeMount{
		Name:      "github-token",
		MountPath: GitHubTokenDir,
		ReadOnly:  true,
	})
	b.env = append(b.env, corev1.EnvVar{Name: "GITHUB_TOKEN_FILE", Value: GitHubTokenFile})
	return b
}

// WithArsenal adds emptyDir volumes for git-sync and skills.
func (b *PodBuilder) WithArsenal() *PodBuilder {
	b.volumes = append(b.volumes,
		corev1.Volume{
			Name:         "arsenal",
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		corev1.Volume{
			Name:         "skills",
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
	)
	b.mounts = append(b.mounts,
		corev1.VolumeMount{Name: "arsenal", MountPath: "/arsenal", ReadOnly: true},
	)
	// OCI arsenals are image volumes mounted under /arsenal-oci (not nested in
	// the read-only /arsenal emptyDir, where no mountpoint could be created).
	for _, a := range b.arsenals() {
		if a.OCI == nil {
			continue
		}
		b.volumes = append(b.volumes, ociArsenalVolume(a))
		b.mounts = append(b.mounts, ociArsenalMount(a))
	}
	b.mounts = append(b.mounts,
		corev1.VolumeMount{Name: "skills", MountPath: "/skills", ReadOnly: true},
	)
	return b
}

func ociArsenalVolume(a resolvedArsenal) corev1.Volume {
	pull := a.OCI.PullPolicy
	if pull == "" {
		pull = corev1.PullIfNotPresent
	}
	return corev1.Volume{
		Name: "arsenal-oci-" + a.Name,
		VolumeSource: corev1.VolumeSource{
			Image: &corev1.ImageVolumeSource{Reference: a.OCI.Reference, PullPolicy: pull},
		},
	}
}

func ociArsenalMount(a resolvedArsenal) corev1.VolumeMount {
	return corev1.VolumeMount{Name: "arsenal-oci-" + a.Name, MountPath: a.path, ReadOnly: true}
}

// ociArsenalName derives a name from an image reference's repository basename.
func ociArsenalName(ref string) string {
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	base := ref[strings.LastIndex(ref, "/")+1:]
	if i := strings.Index(base, ":"); i >= 0 {
		base = base[:i]
	}
	return arsenalName(base)
}

const (
	// ociArsenalRoot is the parent directory of OCI arsenal image volumes.
	ociArsenalRoot = "/arsenal-oci"

	defaultArsenalRepo                = "https://github.com/roundtable-k8s/arsenal"
	defaultArsenalRef                 = "main"
	defaultArsenalPeriodSeconds int32 = 300
	defaultGitSyncImage               = "registry.k8s.io/git-sync/git-sync:v4.4.0"
)

// resolvedArsenal is a KnightArsenal with defaults applied and its on-disk path.
type resolvedArsenal struct {
	aiv1alpha1.KnightArsenal
	// path is where the synced tree appears inside the arsenal volume.
	path string
}

// arsenalName derives a DNS-label-ish name from a repo URL's basename.
func arsenalName(repo string) string {
	parts := strings.Split(strings.TrimSuffix(strings.TrimSuffix(repo, "/"), ".git"), "/")
	name := strings.ToLower(parts[len(parts)-1])
	var sb strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			sb.WriteRune(r)
		} else {
			sb.WriteRune('-')
		}
	}
	name = strings.Trim(sb.String(), "-")
	if name == "" {
		name = "arsenal"
	}
	if len(name) > 40 {
		name = strings.TrimRight(name[:40], "-")
	}
	return name
}

// defaultArsenalName is the name of the default platform arsenal.
const defaultArsenalName = "platform"

// effectiveArsenals returns the list as configured, or the single default
// platform arsenal when it is empty.
func effectiveArsenals(in []aiv1alpha1.KnightArsenal) []aiv1alpha1.KnightArsenal {
	if len(in) == 0 {
		return []aiv1alpha1.KnightArsenal{{Name: defaultArsenalName, Repo: defaultArsenalRepo}}
	}
	return in
}

// arsenals returns spec.arsenals (or the default platform arsenal when empty)
// with defaults applied, in merge order. Duplicate names get a numeric suffix.
func (b *PodBuilder) arsenals() []resolvedArsenal {
	in := effectiveArsenals(b.knight.Spec.Arsenals)

	out := make([]resolvedArsenal, 0, len(in))
	seen := map[string]int{}
	for _, a := range in {
		if a.OCI != nil {
			if a.Name == "" {
				a.Name = ociArsenalName(a.OCI.Reference)
			}
		} else {
			if a.Repo == "" {
				a.Repo = defaultArsenalRepo
			}
			if a.Ref == "" {
				a.Ref = defaultArsenalRef
			}
			if a.PeriodSeconds <= 0 {
				a.PeriodSeconds = defaultArsenalPeriodSeconds
			}
			if a.Image == "" {
				a.Image = defaultGitSyncImage
			}
			if a.Name == "" {
				a.Name = arsenalName(a.Repo)
			}
		}
		if n := seen[a.Name]; n > 0 {
			seen[a.Name] = n + 1
			a.Name = fmt.Sprintf("%s-%d", a.Name, n+1)
		} else {
			seen[a.Name] = 1
		}
		// OCI image volumes mount outside the read-only /arsenal emptyDir:
		// the runtime cannot create a mountpoint inside a read-only mount.
		path := "/arsenal/" + a.Name
		if a.OCI != nil {
			path = ociArsenalRoot + "/" + a.Name
		}
		out = append(out, resolvedArsenal{
			KnightArsenal: a,
			path:          path,
		})
	}
	return out
}

// WithSkillFilter adds the skill-filter sidecar container. It merges every
// arsenal into /skills per skill: /skills/<category>/<skill> is a symlink into
// the last arsenal (in merge order) that provides <category>/<skill>.
func (b *PodBuilder) WithSkillFilter() *PodBuilder {
	skillCategories := strings.Join(b.knight.Spec.Skills, " ")

	arsenals := b.arsenals()
	paths := make([]string, 0, len(arsenals))
	for _, a := range arsenals {
		paths = append(paths, a.path)
	}

	skillFilterScript := fmt.Sprintf(`
ARSENALS="%s"
TARGET="/skills"
SKILL_CATEGORIES="%s"`, strings.Join(paths, " "), skillCategories) + `
# PID 1 ignores SIGTERM unless a handler is installed; without this the pod
# stays Terminating for the full grace period. Sleeps run in the background
# and are waited on so the trap fires immediately.
trap 'exit 0' TERM INT
# Wait until every arsenal has completed its first sync.
until ready=1; for a in $ARSENALS; do [ -d "$a" ] || ready=0; done; [ "$ready" = 1 ]; do
  sleep 2 & wait $!
done
echo "Arsenals synced: $ARSENALS"
sync_skills() {
  for cat in $SKILL_CATEGORIES; do
    dst_dir="$TARGET/$cat"
    # Older layouts linked the whole category; replace with a real dir.
    [ -L "$dst_dir" ] && rm -f "$dst_dir"
    mkdir -p "$dst_dir"
    # Later arsenals override earlier ones: record the winning source per entry.
    want=""
    for a in $ARSENALS; do
      [ -d "$a/$cat" ] || continue
      # Flat Agent Skills layout: $cat/SKILL.md at the arsenal root makes the
      # directory itself the skill, linked as /skills/$cat/$cat.
      if [ -f "$a/$cat/SKILL.md" ]; then
        want="$(echo "$want" | awk -v n="$cat" '$1 != n')
$cat $a/$cat"
        continue
      fi
      for src in "$a/$cat"/*; do
        [ -e "$src" ] || continue
        name="${src##*/}"
        want="$(echo "$want" | awk -v n="$name" '$1 != n')
$name $src"
      done
    done
    echo "$want" | while read -r name src; do
      [ -n "$name" ] || continue
      current=$(readlink "$dst_dir/$name" 2>/dev/null || echo "")
      if [ "$current" != "$src" ]; then
        ln -sfn "$src" "$dst_dir/$name"
        echo "Linked $cat/$name -> $src"
      fi
    done
    # Prune links for skills no arsenal provides any more.
    for link in "$dst_dir"/*; do
      [ -L "$link" ] || continue
      name="${link##*/}"
      echo "$want" | awk -v n="$name" '$1 == n {f=1} END {exit !f}' || { rm -f "$link"; echo "Unlinked $cat/$name"; }
    done
  done
}
sync_skills
for cat in $SKILL_CATEGORIES; do
  [ -n "$(ls -A "$TARGET/$cat" 2>/dev/null)" ] || echo "WARN: category $cat not found in any arsenal"
done
echo "Skills linked"
[ -n "$SKILL_FILTER_ONCE" ] && exit 0
while true; do
  sleep 60 & wait $!
  sync_skills
done`

	filterMounts := []corev1.VolumeMount{
		{Name: "arsenal", MountPath: "/arsenal", ReadOnly: true},
	}
	for _, a := range arsenals {
		if a.OCI != nil {
			filterMounts = append(filterMounts, ociArsenalMount(a))
		}
	}
	filterMounts = append(filterMounts, corev1.VolumeMount{Name: "skills", MountPath: "/skills"})

	skillFilterContainer := corev1.Container{
		Name:    "skill-filter",
		Image:   "alpine:3.21",
		Command: []string{"/bin/sh", "-c"},
		Args:    []string{skillFilterScript},
		Env: []corev1.EnvVar{
			{Name: "SKILL_CATEGORIES", Value: skillCategories},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("8Mi"),
				corev1.ResourceCPU:    resource.MustParse("5m"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("16Mi"),
				corev1.ResourceCPU:    resource.MustParse("50m"),
			},
		},
		VolumeMounts: filterMounts,
	}

	b.sidecars = append(b.sidecars, skillFilterContainer)
	return b
}

// WithGitSync adds one git-sync sidecar per arsenal. Each syncs under
// /arsenal/.sync/<name> and exposes the current tree at /arsenal/<name>
// (the same path the single-arsenal layout used). Every sidecar is named
// "git-sync-<name>".
func (b *PodBuilder) WithGitSync() *PodBuilder {
	for _, a := range b.arsenals() {
		if a.OCI != nil {
			continue
		}
		name := "git-sync-" + a.Name
		// Each arsenal gets its own git-sync root: git-sync may wipe a root
		// that isn't a clean repo, so roots must never nest or be shared.
		env := []corev1.EnvVar{
			{Name: "GITSYNC_REPO", Value: a.Repo},
			{Name: "GITSYNC_REF", Value: a.Ref},
			{Name: "GITSYNC_ROOT", Value: "/arsenal/.sync/" + a.Name},
			{Name: "GITSYNC_LINK", Value: a.path},
			{Name: "GITSYNC_PERIOD", Value: fmt.Sprintf("%ds", a.PeriodSeconds)},
		}

		b.sidecars = append(b.sidecars, corev1.Container{
			Name:  name,
			Image: a.Image,
			Env:   env,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("32Mi"),
					corev1.ResourceCPU:    resource.MustParse("10m"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("64Mi"),
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "arsenal", MountPath: "/arsenal"},
			},
		})
	}
	return b
}

// browserCDPURL is the sidecar's Chrome DevTools endpoint (shared pod network).
const browserCDPURL = "http://localhost:9222"

// DefaultBrowserImage is the browser sidecar image used when the operator is
// not configured with KNIGHT_BROWSER_IMAGE. Pinned to a version tag so knight
// pods are reproducible; bump deliberately.
//
// To bump: pick a current stable Chrome tag from
// https://hub.docker.com/r/chromedp/headless-shell/tags, confirm it exists
// (`crane digest docker.io/chromedp/headless-shell:<tag>`), update this
// constant (as `<tag>@<digest>`) and the default shown in docs/helm-values.md. Nothing (e.g.
// Renovate) is configured here by default; CI never pulls the image.
// The current value is tag 159.0.8154.13 (published 2026-11-23, the 'stable'
// tag at the time) pinned by digest, verified 2026-11-26. Keep the
// `tag@sha256:digest` form so the tag stays readable and the digest is what
// the kubelet resolves.
//
// renovate: datasource=docker depName=docker.io/chromedp/headless-shell
const DefaultBrowserImage = "docker.io/chromedp/headless-shell:159.0.8154.13@sha256:381353d3530ab9d579d2fe8b9c0f4519c995617f5a71daf6bb649e2d12005bd9"

// BrowserImageFromEnv returns KNIGHT_BROWSER_IMAGE, or "" when unset.
func BrowserImageFromEnv() string { return os.Getenv("KNIGHT_BROWSER_IMAGE") }

// WithBrowserImage overrides the browser sidecar image. Empty keeps
// DefaultBrowserImage.
func (b *PodBuilder) WithBrowserImage(image string) *PodBuilder {
	b.browserImg = image
	return b
}

// WithBrowser adds a headless Chrome sidecar with agent-browser for web automation.
func (b *PodBuilder) WithBrowser() *PodBuilder {
	browserImage := b.browserImg
	if browserImage == "" {
		browserImage = DefaultBrowserImage
	}
	browserContainer := corev1.Container{
		Name:  "browser",
		Image: browserImage,
		Ports: []corev1.ContainerPort{
			{ContainerPort: 9222, Name: "cdp", Protocol: corev1.ProtocolTCP},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("50m"),
				corev1.ResourceMemory: resource.MustParse("128Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("512Mi"),
			},
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{
					Port: intstr.FromInt32(9222),
				},
			},
			InitialDelaySeconds: 5,
			PeriodSeconds:       10,
		},
	}
	browserContainer.SecurityContext = RestrictedContainerSecurityContext()
	browserContainer.SecurityContext.ReadOnlyRootFilesystem = new(false)

	b.sidecars = append(b.sidecars, browserContainer)
	return b
}

// downwardEnv returns an env var sourced from a pod field via the downward API.
func downwardEnv(name, fieldPath string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: fieldPath},
	}}
}

// Build assembles the complete PodSpec with all configured components.
func (b *PodBuilder) Build(ctx context.Context) corev1.PodSpec {
	image := EffectiveImage(b.knight, b.defaultImg)

	// Build environment variables
	// The reconciler applies ApplyTableDefaults first; the fallbacks here only
	// cover callers that build a pod for a knight straight from the API.
	taskTimeoutMs := (TerminationGracePeriod(b.knight) - DrainGraceBufferSeconds) * 1000
	model := b.knight.Spec.Model
	if model == "" {
		model = DefaultModel
	}
	env := []corev1.EnvVar{
		{Name: "KNIGHT_NAME", Value: util.Capitalize(b.knight.Name)},
		{Name: "KNIGHT_MODEL", Value: model},
		// Pod identity via the downward API (task activity events, #249).
		downwardEnv("POD_NAME", "metadata.name"),
		downwardEnv("POD_NAMESPACE", "metadata.namespace"),
		downwardEnv("NODE_NAME", "spec.nodeName"),
		{Name: "NATS_URL", Value: b.knight.Spec.NATS.URL},
		{Name: "NATS_TASKS_STREAM", Value: b.knight.Spec.NATS.Stream},
		{Name: "NATS_RESULTS_STREAM", Value: b.knight.Spec.NATS.ResultsStream},
		{Name: "NATS_RESULTS_PREFIX", Value: DeriveResultsPrefix(b.knight.Spec.NATS.Subjects)},
		{Name: "SUBSCRIBE_TOPICS", Value: strings.Join(b.knight.Spec.NATS.Subjects, ",")},
		{Name: "MAX_CONCURRENT_TASKS", Value: fmt.Sprintf("%d", Concurrency(b.knight))},
		{Name: "TASK_TIMEOUT_MS", Value: fmt.Sprintf("%d", taskTimeoutMs)},
		{Name: "METRICS_PORT", Value: "3000"},
		{Name: "LOG_LEVEL", Value: "info"},
		{Name: "TZ", Value: "America/Chicago"},
		// PATH at the container level so exec shells and all subprocesses see
		// the knight's nix/mise tools (not just the entrypoint's process tree).
		{Name: "PATH", Value: knightToolPATH()},
	}

	// Browser capability
	if b.knight.Spec.Capabilities != nil && b.knight.Spec.Capabilities.Browser {
		env = append(env, corev1.EnvVar{Name: "BROWSER_ENABLED", Value: "true"})
		env = append(env, corev1.EnvVar{Name: "BROWSER_CDP_URL", Value: browserCDPURL})
		// agent-browser reads AGENT_BROWSER_CDP and attaches to the sidecar's
		// Chrome instead of downloading Chrome-for-Testing, which default-deny
		// egress blocks.
		env = append(env, corev1.EnvVar{Name: "AGENT_BROWSER_CDP", Value: browserCDPURL})
	}

	if b.knight.Spec.Effort != "" {
		env = append(env, corev1.EnvVar{Name: "KNIGHT_EFFORT", Value: b.knight.Spec.Effort})
	}
	env = append(env, corev1.EnvVar{Name: "ROUNDTABLE_TABLE", Value: KnightTable(b.knight)})
	cardsBucket := b.cardsBucket
	if cardsBucket == "" {
		cardsBucket = natspkg.DefaultCardsBucket
	}
	env = append(env, corev1.EnvVar{Name: "KNIGHT_CARDS_BUCKET", Value: cardsBucket})

	// OTEL_* env (operator-wide telemetry config), skipping any var the
	// knight sets itself via spec.env or the builder's extra env.
	tel := processTelemetry()
	if b.telemetry != nil {
		tel = *b.telemetry
	}
	var tableTel []corev1.EnvVar
	if rt := findTable(ctx, b.reader, b.knight, func(rt *aiv1alpha1.RoundTable) bool { return rt.Spec.Telemetry != nil }); rt != nil {
		tel = tel.WithTable(rt.Spec.Telemetry)
		if c := rt.Spec.Telemetry.CaptureContent; c != nil && !*c {
			tableTel = append(tableTel, corev1.EnvVar{Name: "ACTIVITY_CONTENT", Value: "none"})
		}
	}
	userEnv := append(append([]corev1.EnvVar{}, b.knight.Spec.Env...), b.env...)
	env = mergeMissingEnv(env, append(tel.Env(b.knight, image), tableTel...), userEnv)

	// Append user-defined env vars
	env = append(env, b.knight.Spec.Env...)
	env = append(env, b.env...)
	env = applyMCPServersEnv(env, b.knight, image)

	// Main knight container
	probePort := 3000
	knightContainer := corev1.Container{
		Name:         "app",
		Image:        image,
		Env:          env,
		EnvFrom:      append(append([]corev1.EnvFromSource{}, b.knight.Spec.EnvFrom...), b.envFrom...),
		Resources:    KnightResources(b.knight),
		VolumeMounts: b.mounts,
		StartupProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/health",
					Port: util.IntstrPort(probePort),
				},
			},
			InitialDelaySeconds: 5,
			PeriodSeconds:       10,
			FailureThreshold:    60, // 10 minutes for Nix builds
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/health",
					Port: util.IntstrPort(probePort),
				},
			},
			PeriodSeconds: 30,
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Path: "/ready",
					Port: util.IntstrPort(probePort),
				},
			},
			PeriodSeconds: 15,
		},
	}

	// Combine main container with sidecars
	containers := make([]corev1.Container, 0, 1+len(b.sidecars))
	containers = append(containers, knightContainer)
	containers = append(containers, b.sidecars...)
	for i := range containers {
		if containers[i].SecurityContext == nil {
			containers[i].SecurityContext = RestrictedContainerSecurityContext()
		}
	}

	var runtimeClass *string
	if rc := b.knight.Spec.RuntimeClassName; rc != nil && *rc != "" {
		runtimeClass = new(string)
		*runtimeClass = *rc
	}

	return corev1.PodSpec{
		RuntimeClassName:             runtimeClass,
		NodeSelector:                 maps.Clone(b.knight.Spec.NodeSelector),
		Affinity:                     b.knight.Spec.Affinity.DeepCopy(),
		Tolerations:                  slices.Clone(b.knight.Spec.Tolerations),
		TopologySpreadConstraints:    slices.Clone(b.knight.Spec.TopologySpreadConstraints),
		PriorityClassName:            b.knight.Spec.PriorityClassName,
		Containers:                   containers,
		Volumes:                      b.volumes,
		EnableServiceLinks:           new(false),
		SecurityContext:              b.security.PodSecurityContext(),
		ServiceAccountName:           b.knight.Spec.ServiceAccountName,
		AutomountServiceAccountToken: new(true),
	}
}

// DeriveResultsPrefix extracts the NATS subject prefix for results from task subjects.
// e.g., ["table-prefix.tasks.security.>"] → "table-prefix.results"
func DeriveResultsPrefix(subjects []string) string {
	for _, subj := range subjects {
		if strings.Contains(subj, ".tasks.") {
			parts := strings.SplitN(subj, ".tasks.", 2)
			if len(parts) == 2 {
				return parts[0] + ".results"
			}
		}
	}
	// Fallback: use first segment
	for _, subj := range subjects {
		parts := strings.Split(subj, ".")
		if len(parts) > 1 {
			return parts[0] + ".results"
		}
	}
	return ""
}

// KnightResources returns the app container's resource requirements:
// spec.resources verbatim when set, else the operator default (requests of
// 100m CPU and 256Mi memory, no limits).
func KnightResources(k *aiv1alpha1.Knight) corev1.ResourceRequirements {
	if k.Spec.Resources != nil {
		return *k.Spec.Resources.DeepCopy()
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("256Mi"),
			corev1.ResourceCPU:    resource.MustParse("100m"),
		},
	}
}
