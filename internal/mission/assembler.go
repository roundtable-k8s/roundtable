package mission

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/internal/github"
	"github.com/roundtable-k8s/roundtable/internal/status"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// KnightAssembler handles knight assembly and provisioning for missions.
type KnightAssembler struct {
	Client client.Client
	Scheme *runtime.Scheme
	// EgressDeny is the operator's default-deny egress mode
	// (KNIGHT_DEFAULT_EGRESS=deny). Ephemeral knights are Knight resources, so
	// the Knight controller gives each one the same default-deny egress policy
	// as any other knight (baseline plus allowlist, honouring an explicit
	// spec.isolation opt-out from the template or inline spec). The legacy
	// mission NetworkPolicy, which allows TCP 443 to any destination, would
	// widen that policy (NetworkPolicies are additive), so it is not created.
	EgressDeny bool
}

// minAssemblyTimeout floors the assembly window. Ephemeral knights always
// start cold (PVC provisioning, Nix tool builds, image pulls), which
// legitimately takes a couple of minutes — a short mission timeout must not
// fail assembly before the pod has a chance to become ready.
const minAssemblyTimeout = 3 * time.Minute

// ReconcileAssembling handles the Assembling phase - creates ephemeral knights and waits for readiness.
func (a *KnightAssembler) ReconcileAssembling(ctx context.Context, mission *aiv1alpha1.Mission) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// The assembly window starts when the mission enters Assembling, not at
	// admission (status.startedAt), so planning time does not eat into it.
	if mission.Status.AssemblyStartedAt == nil {
		now := metav1.Now()
		mission.Status.AssemblyStartedAt = &now
	}

	// Ensure mission ServiceAccount exists for ephemeral knights.
	// When roundTableRef is set, provisioning is skipped, but ephemeral knights
	// still need a mission-scoped SA for their pods.
	hasEphemeral := false
	allKnightsForSA := append(mission.Spec.Knights, mission.Spec.GeneratedKnights...)
	for _, mk := range allKnightsForSA {
		if mk.Ephemeral {
			hasEphemeral = true
			break
		}
	}
	if hasEphemeral {
		serviceAccountName := fmt.Sprintf("mission-%s", mission.Name)
		if err := a.EnsureMissionServiceAccount(ctx, mission, serviceAccountName); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to ensure ServiceAccount: %w", err)
		}
		log.Info("Ensured mission ServiceAccount", "name", serviceAccountName)
	}

	// Resolve the RoundTable lazily — only fetched when an ephemeral knight needs it.
	var rt *aiv1alpha1.RoundTable
	getRoundTable := func() (*aiv1alpha1.RoundTable, error) {
		if rt != nil {
			return rt, nil
		}
		rtName := mission.Status.RoundTableName
		if rtName == "" {
			rtName = aiv1alpha1.RefName(mission.Spec.RoundTableRef)
		}
		if rtName == "" {
			return nil, fmt.Errorf("cannot create ephemeral knight: no RoundTable (neither status.roundTableName nor spec.roundTableRef is set)")
		}
		rt = &aiv1alpha1.RoundTable{}
		rtKey := types.NamespacedName{Name: rtName, Namespace: mission.Namespace}
		if err := a.Client.Get(ctx, rtKey, rt); err != nil {
			return nil, fmt.Errorf("failed to get RoundTable %q: %w", rtName, err)
		}
		return rt, nil
	}

	// Track assembly progress
	knightStatuses := make(map[string]aiv1alpha1.MissionKnightStatus)
	for _, existing := range mission.Status.KnightStatuses {
		knightStatuses[existing.Name] = existing
	}

	allReady := true
	var notReadyKnights []string
	anySuspended := false

	// Bug #1 Fix: Merge GeneratedKnights into the knight list being iterated.
	// The planner writes recruited knights to mission.Spec.GeneratedKnights,
	// but the assembler was only iterating mission.Spec.Knights.
	allKnights := append(mission.Spec.Knights, mission.Spec.GeneratedKnights...)

	// Process each knight in spec (including generated knights)
	for _, mk := range allKnights {
		if !mk.Ephemeral {
			// Recruited knight - verify it exists and is Ready
			existingKnight := &aiv1alpha1.Knight{}
			knightKey := types.NamespacedName{Name: mk.Name, Namespace: mission.Namespace}
			if err := a.Client.Get(ctx, knightKey, existingKnight); err != nil {
				if client.IgnoreNotFound(err) == nil {
					log.Error(err, "Recruited knight not found", "knight", mk.Name)
					meta.SetStatusCondition(&mission.Status.Conditions, metav1.Condition{
						Type:               "KnightsReady",
						Status:             metav1.ConditionFalse,
						Reason:             "KnightNotFound",
						Message:            fmt.Sprintf("Recruited knight %q not found", mk.Name),
						ObservedGeneration: mission.Generation,
					})
					mission.Status.ObservedGeneration = mission.Generation
					// Note: Caller should update status
					return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
				}
				return ctrl.Result{}, fmt.Errorf("failed to get recruited knight %q: %w", mk.Name, err)
			}

			// A knight scaled to zero by suspendPolicy auto wakes when its
			// first task is queued, which only happens after assembly, so
			// it counts as available. A knight suspended by hand does not
			// wake and blocks assembly.
			switch {
			case existingKnight.Spec.Suspend:
				allReady = false
				anySuspended = true
				notReadyKnights = append(notReadyKnights, fmt.Sprintf("%s (suspended)", mk.Name))
			case wakesOnTask(existingKnight):
			case existingKnight.Status.Phase != aiv1alpha1.KnightPhaseReady || !existingKnight.Status.Ready:
				allReady = false
				notReadyKnights = append(notReadyKnights, mk.Name)
			}

			// Update status
			knightStatuses[mk.Name] = aiv1alpha1.MissionKnightStatus{
				Name:      mk.Name,
				Ephemeral: false,
				Ready:     existingKnight.Status.Ready,
			}
			continue
		}

		// Ephemeral knight - create if it doesn't exist
		knightName := fmt.Sprintf("%s-%s", mission.Name, mk.Name)
		knight := &aiv1alpha1.Knight{}
		knightKey := types.NamespacedName{Name: knightName, Namespace: mission.Namespace}
		err := a.Client.Get(ctx, knightKey, knight)

		if err != nil && client.IgnoreNotFound(err) == nil {
			// Knight doesn't exist yet — lazy-load the RoundTable
			resolvedRT, rtErr := getRoundTable()
			if rtErr != nil {
				return ctrl.Result{}, rtErr
			}

			knight, err := a.buildEphemeralKnight(mission, mk, resolvedRT)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to build ephemeral knight %q: %w", mk.Name, err)
			}

			log.Info("Creating ephemeral knight", "name", knightName, "runtime", knight.Spec.Runtime)
			if err := a.Client.Create(ctx, knight); err != nil {
				return ctrl.Result{}, fmt.Errorf("failed to create ephemeral knight: %w", err)
			}

			// Update status (not ready yet)
			knightStatuses[mk.Name] = aiv1alpha1.MissionKnightStatus{
				Name:      mk.Name,
				Ephemeral: true,
				Ready:     false,
			}
			allReady = false
			notReadyKnights = append(notReadyKnights, mk.Name)
			continue
		} else if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to get knight %q: %w", knightName, err)
		}

		// Knight exists, check readiness
		if knight.Status.Phase != aiv1alpha1.KnightPhaseReady || !knight.Status.Ready {
			allReady = false
			notReadyKnights = append(notReadyKnights, mk.Name)
		}

		// Update status
		knightStatuses[mk.Name] = aiv1alpha1.MissionKnightStatus{
			Name:      mk.Name,
			Ephemeral: true,
			Ready:     knight.Status.Ready,
		}
	}

	// Update mission status with knight statuses
	mission.Status.KnightStatuses = make([]aiv1alpha1.MissionKnightStatus, 0, len(knightStatuses))
	for _, ks := range knightStatuses {
		mission.Status.KnightStatuses = append(mission.Status.KnightStatuses, ks)
	}

	// Note: Caller should update status

	// Check assembly timeout (Timeout/3, floored at minAssemblyTimeout),
	// measured from the start of the Assembling phase.
	assemblyTimeout := max(time.Duration(mission.Spec.TimeoutSeconds/3)*time.Second, minAssemblyTimeout)
	if time.Since(mission.Status.AssemblyStartedAt.Time) > assemblyTimeout {
		log.Info("Assembly timeout exceeded",
			"timeout", assemblyTimeout,
			"notReady", notReadyKnights)

		if err := status.ForMission(mission).
			Failed(fmt.Sprintf("Assembly timeout: knights not ready: %v", notReadyKnights)).
			Condition("KnightsReady", "AssemblyTimeout",
				fmt.Sprintf("Knights not ready within %v: %v", assemblyTimeout, notReadyKnights),
				metav1.ConditionFalse).
			Apply(ctx, a.Client); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to update mission status: %w", err)
		}
		return ctrl.Result{}, nil
	}

	// If all knights ready, transition to Briefing. A mission with no knights
	// of its own (chains-only, using standing knights) has nothing to assemble
	// and proceeds immediately — gating on totalKnights > 0 would stall it in
	// Assembling until the assembly timeout failed it.
	totalKnights := len(allKnights)
	if allReady {
		log.Info("All knights assembled, transitioning to Briefing",
			"mission", mission.Name,
			"knightCount", totalKnights)

		meta.SetStatusCondition(&mission.Status.Conditions, metav1.Condition{
			Type:               "KnightsReady",
			Status:             metav1.ConditionTrue,
			Reason:             "AllKnightsReady",
			Message:            fmt.Sprintf("All %d knights are ready", totalKnights),
			ObservedGeneration: mission.Generation,
		})
		mission.Status.Phase = aiv1alpha1.MissionPhaseBriefing
		mission.Status.ObservedGeneration = mission.Generation
		// Note: Caller should update status and requeue
		return ctrl.Result{RequeueAfter: 1 * time.Second}, nil
	}

	// Not all ready yet: say which knights are holding assembly up.
	reason := "KnightsNotReady"
	if anySuspended {
		reason = "KnightSuspended"
	}
	meta.SetStatusCondition(&mission.Status.Conditions, metav1.Condition{
		Type:               "KnightsReady",
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            fmt.Sprintf("Waiting for knights: %v", notReadyKnights),
		ObservedGeneration: mission.Generation,
	})

	// Requeue to check again
	log.Info("Waiting for knights to become ready",
		"total", totalKnights,
		"notReady", len(notReadyKnights))

	return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
}

// resolveKnightSpec resolves a KnightSpec from template or inline ephemeral spec.
func (a *KnightAssembler) resolveKnightSpec(
	mission *aiv1alpha1.Mission,
	mk aiv1alpha1.MissionKnight,
	rt *aiv1alpha1.RoundTable,
) (*aiv1alpha1.KnightSpec, error) {
	var baseSpec *aiv1alpha1.KnightSpec

	// Path A: Inline spec
	if mk.EphemeralSpec != nil {
		baseSpec = mk.EphemeralSpec.DeepCopy()
	} else if mk.TemplateName != "" {
		// Path B: Template reference (check both Mission and RoundTable)
		var templateSpec *aiv1alpha1.KnightSpec

		// 1. Check mission-level templates first (higher priority)
		for i := range mission.Spec.KnightTemplates {
			if mission.Spec.KnightTemplates[i].Name == mk.TemplateName {
				templateSpec = mission.Spec.KnightTemplates[i].Spec.DeepCopy()
				break
			}
		}

		// 2. If not found, check RoundTable-level templates
		if templateSpec == nil && rt != nil && rt.Spec.KnightTemplates != nil {
			if rtTemplate, ok := rt.Spec.KnightTemplates[mk.TemplateName]; ok {
				templateSpec = rtTemplate.DeepCopy()
			}
		}

		if templateSpec == nil {
			return nil, fmt.Errorf("template %q not found in mission.spec.knightTemplates or roundTable.spec.knightTemplates", mk.TemplateName)
		}

		baseSpec = templateSpec

		// Apply overrides (if specified)
		if mk.SpecOverrides != nil {
			a.applySpecOverrides(baseSpec, mk.SpecOverrides)
		}
	} else {
		return nil, fmt.Errorf("ephemeral knight %q has neither ephemeralSpec nor templateName", mk.Name)
	}

	return baseSpec, nil
}

// applySpecOverrides applies KnightSpecOverrides to a KnightSpec (strategic merge).
func (a *KnightAssembler) applySpecOverrides(
	spec *aiv1alpha1.KnightSpec,
	overrides *aiv1alpha1.KnightSpecOverrides,
) {
	if overrides.Model != "" {
		spec.Model = overrides.Model
	}
	if overrides.Domain != "" {
		spec.Domain = overrides.Domain
	}
	if overrides.Skills != nil {
		spec.Skills = overrides.Skills
	}
	if overrides.Tools != nil {
		spec.Tools = overrides.Tools
	}
	if overrides.Env != nil {
		spec.Env = append(spec.Env, overrides.Env...)
	}
	if overrides.Prompt != nil {
		spec.Prompt = overrides.Prompt
	}
	if overrides.Concurrency != nil {
		spec.Concurrency = *overrides.Concurrency
	}
}

// appendSecretEnvFrom adds a secret-backed EnvFrom source to a KnightSpec,
// skipping secrets already referenced (template, RoundTable, and mission
// lists may overlap).
func appendSecretEnvFrom(spec *aiv1alpha1.KnightSpec, secretRef corev1.LocalObjectReference) {
	for _, existing := range spec.EnvFrom {
		if existing.SecretRef != nil && existing.SecretRef.Name == secretRef.Name {
			return
		}
	}
	spec.EnvFrom = append(spec.EnvFrom, corev1.EnvFromSource{
		SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: secretRef,
		},
	})
}

// MissionShutdownTime is when a mission's knights may be shut down: the
// mission's expiry, status.expiresAt (start + ttlSeconds). Before the mission
// controller records it, it is derived from status.startedAt, or, when the
// mission has not started yet, from its creation time (so the result is
// deterministic).
func MissionShutdownTime(mission *aiv1alpha1.Mission) time.Time {
	if mission.Status.ExpiresAt != nil {
		return mission.Status.ExpiresAt.Time
	}
	start := mission.CreationTimestamp.Time
	if mission.Status.StartedAt != nil {
		start = mission.Status.StartedAt.Time
	}
	return start.Add(time.Duration(mission.Spec.TTLSeconds) * time.Second)
}

// buildEphemeralKnight creates a Knight CR for an ephemeral mission knight.
// Its runtime comes from the template or inline spec; a "sandbox" knight is
// one bare Sandbox that shuts down at the mission's expiry.
func (a *KnightAssembler) buildEphemeralKnight(
	mission *aiv1alpha1.Mission,
	mk aiv1alpha1.MissionKnight,
	rt *aiv1alpha1.RoundTable,
) (*aiv1alpha1.Knight, error) {
	// Resolve spec from template or inline (checks both mission and RoundTable templates)
	spec, err := a.resolveKnightSpec(mission, mk, rt)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve knight spec for %q: %w", mk.Name, err)
	}

	// Generate knight name
	knightName := fmt.Sprintf("%s-%s", mission.Name, mk.Name)

	// Override NATS config to point at mission streams. Subscribe to this
	// knight's exact task subject (chains dispatch via TaskSubject to
	// {prefix}.tasks.{domain}.{knightName}); a domain wildcard would replay
	// retained tasks from other missions in the same domain.
	natsPrefix := rt.Spec.NATS.SubjectPrefix
	spec.NATS = aiv1alpha1.KnightNATS{
		URL:           rt.Spec.NATS.URL,
		Stream:        rt.Spec.NATS.TasksStream,
		ResultsStream: rt.Spec.NATS.ResultsStream,
		Subjects: []string{
			natspkg.TaskSubject(natsPrefix, spec.Domain, knightName),
		},
		ConsumerName: fmt.Sprintf("msn-%s-%s", mission.Name, mk.Name),
	}

	// Inject RoundTable-shared secrets, then mission-specific ones. Ephemeral
	// knights only get what we inject here (model API keys live in these).
	for _, secretRef := range rt.Spec.Secrets {
		appendSecretEnvFrom(spec, secretRef)
	}
	for _, secretRef := range mission.Spec.Secrets {
		appendSecretEnvFrom(spec, secretRef)
	}

	// Inherit the table's GitHub token Secret unless the template/inline
	// spec names its own.
	github.InheritGitHub(spec, rt)

	// Ephemeral knights don't get persistent workspace
	spec.Workspace = nil

	// Use mission-scoped ServiceAccount
	spec.ServiceAccountName = fmt.Sprintf("mission-%s", mission.Name)

	// Build Knight CR
	knight := &aiv1alpha1.Knight{
		ObjectMeta: metav1.ObjectMeta{
			Name:      knightName,
			Namespace: mission.Namespace,
			Labels: map[string]string{
				aiv1alpha1.LabelMission:    mission.Name,
				aiv1alpha1.LabelEphemeral:  "true",
				aiv1alpha1.LabelRoundTable: rt.Name,
			},
			// The knight's runtime may stop at the mission's expiry; for a
			// sandbox knight this becomes the Sandbox's spec.shutdownTime.
			Annotations: map[string]string{
				aiv1alpha1.AnnotationShutdownTime: MissionShutdownTime(mission).UTC().Format(time.RFC3339),
			},
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(mission, aiv1alpha1.GroupVersion.WithKind("Mission")),
			},
		},
		Spec: *spec,
	}

	// Add role label if specified — sanitize for K8s label constraints (63 chars, alphanumeric/dash/underscore/dot)
	if mk.Role != "" {
		sanitized := sanitizeLabelValue(mk.Role)
		if sanitized != "" {
			knight.Labels[aiv1alpha1.LabelRole] = sanitized
		}
	}

	return knight, nil
}

// ensureMissionServiceAccount creates a mission-scoped ServiceAccount if it doesn't exist.
func (a *KnightAssembler) EnsureMissionServiceAccount(ctx context.Context, mission *aiv1alpha1.Mission, saName string) error {
	sa := &corev1.ServiceAccount{}
	saKey := types.NamespacedName{Name: saName, Namespace: mission.Namespace}
	err := a.Client.Get(ctx, saKey, sa)

	if err != nil && client.IgnoreNotFound(err) == nil {
		// Create ServiceAccount
		sa = &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      saName,
				Namespace: mission.Namespace,
				Labels: map[string]string{
					aiv1alpha1.LabelMission:   mission.Name,
					aiv1alpha1.LabelEphemeral: "true",
				},
				OwnerReferences: []metav1.OwnerReference{
					*metav1.NewControllerRef(mission, aiv1alpha1.GroupVersion.WithKind("Mission")),
				},
			},
		}

		if err := a.Client.Create(ctx, sa); err != nil {
			return fmt.Errorf("failed to create ServiceAccount: %w", err)
		}
		logf.FromContext(ctx).Info("Created mission ServiceAccount", "name", saName)
	} else if err != nil {
		return fmt.Errorf("failed to get ServiceAccount: %w", err)
	}

	return nil
}

// EnsureMissionNetworkPolicy creates a NetworkPolicy to isolate ephemeral
// knights if it doesn't exist. Under default-deny egress (EgressDeny) it does
// nothing: each ephemeral knight gets its own default-deny policy from the
// Knight controller.
func (a *KnightAssembler) EnsureMissionNetworkPolicy(ctx context.Context, mission *aiv1alpha1.Mission) error {
	settings := NetPolSettingsFromEnv()
	if !settings.Enabled || a.EgressDeny {
		return nil
	}
	policyName := fmt.Sprintf("mission-%s-isolation", mission.Name)
	policy := &networkingv1.NetworkPolicy{}
	policyKey := types.NamespacedName{Name: policyName, Namespace: mission.Namespace}
	err := a.Client.Get(ctx, policyKey, policy)

	if err != nil && client.IgnoreNotFound(err) == nil {
		// Build NetworkPolicy
		natsURL := a.resolveMissionNATSURL(ctx, mission)
		var natsInCluster bool
		policy, natsInCluster = a.buildMissionNetworkPolicy(mission, policyName, natsURL, settings)
		if !natsInCluster {
			logf.FromContext(ctx).Info("NATS URL host is not a <svc>.<namespace>.svc name; "+
				"mission NetworkPolicy allows the NATS port to any destination", "natsURL", natsURL)
		}

		if err := a.Client.Create(ctx, policy); err != nil {
			return fmt.Errorf("failed to create NetworkPolicy: %w", err)
		}
		logf.FromContext(ctx).Info("Created mission NetworkPolicy", "name", policyName)
	} else if err != nil {
		return fmt.Errorf("failed to get NetworkPolicy: %w", err)
	}

	return nil
}

// buildMissionNetworkPolicy constructs a NetworkPolicy that restricts ephemeral knight egress.
func (a *KnightAssembler) buildMissionNetworkPolicy(
	mission *aiv1alpha1.Mission, policyName, natsURL string, settings NetPolSettings,
) (*networkingv1.NetworkPolicy, bool) {
	natsRule, natsInCluster := NATSEgressRule(natsURL, settings.NATSPodLabels)
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      policyName,
			Namespace: mission.Namespace,
			Labels: map[string]string{
				aiv1alpha1.LabelMission:   mission.Name,
				aiv1alpha1.LabelEphemeral: "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(mission, aiv1alpha1.GroupVersion.WithKind("Mission")),
			},
		},
		Spec: networkingv1.NetworkPolicySpec{
			// Apply to all ephemeral knights in this mission
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					aiv1alpha1.LabelMission: mission.Name,
				},
			},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeEgress,
			},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				natsRule,
				DNSEgressRule(settings),
				// Allow HTTPS egress for AI provider APIs
				// Note: This allows egress to ANY HTTPS endpoint
				// For stricter isolation, use an egress proxy with allowlisting
				{
					Ports: []networkingv1.NetworkPolicyPort{
						{
							Protocol: ptr.To(corev1.ProtocolTCP),
							Port:     new(intstr.FromInt(443)),
						},
					},
				},
			},
		},
	}, natsInCluster
}

// resolveMissionNATSURL returns the NATS URL a mission's knights will use:
// the default, overridden by the parent RoundTable, then by the mission's
// roundTableTemplate.
func (a *KnightAssembler) resolveMissionNATSURL(ctx context.Context, mission *aiv1alpha1.Mission) string {
	natsURL := DefaultMissionNATSURL()
	if aiv1alpha1.RefName(mission.Spec.RoundTableRef) != "" {
		parentRT := &aiv1alpha1.RoundTable{}
		key := types.NamespacedName{Name: aiv1alpha1.RefName(mission.Spec.RoundTableRef), Namespace: mission.Namespace}
		if err := a.Client.Get(ctx, key, parentRT); err == nil && parentRT.Spec.NATS.URL != "" {
			natsURL = parentRT.Spec.NATS.URL
		}
	}
	if t := mission.Spec.RoundTableTemplate; t != nil && t.NATSURL != "" {
		natsURL = t.NATSURL
	}
	return natsURL
}

// BuildEphemeralRoundTable creates the spec for an ephemeral RoundTable for a mission.
func (a *KnightAssembler) BuildEphemeralRoundTable(
	ctx context.Context,
	mission *aiv1alpha1.Mission,
	name, natsPrefix, tasksStream, resultsStream string,
) *aiv1alpha1.RoundTable {
	// Get parent RoundTable for defaults (if specified)
	var parentDefaults *aiv1alpha1.RoundTableDefaults
	var parentPolicies *aiv1alpha1.RoundTablePolicies
	var parentGitHub *aiv1alpha1.GitHubConfig
	natsURL := DefaultMissionNATSURL()

	if aiv1alpha1.RefName(mission.Spec.RoundTableRef) != "" {
		parentRT := &aiv1alpha1.RoundTable{}
		parentKey := types.NamespacedName{Name: aiv1alpha1.RefName(mission.Spec.RoundTableRef), Namespace: mission.Namespace}
		// Propagate context for proper cancellation and tracing
		if err := a.Client.Get(ctx, parentKey, parentRT); err == nil {
			if parentRT.Spec.Defaults != nil {
				parentDefaults = parentRT.Spec.Defaults
			}
			if parentRT.Spec.Policies != nil {
				parentPolicies = parentRT.Spec.Policies
			}
			if parentRT.Spec.NATS.URL != "" {
				natsURL = parentRT.Spec.NATS.URL
			}
			if parentRT.Spec.GitHub != nil {
				parentGitHub = parentRT.Spec.GitHub.DeepCopy()
			}
		}
	}

	// Apply mission template overrides
	if mission.Spec.RoundTableTemplate != nil {
		if mission.Spec.RoundTableTemplate.Defaults != nil {
			parentDefaults = mission.Spec.RoundTableTemplate.Defaults
		}
		if mission.Spec.RoundTableTemplate.Policies != nil {
			parentPolicies = mission.Spec.RoundTableTemplate.Policies
		}
		if mission.Spec.RoundTableTemplate.NATSURL != "" {
			natsURL = mission.Spec.RoundTableTemplate.NATSURL
		}
	}

	// Build RoundTable CR
	rt := &aiv1alpha1.RoundTable{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: mission.Namespace,
			Labels: map[string]string{
				aiv1alpha1.LabelMission:   mission.Name,
				aiv1alpha1.LabelEphemeral: "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(mission, aiv1alpha1.GroupVersion.WithKind("Mission")),
			},
		},
		Spec: aiv1alpha1.RoundTableSpec{
			Ephemeral:  true,
			MissionRef: aiv1alpha1.LocalRef(mission.Name),
			NATS: aiv1alpha1.RoundTableNATS{
				URL:             natsURL,
				SubjectPrefix:   natsPrefix,
				TasksStream:     tasksStream,
				ResultsStream:   resultsStream,
				CreateStreams:   true,
				StreamRetention: "WorkQueue", // ALWAYS WorkQueue for ephemeral
			},
			GitHub: parentGitHub,
		},
	}

	// Apply defaults (with fallback to sensible defaults)
	if parentDefaults != nil {
		rt.Spec.Defaults = parentDefaults
	} else {
		// Deliberate mission profile (#418), not the operator defaults: with
		// no parent defaults, mission knights get concurrency 3 and a 300s
		// task timeout, where the operator defaults are 2 and 120s
		// (RoundTableDefaults in api/v1alpha1; DefaultConcurrency and
		// DefaultTaskTimeoutSeconds in internal/knight). Changing these
		// values changes mission knights' behaviour, so align them only as a
		// separate, explicit decision.
		rt.Spec.Defaults = &aiv1alpha1.RoundTableDefaults{
			Model:              "openrouter/deepseek/deepseek-v3.2",
			Concurrency:        3,
			TaskTimeoutSeconds: 300,
		}
	}

	// Apply policies (initialize if nil)
	if parentPolicies != nil {
		rt.Spec.Policies = parentPolicies
	} else {
		rt.Spec.Policies = &aiv1alpha1.RoundTablePolicies{}
	}

	// Override cost budget with mission budget
	if mission.Spec.CostBudgetUSD != "" && mission.Spec.CostBudgetUSD != "0" {
		rt.Spec.Policies.CostBudgetUSD = mission.Spec.CostBudgetUSD
	}

	return rt
}

// sanitizeLabelValue ensures a string is a valid Kubernetes label value:
// max 63 chars, alphanumeric/dash/underscore/dot, must start and end with alphanumeric.
func sanitizeLabelValue(s string) string {
	// Replace spaces and invalid chars with dashes
	result := make([]byte, 0, len(s))
	for _, c := range []byte(s) {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			result = append(result, c)
		} else if c == ' ' {
			result = append(result, '-')
		}
	}
	// Truncate to 63 chars
	if len(result) > 63 {
		result = result[:63]
	}
	// Trim non-alphanumeric from start and end
	s2 := string(result)
	for len(s2) > 0 && !isAlphanumeric(s2[0]) {
		s2 = s2[1:]
	}
	for len(s2) > 0 && !isAlphanumeric(s2[len(s2)-1]) {
		s2 = s2[:len(s2)-1]
	}
	return s2
}

func isAlphanumeric(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}
