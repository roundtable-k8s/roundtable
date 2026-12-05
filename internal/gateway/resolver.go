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

package gateway

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	knightpkg "github.com/roundtable-k8s/roundtable/internal/knight"
)

// defaultTableName is the RoundTable used for knights without a table label
// (the same fallback mission chains use).
const defaultTableName = "default"

// target is a resolved invocation target: the knight and where its tasks and
// results live on NATS.
type target struct {
	Knight        *aiv1alpha1.Knight
	RoundTable    string
	SubjectPrefix string
	ResultsStream string
	ModelAliases  map[string]string
}

// Resolver looks knights and their RoundTables up in the Kubernetes API.
type Resolver struct {
	Client client.Reader
}

// Knight returns the named Knight with its RoundTable's defaults applied
// (knightpkg.ApplyTableDefaults), so model and image are the effective ones.
func (r *Resolver) Knight(ctx context.Context, namespace, name string) (*aiv1alpha1.Knight, error) {
	k := &aiv1alpha1.Knight{}
	if err := r.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, k); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: knight %s/%s", ErrNotFound, namespace, name)
		}
		return nil, fmt.Errorf("get knight %s/%s: %w", namespace, name, err)
	}
	knightpkg.ApplyTableDefaults(ctx, r.Client, k)
	return k, nil
}

// Knights lists the Knights in a namespace, with their RoundTables' defaults
// applied like Knight.
func (r *Resolver) Knights(ctx context.Context, namespace string) ([]aiv1alpha1.Knight, error) {
	var list aiv1alpha1.KnightList
	if err := r.Client.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list knights in %s: %w", namespace, err)
	}
	for i := range list.Items {
		knightpkg.ApplyTableDefaults(ctx, r.Client, &list.Items[i])
	}
	return list.Items, nil
}

// TasksStream returns the stream the knight's tasks land in: its
// spec.nats.stream, else the TasksStream of its RoundTable (label, legacy
// label, then "default"). Empty when neither names one.
func (r *Resolver) TasksStream(ctx context.Context, k *aiv1alpha1.Knight) (string, error) {
	if k.Spec.NATS.Stream != "" {
		return k.Spec.NATS.Stream, nil
	}
	candidates := []string{k.Labels[aiv1alpha1.LabelRoundTable], k.Labels[knightpkg.LegacyTableLabel], defaultTableName}
	for _, name := range candidates {
		if name == "" {
			continue
		}
		rt := &aiv1alpha1.RoundTable{}
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: k.Namespace, Name: name}, rt)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("get RoundTable %s/%s: %w", k.Namespace, name, err)
		}
		return rt.Spec.NATS.TasksStream, nil
	}
	return "", nil
}

// resolve finds the knight's RoundTable: the ai.roundtable.io/round-table
// label, then the legacy ai.roundtable.io/table label, then a RoundTable named
// "default". Without one, the subject prefix and results stream come from the
// knight's own spec.nats.
func (r *Resolver) resolve(ctx context.Context, namespace, name string) (*target, error) {
	k, err := r.Knight(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	t := &target{Knight: k}

	candidates := []string{}
	for _, label := range []string{aiv1alpha1.LabelRoundTable, knightpkg.LegacyTableLabel} {
		if v := k.Labels[label]; v != "" {
			candidates = append(candidates, v)
		}
	}
	candidates = append(candidates, defaultTableName)
	for _, tableName := range candidates {
		rt := &aiv1alpha1.RoundTable{}
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: tableName}, rt)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("get RoundTable %s/%s: %w", namespace, tableName, err)
		}
		t.RoundTable = rt.Name
		t.SubjectPrefix = rt.Spec.NATS.SubjectPrefix
		t.ResultsStream = rt.Spec.NATS.ResultsStream
		t.ModelAliases = rt.Spec.ModelAliases
		break
	}

	if t.SubjectPrefix == "" {
		t.SubjectPrefix = strings.TrimSuffix(knightpkg.DeriveResultsPrefix(k.Spec.NATS.Subjects), ".results")
	}
	if t.ResultsStream == "" {
		t.ResultsStream = k.Spec.NATS.ResultsStream
	}
	if t.SubjectPrefix == "" {
		return nil, fmt.Errorf("%w: knight %s/%s has no RoundTable and no spec.nats.subjects to derive a subject prefix from",
			ErrUnavailable, namespace, name)
	}
	return t, nil
}

// KnightTable returns the RoundTable a knight's tasks are published to,
// resolved as Invoke resolves it ("" when the knight has none and uses its
// own spec.nats). The error wraps ErrNotFound when the knight does not exist.
func (r *Resolver) KnightTable(ctx context.Context, namespace, name string) (string, error) {
	t, err := r.resolve(ctx, namespace, name)
	if err != nil {
		return "", err
	}
	return t.RoundTable, nil
}

// TriggerTable returns the RoundTable whose events stream carries a
// scheduled Trigger's firings: its roundTableRef, else its target Chain's
// roundTableRef, else its target knight's RoundTable (resolved as Invoke
// resolves it), else the RoundTable named "default". The trigger controller
// reads the firings there and the gateway's fire endpoint publishes them
// there, so both must resolve it with this function.
func (r *Resolver) TriggerTable(ctx context.Context, trg *aiv1alpha1.Trigger) (string, error) {
	if name := aiv1alpha1.RefName(trg.Spec.RoundTableRef); name != "" {
		return name, nil
	}
	switch target := trg.Spec.Target; {
	case target.ChainRef != nil:
		chain := &aiv1alpha1.Chain{}
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: trg.Namespace, Name: target.ChainRef.Name}, chain)
		switch {
		case apierrors.IsNotFound(err):
			return "", fmt.Errorf("%w: chain %s/%s", ErrNotFound, trg.Namespace, target.ChainRef.Name)
		case err != nil:
			return "", fmt.Errorf("get chain %s/%s: %w", trg.Namespace, target.ChainRef.Name, err)
		}
		if name := aiv1alpha1.RefName(chain.Spec.RoundTableRef); name != "" {
			return name, nil
		}
	case target.Knight != nil:
		name, err := r.KnightTable(ctx, trg.Namespace, target.Knight.Name)
		if err != nil {
			return "", err
		}
		if name != "" {
			return name, nil
		}
	}
	return defaultTableName, nil
}

// knightInfo summarises a Knight for list_knights.
func knightInfo(k *aiv1alpha1.Knight, defaultImage string) KnightInfo {
	table := k.Labels[aiv1alpha1.LabelRoundTable]
	if table == "" {
		table = k.Labels[knightpkg.LegacyTableLabel]
	}
	return KnightInfo{
		Name:         k.Name,
		Namespace:    k.Namespace,
		Domain:       k.Spec.Domain,
		Model:        k.Spec.Model,
		Runtime:      string(knightpkg.AgentRuntimeForImage(knightpkg.EffectiveImage(k, defaultImage))),
		Phase:        string(k.Status.Phase),
		Ready:        k.Status.Ready,
		Suspended:    k.Spec.Suspend,
		Availability: knightpkg.Availability(k),
		RoundTable:   table,
	}
}
