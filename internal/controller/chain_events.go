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

package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// publishChainEnded publishes a chain.ended event when the run that was just
// written ended Failed or PartiallySucceeded (#1157). Callers call it only
// after the status update that ended the run succeeded, so a conflict retry
// does not publish; the message id (Chain UID and run id) makes a second
// publish of the same run a duplicate inside the stream's window. It is best
// effort: a failed publish is logged and the run is not affected.
func (r *ChainReconciler) publishChainEnded(ctx context.Context, chain *aiv1alpha1.Chain, nc natsConfig) {
	phase := chain.Status.Phase
	if phase != aiv1alpha1.ChainPhaseFailed && phase != aiv1alpha1.ChainPhasePartiallySucceeded {
		return
	}
	if r.NATS == nil || nc.SubjectPrefix == "" {
		return
	}
	log := logf.FromContext(ctx)
	cli, err := r.NATS.Client()
	if err != nil {
		log.Error(err, "Chain ended event not published")
		return
	}
	ev := natspkg.TableEvent{
		Event:     natspkg.EventChainEnded,
		Kind:      "Chain",
		Namespace: chain.Namespace,
		Name:      chain.Name,
		Phase:     string(phase),
		Table:     nc.Table,
		RunID:     chain.Status.RunID,
		Labels:    chain.Labels,
	}
	if c := meta.FindStatusCondition(chain.Status.Conditions, aiv1alpha1.ConditionChainComplete); c != nil {
		ev.Reason, ev.Message = c.Reason, truncateRunes(c.Message, maxEventMessageRunes)
	}
	msgID := "chain-ended-" + string(chain.UID) + "-" + chain.Status.RunID
	subject := natspkg.ChainEndedEventSubject(nc.SubjectPrefix, chain.Namespace, chain.Name)
	if err := natspkg.PublishTableEvent(ctx, cli, subject, msgID, ev); err != nil {
		log.Error(err, "Chain ended event not published", "subject", subject)
	}
}

// maxEventMessageRunes bounds the message of an event on the events stream.
const maxEventMessageRunes = 500
