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
	"fmt"
	"strconv"
	"time"

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aiv1alpha1 "github.com/roundtable-k8s/roundtable/api/v1alpha1"
	"github.com/roundtable-k8s/roundtable/internal/github"
	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// When a pickup Chain's run ends, the operator looks at its PRs once more
// (the post-run check that marks the run handled) and publishes an event on
// the table's events stream for each PR that is still open and not queued,
// or conflicting (#1158), so a Trigger with source.nats can wake an
// orchestrator knight instead of a timer. No event is published for a PR that
// is merged, closed, or queued without conflicts.

// mergeableDirty is GitHub's mergeable_state of a PR with merge conflicts.
const mergeableDirty = "dirty"

// pickupPRState classifies a PR as GitHub shows it: conflicting, unqueued,
// or "" (merged, closed or queued: nothing to tend). Merge-queue membership
// must already be loaded (LoadMergeQueueState) for a PR without auto-merge.
func pickupPRState(pr *github.PullRequest) string {
	switch {
	case pr.Merged || pr.State == prStateClosed:
		return ""
	case pr.MergeableState == mergeableDirty:
		return natspkg.PickupPRConflicting
	case pr.Queued():
		return ""
	default:
		return natspkg.PickupPRUnqueued
	}
}

// pickupPREventMsgID is the JetStream message id of a PR event: one per
// Chain run and PR, so a retried publish of the same run end is dropped.
func pickupPREventMsgID(c *aiv1alpha1.Chain, ref prRef) string {
	return fmt.Sprintf("pickup-pr.%s.%s.%s.%s", c.Namespace, c.Name, c.Status.LastRunTrigger, ref)
}

// publishPickupPREvents publishes a PR event for each PR of the finished run
// that is open and unqueued, or conflicting. It is best effort: the events
// only wake an orchestrator, which also has a slow safety-net schedule, so a
// GitHub or NATS error is logged and does not hold the post-run check back
// (retrying it would repeat its comments). Without NATS it does nothing.
func (r *IssuePickupReconciler) publishPickupPREvents(ctx context.Context, gh *github.Client, rt *aiv1alpha1.RoundTable,
	c *aiv1alpha1.Chain) {
	if r.NATS == nil || rt.Spec.NATS.SubjectPrefix == "" {
		return
	}
	refs := chainPRs(c)
	if len(refs) == 0 {
		return
	}
	log := logf.FromContext(ctx).WithValues("chain", c.Name)
	issue, _ := strconv.Atoi(c.Annotations[aiv1alpha1.AnnotationPickupIssue])
	var nc natspkg.Client
	for _, ref := range refs {
		pr, err := gh.GetPull(ctx, ref.repo, ref.number)
		if err != nil {
			log.Error(err, "Get PR for the pickup PR event", "pr", ref.String())
			continue
		}
		if !pr.Merged && pr.State != prStateClosed && pr.MergeableState != mergeableDirty && !pr.Queued() {
			if err := gh.LoadMergeQueueState(ctx, pr); err != nil {
				log.Error(err, "Merge queue state for the pickup PR event", "pr", ref.String())
				continue
			}
		}
		state := pickupPRState(pr)
		if state == "" {
			continue
		}
		if nc == nil {
			if nc, err = r.NATS.Client(); err != nil {
				log.Error(err, "NATS client for the pickup PR event")
				return
			}
		}
		url := pr.HTMLURL
		if url == "" {
			url = fmt.Sprintf("https://github.com/%s/pull/%d", ref.repo, ref.number)
		}
		ev := natspkg.PickupPREvent{
			Repo: ref.repo, Issue: issue, PR: ref.number, URL: url, State: state,
			Namespace: c.Namespace, Chain: c.Name, Time: r.now().UTC().Format(time.RFC3339),
		}
		subject := natspkg.PickupPREventSubject(rt.Spec.NATS.SubjectPrefix, c.Namespace, c.Name)
		if err := nc.PublishJSONCtx(ctx, subject, ev,
			natspkg.WithMsgID(pickupPREventMsgID(c, ref)), natspkg.WithTable(rt.Name)); err != nil {
			log.Error(err, "Publish pickup PR event", "pr", ref.String(), "subject", subject)
			continue
		}
		log.Info("Published pickup PR event", "pr", ref.String(), "state", state, "subject", subject)
	}
}
