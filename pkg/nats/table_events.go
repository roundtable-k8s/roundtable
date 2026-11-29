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

package nats

import (
	"context"
	"time"
)

// Table event types: the "event" field of a TableEvent (docs/events.md,
// "Events stream"). A Trigger with source.nats filters on them with `when`.
const (
	EventChainEnded      = "chain.ended"
	EventDeadLetter      = "deadletter"
	EventPickupHeld      = "pickup.held"
	EventKnightNotReady  = "knight.notready"
	tableEventSubjectSep = "."
)

// ChainEndedEventSubject is the subject a Chain run that ended Failed or
// PartiallySucceeded is published to.
// Format: {prefix}.events.chain.{namespace}.{name}.ended
func ChainEndedEventSubject(prefix, namespace, name string) string {
	return EventSubject(prefix, "chain."+namespace+tableEventSubjectSep+name+".ended")
}

// DeadLetterEventSubject is the subject a dead-lettered task is announced on
// (the entry itself is on the dead-letter stream).
// Format: {prefix}.events.deadletter.{knight}
func DeadLetterEventSubject(prefix, knight string) string {
	return EventSubject(prefix, "deadletter."+knight)
}

// PickupHeldEventSubject is the subject a RoundTable's issue pickup publishes
// to when it has held a repository's ready issues longer than the threshold.
// Format: {prefix}.events.pickup.held.{namespace}.{name}
func PickupHeldEventSubject(prefix, namespace, name string) string {
	return EventSubject(prefix, "pickup.held."+namespace+tableEventSubjectSep+name)
}

// KnightNotReadyEventSubject is the subject a Knight that has been not Ready
// longer than the threshold is published to.
// Format: {prefix}.events.knight.notready.{namespace}.{name}
func KnightNotReadyEventSubject(prefix, namespace, name string) string {
	return EventSubject(prefix, "knight.notready."+namespace+tableEventSubjectSep+name)
}

// TableEvent is the JSON payload of the operator's condition events on the
// events stream. Fields that do not apply to an event are omitted.
type TableEvent struct {
	// Event is the event type (EventChainEnded, ...).
	Event string `json:"event"`
	// Kind, Namespace and Name identify the object the event is about
	// (Chain, Knight or RoundTable; a dead letter names its knight).
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	// Phase is the object's phase (a Chain's Failed or PartiallySucceeded,
	// a Knight's Provisioning or Degraded).
	Phase string `json:"phase,omitempty"`
	// Reason is a machine-readable cause (a condition reason, or a dead
	// letter's reason).
	Reason string `json:"reason,omitempty"`
	// Message is a short human-readable description.
	Message string `json:"message,omitempty"`
	// Table is the RoundTable name.
	Table string `json:"table,omitempty"`
	// RunID is a Chain run's id (chain.ended, deadletter).
	RunID string `json:"runId,omitempty"`
	// Chain and Step name a dead-lettered task's chain step.
	Chain string `json:"chain,omitempty"`
	Step  string `json:"step,omitempty"`
	// Knight and TaskID name a dead-lettered task.
	Knight string `json:"knight,omitempty"`
	TaskID string `json:"taskId,omitempty"`
	// Repo is the repository a pickup hold is about.
	Repo string `json:"repo,omitempty"`
	// Since is when a threshold condition started (pickup.held,
	// knight.notready).
	Since *time.Time `json:"since,omitempty"`
	// Labels are the object's labels (chain.ended), so a `when` can pick
	// pipeline chains, e.g. by their pickup or table label.
	Labels map[string]string `json:"labels,omitempty"`
	// Time is when the operator published the event.
	Time time.Time `json:"time"`
}

// PublishTableEvent publishes ev to subject with msgID as its Nats-Msg-Id,
// so a reconcile retry of the same occurrence is dropped by the stream's
// duplicate window.
func PublishTableEvent(ctx context.Context, c Client, subject, msgID string, ev TableEvent) error {
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	}
	return c.PublishJSONCtx(ctx, subject, ev, WithMsgID(msgID))
}
