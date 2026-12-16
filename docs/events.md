# Warning events

Every Warning event the operator emits, by reason. See them with
`kubectl -n <ns> get events --field-selector type=Warning --sort-by=.lastTimestamp`
or `kubectl -n <ns> describe <kind> <name>`. Reasons are exact strings; two
reasons that look alike (`Failed`) are emitted by more than one controller, so
read the object kind and the message too.

The table is checked against the code by `scripts/check-events-doc.sh`
(run by `make helm-check`): a Warning reason in `internal/` that is missing
here, or listed here and not emitted, fails the build. A call whose reason is a
variable carries a `// event-reasons:` comment naming what it can emit; keep it
current when you add a reason. Normal events are not listed. For conditions
see [troubleshooting](troubleshooting.md) and [observability](observability.md).
A cause marked "inferred" is not stated by the code; it is the likely reason.

## Knight

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `ReconcileFailed` | Knight controller | A reconcile step returned an error; the knight goes Degraded. The message has the error | `kubectl describe knight <name>`, then the operator log |
| `PodNotStarting` | Knight controller | A `runtime: deployment` knight is `Provisioning` and its pod cannot start (missing Secret, image pull error, unschedulable, crash loop). The message names the pod and cause; emitted once per change of cause | `kubectl describe knight <name>`, `kubectl describe pod` |
| `RuntimeClassNotFound` | Knight controller | The RuntimeClass named in `spec.runtimeClassName` does not exist; the knight is parked | `kubectl get runtimeclass`; [runtime isolation](runtime-isolation.md) |
| `SandboxUnavailable` | Knight controller | `runtime: sandbox` is requested but the Sandbox CRD is not served; the knight is parked | Install the agent-sandbox CRDs, or use `runtime: deployment` |
| `MaxDeliverIgnored` | Knight controller | `spec.nats.maxDeliver` is above 1; it is deprecated and ignored (once per generation) | Remove the field; see the `DeprecatedFieldsUsed` condition |
| `ConsumerRecreated` | Knight controller | The JetStream consumer was recreated because a field NATS cannot update differed | `nats consumer info <stream> <consumer>`; a one-off after a spec change is normal |
| `ConsumerDeleteAbandoned` | Knight controller | Deleting the consumer failed repeatedly, so the Knight is deleted anyway and the consumer is left | Delete it by hand: `nats consumer rm <stream> <consumer>` |
| `ServiceNotFound` | Knight controller | An egress `allowedServices` entry names a Service that does not exist | `kubectl get svc`; fix `spec.egress`; [egress](egress.md) |
| `DerivedPeerNotInCluster` | Knight controller | The NATS URL or OTLP endpoint host looks in-cluster (a bare `svc` without a Service, or a malformed `.svc` name) but can't be allowed as an in-cluster peer, so it is treated as an external host | Create the Service or use `<service>.<namespace>.svc`; [egress](egress.md) |
| `InClusterAllowedHost` | Knight controller | An `allowedHosts` entry names an in-cluster Service host | Use `allowedServices` for in-cluster targets; [egress](egress.md) |
| `HostNetworkPortUnresolved` | Knight controller | A listed port of a host-network `allowedServices` Service does not resolve to a number and is not allowed | Use a numeric `targetPort` on the Service or list a resolvable port; [egress](egress.md) |
| `MemoryNotRWX` | Knight controller | The memory PVC is not ReadWriteMany but the knight can run more than one pod | Set `spec.memory.storageClassName` to an RWX class and recreate the PVC; [memory](memory.md) |
| `UnsupportedRuntime` | Knight controller | Autoscaling is requested with a runtime other than `deployment`; one pod runs | Use `runtime: deployment` or drop `maxReplicas`/`suspendPolicy: auto` |
| `KEDAUnavailable` | Knight controller | Autoscaling is requested but the operator started without KEDA; a fixed replica count runs | Install KEDA and restart the operator, or set `--enable-keda` |
| `InvalidFlakeRef` | Knight controller | A `spec.tools.flakes` ref is invalid (it got past admission) | Fix the ref; the message names the problem |
| `ToolsImageNotConfigured` | Knight controller | `spec.tools` is set but the operator has no `toolsImage.repository`; the tools are not installed | Set `toolsImage.repository` in the chart ([troubleshooting](troubleshooting.md)) |
| `ToolsImageMissing` | Knight controller | A published tools image is gone from the registry; it is rebuilt | The registry lost its volume, garbage collection removed the image, or it was deleted by hand; wait for the rebuild |
| `ToolsImageBuildFailed` | Knight controller | The tools image build Job failed; the pod rollout is held | `kubectl logs job/<job>`; fix `spec.tools` |

## RoundTable

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `BudgetExceeded` | RoundTable controller | Total cost passed `policies.costBudgetUSD`; Available goes False | `kubectl get roundtable <name> -o yaml` status cost; raise the budget |
| `DeprecatedFieldsUsed` | RoundTable controller | A deprecated field is set (`policies.costResetSchedule`), once per generation | Remove the field; the message names it |
| `PlannerFailed` | RoundTable controller | Choosing the planner knight failed; the message has the error | `kubectl describe roundtable <name>`; `spec.planner` |
| `PlannerKnightMissing` | RoundTable controller | `spec.planner.knightRef` names a Knight that does not exist | `kubectl get knights`; fix the ref |
| `PlannerKnightNotInTable` | RoundTable controller | The planner Knight exists but is not selected by `spec.knightSelector` | Fix the selector or the ref |
| `IssuePickupFailed` | IssuePickup controller (on the RoundTable) | A poll or trigger of issue pickup failed; the message has the error, retried on the next poll | [issue pickup](issue-pickup.md); the GitHub token and rate limit |
| `SplitParentNeedsHuman` | IssuePickup controller (on the RoundTable) | Not every sub-issue of a split parent finished; the parent is labelled needs-human | The issue named in the message; [issue pickup](issue-pickup.md) |
| `MergeStepUnverified` | IssuePickup controller (on the Chain) | The chain's merge step did not queue the PR; the operator enabled auto-merge itself | The PR named in the message; [PR pipeline](pr-pipeline.md) |
| `MergeNeedsHuman` | IssuePickup controller (on the RoundTable) | An open PR could not be queued for auto-merge; the message has the error | The PR in the message; [PR pipeline](pr-pipeline.md) |
| `ChainFailedNeedsHuman` | IssuePickup controller (on the RoundTable) | The chain for a picked-up issue failed | `kubectl describe chain <name>`; the issue in the message |
| `PRFeedbackFailed` | PRFeedback controller (on the RoundTable) | A poll or trigger of PR feedback failed; retried on the next poll | [PR feedback](pr-feedback.md); the GitHub token |
| `PRFeedbackEscalated` | PRFeedback controller (on the RoundTable) | CI or merge conflicts still failing after the allowed fix rounds; the PR is labelled for a person | The PR in the message; [PR feedback](pr-feedback.md) |

## Chain

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `Failed` | Chain controller (Chain), Mission controller and planner (Mission) | Chain: the run failed or timed out. Mission: planning or the mission failed. The message says which | `kubectl get chain <name> -o yaml` step errors; or the Mission's status |
| `RunCancelled` | Chain controller | A run was cancelled; unfinished steps are marked cancelled | The message has the reason; re-annotate to start a new run |
| `NoStepsExecuted` | Chain controller | A run finished without executing any step because every output was restored from cache | Expected with unchanged inputs; clear the cache to force a run |
| `StepWhenError` | Chain controller | A step's `when:` expression did not evaluate | The step's `when` in `kubectl get chain -o yaml` |
| `InvalidStepModel` | Chain controller | A step's model is invalid for its knight; the step fails | The step's `model` and the knight's allowed models |
| `StepResumeRunIDError` | Chain controller | A step's `resumeRunId` template did not resolve | The step's `resumeRunId` template |
| `FanOutFailed` | Chain controller | A fan-out step failed; pending items are skipped. The message has the cause | The message; the step's fan-out settings and item results in `kubectl get chain -o yaml` |
| `LoopExhausted` | Chain controller | A loop step used all its iterations without meeting its stop condition | The loop's `maxIterations` and stop condition |
| `LoopFailed` | Chain controller | A loop step failed | The message; the failing body step |
| `StepEmptyOutput` | Chain controller | A step returned empty output and is treated as failed | The knight's logs for that task |
| `StepJSONRetry` | Chain controller | A step's output had no parseable JSON; the step is retried once | The step's output schema and prompt |
| `StepInvalidJSON` | Chain controller | A step's output was still invalid after the retry; the step fails | The step's output; its schema |
| `StepProviderOverloaded` | Chain controller | A transient provider error (rate limit or overload); the step is retried after a wait | Nothing if it recovers; the provider status page otherwise (retry count is in the message) |
| `RetryIgnored` | Chain controller | The retry-failed annotation was set but there is no failed step | Remove the annotation |
| `CronTriggerSkipped` | Chain controller | A scheduled run was skipped because the previous run is still going | The previous run's duration; [scheduled work](scheduled-work.md) |
| `ScheduleTriggerConflict` | Chain controller | A Trigger with the schedule's name exists and is not owned by this Chain, so `spec.schedule` is not run | Rename or delete that Trigger |

## Trigger

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `EventRejected` | Trigger controller | A trigger firing was rejected because its input, `dedupeKey` or `target.knight.task` template could not render; counted as an error. Ordinary skips are the Normal `FiringSkipped` event | The Trigger's templates; the message has the render error; [triggers](triggers.md) |
| `FireJobFailed` | Trigger controller | The CronJob-backed trigger's Job failed | `kubectl get jobs,pods`; the Job logs |
| `ClaimFailed` | Trigger controller | Claiming a GitHub item failed; retried on the next poll | The GitHub token and its scopes; [triggers](triggers.md) |
| `TaskFailed` | Trigger controller | The knight task a firing sent failed | The knight's logs; the dead-letter entry |
| `TaskLost` | Trigger controller | A firing's task was lost (never answered) | The dead-letter stream ([knight task contract](knight-task-contract.md#delivery-and-failure)) |
| `RunNowNotFired` | Trigger controller | A run-now request could not fire yet; it is retried, and the Warning is raised once per request | The message has the error; the Trigger's target; [triggers](triggers.md) |

## Mission

A Mission's `Failed` event (planning or the mission failed; the message says
which) is the `Failed` row under [Chain](#chain): the reason is shared, so read
the kind and the message. Its look-at-next is the Mission's status.

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `Timeout` | Mission controller | The mission exceeded its TTL ("Mission exceeded TTL") and moves to cleanup | The mission's TTL setting and status |
| `ResultsNotRetained` | Mission controller | Storing the mission's results to NATS KV failed during cleanup (once); cleanup continues without a `resultsRef` | The `ResultsRetained` condition; NATS KV health; [keeping mission output](keeping-mission-output.md) |
| `BriefingPartialDelivery` | Mission briefing | The briefing reached fewer knights than it was sent to | `kubectl get knights`; NATS consumer state of the missing ones |

## Completion webhooks (Chain and Mission)

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `NotificationRejected` | Notification helper | The completion webhook URL is not in the allowlist | The operator's webhook allowlist setting |
| `NotificationFailed` | Notification helper | The webhook failed permanently (no more retries) | The message has the error; the receiver |
| `NotificationRetrying` | Notification helper | A delivery failed and will be retried | The receiver, if it keeps repeating |

## Gateway client Secrets

Emitted by the gateway (source `roundtable-gateway`) on a Secret labelled
`ai.roundtable.io/gateway-token: "true"`, see [clients as
Secrets](gateway.md#clients-as-secrets).

| Reason | Emitted by | When it fires | Look at next |
| --- | --- | --- | --- |
| `InvalidGatewayClient` | Gateway | The Secret is not used as a client: no or short `token`, a bad caller name, or a bad `ai.roundtable.io/tables` annotation (the message says which). Other clients keep working | Fix the Secret; it is picked up on the next change |
| `DuplicateGatewayToken` | Gateway | The Secret's token is also in the token file or in another client Secret; the gateway refuses that token until each client has its own | Give the client a new value, or remove the duplicate |

## Events stream

Besides Kubernetes Events, the operator publishes a small JSON message on the
table's events stream (`<subjectPrefix>.events.>`, created with
`spec.nats.createStreams`) for conditions an orchestrator knight may want to be
woken for. A [Trigger](triggers.md) with `source.nats` on these subjects, and a
`when` on the payload, runs the knight only when one of them happens.

Already published before these (they are Trigger inputs, not conditions):
`<prefix>.events.webhook.<namespace>.<name>` (gateway, webhook deliveries),
`<prefix>.events.schedule.<namespace>.<name>` (gateway, schedule firings) and
`<prefix>.events.github.<namespace>.<name>` (operator, polled GitHub items).
Dead letters were already stored on the dead-letter stream
(`<prefix>.dlq.<knight>.<taskId>`), which Triggers do not read; the
`deadletter` event below announces them on the events stream.

| Subject | Published by | When | Once per |
| --- | --- | --- | --- |
| `<prefix>.events.chain.<namespace>.<name>.ended` | Chain controller | A run ended `Failed` (failed step, timeout or cancel) or `PartiallySucceeded`. A run that succeeds publishes nothing | run (message id `chain-ended-<chainUID>-<runId>`) |
| `<prefix>.events.deadletter.<knight>` | Dead-letter watcher | A task was dead-lettered (lost or failed) and the entry is open. An entry resolved at capture (the task succeeded after all) publishes nothing | task attempt (message id `event-dlq-<taskId>-<attempt>`) |
| `<prefix>.events.pickup.held.<namespace>.<name>` | IssuePickup controller (on the RoundTable) | A repository's ready issues have been held behind an open breaking PR for 1 hour | hold episode: a poll that holds nothing ends it |
| `<prefix>.events.knight.notready.<namespace>.<name>` | Knight controller | A knight has been `Provisioning` or `Degraded` (its `Available` condition False) for 15 minutes. Suspended (scaled to zero) knights are not counted | not-Ready episode: the `Available` condition's last transition (message id `knight-notready-<knightUID>-<unix>`) |
| `<prefix>.events.pickup.pr.<namespace>.<chain>` | IssuePickup controller (after a pickup run ends) | The run's PR is open and not queued, or conflicting. Its own payload, see [below](#pickup-pr-unqueued-or-conflicting) | run and PR (message id `pickup-pr.<namespace>.<chain>.<run>.<owner/name>#<pr>`) |

Every message carries a `Nats-Msg-Id`, so a reconcile retry inside the stream's
duplicate window is dropped. The threshold events remember their episode in the
operator's memory: an operator restart during a long episode can publish it
once more after the threshold. Publishing is best effort; a failed publish is
logged by the operator and does not affect the object. A healthy idle table
publishes none of these.

The payload (`natspkg.TableEvent`); fields that do not apply are omitted:

```json
{
  "event": "chain.ended",
  "kind": "Chain",
  "namespace": "roundtable",
  "name": "pickup-roundtable-1157",
  "phase": "Failed",
  "reason": "Failed",
  "message": "step implement: tests failed",
  "table": "fleet",
  "runId": "4f0c...",
  "labels": {"ai.roundtable.io/pickup-roundtable": "fleet"},
  "time": "2026-11-29T10:00:00Z"
}
```

- `event`: `chain.ended`, `deadletter`, `pickup.held` or `knight.notready`.
- `kind`, `namespace`, `name`: the object (`Chain`, `DeadLetter` named by its
  task id, `RoundTable`, `Knight`).
- `phase`: the Chain's or Knight's phase.
- `reason`, `message`: the `ChainComplete` condition (chain), the dead letter's
  reason (`lost` or `failed`) and error excerpt, `BreakingPROpen` and the held
  issues (pickup), the `Available` condition (knight).
- `table`: the RoundTable name.
- `runId`, `chain`, `step`, `knight`, `taskId`: the run and the dead-lettered
  task.
- `repo`: the held repository (pickup).
- `since`: when a threshold condition started (pickup, knight).
- `labels`: the Chain's labels, so `when` can pick pipeline chains.
- `time`: when the event was published.

Example filter: `when: 'event.data.event == "chain.ended" && event.data.phase == "Failed"'`.

### Pickup PR unqueued or conflicting

Subject: `<subjectPrefix>.events.pickup.pr.<namespace>.<chain>`
(`natspkg.PickupPREventSubject`), published by the IssuePickup controller.

When an issue-pickup Chain's run ends, the post-run check that marks the run
handled (builtin verify or hand-back, or the `postRun: chain` release) looks
at each PR the run produced once more. For each PR that is

- open and neither in the merge queue nor set to auto-merge: state `unqueued`
  (the "reviewed but never queued" case), or
- open with merge conflicts (GitHub's `mergeable_state` is `dirty`, queued or
  not): state `conflicting`,

it publishes one event. A merged, closed, or queued PR without conflicts
publishes none. The message carries `Nats-Msg-Id`
`pickup-pr.<namespace>.<chain>.<run>.<owner/name>#<pr>`, so a run's end fires
once per PR even when a publish is retried. Publishing is best effort: a
GitHub or NATS error is logged by the operator and the event is skipped, so
keep a slow safety-net schedule next to a Trigger on this subject.

Its payload is not a `TableEvent` but `natspkg.PickupPREvent` (JSON):

```json
{
  "repo": "acme/widgets",
  "issue": 301,
  "pr": 7,
  "url": "https://github.com/acme/widgets/pull/7",
  "state": "unqueued",
  "namespace": "roundtable",
  "chain": "pickup-widgets-301",
  "time": "2026-11-29T12:00:00Z"
}
```

`state` is `unqueued` or `conflicting`; `time` is when the operator saw that
state (RFC 3339, UTC). A Trigger can match every table's pickup PR events with
`source.nats.subject: <subjectPrefix>.events.pickup.pr.>` and filter on the
payload with `when`, for example `event.data.state == "conflicting"`.
