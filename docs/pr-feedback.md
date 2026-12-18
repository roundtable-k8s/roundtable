# PR feedback: red CI and merge-queue rejections go back to the author

When a pull request the [PR pipeline](pr-pipeline.md) opened goes red in CI,
is dropped from the merge queue, or conflicts with its base branch (a sibling
PR of the same split merged first), the operator notices and hands the failure
back to the knight that wrote the PR, in the same agent session. Nobody has to
watch the queue.

```
operator (RoundTable spec.prFeedback, polls GitHub every 5 min)
  detect: merge conflict (mergeable_state dirty) | failed checks on the PR head | failed merge_group run
  trace:  PR URL → the chain step that opened it → knight + runId
  ├─ jobs of the run still queued/running (a re-run) → wait, not a failure
  ├─ flaky (failed and passed on one commit) → flake issue, no fix round
  ├─ first CI failure of the commit → re-run failed jobs once, no fix round
  │     re-run passes → flake issue | fails again → go on below
  ├─ fix rounds used up → label needs-human + comment
  └─ otherwise → feedback Chain: spec.input = failure + trimmed log, run
        fix_<coder>  (resumeRunId = pipeline runId)  "Result: pushed | no change"
        → requeue (lead: re-review if code beyond tests changed, gh pr merge --auto)
        | escalate (no fix ran: needs-human)
  round ended, head unchanged, still failing → comment: round n/max + knight's result
```

Two pieces, both off by default:

- **The watcher** is a controller inside the operator (no extra deployment).
  It is switched on per RoundTable with `spec.prFeedback`.
- **The feedback Chain** is rendered by the chart (`prPipeline.feedback`,
  template `templates/pr-feedback.yaml`, example
  [`examples/chain-pr-feedback.yaml`](../examples/chain-pr-feedback.yaml)). It
  reuses `prPipeline.lead`, `prPipeline.coders` and `prPipeline.roundTableRef`.

## Install

```yaml
# values.yaml
prPipeline:
  enabled: true
  coders: [rt-operator, rt-ui]
  feedback:
    enabled: true
```

```yaml
apiVersion: ai.roundtable.io/v1alpha1
kind: RoundTable
metadata:
  name: roundtable-dev
spec:
  github:
    tokenSecretRef: {name: roundtable-github-token, key: token}
  prFeedback:
    enabled: true
    repos: [roundtable-k8s/roundtable, roundtable-k8s/roundtable-ui]
    # defaults:
    # authors: ["dunce-bot[bot]"]
    # chainRef: {name: pr-pipeline-feedback}
    # maxAttempts: 3
    # resetAttemptsOnResolvedConflict: false  # true: a rebase that worked gives the next conflict fresh rounds
    # pollIntervalSeconds: 300
    # escalationLabel: needs-human
    # flakeLabel: flaky-test
    # ignoreChecks: [merge-guard]              # policy checks, never a failure
    # fallbackKnightRef: {name: rt-operator}   # PRs no chain run opened
    # tokenSecretRef: {name: ..., key: ...}    # else spec.github.tokenSecretRef
```

**Token.** The operator reads the token Secret (by default the table's
`spec.github.tokenSecretRef`, the knights' dunce-bot token) on every poll, so
a rotating GitHub App installation token keeps working. It needs:

| Call | Permission |
|---|---|
| list PRs, read a PR | Pull requests: read |
| check runs on the PR head, merge_group workflow runs, job logs | Checks / Actions: read. **Public repositories need none.** |
| label and comment on PRs, open flake issues | Issues / Pull requests: write |
| re-run the failed jobs of a first CI failure (`rerunFailedJobs`, optional) | Actions: write |

No `workflows` access: the watcher never touches workflows, and the only jobs
it re-runs are the failed jobs of a commit's first CI failure, once (`POST
/actions/runs/<id>/rerun-failed-jobs`). Without Actions: write that call is
refused (403 or 404); the watcher logs it and starts the fix round as if
`rerunFailedJobs` were off. The lead re-queues with `gh pr merge --auto` as it
does in the pipeline's merge step. For a private repository add Checks: read
and Actions: read to the GitHub App.

## Detection

Each poll, per repository in `repos`:

1. `GET /pulls?state=open` (paginated, up to 500 PRs), keeping PRs by one of `authors` without the
   `escalationLabel`.
2. `GET /actions/runs?event=merge_group` (one call per repository). Merge-group
   runs are matched to PRs by their branch, `gh-readonly-queue/<base>/pr-<n>-…`;
   the newest merge commit per PR is that PR's latest queue attempt.
3. `GET /commits/<head>/check-runs?filter=all` per PR (paginated).
4. `GET /pulls/<n>` per PR: only the single-PR endpoint returns
   `mergeable_state` (the REST form of GraphQL's `mergeStateStatus`).

Check and job names come from the PR's author, so they are sanitized (one
line, control, format and backtick characters removed, 100 bytes at most)
before they go into records, task input, flake issues, comments and events.

A PR has a failure when its `mergeable_state` is `dirty` (merge conflicts
with the base branch), or else when the newest attempt of a check on its head
commit failed (`failure` or `timed_out`), or else when a workflow run of its
latest merge group failed. A conflict comes first: the PR cannot merge until
it is rebased, and the rebase re-runs CI. Every failure has a key
(`conflict:<head>`, `ci:<head>:<checks>` or `mq:<merge commit>`) that is
handled once; a re-run of the same failure does not start another round. A
conflict round that pushes nothing is not repeated; one that rebases and still
conflicts has a new head and starts the next round. `unknown` (GitHub has not
computed the state yet) counts as no conflict until a later poll.

A failed check whose workflow run has a job that is queued or in progress (the
run ID is read from the job URL) is not a failure yet: a re-run replaces the
failed attempts, and the jobs that depend on a re-run job (an aggregating
`build` job, say) keep their old failure on the commit until their own new
attempt starts.

**Tracing the author.** The watcher looks through the Chains in the
RoundTable's namespace for a step whose output names the PR (a PR URL or
`owner/repo#N`, read with the same extraction chains use for `prs`,
`nats.ParseStructured`; a bare `#N` names no repository and is ignored):
the pipeline's implement step replies with the URL on its first line, a `forEach`
split item carries its own runId, and loop body outputs are searched too. The
first such step names the knight; the chain's `status.runId` (or the item's)
is the session to resume, and the chain input's `issue` is recorded. While
that chain is still `Running` (its own fix loop is still pushing) the PR is
left alone. A PR no chain run opened goes to `fallbackKnightRef` in a fresh
session, or is ignored when that is unset. The mapping is stored in the
RoundTable status as soon as it is found, so a later pipeline run that
overwrites the chain status does not lose it.

## Routing

The feedback Chain runs one failure at a time. When it is free (no run the
watcher started is pending, and it is not `Running` or suspended), the watcher
takes the oldest `Queued` PR, fetches the failed jobs' logs, and in one patch
sets the Chain's `spec.input` and its `ai.roundtable.io/run` annotation:

```json
{"repo": "roundtable-k8s/roundtable", "pr": 221, "url": "https://github.com/roundtable-k8s/roundtable/pull/221",
 "issue": 214, "knight": "rt-operator", "runId": "4b1c…", "attempt": 1, "maxAttempts": 3,
 "kind": "merge-queue", "headSha": "342bb3f…", "failedChecks": ["CI"],
 "failureUrl": "https://github.com/roundtable-k8s/roundtable/actions/runs/45230627457",
 "log": "=== job build ===\n# github.com/…/internal/controller\n##[error]internal/controller/knight_scaling.go:98:9: undefined: agentRuntimeForImage\n…"}
```

For a `conflict` the input has `"kind": "conflict"`, no `failedChecks` and no
`log` (no job failed); `failureUrl` is the PR.

The log is trimmed per job (at most three jobs): GitHub's timestamps are
stripped and only the 15 lines before each of the first five `##[error]`
lines are kept (the last 40 lines when there is none), capped at 3000 bytes.

The PR's code controls its CI output, so the log is treated as untrusted:
ANSI escapes, control characters and Unicode format characters
(zero-width, bidi overrides, tag characters) are stripped, and the excerpt is wrapped
in a `<<<UNTRUSTED-CI-LOG-<nonce>` ... `UNTRUSTED-CI-LOG-<nonce>>>>` fence with a
fresh random nonce per dispatch, preceded by a note that it is data, not
instructions, to be used only to locate the failure.

The Chain then runs:

| Step | Knight | Runs when |
|---|---|---|
| `fix_<coder>` | the PR's author | `json(input).knight` is that coder |
| `requeue` | lead | a fix step succeeded |
| `escalate` | lead | no fix step succeeded (unknown knight, or the fix failed) |

`fix_<coder>` and `requeue` set `resumeRunId: 'json(input).runId'`, so their
tasks carry the pipeline run's `runId` and both knights resume the sessions
in which they wrote and reviewed the PR
([knight-task-contract.md](knight-task-contract.md#resumerunid)). The coder
fixes the branch (rebasing when the base moved, the common merge-queue cause)
or, for a failure unrelated to the change, pushes nothing. For a `conflict`
the coder rebases onto the latest base branch, resolves the conflicts keeping
both sides' intent, runs build, test and lint, and pushes with
`--force-with-lease`; the lead then reviews `gh pr diff` (a compare from the
old head would include the base's commits). The lead compares
the head with `headSha`, re-reviews if anything beyond tests or docs changed,
and re-queues with `gh pr merge --auto --squash` (or labels `needs-human`
instead). It does not wait for the merge: the next poll sees the outcome.

**The log never reaches the lead.** Only the fix step renders the whole input
(`{{ .Input }}`, log included). The lead's `requeue` and `escalate` steps pick
single trusted fields with `{{ .Fields.url }}`, `{{ .Fields.headSha }}` and so
on (`.Fields` is the top-level fields of a JSON `spec.input`), so the log, the
text an attacker controls, is not in the context of the step that can merge.
They are also told that the author's reply is an unverified claim and that the
queue decision rests on the git diff.

## Retry cap and flakes

- **Cap.** Every feedback run is a fix round (`attempts`), rebase rounds
  for conflicts included. A new failure after
  `maxAttempts` rounds labels the PR `escalationLabel` and comments the
  failure; from then on the PR is skipped. Removing the label resets the
  rounds.
- **Resolved conflicts.** With `resetAttemptsOnResolvedConflict: true` (default
  false, builtin engine only), a PR whose conflict round ended and that is
  mergeable on a newer head gets its rounds set back to 0, so a rebase that
  worked does not count against `maxAttempts` when a later merge makes the PR
  conflict again. A round that leaves the PR conflicting still counts, and CI
  failure rounds are never reset. The trigger engine keeps its count in the
  github source (`maxRunsPerItem`) and does not reset it.
- **Policy checks.** Checks named in `ignoreChecks` (default `[merge-guard]`) are
  never a failure: no fix round, no flake issue. merge-guard passes or fails with
  the PR's hold and ship-it state, not with the code, so it can go green then red
  on one commit. An empty list ignores nothing.
- **Flaky now.** If every failed check also passed on the same head commit
  (for example a re-run went red after a green run), the watcher opens a
  `Flaky check: <name>` issue labelled `flakeLabel` (or comments on the open
  one), comments the link on the PR, and starts no fix round.
- **Flaky afterwards.** If a failure was fed back, the coder pushed nothing,
  and the same commit then passes (a newer merge group passes, the checks go
  green, or the PR merges with that head), the failed checks are reported as
  flaky the same way.

- **Round with no push.** When a feedback run ends, the PR's head is the
  commit the round was started for and the failure is still there, the
  watcher comments once on the PR: `Fix round <n>/<maxAttempts> ended with no
  push`, how the run ended (`Succeeded`, `Failed`, ...), the knight's
  `Result:` line and the tail of its reply (at most 2000 bytes). The reply is
  the knight's unverified account of CI output, so it is sanitised (control
  and format characters removed) and quoted in a code block it cannot close.
  A run that failed or produced no output says so, with the failed steps'
  errors. A round that pushed, or whose failure cleared (a flake), gets no
  such comment. Builtin engine only.
- **Re-run first.** With `rerunFailedJobs` (default true, builtin engine
  only), the first CI failure of a head commit re-runs the failed jobs of
  its workflow runs once and starts no fix round (status: `rerunHeadSHA`,
  `rerunRequestedAt`). If the re-run passes, the failed checks are reported as
  flaky as above and auto-merge goes on. If it fails again (every failed
  check has an attempt that started after the request) or no new attempt
  starts within 30 minutes, the fix round starts as usual. A commit is re-run
  at most once; merge-queue failures and conflicts are never re-run.

## Engines

`spec.prFeedback.engine` selects what watches the pull requests:

- `builtin` (the default): the watcher described above.
- `trigger`: the controller generates one [Trigger](triggers.md#pr-feedback-on-a-trigger)
  per author, `<table>-pr-feedback-<author>` (owned by the RoundTable), with a
  github source built from these fields, and its own poller does not run for
  the table. The Trigger's [pull request state](triggers.md#pull-request-state)
  selectors find conflicts, failed checks (minus `ignoreChecks`) and merge
  queue rejections of the author's open pull requests; each failure (failure
  kind and head commit) fires once, and a pull request's fix rounds are runs
  of one Chain copy, capped by `maxAttempts`, after which it is labelled
  `escalationLabel` with the same comment. Removing the label resets the
  rounds. The author knight and its run are traced as above, and the feedback
  Chain gets the same input (`attempt`, `log`, ...).

Like every github-source Trigger, the trigger engine needs the table's events
stream (`spec.nats.createStreams: true`, see
[Delivery](triggers.md#delivery-nats-webhook-and-github-sources)); check the
Triggers' `Ready` and `GitHubReady` conditions after switching.

Differences on the trigger engine:

- **No flake issues.** A check whose latest attempt failed starts a fix round
  even if it passed earlier on the same commit, and nothing is reported after
  a failure clears without a push. `status.prFeedback.conditions` has
  `FlakeReportingSkipped` (True, reason `TriggerEngine`) while it is in use.
- **Runs are Chain copies** (`<feedback chain>-<trigger>-<hash>`, one per pull
  request, started again per failure) instead of runs of the feedback Chain
  itself; `status.prFeedback.pullRequests` and `activeRun` stay empty, the
  Triggers' `status.recentFirings`, events and `GitHubReady` show the work.
  One fix round runs at a time per author.
- **Attempts live on the run** and start over once its finished run is
  deleted, 7 days after the last round. Attempts the builtin engine counted
  are not carried over when switching.

Switch a table with:

```bash
kubectl -n roundtable patch roundtable roundtable-dev --type merge \
  -p '{"spec":{"prFeedback":{"engine":"trigger"}}}'
```

and back with `"engine":"builtin"` (or by removing the field): that deletes the
generated Triggers and their runs, so switch back while no fix round runs.
`status.prFeedback.engine` and `.triggers` show the engine in use.

## Status

```bash
kubectl -n roundtable get roundtable roundtable-dev -o jsonpath='{.status.prFeedback}' | jq
```

```yaml
status:
  prFeedback:
    lastPollTime: "2026-11-23T17:50:00Z"
    lastError: ""                       # e.g. a missing token or a GitHub error
    activeRun: roundtable-k8s/roundtable#221@prfeedback-221-1795455000
    pullRequests:
      - repo: roundtable-k8s/roundtable
        number: 221
        phase: Fixing                   # Watching | Queued | Fixing | Escalated
        knight: rt-operator
        runId: 4b1c…
        issue: 214
        attempts: 1
        lastFailure: mq:9a0dd02e…
        failureKind: merge-queue        # ci | merge-queue | conflict
        failureHeadSHA: 342bb3f…
        failedChecks: [CI]
        message: fix round 1/3 started on pr-pipeline-feedback
```

Only PRs with a failure history are recorded (at most 200); merged and closed
PRs are dropped. `engine`, `triggers` and `conditions` are described under
[Engines](#engines). Events `PRFeedbackDetected`, `PRFeedbackDispatched` and
`PRFeedbackEscalated` are recorded on the RoundTable.

## Limits

- Polling, not webhooks: a failure is noticed within `pollIntervalSeconds`
  (default 5 minutes). The GitHub cost is 2 + 2 × (watched open PRs) requests per
  repository per poll, plus a few to fetch logs per feedback run.
- All failed checks count, not only required ones (reading branch protection
  needs admin access).
- A PR is traced only while the chain run that opened it is still the
  chain's latest run, or after the watcher recorded it. Run one Chain copy per
  issue (as [pr-pipeline.md](pr-pipeline.md#run-it-for-an-issue) suggests) to
  keep that window open.
- One feedback run at a time per RoundTable; further failures wait as
  `Queued`. The round is saved (`Fixing`, `activeRun`, `attempts`) before the
  Chain run is triggered, so a failed status write starts nothing and a
  restart between the two cannot start the round twice. If the Chain does not
  start the run within 30 minutes (invalid, suspended, or the operator stopped
  between the save and the trigger), the round is refunded and the failure
  is queued again.
- The token needs only `get` on its Secret; to limit blast radius give
  `spec.prFeedback.tokenSecretRef` a token with Pull requests / Checks /
  Actions read and Issues write only, separate from the knights' token.

## Upgrading

Everything is additive and off by default; nothing breaks the task contract.

- **CRDs** gain `RoundTable.spec.prFeedback` and `status.prFeedback`, and
  `Chain.spec.steps[].resumeRunId` (and the same on Mission chain steps). Apply
  the CRDs from the chart (`charts/roundtable-operator/crds/`; Helm does not
  upgrade CRDs itself) before using them.
- **RBAC**: the operator role gains `get` on Secrets (the GitHub token) and
  `update;patch` on Chains (the watcher triggers the feedback Chain). Upgrade
  the chart's ClusterRole with the release.
- **Task templates** gain `.Fields`; existing templates are unaffected.
- **Knights** need no change: `resumeRunId` only changes the `runId` they
  already receive.
- To turn it on: set `prPipeline.feedback.enabled` in the chart and
  `spec.prFeedback.enabled` on the RoundTable (see [Install](#install)).
