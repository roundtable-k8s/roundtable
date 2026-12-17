# Dashboard

The dashboard is a web UI that shows the whole fleet in one place: knights,
running tasks, Chains, Missions, schedules, queues, failures and cost. It
exists so you can watch everything the fleet does (see [principles](principles.md)).
It ships in the chart and is on by default (`dashboard.enabled: true`).

## Pages

| Route | What it answers |
|-------|-----------------|
| `/` | Command center: how is the fleet doing right now? |
| `/fleet` | Which knights exist, and are they ready? Agent cards and isolation status are served from here. |
| `/running` | What is running at this moment? |
| `/missions` | Which Missions ran, and how did they end? `/missions/:name` shows one. |
| `/roundtables` | Which RoundTables (NATS subject prefixes) exist? |
| `/chat` | Talk to a knight. Sends through the gateway. |
| `/quests` | Which tasks ran, and which knight answered each? |
| `/queues` | What is waiting in each knight's queue? |
| `/failed` | Which knight failed this task? Failed tasks can be retried. |
| `/flow` | A live view of task traffic. |
| `/chronicles` | What did the fleet write up, such as briefings and reports from the vault? |
| `/history` | What runs, tasks and dead letters happened in a time range, newest first? Range presets, or a custom range. Read from the gateway, so it works without Prometheus. Each kind shows the oldest time the server keeps; see [history](#history). |
| `/chains` | Which Chain runs happened, step by step, with their cost? |
| `/triggers`, `/triggers/:namespace/:name` | Which Triggers exist, and when did each last fire? |
| `/schedules`, `/schedules/:namespace/:name`, `/schedules/new`, `/schedules/:namespace/:name/edit` | Which scheduled work is configured? List, detail, create and edit. See [scheduled work](scheduled-work.md). |
| `/costs` | What did last night's schedule cost? |
| `/sessions` | What did a knight's sessions contain? |
| `/architecture` | How are the parts of the fleet connected? |

## What it can change

The dashboard reads Kubernetes with its own ServiceAccount and Role
(`charts/roundtable-operator/templates/dashboard.yaml`). The Role is read-only
on pods, pod logs, events, Deployments, ReplicaSets, HorizontalPodAutoscalers,
ScaledObjects (when KEDA is installed), pod metrics (when the metrics API is
installed), Knights, Chains, RoundTables and Triggers.

**The one exception is Missions: the Role also grants `create`, `update`,
`patch` and `delete` on them.** The dashboard API's `POST /api/missions` and
`DELETE /api/missions/{name}` create and delete Mission resources directly
through the Kubernetes API, not through the gateway, so they work even when
`gateway.enabled` is false.

It reads results and queues from NATS (`dashboard.env.NATS_URL`).

All other changes go through the [invoke gateway](gateway.md), using the
`GATEWAY_URL` and `GATEWAY_TOKEN_FILE` the chart sets when `gateway.enabled`
is true:

- chat messages and task dispatch
- Chain run and Chain run cancel
- dead-letter retry on `/failed`
- schedule create, replace, delete, suspend, resume and run-now

The gateway token is the gateway's own token Secret by default. Set
`dashboard.gateway.tokenSecret` / `dashboard.gateway.tokenKey` for a separate
one, or `dashboard.gateway.serviceAccountToken: true` to send a projected
ServiceAccount token instead (this needs `gateway.serviceAccountAuth.enabled`).
Without the gateway the read pages and Mission create and delete still work;
the pages that go through the gateway do not.

## History

Two parts of the dashboard look back in time, and they read from different places.

- **`/history`** lists runs, tasks and dead letters in a time range, newest
  first. It reads the [gateway](gateway.md) only, so it needs no Prometheus.
  How far back it reaches depends on what the gateway keeps:
  - runs: `gateway.runTTL` (default `24h`);
  - tasks: `gateway.taskTTL` (default `168h`). With `gateway.scheduleRuns.enabled`,
    `gateway.scheduleRuns.resultRetention` (default `720h`) raises it to at least
    that for knight targets. An existing task bucket keeps its TTL (see
    [gateway](gateway.md));
  - dead letters: `spec.nats.deadLetterMaxAge` on the RoundTable.

  The page warns when a range starts before the oldest time the server keeps
  for a kind.
- **Trend charts** (queue and scaling history, knight task duration and queue
  wait, Chain runs and step duration, trigger firings and dead letters) read
  metric history from a Prometheus server. They are shown only when
  `dashboard.env.PROMETHEUS_URL` is set. Without it the history endpoints answer
  503 and the charts are hidden. The dashboard stores nothing itself; it asks
  Prometheus each time.

To turn the trend charts on, point the dashboard at Prometheus and let
Prometheus scrape the metrics it reads:

```yaml
dashboard:
  env:
    PROMETHEUS_URL: http://prometheus-operated.monitoring.svc:9090
metrics:
  enabled: true              # operator and monitor endpoints (gates all monitors)
  serviceMonitor:
    enabled: true            # operator, gateway and dashboard series
  podMonitor:
    enabled: true            # knight series (task duration, queue wait)
```

Which metrics each group of trends needs:

| Trends | Source | Needs |
|--------|--------|-------|
| Knight task duration and queue wait | knight pods | `metrics.podMonitor.enabled` |
| Queue and scaling history | the dashboard's `roundtable_ui_queue_*` and `roundtable_ui_knight_replicas` gauges | `metrics.serviceMonitor.enabled` (dashboard) |
| Chain runs and step duration | operator | `metrics.enabled` and `metrics.serviceMonitor.enabled` |
| Trigger firings and dead letters | operator | `metrics.enabled` and `metrics.serviceMonitor.enabled` |

`metrics.enabled` also gates every monitor, so all four rows need it. The
chart's NetworkPolicies only restrict ingress, so the dashboard reaching
Prometheus needs no chart change. Set `PROMETHEUS_URL` to the Prometheus
Service the cluster already runs; the chart does not install Prometheus.

Trends reach back as far as the Prometheus server keeps data. The dashboard
reports that reach from Prometheus's oldest sample (`reach` and `oldestSample`
in `GET /api/history`). Series that began after the monitors were turned on
have no data before then.

## One table or all of them

By default a dashboard shows every RoundTable in the namespace it watches
(`dashboard.env.NAMESPACE`). To show only one table, set the NATS subject prefix
`dashboard.env.FLEET_PREFIX` (for example `fleet-a`) and the JetStream results
stream `dashboard.env.FLEET_STREAM` (for example `fleet_a_results`). Both default
to empty, which means no filter. To see several filtered tables, run one
dashboard for each.

## The vault volume

`dashboard.vault.enabled` defaults to `true`. The dashboard mounts the PVC
named by `dashboard.vault.claimName` (default `roundtable-vault`) at `/vault`
to read briefings and reports. **If that PVC does not exist the dashboard pod
stays Pending.** Set `dashboard.vault.enabled=false` if you have no vault; the
quickstart does (`values-minimal.yaml`).

## Reaching it

- **Port-forward** (the quickstart way):
  `kubectl -n <namespace> port-forward svc/<fullname>-dashboard 8080:80`
  (the quickstart release is `roundtable-operator`, so the Service there is
  `roundtable-operator-dashboard`). The Service is a ClusterIP.
- **Ingress**: set `dashboard.ingress.enabled`, `dashboard.ingress.host`,
  and optionally `dashboard.ingress.className` and `dashboard.ingress.annotations`.
- **NetworkPolicy**: when the chart's network policies are on, only the
  metrics peers can reach the dashboard's HTTP port. Add other peers, such as
  your ingress controller's namespace, to `networkPolicy.dashboardFrom`.

## Who can use it

The dashboard can launch tasks, run and cancel Chains, retry dead letters,
edit schedules, and create and delete Missions. Treat anyone who can reach it
as able to do all of those things.

**It has no login unless `DASHBOARD_API_KEY` is set.** The dashboard API reads
that environment variable at start-up:

- **Unset or empty**: authentication is off and every `/api` call is open.
  This is the chart's default.
- **Set**: every `/api` call must carry `Authorization: Bearer <key>`. The
  exceptions are `GET /api/health` and the static UI files, plus
  `POST /api/auth/login`, which checks a key sent as `{"apiKey": "..."}`.
  The WebSocket at `/api/ws` also accepts `?api_key=` in the URL, because a
  browser cannot set headers on it; URLs end up in proxy logs, so prefer
  a proxy that authenticates before the request arrives.

**The chart cannot set `DASHBOARD_API_KEY` from a Secret today.** There is no
chart value for it, and `dashboard.env` renders plain `value:` entries only.
Do not put the key in `dashboard.env`: it would sit in plain text in your
values file, the Helm release Secret and the Deployment spec.

The supported posture is therefore:

1. Keep the dashboard cluster-internal and reach it by port-forward or from
   inside the cluster; **or**
2. Put an authenticating proxy (for example oauth2-proxy) in front of the
   Ingress, and restrict who may reach the pod with `networkPolicy.dashboardFrom`.

Do not expose the dashboard on an Ingress with no authentication in front of it.
