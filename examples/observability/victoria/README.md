# Observability example: VictoriaTraces and VictoriaLogs

The documented standard. Traces go to VictoriaTraces and log events go to
VictoriaLogs, both through the chart's collector, so a Claude knight's prompt
(`user_prompt`) and replies (`assistant_response`) are kept next to its trace,
joined by `trace_id`. Metrics stay with Prometheus.

[`values.yaml`](values.yaml) enables telemetry and the collector with both
exporters and both pipelines. Edit the two endpoints to match your Services
(defaults assume `victoria-traces` and `victoria-logs` in `observability`).
Install VictoriaTraces (`victoria-traces-single` chart) and VictoriaLogs
(`victoria-logs-single` chart) first.

The `VL-Stream-Fields` header keeps VictoriaLogs streams small; leave it in.

Reading the data in Grafana (datasources, trace-to-logs links, queries) is in
[docs/observability.md](../../../docs/observability.md#grafana-with-victoriatraces-and-victorialogs).
Prompts are stored in VictoriaLogs too, so its access control and retention
apply; see [Privacy](../../../docs/observability.md#privacy).

Without a logs exporter, `helm install` prints a warning that Claude knights'
prompts and replies are not kept. With this file it does not.
