#!/usr/bin/env bash
# Checks examples/observability/victoria: the values file renders a collector
# whose logs pipeline has the redaction processor and the VictoriaLogs exporter
# (traces go to VictoriaTraces), and NOTES.txt warns that Claude knights'
# prompts are not kept when telemetry and captureContent are on but the logs
# pipeline has no exporter other than debug, and stays quiet with the recipe.
#
# Usage: HELM=bin/helm scripts/check-victoria-example.sh
set -euo pipefail

HELM="${HELM:-helm}"
root="$(cd "$(dirname "$0")/.." && pwd)"
chart="$root/charts/roundtable-operator"
values="$root/examples/observability/victoria/values.yaml"
fail() { echo "FAIL: $*" >&2; exit 1; }

rendered="$("$HELM" template rt "$chart" -n roundtable -f "$values")"
cfg="$(mktemp)"; trap 'rm -f "$cfg"' EXIT
yq 'select(.kind == "ConfigMap" and .metadata.name == "rt-roundtable-operator-otel-collector") | .data["config.yaml"]' <<<"$rendered" >"$cfg"
yq -e '(.service.pipelines.logs.exporters | join(",")) == "otlphttp/victorialogs"' "$cfg" >/dev/null || fail "logs must export to otlphttp/victorialogs only"
yq -e '(.service.pipelines.traces.exporters | join(",")) == "otlphttp/victoriatraces"' "$cfg" >/dev/null || fail "traces must export to otlphttp/victoriatraces only"
yq -e '.service.pipelines.logs.processors | contains(["redaction"])' "$cfg" >/dev/null || fail "logs pipeline lacks the redaction processor"
yq -e '.service.pipelines.logs.processors | contains(["memory_limiter", "batch"])' "$cfg" >/dev/null || fail "logs pipeline lacks memory_limiter or batch"
yq -e '.exporters["otlphttp/victorialogs"].logs_endpoint | test("/insert/opentelemetry/v1/logs$")' "$cfg" >/dev/null || fail "VictoriaLogs logs_endpoint is wrong"
yq -e '.exporters["otlphttp/victorialogs"].headers["VL-Stream-Fields"] == "service.name,roundtable.table,roundtable.knight"' "$cfg" >/dev/null || fail "VL-Stream-Fields header missing"
yq -e '.exporters["otlphttp/victoriatraces"].traces_endpoint | test("/insert/opentelemetry/v1/traces$")' "$cfg" >/dev/null || fail "VictoriaTraces traces_endpoint is wrong"

# `helm template` drops NOTES.txt, so render it from a temporary chart copy
# where it is wrapped in a ConfigMap (as check-helm-test.sh does).
tmp="$(mktemp -d)"
trap 'rm -f "$cfg"; rm -rf "$tmp"' EXIT
cp -r "$chart" "$tmp/chart"
{ echo '{{ define "notes" }}'; cat "$tmp/chart/templates/NOTES.txt"; echo '{{ end }}'; } > "$tmp/chart/templates/_notes.tpl"
rm "$tmp/chart/templates/NOTES.txt"
cat > "$tmp/chart/templates/notes-cm.yaml" <<'CM'
apiVersion: v1
kind: ConfigMap
metadata:
  name: notes
data:
  notes: |
{{ include "notes" . | indent 4 }}
CM
notes() { "$HELM" template rt "$tmp/chart" -n roundtable --show-only templates/notes-cm.yaml "$@"; }
warn="prompts and replies are not kept"
# Telemetry on, collector with the default debug-only logs pipeline: warns.
notes --set telemetry.enabled=true --set telemetry.collector.enabled=true | grep -q "$warn" || fail "NOTES.txt must warn when the logs pipeline only has debug"
# An empty logs pipeline warns too.
notes --set telemetry.enabled=true --set telemetry.collector.enabled=true --set 'telemetry.collector.pipelines.logs=null' | grep -q "$warn" || fail "NOTES.txt must warn when the logs pipeline is empty"
# captureContent off, or telemetry off: no warning.
! notes --set telemetry.enabled=true --set telemetry.collector.enabled=true --set telemetry.captureContent=false | grep -q "$warn" || fail "NOTES.txt must not warn with captureContent off"
! notes | grep -q "$warn" || fail "NOTES.txt must not warn with telemetry off"
# The recipe: no warning.
! notes -f "$values" | grep -q "$warn" || fail "NOTES.txt must not warn with the Victoria recipe"
echo "victoria example OK"
