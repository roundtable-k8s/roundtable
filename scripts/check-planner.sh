#!/usr/bin/env bash
# Renders the chart and checks the planner values (#566, #1238): no
# install-wide planner Knight is ever rendered (each RoundTable owns its
# planner), the operator gets the planner.* values as table planner defaults,
# and a leftover key of the removed install-wide planner renders normally (its
# NOTES.txt warning is checked in check-helm-test.sh).
#
# Usage: HELM=bin/helm scripts/check-planner.sh
set -euo pipefail

HELM="${HELM:-helm}"
chart="$(cd "$(dirname "$0")/.." && pwd)/charts/roundtable-operator"
render() { "$HELM" template rt "$chart" "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
has() { grep -q -- "$2" <<<"$1" || fail "$3"; }
lacks() { ! grep -q -- "$2" <<<"$1" || fail "$3"; }

def="$(render)"
lacks "$def" 'name: rt-roundtable-operator-planner$' "install-wide planner rendered by default"
lacks "$def" 'ai.roundtable.io/role: planner' "role-labelled planner rendered by default"
has "$def" 'name: TABLE_PLANNER_DEFAULTS' "operator not given the table planner defaults"
has "$def" '\\"model\\":\\"claude-sonnet-4-20250514\\"' "planner.model not in the table planner defaults"
has "$def" '\\"repo\\":\\"https://github.com/roundtable-k8s/arsenal.git\\"' "planner.arsenals not in the table planner defaults"

custom="$(render --set planner.model=opus --set 'planner.prompt.instructions=plan small')"
has "$custom" '\\"model\\":\\"opus\\"' "planner.model ignored"
has "$custom" '\\"prompt\\":{\\"instructions\\":\\"plan small\\"}' "planner.prompt ignored"

# Leftover keys of the removed install-wide planner: render, no Knight, the
# same table planner defaults, and a warning naming each key.
old="$(render --set planner.enabled=true --set planner.domain=operator --set planner.natsPrefix=fleet-a \
  --set 'planner.envFrom[0].secretRef.name=s' --set planner.github.tokenSecretRef.name=gh \
  --set planner.runtimeClassName=gvisor --set planner.nodeSelector.a=b --set planner.affinity.x=y \
  --set 'planner.tolerations[0].key=k' --set 'planner.topologySpreadConstraints[0].maxSkew=1' \
  --set planner.priorityClassName=high)"
lacks "$old" 'name: rt-roundtable-operator-planner$' "removed planner keys render the install-wide planner"
lacks "$old" 'ai.roundtable.io/role: planner' "removed planner keys render a role-labelled planner"
defaults() { grep -A1 'name: TABLE_PLANNER_DEFAULTS' <<<"$1" | tail -1; }
[ "$(defaults "$old")" = "$(defaults "$def")" ] || fail "removed planner keys change TABLE_PLANNER_DEFAULTS"
oldcustom="$(render --set planner.enabled=true --set planner.model=opus --set 'planner.prompt.instructions=plan small')"
[ "$(defaults "$oldcustom")" = "$(defaults "$custom")" ] || fail "planner.enabled changes custom TABLE_PLANNER_DEFAULTS"

echo "planner defaults OK"
