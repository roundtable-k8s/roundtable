#!/usr/bin/env bash
# Checks the opt-in Gateway API HTTPRoutes: defaults render none and no extra
# gateway NetworkPolicy peer; gateway.httpRoute.enabled renders one PathPrefix
# match per path, the long request timeout, the gateway Service backend and
# appends networkPolicyFrom to the gateway policy; dashboard.httpRoute renders
# the dashboard route.
#
# Usage: HELM=bin/helm scripts/check-httproute.sh
set -euo pipefail

HELM="${HELM:-helm}"
chart="$(cd "$(dirname "$0")/.." && pwd)/charts/roundtable-operator"
render() { "$HELM" template rt "$chart" --namespace roundtable "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
has() { grep -q -- "$2" <<<"$1" || fail "$3"; }
lacks() { ! grep -q -- "$2" <<<"$1" || fail "$3"; }

def="$(render --set gateway.networkPolicy.enabled=true --set gateway.auth.existingSecret=s)"
lacks "$def" 'kind: HTTPRoute' "defaults render an HTTPRoute"
lacks "$def" 'envoy-gateway' "peer rendered without the route"

# Peers are ignored while the route is off.
off="$(render --set gateway.networkPolicy.enabled=true --set gateway.auth.existingSecret=s \
  --set 'gateway.httpRoute.networkPolicyFrom[0].podSelector.matchLabels.app=envoy-gateway')"
lacks "$off" 'envoy-gateway' "networkPolicyFrom rendered with the route off"
[ "$off" = "$def" ] || fail "toggle off changes the render"

on="$(render --set gateway.networkPolicy.enabled=true --set gateway.auth.existingSecret=s \
  --set gateway.httpRoute.enabled=true \
  --set 'gateway.httpRoute.parentRefs[0].name=lan' \
  --set 'gateway.httpRoute.hostnames[0]=rt.lan' \
  --set 'gateway.httpRoute.networkPolicyFrom[0].podSelector.matchLabels.app=envoy-gateway')"
has "$on" 'kind: HTTPRoute' "route not rendered"
has "$on" 'name: rt-roundtable-operator-gateway$' "gateway object missing"
has "$on" 'value: "/mcp"' "default path /mcp missing"
lacks "$on" 'value: "/v1"' "/v1 exposed by default"
has "$on" 'request: "300s"' "default request timeout missing"
has "$on" 'port: 80' "backend port missing"
has "$on" 'name: lan' "parentRef missing"
has "$on" 'envoy-gateway' "networkPolicyFrom peer missing"
has "$on" 'podSelector: {}' "default peer dropped"

paths="$(render --set gateway.httpRoute.enabled=true --set 'gateway.httpRoute.paths={/mcp,/v1}')"
has "$paths" 'value: "/v1"' "explicit /v1 path missing"

# An empty paths list is rejected by the schema instead of falling back to /mcp.
if render --set gateway.httpRoute.enabled=true --set-json 'gateway.httpRoute.paths=[]' >/dev/null 2>&1; then
  fail "empty gateway.httpRoute.paths rendered"
fi

# Open policy (networkPolicy.from empty): the peers would narrow it, so they are not added.
open="$(render --set gateway.networkPolicy.enabled=true --set gateway.auth.existingSecret=s \
  --set gateway.networkPolicy.from=null --set gateway.httpRoute.enabled=true \
  --set 'gateway.httpRoute.networkPolicyFrom[0].podSelector.matchLabels.app=envoy-gateway')"
lacks "$open" 'envoy-gateway' "networkPolicyFrom narrowed an open gateway policy"
has "$open" 'kind: HTTPRoute' "route not rendered with an open policy"
# Prints the gateway NetworkPolicy document only (documents are split on ---).
gw_policy() {
  awk '/^---$/ { if (buf ~ /kind: NetworkPolicy\n/ && buf ~ /name: rt-roundtable-operator-gateway\n/) printf "%s", buf; buf = ""; next }
       { buf = buf $0 "\n" }
       END { if (buf ~ /kind: NetworkPolicy\n/ && buf ~ /name: rt-roundtable-operator-gateway\n/) printf "%s", buf }' <<<"$1"
}
has "$(gw_policy "$open")" 'ports:' "gateway NetworkPolicy not rendered with an open policy"
lacks "$(gw_policy "$open")" '      from:' "open gateway policy rendered a from: key"

# Default from plus one peer: the gateway policy keeps the default peer and adds the extra one.
both="$(render --set gateway.networkPolicy.enabled=true --set gateway.auth.existingSecret=s \
  --set gateway.httpRoute.enabled=true \
  --set 'gateway.httpRoute.networkPolicyFrom[0].podSelector.matchLabels.app=envoy-gateway')"
has "$(gw_policy "$both")" "podSelector: {}" "default peer dropped"
has "$(gw_policy "$both")" "envoy-gateway" "extra peer dropped"

dash="$(render --set dashboard.enabled=true --set dashboard.httpRoute.enabled=true \
  --set 'dashboard.httpRoute.hostnames[0]=dash.lan')"
has "$dash" 'name: rt-roundtable-operator-dashboard$' "dashboard route missing"
has "$dash" 'dash.lan' "dashboard hostname missing"
echo "ok"
