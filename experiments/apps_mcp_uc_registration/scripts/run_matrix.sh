#!/usr/bin/env bash
# Register a Databricks App's MCP server in Unity Catalog / Unity AI Gateway
# every way the API allows, then call it through the gateway.
#
# Prereqs: databricks CLI (OAuth profile), the app in ../app deployed, a
# catalog.schema you can CREATE CONNECTION + CREATE SERVICE in, and (for row B/D)
# a service principal with CAN_USE on the app and an OAuth secret.
#
#   export PROFILE=DEFAULT WS=https://<workspace-host> APP_URL=https://<app>.databricksapps.com
#   export CATALOG=my_catalog SCHEMA=my_schema
#   export SP_CLIENT_ID=<sp application id> SP_SECRET=<sp oauth secret>
#   ./run_matrix.sh
set -euo pipefail
: "${PROFILE:?}" "${WS:?}" "${APP_URL:?}" "${CATALOG:?}" "${SCHEMA:?}" "${SP_CLIENT_ID:?}" "${SP_SECRET:?}"
HERE=$(cd "$(dirname "$0")" && pwd)
PARENT="schemas/$CATALOG.$SCHEMA"
tok() { databricks auth token -p "$PROFILE" -o json | python3 -c "import json,sys;print(json.load(sys.stdin)['access_token'])"; }
api() { databricks api "$@" -p "$PROFILE"; }
conn() { # name json-options
  api post /api/2.1/unity-catalog/connections --json "{\"name\":\"$1\",\"connection_type\":\"HTTP\",\"parent\":\"$PARENT\",\"options\":$2}" >/dev/null && echo "connection $1: created"; }
svc() { # service-id connection-name
  api post "/api/2.1/unity-catalog/mcp-services?parent=$PARENT&mcp_service_id=$1" \
    --json "{\"config\":{\"source_connection\":{\"name\":\"connections/$CATALOG.$SCHEMA.$2\"}}}" >/dev/null && echo "mcp service $1: created"; }
BASE="\"host\":\"$APP_URL\",\"port\":\"443\",\"base_path\":\"/mcp\""

echo "== 0. direct to the app (user OAuth token)"
"$HERE/mcp_probe.sh" "$APP_URL/mcp" "$(tok)"

echo "== A. schema-level connection, static bearer (user OAuth token) -> MCP service"
conn app_bearer "{$BASE,\"bearer_token\":\"$(tok)\"}"
svc app_bearer_svc app_bearer
"$HERE/mcp_probe.sh" "$WS/ai-gateway/mcp-services/$CATALOG.$SCHEMA.app_bearer_svc" "$(tok)"

echo "== B. schema-level connection, OAuth M2M (service principal) -> MCP service"
conn app_m2m "{$BASE,\"client_id\":\"$SP_CLIENT_ID\",\"client_secret\":\"$SP_SECRET\",\"token_endpoint\":\"$WS/oidc/v1/token\",\"oauth_scope\":\"all-apis\"}"
svc app_m2m_svc app_m2m
"$HERE/mcp_probe.sh" "$WS/ai-gateway/mcp-services/$CATALOG.$SCHEMA.app_m2m_svc" "$(tok)"

echo "== C. schema-level connection, per-user OAuth U2M -> MCP service"
conn app_u2m "{$BASE,\"client_id\":\"databricks-cli\",\"authorization_endpoint\":\"$WS/oidc/v1/authorize\",\"token_endpoint\":\"$WS/oidc/v1/token\",\"oauth_scope\":\"all-apis offline_access\",\"oauth_credential_exchange_method\":\"header_and_body\"}"
svc app_u2m_svc app_u2m
"$HERE/mcp_probe.sh" "$WS/ai-gateway/mcp-services/$CATALOG.$SCHEMA.app_u2m_svc" "$(tok)" || true
echo "   (expect 401 'not signed in'; run: P=$PROFILE python3 $HERE/u2m_login.py $WS $CATALOG.$SCHEMA.app_u2m_svc databricks-cli, then rerun the probe)"

echo "== D. metastore-level connection with is_mcp_connection=true (legacy /api/2.0/mcp/external path)"
L1="${CATALOG}_l1_m2m"
api post /api/2.1/unity-catalog/connections --json "{\"name\":\"$L1\",\"connection_type\":\"HTTP\",\"options\":{$BASE,\"client_id\":\"$SP_CLIENT_ID\",\"client_secret\":\"$SP_SECRET\",\"token_endpoint\":\"$WS/oidc/v1/token\",\"oauth_scope\":\"all-apis\",\"is_mcp_connection\":\"true\"}}" >/dev/null && echo "connection $L1: created"
"$HERE/mcp_probe.sh" "$WS/api/2.0/mcp/external/$L1" "$(tok)"

echo "== E. governance: restrict app_m2m_svc to the echo tool"
api patch "/api/2.1/unity-catalog/mcp-services/$CATALOG.$SCHEMA.app_m2m_svc?update_mask=config.include_tool_selectors" \
  --json "{\"name\":\"mcp-services/$CATALOG.$SCHEMA.app_m2m_svc\",\"config\":{\"include_tool_selectors\":[\"echo\"]}}" >/dev/null
"$HERE/mcp_probe.sh" "$WS/ai-gateway/mcp-services/$CATALOG.$SCHEMA.app_m2m_svc" "$(tok)"
