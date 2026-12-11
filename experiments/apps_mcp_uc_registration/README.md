# Can a Databricks App's MCP server be registered in Unity Catalog / Unity AI Gateway?

**The question.** The Unity AI Gateway docs say "Registering Genie, Databricks
Apps, or Unity Catalog entity sources as your own MCP isn't supported." Does
that mean UC actively blocks App URLs, or only that there is no one-click App
picker?

**The answer, in one line.** ✅ **It works today through the generic path:**
create a UC HTTP connection whose host is the App URL, create an MCP service on
that connection, and the gateway proxies tool calls to the App with full UC
governance. Nothing in the API rejects `*.databricksapps.com` hosts. What is
missing is an "App" source type (an easy button), not the capability.

Run date: **2026-12-11**. One AWS Databricks workspace, Unity Catalog enabled.
Raw output: [results/probe_output.md](results/probe_output.md). Reproduce:
[scripts/run_matrix.sh](scripts/run_matrix.sh).

## Findings matrix

| # | Registration path | Auth the gateway uses to reach the App | Result | Identity the App saw |
|---|---|---|---|---|
| 0 | No registration: client calls `https://<app>/mcp` directly | caller's Databricks OAuth token | ✅ initialize, tools/list, tools/call | the calling user |
| A | Schema-level HTTP connection → MCP service | static bearer (a user OAuth token) | ✅ all three calls via `/ai-gateway/mcp-services/<c>.<s>.<svc>` | the token's user — but the token expires in ~1 h, so demo-only |
| B | Schema-level HTTP connection → MCP service | **OAuth M2M**, service principal with `CAN_USE` on the App, token endpoint `https://<workspace>/oidc/v1/token`, scope `all-apis` | ✅ all three calls; durable | the service principal (shared identity) |
| C | Schema-level HTTP connection → MCP service | **OAuth U2M per user**, authorize/token endpoints `https://<workspace>/oidc/v1/...`, scope `all-apis offline_access` | ✅ connection and service created; gateway correctly returns `401 not signed in` + an `mcp-service-login` link until each user signs in | each user (after their one-time sign-in) |
| D | Metastore-level HTTP connection with `is_mcp_connection=true` (older `/api/2.0/mcp/external/<conn>` path) | OAuth M2M | ✅ all three calls | the service principal |
| E | Governance on B: `include_tool_selectors: ["echo"]` | — | ✅ `tools/list` shows only `echo`; calling `whoami` returns `-32003 Tool not allowed by MCP service configuration` | — |

The only rejection observed was a shape rule, not an App block:
`is_mcp_connection` is refused on schema-level connections ("Use an MCP service
to expose an MCP server at the schema level").

## What "not supported" actually means

- **No App source type.** An MCP service's only source is a UC connection
  (`config.source_connection`). There is no field that takes an App name, so
  registration does not discover the App URL, its OAuth scopes, or its
  permissions for you. You copy the URL in yourself.
- **No App-aware auth.** The gateway does not mint a token for the App. You
  pick M2M (a service principal you grant `CAN_USE` on the App) or U2M (each
  user signs in once through the connection's OAuth flow).
- **Not tested here:** the UI form (it takes a free-form URL, same fields), and
  workspaces with **serverless egress control enforced** — gateway traffic to
  `*.databricksapps.com` through a connection has been reported blocked there,
  so test that before relying on it in a locked-down workspace.

## Which path to pick

- **The App needs each caller's identity** (row-level data, audit per user):
  per-user U2M (row C). Each user signs in once; the App sees `X-Forwarded-Email`
  of the real user. The OAuth client must allow the redirect
  `https://<workspace>/login/oauth/http.html`, or complete the login through
  the `user-credentials` API with your own redirect, as
  [scripts/u2m_login.py](scripts/u2m_login.py) does.
- **One shared identity is fine:** M2M (row B). Simplest durable setup.
- **No governance needed:** skip registration and point the client at the App
  URL (row 0).

## Files

- `app/` — a 40-line FastMCP (Streamable HTTP) server for Databricks Apps with
  `whoami` (echoes the forwarded identity headers) and `echo`.
- `scripts/mcp_probe.sh URL TOKEN` — MCP `initialize`, `tools/list`,
  `tools/call whoami`.
- `scripts/run_matrix.sh` — creates rows A–E against your workspace.
- `scripts/u2m_login.py` — per-user sign-in for a U2M MCP service without a
  custom OAuth app: PKCE + localhost callback, then
  `POST /api/2.1/unity-catalog/mcp-services/<name>/user-credentials`.

## Cleanup

Delete the MCP services, then the connections, the App, and the service
principal you created:

```bash
databricks api delete /api/2.1/unity-catalog/mcp-services/<c>.<s>.<svc>
databricks connections delete <c>.<s>.<conn>
databricks apps delete <app>
databricks service-principals delete <sp-id>
```
