"""Minimal Streamable-HTTP MCP server for Databricks Apps.

Two tools:
- whoami: reports which identity the App saw on this call (forwarded headers).
- echo:   returns its input, to prove a tool round-trip.
"""
import os

from mcp.server.fastmcp import Context, FastMCP

mcp = FastMCP("apps-mcp-probe", stateless_http=True, host="0.0.0.0",
              port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")))
# host=0.0.0.0 leaves FastMCP's localhost-only DNS-rebinding guard off, which
# the Apps proxy (it forwards the app hostname) needs.


@mcp.tool()
def whoami(ctx: Context) -> dict:
    """Return the caller identity the Databricks Apps proxy forwarded."""
    req = ctx.request_context.request
    h = req.headers if req is not None else {}
    return {
        "x_forwarded_email": h.get("x-forwarded-email"),
        "x_forwarded_user": h.get("x-forwarded-user"),
        "x_forwarded_preferred_username": h.get("x-forwarded-preferred-username"),
        "has_x_forwarded_access_token": bool(h.get("x-forwarded-access-token")),
        "user_agent": h.get("user-agent"),
    }


@mcp.tool()
def echo(text: str) -> str:
    """Echo the input back."""
    return f"echo: {text}"


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
