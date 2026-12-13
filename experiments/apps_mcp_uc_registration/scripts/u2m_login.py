"""Complete a per-user UC MCP-service login ourselves: PKCE + local callback,
then hand code+verifier+redirect to UC's user-credentials API."""
import base64, hashlib, http.server, json, os, secrets, subprocess, sys, urllib.parse
WS, SVC, CLIENT = sys.argv[1], sys.argv[2], sys.argv[3]
REDIRECT = "http://localhost:8020"
ver = secrets.token_urlsafe(64)
chal = base64.urlsafe_b64encode(hashlib.sha256(ver.encode()).digest()).rstrip(b"=").decode()
state = secrets.token_urlsafe(16)
url = f"{WS}/oidc/v1/authorize?" + urllib.parse.urlencode(dict(client_id=CLIENT, response_type="code",
      redirect_uri=REDIRECT, scope="all-apis offline_access", code_challenge=chal,
      code_challenge_method="S256", state=state))
got = {}
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        got.update({k: v[0] for k, v in q.items()})
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok, you can close this tab")
    def log_message(self, *a): pass
srv = http.server.HTTPServer(("localhost", 8020), H)
print("AUTHORIZE_URL", url, flush=True)
subprocess.run(["open", url])
while "code" not in got and "error" not in got:
    srv.handle_request()
if "error" in got: sys.exit(f"authorize error: {got}")
assert got.get("state") == state
body = {"options": {"pkce_verifier": ver, "authorization_code": got["code"], "oauth_redirect_uri": REDIRECT}}
out = subprocess.run(["databricks", "api", "post", f"/api/2.1/unity-catalog/mcp-services/{SVC}/user-credentials",
                      "--json", json.dumps(body), "-p", os.environ.get("P", "DEFAULT")], capture_output=True, text=True)
print("UC_LOGIN_RC", out.returncode); print(out.stdout[:1500], out.stderr[:1500])
