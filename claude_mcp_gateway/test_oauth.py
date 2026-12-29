import base64, hashlib, secrets, unittest
from urllib.parse import urlsplit, parse_qs
from starlette.testclient import TestClient
import server
from test_gateway import ENV, TOKEN

PW = "dogru-sifre-12345"
OENV = {**ENV, "OAUTH_OWNER_PASSWORD": PW, "PUBLIC_BASE_URL": "https://gw.example"}
INIT = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}}
MCPH = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json", "MCP-Protocol-Version": "2025-06-18"}


def pkce():
    v = secrets.token_urlsafe(48)
    c = base64.urlsafe_b64encode(hashlib.sha256(v.encode()).digest()).rstrip(b"=").decode()
    return v, c


class OAuthFlow(unittest.TestCase):
    def test_disabled_without_password(self):
        app, _ = server.build(ENV)
        with TestClient(app) as c:
            self.assertEqual(c.get("/.well-known/oauth-authorization-server").status_code, 404)
            r = c.post("/mcp", json=INIT, headers=MCPH)
            self.assertEqual(r.headers["www-authenticate"], "Bearer")
            self.assertEqual(c.get("/healthz").json()["oauth"], False)

    def test_full_flow(self):
        app, _ = server.build(OENV)
        with TestClient(app, follow_redirects=False) as c:
            r = c.post("/mcp", json=INIT, headers=MCPH)
            self.assertEqual(r.status_code, 401)
            self.assertIn('resource_metadata="https://gw.example/.well-known/oauth-protected-resource"', r.headers["www-authenticate"])
            prm = c.get("/.well-known/oauth-protected-resource").json()
            self.assertEqual(prm["authorization_servers"], ["https://gw.example"])
            meta = c.get("/.well-known/oauth-authorization-server").json()
            self.assertEqual(meta["code_challenge_methods_supported"], ["S256"])
            redirect = "https://claude.ai/api/mcp/auth_callback"
            reg = c.post("/register", json={"redirect_uris": [redirect], "client_name": "Claude"})
            self.assertEqual(reg.status_code, 201)
            cid = reg.json()["client_id"]
            self.assertEqual(c.post("/register", json={"redirect_uris": ["http://evil.com/cb"]}).status_code, 400)
            v, ch = pkce()
            q = {"response_type": "code", "client_id": cid, "redirect_uri": redirect, "code_challenge": ch,
                 "code_challenge_method": "S256", "state": "xyz", "scope": "pc"}
            page = c.get("/authorize", params=q)
            self.assertEqual(page.status_code, 200)
            self.assertIn("Claude", page.text)
            self.assertEqual(c.get("/authorize", params={**q, "redirect_uri": "https://evil.com/cb"}).status_code, 400)
            bad = c.post("/authorize", data={**q, "password": "yanlis-sifre-0000"})
            self.assertEqual(bad.status_code, 400)
            ok = c.post("/authorize", data={**q, "password": PW})
            self.assertEqual(ok.status_code, 302)
            loc = urlsplit(ok.headers["location"])
            self.assertEqual(f"{loc.scheme}://{loc.netloc}{loc.path}", redirect)
            qs = parse_qs(loc.query)
            self.assertEqual(qs["state"], ["xyz"])
            code = qs["code"][0]
            tf = {"grant_type": "authorization_code", "code": code, "redirect_uri": redirect, "client_id": cid}
            self.assertEqual(c.post("/token", data={**tf, "code_verifier": pkce()[0]}).status_code, 400)
            tok = c.post("/token", data={**tf, "code_verifier": v})
            self.assertEqual(tok.status_code, 200, tok.text)
            self.assertEqual(c.post("/token", data={**tf, "code_verifier": v}).status_code, 400)  # reused
            at = tok.json()["access_token"]
            r = c.post("/mcp", json=INIT, headers={**MCPH, "Authorization": "Bearer " + at})
            self.assertEqual(r.status_code, 200, r.text)
            self.assertEqual(c.post("/mcp", json=INIT, headers={**MCPH, "Authorization": "Bearer " + at[:-2] + "xx"}).status_code, 401)
            rt = c.post("/token", data={"grant_type": "refresh_token", "refresh_token": tok.json()["refresh_token"], "client_id": cid})
            self.assertEqual(rt.status_code, 200)
            self.assertEqual(c.post("/mcp", json=INIT, headers={**MCPH, "Authorization": "Bearer " + rt.json()["access_token"]}).status_code, 200)
            # static token still works
            self.assertEqual(c.post("/mcp", json=INIT, headers={**MCPH, "Authorization": "Bearer " + TOKEN}).status_code, 200)
            # refresh token is not an access token
            self.assertEqual(c.post("/mcp", json=INIT, headers={**MCPH, "Authorization": "Bearer " + tok.json()["refresh_token"]}).status_code, 401)

    def test_lockout(self):
        app, _ = server.build(OENV)
        with TestClient(app, follow_redirects=False) as c:
            redirect = "https://chatgpt.com/connector_platform_oauth_redirect"
            cid = c.post("/register", json={"redirect_uris": [redirect]}).json()["client_id"]
            v, ch = pkce()
            q = {"response_type": "code", "client_id": cid, "redirect_uri": redirect, "code_challenge": ch, "code_challenge_method": "S256"}
            for _ in range(5):
                c.post("/authorize", data={**q, "password": "yanlis-yanlis-1"})
            r = c.post("/authorize", data={**q, "password": PW})
            self.assertEqual(r.status_code, 400)
            self.assertIn("10 dakika", r.text)


if __name__ == "__main__":
    unittest.main()
