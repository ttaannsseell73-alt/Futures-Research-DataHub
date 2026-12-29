"""Single-owner OAuth 2.1 for the gateway (PKCE S256, dynamic client registration, stateless signed tokens).

Only the owner can approve a client: /authorize asks for OAUTH_OWNER_PASSWORD.
Everything is HMAC-signed with a key that survives restarts, so no database is needed.
Rotating the signing key (or the agent/client tokens it derives from) revokes every OAuth token.
"""
import base64
import hashlib
import hmac
import html
import json
import secrets
import time
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlencode, urlsplit

CODE_TTL = 300
ACCESS_TTL = 3600
REFRESH_TTL = 90 * 24 * 3600
MIN_PASSWORD = 12
MAX_FORM = 16 * 1024
SCOPE = "pc"


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def client_label(redirect_uris: list[str], name: str = "") -> str:
    hosts = " ".join((urlsplit(u).hostname or "") for u in redirect_uris).lower() + " " + name.lower()
    if "claude" in hosts or "anthropic" in hosts:
        return "claude"
    if "chatgpt" in hosts or "openai" in hosts:
        return "chatgpt"
    if "google" in hosts or "gemini" in hosts:
        return "gemini"
    return "oauth"


def _redirect_ok(uri: str) -> bool:
    parts = urlsplit(uri)
    if parts.fragment:
        return False
    if parts.scheme == "https" and parts.hostname:
        return True
    return parts.scheme == "http" and parts.hostname in ("localhost", "127.0.0.1")


class OAuth:
    def __init__(self, env: Mapping[str, str], fallback_key_material: str, clock=time.time):
        self.password = (env.get("OAUTH_OWNER_PASSWORD") or "").strip()
        key = (env.get("OAUTH_SIGNING_KEY") or "").strip()
        material = key if len(key) >= 32 else fallback_key_material
        self.key = hashlib.sha256(b"v5-oauth|" + material.encode("utf-8")).digest() if material else b""
        self.base_override = (env.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
        self.clock = clock
        self.used_codes: dict[str, float] = {}
        self.fails: list[float] = []

    @property
    def enabled(self) -> bool:
        return len(self.password) >= MIN_PASSWORD and bool(self.key)

    # ---- signing -------------------------------------------------------
    def _sign(self, kind: str, body: dict[str, Any]) -> str:
        raw = _b64(json.dumps({"k": kind, **body}, separators=(",", ":"), sort_keys=True).encode())
        mac = _b64(hmac.new(self.key, raw.encode(), hashlib.sha256).digest())
        return f"{raw}.{mac}"

    def _open(self, kind: str, token: str) -> dict[str, Any] | None:
        if not self.key or not isinstance(token, str) or token.count(".") != 1 or len(token) > 8192:
            return None
        raw, mac = token.split(".")
        good = _b64(hmac.new(self.key, raw.encode(), hashlib.sha256).digest())
        if not hmac.compare_digest(mac, good):
            return None
        try:
            body = json.loads(_unb64(raw))
        except ValueError:
            return None
        if body.get("k") != kind:
            return None
        if "exp" in body and self.clock() > body["exp"]:
            return None
        return body

    def verify_access(self, token: str) -> str | None:
        """Client label for a valid access token, else None."""
        body = self._open("at", token)
        return str(body.get("c") or "oauth") if body else None

    # ---- urls ----------------------------------------------------------
    def base(self, scope) -> str:
        if self.base_override:
            return self.base_override
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        host = headers.get("x-forwarded-host") or headers.get("host") or "localhost"
        proto = headers.get("x-forwarded-proto") or ("https" if not host.startswith(("localhost", "127.")) else "http")
        return f"{proto}://{host}"

    def resource_metadata_url(self, scope) -> str:
        return self.base(scope) + "/.well-known/oauth-protected-resource"

    def protected_resource(self, scope) -> dict[str, Any]:
        b = self.base(scope)
        return {"resource": b + "/mcp", "authorization_servers": [b], "scopes_supported": [SCOPE],
                "bearer_methods_supported": ["header"]}

    def server_metadata(self, scope) -> dict[str, Any]:
        b = self.base(scope)
        return {
            "issuer": b,
            "authorization_endpoint": b + "/authorize",
            "token_endpoint": b + "/token",
            "registration_endpoint": b + "/register",
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["none"],
            "scopes_supported": [SCOPE],
        }

    # ---- endpoints -----------------------------------------------------
    def register(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        uris = body.get("redirect_uris")
        if not isinstance(uris, list) or not uris or len(uris) > 10 or not all(
                isinstance(u, str) and len(u) <= 2000 and _redirect_ok(u) for u in uris):
            return 400, {"error": "invalid_redirect_uri"}
        name = str(body.get("client_name") or "")[:100]
        label = client_label(uris, name)
        client_id = self._sign("cl", {"r": uris, "c": label, "n": name})
        return 201, {"client_id": client_id, "client_id_issued_at": int(self.clock()), "redirect_uris": uris,
                     "client_name": name, "grant_types": ["authorization_code", "refresh_token"],
                     "response_types": ["code"], "token_endpoint_auth_method": "none"}

    def _client(self, client_id: str) -> dict[str, Any] | None:
        return self._open("cl", client_id)

    def check_authorize(self, q: Mapping[str, str]) -> tuple[dict[str, Any] | None, str]:
        client = self._client(q.get("client_id", ""))
        if not client:
            return None, "Bilinmeyen istemci."
        if q.get("redirect_uri", "") not in client["r"]:
            return None, "Yönlendirme adresi kayıtlı değil."
        if q.get("response_type") != "code":
            return None, "response_type=code olmalı."
        if q.get("code_challenge_method") != "S256" or not (43 <= len(q.get("code_challenge", "")) <= 128):
            return None, "PKCE (S256) zorunlu."
        return client, ""

    def page(self, q: Mapping[str, str], client: dict[str, Any], error: str = "") -> str:
        hidden = "".join(f'<input type="hidden" name="{html.escape(k)}" value="{html.escape(v)}">'
                         for k, v in q.items() if k != "password")
        who = html.escape(client.get("n") or client.get("c") or "istemci")
        err = f'<p style="color:#b00">{html.escape(error)}</p>' if error else ""
        return f"""<!doctype html><html lang="tr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Köprü erişim onayı</title>
<style>body{{font-family:system-ui,sans-serif;max-width:420px;margin:40px auto;padding:0 16px}}
input[type=password]{{width:100%;padding:12px;font-size:16px;box-sizing:border-box}}
button{{margin-top:12px;width:100%;padding:12px;font-size:16px}}</style></head><body>
<h2>PC köprüsü</h2><p><b>{who}</b> bilgisayarlarına erişmek istiyor.</p>{err}
<form method="post" action="/authorize">{hidden}
<input type="password" name="password" placeholder="Köprü giriş şifren" autocomplete="current-password" autofocus>
<button type="submit">İzin ver</button></form></body></html>"""

    def approve(self, form: Mapping[str, str]) -> tuple[str | None, str]:
        """Returns (redirect_url, error)."""
        now = self.clock()
        self.fails = [t for t in self.fails if now - t < 600]
        if len(self.fails) >= 5:
            return None, "Çok fazla hatalı deneme. 10 dakika sonra tekrar dene."
        client, err = self.check_authorize(form)
        if not client:
            return None, err
        if not hmac.compare_digest(form.get("password", "").encode(), self.password.encode()):
            self.fails.append(now)
            return None, "Şifre yanlış."
        code = self._sign("co", {"cl": form["client_id"], "r": form["redirect_uri"], "pk": form["code_challenge"],
                                 "c": client["c"], "exp": int(now + CODE_TTL), "j": secrets.token_hex(8)})
        params = {"code": code}
        if form.get("state"):
            params["state"] = form["state"]
        sep = "&" if "?" in form["redirect_uri"] else "?"
        return form["redirect_uri"] + sep + urlencode(params), ""

    def _pair(self, label: str, client_id: str) -> dict[str, Any]:
        now = int(self.clock())
        return {
            "access_token": self._sign("at", {"c": label, "exp": now + ACCESS_TTL, "j": secrets.token_hex(6)}),
            "token_type": "Bearer",
            "expires_in": ACCESS_TTL,
            "refresh_token": self._sign("rt", {"c": label, "cl": hashlib.sha256(client_id.encode()).hexdigest()[:16],
                                               "exp": now + REFRESH_TTL, "j": secrets.token_hex(6)}),
            "scope": SCOPE,
        }

    def token(self, form: Mapping[str, str]) -> tuple[int, dict[str, Any]]:
        grant = form.get("grant_type")
        client_id = form.get("client_id", "")
        if grant == "authorization_code":
            body = self._open("co", form.get("code", ""))
            if not body or body["cl"] != client_id or body["r"] != form.get("redirect_uri", ""):
                return 400, {"error": "invalid_grant"}
            verifier = form.get("code_verifier", "")
            if not (43 <= len(verifier) <= 128) or not hmac.compare_digest(
                    _b64(hashlib.sha256(verifier.encode()).digest()), body["pk"]):
                return 400, {"error": "invalid_grant", "error_description": "pkce"}
            now = self.clock()
            self.used_codes = {k: v for k, v in self.used_codes.items() if v > now}
            if body["j"] in self.used_codes:
                return 400, {"error": "invalid_grant", "error_description": "code_reused"}
            self.used_codes[body["j"]] = body["exp"]
            return 200, self._pair(body["c"], client_id)
        if grant == "refresh_token":
            body = self._open("rt", form.get("refresh_token", ""))
            if not body:
                return 400, {"error": "invalid_grant"}
            if client_id and body["cl"] != hashlib.sha256(client_id.encode()).hexdigest()[:16]:
                return 400, {"error": "invalid_grant"}
            return 200, self._pair(body["c"], client_id)
        return 400, {"error": "unsupported_grant_type"}


async def read_body(receive, limit: int = MAX_FORM) -> bytes:
    chunks, size = [], 0
    while True:
        msg = await receive()
        chunk = msg.get("body", b"")
        size += len(chunk)
        if size > limit:
            raise ValueError("body too large")
        chunks.append(chunk)
        if not msg.get("more_body"):
            return b"".join(chunks)


def parse_form_or_json(raw: bytes, content_type: str) -> dict[str, str]:
    if "json" in content_type:
        data = json.loads(raw or b"{}")
        return data if isinstance(data, dict) else {}
    return dict(parse_qsl(raw.decode("utf-8", "replace"), keep_blank_values=True))
