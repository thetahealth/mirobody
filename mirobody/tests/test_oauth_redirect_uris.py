"""Which redirect targets a client may register, and where /oauth/authorize
sends a browser.

The login page assigns the authorize answer's `location` to
`window.location.href`, and registration stored any string: a client
registered with `javascript:alert(document.domain)//` ran its script in this
origin once a person signed in through its link, and could read the session
token from localStorage (reported 2026-12-21).
"""

from __future__ import annotations

import json

import pytest

pytest.importorskip("fastapi", reason="the server layer needs the [app] extra")

from starlette.applications import Starlette
from starlette.testclient import TestClient

from mirobody.user.auth.oauth_service import OAuthService, _redirect_uri_allowed

XSS = "javascript:alert(document.domain)//"
GOOD = "https://app.example/cb"


class _Validator:
    """Reads a JSON bearer token as its payload; anything else is expired."""

    def verify_token(self, token):
        token = (token or "").removeprefix("Bearer ")
        return (json.loads(token), None) if token.startswith("{") else (None, "Token expired")


def _service():
    svc = OAuthService(token_validator=_Validator())
    return svc, TestClient(Starlette(routes=svc.routes), raise_server_exceptions=False)


def _signed_in(monkeypatch):
    import mirobody.user.user as user_module

    async def active(sub, minted):
        return True

    monkeypatch.setattr(user_module, "is_active_account", active)


def _authorize(client, client_id, redirect_uri, action="allow"):
    form = {"client_id": client_id, "redirect_uri": redirect_uri, "action": action, "state": "s",
            "code_challenge": "c" * 43, "code_challenge_method": "S256"}
    return client.post("/oauth/authorize", data=form, headers={"Authorization": "Bearer " + json.dumps({"sub": "7"})})


# -- the rule ------------------------------------------------------------------


@pytest.mark.parametrize("uri", [
    "https://claude.ai/api/mcp/auth_callback",
    "https://app.example:8443/cb?x=1",
    "http://localhost:8787/callback",
    "http://127.0.0.1:33418/",
    "http://[::1]:3000/cb",
    "HTTP://LOCALHOST/cb",
    # Cursor's fallback when its loopback callback is not used.
    "cursor://anysphere.cursor-mcp/oauth/callback",
    "com.example.app:/oauth2redirect",
])
def test_web_loopback_and_app_redirects_are_allowed(uri):
    assert _redirect_uri_allowed(uri)


@pytest.mark.parametrize("uri", [
    XSS,
    "JavaScript:alert(1)",
    "java\tscript:alert(1)",
    " javascript:alert(1)",
    "data:text/html,<script>alert(1)</script>",
    "vbscript:msgbox(1)",
    "file:///etc/passwd",
    "blob:https://app.example/0b5c",
    "about:blank",
    "http://app.example/cb",
    "http://localhost@evil.example/cb",
    "https:///cb",
    "https://app.example/cb#token",
    "https://app.example\\@evil.example/cb",
    "//evil.example/cb",
    "/cb",
    "http://[::1/cb",
    "",
    None,
    7,
])
def test_script_local_and_plain_http_redirects_are_refused(uri):
    assert not _redirect_uri_allowed(uri)


# -- registration ----------------------------------------------------------------


@pytest.mark.parametrize("uris", [[XSS], [GOOD, XSS], [GOOD, "data:text/html,x"]])
def test_a_registration_naming_a_script_uri_is_refused_and_stores_nothing(uris):
    svc, client = _service()
    answer = client.post("/oauth/register", json={"redirect_uris": uris, "token_endpoint_auth_method": "none"})
    assert answer.status_code == 400
    assert answer.json()["error"] == "invalid_redirect_uri"
    assert svc._clients == {}


def test_a_registration_of_web_loopback_and_app_uris_is_stored():
    svc, client = _service()
    uris = [GOOD, "http://localhost:8787/callback", "cursor://anysphere.cursor-mcp/oauth/callback"]
    answer = client.post("/oauth/register", json={"redirect_uris": uris})
    assert answer.status_code == 201
    assert json.loads(svc._clients[answer.json()["client_id"]]["redirect_uris"]) == uris


# -- authorization -----------------------------------------------------------------


@pytest.mark.parametrize("action", ["allow", "deny"])
def test_a_client_stored_with_a_script_uri_gets_no_location(monkeypatch, action):
    # Stored before registration checked the scheme, so only the authorize
    # step stands between it and the browser; a refusal is sent there too.
    _signed_in(monkeypatch)
    svc, client = _service()
    svc._clients["old"] = {"secret": "s", "redirect_uris": json.dumps([XSS])}
    answer = _authorize(client, "old", XSS, action)
    assert answer.status_code == 400
    assert "location" not in answer.json()
    assert svc._auth_codes == {}


def test_a_registered_https_uri_still_gets_its_code(monkeypatch):
    _signed_in(monkeypatch)
    svc, client = _service()
    svc._clients["app"] = {"secret": "s", "redirect_uris": json.dumps([GOOD])}
    answer = _authorize(client, "app", GOOD)
    assert answer.status_code == 200
    assert answer.json()["location"].startswith(GOOD + "?code=auth_code_")
    assert len(svc._auth_codes) == 1
