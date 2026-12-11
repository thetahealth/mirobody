"""The OAuth token endpoint, every way a grant is refused or answered.

`OAuthService.token_handler` mints the tokens an MCP client reads a person's
record with, and nothing tested it. These cases go through a real Starlette
app, once with the in-process code store and once with a shared one, with a
token validator that writes what it was asked to mint into the token.
"""

from __future__ import annotations

import base64
import hashlib
import json
import time

import pytest

pytest.importorskip("fastapi", reason="the server layer needs the [app] extra")

from starlette.applications import Starlette
from starlette.testclient import TestClient

from mirobody.user.auth.jwt import REFRESH_TOKEN_TYPE
from mirobody.user.auth.oauth_service import OAuthService

VERIFIER = "v" * 43
CHALLENGE = base64.urlsafe_b64encode(hashlib.sha256(VERIFIER.encode()).digest()).rstrip(b"=").decode()
OURS = "http://testserver/mcp"


class _Validator:
    """Mints `access|<user>|<client>|<scope>|<claims>`; reads a JSON token as
    its payload and anything else as expired."""

    def get_expires_in(self):
        return 3600

    async def generate_tokens(self, user_id, email, kind, client_id="", scope="", gen_claims_func=None):
        if user_id == "mint-fails":
            return None, None, "cannot mint"
        if user_id == "mint-empty":
            return "", "", None
        claims = json.dumps(gen_claims_func(user_id, email), sort_keys=True)
        return f"access|{user_id}|{client_id}|{scope}|{claims}", f"refresh|{user_id}", None

    def verify_token(self, token):
        if token == "boom":
            raise RuntimeError("validator down")
        return (json.loads(token), None) if token.startswith("{") else (None, "Token expired")


class _SharedStore:
    def __init__(self, codes):
        self.codes = codes

    async def take_hash(self, key):
        if key.endswith("raises"):
            raise ConnectionError("store down")
        return self.codes.pop(key, {})


def _code(**over):
    record = {"user_id": "7", "client_id": "c1", "expires_at": str(int(time.time()) + 600), "scope": "mcp:read",
              "redirect_uri": "https://app/cb", "code_challenge": CHALLENGE, "resource": "", "aal": ""}
    record.update(over)
    return {key: value for key, value in record.items() if value is not None}


def _codes():
    return {
        "good": _code(), "expired": _code(expires_at="1"), "bad-expiry": _code(expires_at="soon"),
        "other-client": _code(client_id="c2"), "no-redirect": _code(redirect_uri=""), "no-pkce": _code(code_challenge=""),
        "no-user": _code(user_id=""), "mint-fails": _code(user_id="mint-fails"), "aal2": _code(aal="2"),
        "no-scope": _code(scope=None), "resource-other": _code(resource="https://elsewhere/mcp"),
        "resource-ours": _code(resource=OURS),
    }


def _refresh(**over):
    payload = {"sub": "7", "token_type": REFRESH_TOKEN_TYPE, "client_id": "c1", "scope": "mcp:read",
               "iat": int(time.time())}
    payload.update(over)
    return json.dumps({key: value for key, value in payload.items() if value is not None})


def _basic(value):
    return {"Authorization": "Basic " + base64.b64encode(value.encode()).decode()}


@pytest.fixture(params=["in-process", "shared"])
def client(request, monkeypatch):
    import mirobody.user.user as user_module

    async def active(sub, minted):
        return sub != "closed"

    monkeypatch.setattr(user_module, "is_active_account", active)
    store = _SharedStore({}) if request.param == "shared" else None
    svc = OAuthService(token_validator=_Validator(), ephemeral=store)
    if store:
        store.codes = {svc._auth_code_keyprefix + name: record for name, record in _codes().items()}
    else:
        svc._auth_codes = _codes()
    return TestClient(Starlette(routes=svc.routes), raise_server_exceptions=False)


CODE = {"grant_type": "authorization_code", "client_id": "c1", "redirect_uri": "https://app/cb",
        "code_verifier": VERIFIER}
NO_CLIENT = {key: value for key, value in CODE.items() if key != "client_id"}
REFRESH = {"grant_type": "refresh_token", "client_id": "c1"}
INVALID_CODE = (400, "invalid_grant", "Authorization code is invalid, expired or already used.")
NOT_A_REFRESH = (401, "expired_token", "Not a refresh token issued to this client.")
NO_CLIENT_AUTH = (401, "invalid_client", "Client authentication failed.")
WRONG_TARGET = (400, "invalid_target", "resource is not this server's MCP endpoint.")


@pytest.mark.parametrize("form, headers, answer", [
    ({}, {}, (400, "unsupported_grant_type", "Grant type '' is not supported.")),
    ({"grant_type": "password"}, {}, (400, "unsupported_grant_type", "Grant type 'password' is not supported.")),
    ({**CODE}, {}, INVALID_CODE),
    ({**CODE, "code": "nope"}, {}, INVALID_CODE),
    ({**CODE, "code": "expired"}, {}, INVALID_CODE),
    ({**CODE, "code": "bad-expiry"}, {}, INVALID_CODE),
    ({**CODE, "code": "good", "client_id": ""}, {}, NO_CLIENT_AUTH),
    ({**NO_CLIENT, "code": "good"}, {"Authorization": "Basic !!!"}, NO_CLIENT_AUTH),
    ({**NO_CLIENT, "code": "good"}, _basic("c1"), NO_CLIENT_AUTH),
    ({**CODE, "code": "other-client"}, {}, (400, "invalid_grant", "Client ID mismatch.")),
    ({**CODE, "code": "good", "redirect_uri": "https://evil/cb"}, {},
     (400, "invalid_grant", "redirect_uri does not match the authorization request.")),
    ({**CODE, "code": "good", "code_verifier": "x" * 43}, {},
     (400, "invalid_grant", "code_verifier does not match the code_challenge.")),
    ({**CODE, "code": "resource-other"}, {}, WRONG_TARGET),
    ({**CODE, "code": "good", "resource": "https://elsewhere/mcp"}, {}, WRONG_TARGET),
    ({**CODE, "code": "no-user"}, {}, (500, "server_error", "User information not found.")),
    ({**CODE, "code": "mint-fails"}, {}, (500, "server_error", "cannot mint")),
    ({**REFRESH, "client_id": "", "refresh_token": _refresh()}, {},
     (401, "invalid_client", "Client authentication required.")),
    ({**REFRESH}, {}, (400, "invalid_request", "Refresh token required.")),
    ({**REFRESH, "refresh_token": "stale"}, {}, (401, "expired_token", "Token expired")),
    ({**REFRESH, "refresh_token": _refresh(token_type="access")}, {}, NOT_A_REFRESH),
    ({**REFRESH, "refresh_token": _refresh(client_id="c2")}, {}, NOT_A_REFRESH),
    ({**REFRESH, "refresh_token": _refresh(sub=None)}, {}, NOT_A_REFRESH),
    ({**REFRESH, "refresh_token": _refresh(sub="closed")}, {}, (400, "invalid_grant", "This session was signed out.")),
    ({**REFRESH, "refresh_token": _refresh(sub="mint-fails")}, {}, (500, "server_error", "cannot mint")),
    ({**REFRESH, "refresh_token": _refresh(sub="mint-empty")}, {}, (401, "invalid_grant", "Invalid refresh token.")),
    ({**REFRESH, "refresh_token": "boom"}, {}, (500, "server_error", "The token request failed.")),
])
def test_a_grant_is_refused_with_the_error_rfc_6749_names(client, form, headers, answer):
    response = client.post("/oauth/token", data=form, headers=headers)
    body = response.json()
    assert (response.status_code, body["error"], body["error_description"]) == answer


@pytest.mark.parametrize("form, headers, scope, claims", [
    ({**CODE, "code": "good"}, {}, "mcp:read", {"aud": OURS}),
    ({**CODE, "code": "no-redirect", "redirect_uri": ""}, {}, "mcp:read", {"aud": OURS}),
    ({**CODE, "code": "no-pkce", "code_verifier": ""}, {}, "mcp:read", {"aud": OURS}),
    ({**CODE, "code": "resource-ours"}, {}, "mcp:read", {"aud": OURS}),
    ({**CODE, "code": "no-scope"}, {}, "mcp:read mcp:write", {"aud": OURS}),
    ({**NO_CLIENT, "code": "aal2"}, _basic("c1:secret"), "mcp:read", {"aal": 2, "aud": OURS}),
    ({**REFRESH, "refresh_token": _refresh()}, {}, "mcp:read", {"aud": OURS}),
    ({**REFRESH, "refresh_token": _refresh(aal=2)}, {}, "mcp:read", {"aal": 2, "aud": OURS}),
    ({**REFRESH, "refresh_token": _refresh(scope="")}, {}, "mcp:read mcp:write", {"aud": OURS}),
    ({**REFRESH, "refresh_token": _refresh(scope=None)}, {}, "mcp:read mcp:write", {"aud": OURS}),
    ({"grant_type": "refresh_token", "refresh_token": _refresh()}, _basic("c1:s"), "mcp:read", {"aud": OURS}),
])
def test_a_grant_mints_a_token_for_this_servers_mcp_endpoint(client, form, headers, scope, claims):
    response = client.post("/oauth/token", data=form, headers=headers)
    body = response.json()
    assert response.status_code == 200
    assert (body["token_type"], body["expires_in"], body["scope"]) == ("Bearer", 3600, scope)
    minted = body["access_token"].split("|")
    assert (minted[1], minted[2], body["refresh_token"]) == ("7", "c1", "refresh|7")
    assert json.loads(minted[4]) == claims


def test_a_code_is_redeemed_once(client):
    assert client.post("/oauth/token", data={**CODE, "code": "good"}).status_code == 200
    body = client.post("/oauth/token", data={**CODE, "code": "good"}).json()
    assert (body["error"], body["error_description"]) == INVALID_CODE[1:]


def test_a_shared_store_that_cannot_be_read_redeems_nothing(monkeypatch):
    svc = OAuthService(token_validator=_Validator(), ephemeral=_SharedStore({}))
    client = TestClient(Starlette(routes=svc.routes), raise_server_exceptions=False)
    response = client.post("/oauth/token", data={**CODE, "code": "raises"})
    assert (response.status_code, response.json()["error"]) == (400, "invalid_grant")
