"""A provider links by its own auth type, whatever type the request names.

`PlatformManager.link_provider` took the type the client named and checked
the credentials against it first, with four types (token, email, link_token,
api_key) that no provider declares and no provider's `link` reads. A request
naming another type than the provider's was refused for credentials the
provider never asked for; docs/provider-guide.md already said the request's
type decides nothing.
"""

from __future__ import annotations

import asyncio
import inspect

import pytest

pytest.importorskip("sqlalchemy", reason="the collect layer needs the [app] extra")

from mirobody.collect.core import LinkRequest, LinkType
from mirobody.collect.manager import PlatformManager
from mirobody.collect.providers._platform.base import BasePullProvider


def test_the_link_request_carries_no_auth_type():
    assert "auth_type" not in LinkRequest.model_fields
    assert "auth_type" not in inspect.signature(PlatformManager.link_provider).parameters


@pytest.mark.parametrize("auth_type", ["oauth1", "oauth2", None])
def test_the_http_link_request_takes_the_type_the_listing_gave(auth_type):
    """The provider list hands Garmin's client `oauth1`; the HTTP body
    required a type and its enum had no `oauth1`, so sending back what the
    list said, or nothing, was a 422 before the provider was reached."""
    pytest.importorskip("fastapi", reason="the server layer needs the [app] extra")
    from mirobody.server.routers.public_router import LinkProviderRequest

    body = {"provider_slug": "theta_garmin", "platform": "theta"}
    if auth_type is not None:
        body["auth_type"] = auth_type
    assert LinkProviderRequest(**body).provider_slug == "theta_garmin"


def test_every_link_type_is_one_a_provider_or_the_listing_uses():
    assert {member.name for member in LinkType} == {
        "OAUTH1", "OAUTH2", "OAUTH", "PASSWORD", "SERVICE", "PLATFORM", "CUSTOMIZED", "NONE"}


def test_the_manager_hands_the_request_to_the_platform_as_it_came():
    seen = []

    class _Platform:
        name = "theta"

        async def link(self, request):
            seen.append(request)
            return {"provider_slug": request.provider_slug}

    manager = PlatformManager.__new__(PlatformManager)
    manager.get_platform = lambda name: _Platform() if name == "theta" else None
    result = asyncio.run(manager.link_provider("7", "theta_acme", "theta", {"token": ""}, {"return_url": "x"}))
    assert result == {"provider_slug": "theta_acme"}
    assert seen[0].credentials == {"token": ""} and seen[0].options == {"return_url": "x"}
    with pytest.raises(ValueError, match="not found"):
        asyncio.run(manager.link_provider("7", "theta_acme", "elsewhere", {}))


class _Stored(Exception):
    """Raised by the fake store so a link stops where it would write."""


def _provider(auth_type: LinkType) -> BasePullProvider:
    class _Provider(BasePullProvider):
        info = type("Info", (), {"auth_type": auth_type, "slug": "theta_acme"})()

        async def format_data(self, fmt_input): ...
        async def pull_from_vendor_api(self, credentials, days): ...

    provider = _Provider.__new__(_Provider)

    class _Store:
        Credentials = dict

        async def save_user_theta_provider(self, *args):
            raise _Stored

    provider.db_service = _Store()
    return provider


def _link(provider: BasePullProvider, credentials: dict):
    return asyncio.run(provider.link(LinkRequest(user_id="7", provider_slug="theta_acme", platform="theta",
                                                 credentials=credentials)))


def test_a_password_provider_asks_for_a_username_and_a_password():
    with pytest.raises(ValueError, match="username and password"):
        _link(_provider(LinkType.PASSWORD), {"username": "a"})
    with pytest.raises(_Stored):
        _link(_provider(LinkType.PASSWORD), {"username": "a", "password": "b"})


def test_a_customized_provider_asks_for_connect_info_and_nothing_else():
    with pytest.raises(ValueError, match="connect_info"):
        _link(_provider(LinkType.CUSTOMIZED), {"username": "a", "password": "b"})
    with pytest.raises(_Stored):
        _link(_provider(LinkType.CUSTOMIZED), {"connect_info": {"host": "h"}})
