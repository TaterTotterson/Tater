"""Credential boundary for extension APIs served through the main WebUI port."""

from __future__ import annotations

import hmac
from typing import Callable

from fastapi import HTTPException, Request


# These clients predate required WebUI login and can be configured without a
# token. Preserve their actual endpoints, rather than exposing an entire app
# (including its docs and any future management routes) anonymously.
_LEGACY_PORTAL_ROUTES = {
    "homekit_portal": {("POST", "tater-homekit/v1/message")},
    "xbmc_portal": {
        ("GET", "tater-xbmc/v1/health"),
        ("GET", "tater-xbmc/v1/weather"),
        ("GET", "tater-xbmc/v1/skin/latest"),
        ("GET", "tater-xbmc/v1/skin/latest.zip"),
        ("GET", "tater-xbmc/v1/bgvideo.avi"),
        ("POST", "tater-xbmc/v1/tts.wav"),
        ("POST", "tater-xbmc/v1/message"),
    },
}


def require_portal_access(
    request: Request, *, portal_key: str, surface: str, route: str,
    redis_client, require_webui: Callable[[Request], None],
) -> None:
    """Check access before importing or invoking a Portal on an external call.

    A configured Portal token protects proxied controls, even if an
    individual handler forgets its check. Legacy tokenless clients retain only
    the explicitly audited API routes above. Other interfaces need WebUI login.
    """
    # Xbox's background-video client has never sent API credentials. This is
    # a fixed public release asset, not a control or a user media download.
    if (
        portal_key == "xbmc_portal" and surface == "api"
        and request.method.upper() == "GET"
        and route.strip("/") == "tater-xbmc/v1/bgvideo.avi"
    ):
        return
    try:
        settings = redis_client.hgetall(f"{portal_key}_settings") or {}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Portal authentication is unavailable.") from exc
    expected = str(settings.get("API_AUTH_KEY") or "").strip()
    if not expected and portal_key == "homekit_portal":
        expected = str(settings.get("AUTH_TOKEN") or "").strip()
    enabled_flag = str(settings.get("API_AUTH_ENABLED") or "").strip().lower()
    enabled = enabled_flag in {"true", "1", "yes", "on"} if enabled_flag else bool(expected)
    if enabled:
        if not expected:
            raise HTTPException(status_code=503, detail="Portal API authentication needs a configured key.")
        supplied = str(request.headers.get("x-tater-token") or "").strip()
        if not supplied or not hmac.compare_digest(supplied.encode(), expected.encode()):
            raise HTTPException(status_code=401, detail="Invalid Portal API token.")
        return
    legacy_routes = _LEGACY_PORTAL_ROUTES.get(portal_key, set())
    if surface == "api" and (request.method.upper(), route.strip("/")) in legacy_routes:
        return
    require_webui(request)
