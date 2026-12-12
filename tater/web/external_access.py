"""Credential boundary for extension APIs served through the main WebUI port."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any, Callable

from fastapi import HTTPException, Request


_SHARED_KEY_CHAT_ROUTES = {
    ("homekit_portal", "POST", "tater-homekit/v1/message"): "Siri",
    ("xbmc_portal", "POST", "tater-xbmc/v1/message"): "Xbox",
}
_KEY_REQUIRED_ROUTES = {
    *_SHARED_KEY_CHAT_ROUTES,
    ("xbmc_portal", "GET", "tater-xbmc/v1/weather"),
    ("xbmc_portal", "POST", "tater-xbmc/v1/tts.wav"),
}
_PUBLIC_XBOX_ROUTES = {"tater-xbmc/v1/health", "tater-xbmc/v1/skin/latest", "tater-xbmc/v1/skin/latest.zip"}


def scope_shared_portal_chat(request: Request, payload: Any) -> Any:
    label = getattr(request.state, "shared_portal_chat", "")
    if not label or not isinstance(payload, dict):
        return payload
    session = str(payload.get("session_id") or "default")
    conversation = hashlib.sha256(session.encode("utf-8")).hexdigest()
    # The shared key identifies the Portal. A session label only groups turns.
    return {
        **payload,
        "session_id": f"authenticated-v2-{conversation}",
        "user_id": "authenticated-service",
        "device_id": "authenticated-service",
        "user": label,
        "username": label,
    }


def require_portal_access(
    request: Request, *, portal_key: str, surface: str, route: str,
    redis_client, require_webui: Callable[[Request], None],
) -> None:
    """Check access before importing or invoking a Portal on an external call.

    Sensitive legacy routes always require their Portal key. Public Xbox
    compatibility routes serve health or fixed release assets.
    """
    # Xbox's background-video client has never sent API credentials. This is
    # a fixed public release asset, not a control or a user media download.
    if (
        portal_key == "xbmc_portal" and surface == "api"
        and request.method.upper() == "GET"
        and route.strip("/") == "tater-xbmc/v1/bgvideo.avi"
    ):
        return
    route_id = (portal_key, request.method.upper(), route.strip("/")) if surface == "api" else None
    try:
        settings = redis_client.hgetall(f"{portal_key}_settings") or {}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Portal authentication is unavailable.") from exc
    expected = str(settings.get("API_AUTH_KEY") or "").strip()
    if not expected and portal_key == "homekit_portal":
        expected = str(settings.get("AUTH_TOKEN") or "").strip()
    enabled_flag = str(settings.get("API_AUTH_ENABLED") or "").strip().lower()
    enabled = enabled_flag in {"true", "1", "yes", "on"} if enabled_flag else bool(expected)
    if enabled or route_id in _KEY_REQUIRED_ROUTES:
        if not expected:
            raise HTTPException(status_code=503, detail="Set an API key in this Portal’s Tater settings before connecting a client.")
        supplied = str(request.headers.get("x-tater-token") or "").strip()
        if not supplied or not hmac.compare_digest(supplied.encode(), expected.encode()):
            raise HTTPException(status_code=401, detail="Invalid Portal API token.")
        if route_id in _SHARED_KEY_CHAT_ROUTES:
            request.state.shared_portal_chat = _SHARED_KEY_CHAT_ROUTES[route_id]
        return
    if route_id and route_id[:2] == ("xbmc_portal", "GET") and route_id[2] in _PUBLIC_XBOX_ROUTES:
        return
    require_webui(request)
