"""Explicit, authenticated access to the raw satellite command HTTP endpoint."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any

from fastapi import HTTPException


SETTINGS_KEY = "tater:satellite_command_api"
# Older enable flags cannot carry access across this security update. Only an
# explicit save using this revision's field opts in; later restarts preserve it.
ENABLED_FIELD = "enabled_security_v1"
KEY_HASH_FIELD = "key_sha256"
ENABLED_SETTING = "satellite_command_api_enabled"
KEY_SETTING = "satellite_command_api_key"


def _client(redis_client: Any = None) -> Any:
    if redis_client is None:
        from tater.llm.runtime import redis_client
    return redis_client


def _text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value or "").strip()


def _load(redis_client: Any = None) -> dict[str, str]:
    try:
        raw = _client(redis_client).hgetall(SETTINGS_KEY) or {}
        return {_text(key): _text(value) for key, value in raw.items()}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Satellite developer access settings are unavailable.") from exc


def public_settings(redis_client: Any = None) -> dict[str, bool]:
    stored = _load(redis_client)
    return {
        ENABLED_SETTING: stored.get(ENABLED_FIELD) == "true",
        "satellite_command_api_key_set": bool(stored.get(KEY_HASH_FIELD)),
    }


def save_settings(updates: dict[str, Any], redis_client: Any = None) -> None:
    """Called only after the WebUI has authenticated the settings change."""
    stored = _load(redis_client)
    enabled = bool(updates.get(ENABLED_SETTING, stored.get(ENABLED_FIELD) == "true"))
    token = _text(updates.get(KEY_SETTING))
    key_hash = stored.get(KEY_HASH_FIELD, "")
    mapping = {}
    if token:
        if not 32 <= len(token) <= 256 or not token.isascii() or not token.isprintable():
            raise HTTPException(status_code=400, detail="Use a developer key with 32 to 256 printable ASCII characters.")
        key_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
        mapping[KEY_HASH_FIELD] = key_hash
    if enabled and not key_hash:
        raise HTTPException(status_code=400, detail="Save a developer key before enabling satellite commands.")
    if ENABLED_SETTING in updates:
        mapping[ENABLED_FIELD] = "true" if enabled else "false"
    if mapping:
        try:
            _client(redis_client).hset(SETTINGS_KEY, mapping=mapping)
        except Exception as exc:
            raise HTTPException(status_code=503, detail="Satellite developer access settings could not be saved.") from exc


def require_command_access(token: str | None, redis_client: Any = None) -> None:
    stored = _load(redis_client)
    if stored.get(ENABLED_FIELD) != "true":
        raise HTTPException(status_code=404, detail="Satellite developer command API is disabled.")
    expected = stored.get(KEY_HASH_FIELD, "")
    if len(expected) != 64 or any(char not in "0123456789abcdef" for char in expected):
        raise HTTPException(status_code=503, detail="Satellite developer access has no valid key configured.")
    supplied = _text(token)
    if not supplied or len(supplied) > 256 or not hmac.compare_digest(
        hashlib.sha256(supplied.encode("utf-8")).hexdigest(), expected
    ):
        raise HTTPException(status_code=401, detail="Invalid or missing satellite developer key in X-Tater-Token.")
