from __future__ import annotations

from tater._compat import expose_legacy as _expose_legacy
_expose_legacy(__name__)


import base64
import binascii
import contextlib
import json
import re
import time
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from tater.identity import faces as face_identity
from tater.extensions.kernel import normalize_platform


PEOPLE_STORE_KEY = "tater:people:v1"
TATER_OPEN_WEBUI_IDENTITIES_KEY = "tater:tater_open_webui:identities:v1"
DISCOVERY_MAX_KEYS = 200
DISCOVERY_MAX_ROWS_PER_KEY = 200
PERSON_INSTRUCTIONS_MAX_CHARS = 2000
FACE_IDENTITIES_KEY = face_identity.SHARED_IDENTITIES_KEY
INTEGRATION_RUNTIME_EVENTS_KEY = "tater:integration_runtime:events"
PEOPLE_FACE_EVENT_SCAN_LIMIT = 1000
PEOPLE_FACE_UPLOAD_MAX_BYTES = 8 * 1024 * 1024
PORTAL_HISTORY_PATTERNS_BY_PLATFORM = {
    "discord": (
        "tater:channel:*:history",
        "tater:discord:*:history",
    ),
    "telegram": ("tater:telegram:*:history",),
    "matrix": ("tater:matrix:*:history",),
    "irc": ("tater:irc:*:history",),
    "meshtastic": ("tater:meshtastic:*:history",),
    "homekit": ("tater:homekit:session:*:history",),
    "xbmc": ("tater:xbmc:session:*:history",),
    "macos": ("tater:macos:session:*:history",),
    "little_spud": ("tater:little_spud:*:history",),
}


def _portal_history_patterns() -> Tuple[str, ...]:
    patterns: List[str] = []
    for group in PORTAL_HISTORY_PATTERNS_BY_PLATFORM.values():
        patterns.extend(group)
    return tuple(patterns)


def _text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        with contextlib.suppress(Exception):
            return value.decode("utf-8", errors="replace").strip()
    return str(value or "").strip()


def _norm(value: Any) -> str:
    return re.sub(r"\s+", " ", _text(value)).strip().casefold()


def _person_id() -> str:
    return f"person_{uuid.uuid4().hex[:12]}"


def _now() -> float:
    return time.time()


def _decode_face_upload(value: Any) -> Tuple[bytes, str, str]:
    upload = value if isinstance(value, dict) else {}
    filename = _text(upload.get("filename"))[:160] or "face-photo.jpg"
    content_type = _text(upload.get("content_type")).lower().split(";", 1)[0]
    if content_type and content_type not in {"image/jpeg", "image/jpg", "image/png", "image/webp"}:
        raise ValueError("Choose a JPEG, PNG, or WebP face photo.")
    encoded = _text(upload.get("data_b64"))
    if not encoded:
        raise ValueError("Choose a face photo or take one with the camera first.")
    if len(encoded) > ((PEOPLE_FACE_UPLOAD_MAX_BYTES + 2) // 3) * 4 + 8:
        raise ValueError("The face photo must be 8 MB or smaller.")
    try:
        image_bytes = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError("The selected face photo could not be read.") from exc
    if not image_bytes:
        raise ValueError("The selected face photo is empty.")
    if len(image_bytes) > PEOPLE_FACE_UPLOAD_MAX_BYTES:
        raise ValueError("The face photo must be 8 MB or smaller.")
    return image_bytes, filename, content_type or "image/jpeg"


def _platform(value: Any) -> str:
    token = normalize_platform(_text(value))
    return token or _text(value).lower() or "unknown"


def _alias_key(platform: Any, external_id: Any) -> str:
    return f"{_platform(platform)}:{_text(external_id)}"


def _little_spud_alias_from_origin(origin: Dict[str, Any]) -> Optional[Dict[str, str]]:
    source = origin if isinstance(origin, dict) else {}
    user_name = _text(source.get("user") or source.get("user_name"))
    device_name = _text(source.get("device_name") or source.get("device") or source.get("device_id"))
    external_id = _text(source.get("user_id") or source.get("alias_id") or source.get("external_id"))
    if not external_id and (user_name or device_name):
        external_id = f"{user_name or 'User'}:{device_name or 'Little Spud'}"
    if not external_id:
        return None

    label = _text(source.get("display_name") or source.get("username"))
    if not label and user_name and device_name:
        label = f"{user_name} on {device_name}"
    return {
        "platform": "little_spud",
        "external_id": external_id,
        "label": label or external_id,
        "kind": "portal_user",
    }


def _default_store() -> Dict[str, Any]:
    return {
        "version": 1,
        "settings": {},
        "people": [],
    }


def _client(redis_client: Any = None) -> Any:
    if redis_client is not None:
        return redis_client
    from tater.llm.runtime import redis_client as shared_redis

    return shared_redis


def tater_open_webui_external_id(node_id: Any, user_id: Any) -> str:
    """Return the stable People alias for one WebUI account on one linked installation."""
    resolved_node_id = _text(node_id)
    resolved_user_id = _text(user_id)
    if not resolved_node_id or not resolved_user_id:
        raise ValueError("node_id and user_id are required")
    return f"{resolved_node_id}:{resolved_user_id}"


def tater_open_webui_origin(
    *,
    node_id: Any,
    node_name: Any,
    user_id: Any,
    user_name: Any,
    session_id: Any = "",
) -> Dict[str, Any]:
    external_id = tater_open_webui_external_id(node_id, user_id)
    label = _text(user_name) or _text(user_id)
    return {
        "platform": "tater_open_webui",
        "user": label,
        "username": label,
        "display_name": label,
        "user_id": external_id,
        "external_id": external_id,
        "webui_user_id": _text(user_id),
        "node_id": _text(node_id),
        "device_name": _text(node_name) or "Tater Open WebUI",
        **({"session_id": _text(session_id)} if _text(session_id) else {}),
    }


def register_tater_open_webui_identity(
    *,
    node_id: Any,
    node_name: Any,
    user_id: Any,
    user_name: Any,
    redis_client: Any = None,
) -> Dict[str, Any]:
    """Record an authenticated WebUI account so it can be linked in Settings > People."""
    client = _client(redis_client)
    external_id = tater_open_webui_external_id(node_id, user_id)
    now = _now()
    existing: Dict[str, Any] = {}
    with contextlib.suppress(Exception):
        raw = client.hget(TATER_OPEN_WEBUI_IDENTITIES_KEY, external_id)
        parsed = json.loads(_text(raw)) if raw else {}
        if isinstance(parsed, dict):
            existing = parsed
    label = _text(user_name) or _text(user_id)
    row = {
        "platform": "tater_open_webui",
        "external_id": external_id,
        "label": label,
        "kind": "webui_user",
        "source": f"Tater Open WebUI · {_text(node_name) or 'Linked installation'}",
        "node_id": _text(node_id),
        "node_name": _text(node_name) or "Tater Open WebUI",
        "webui_user_id": _text(user_id),
        "first_seen": float(existing.get("first_seen") or now),
        "last_seen": now,
        "last_updated": now,
        "forgettable": True,
    }
    client.hset(TATER_OPEN_WEBUI_IDENTITIES_KEY, external_id, json.dumps(row, ensure_ascii=False))
    return row


def tater_open_webui_identity_status(
    *,
    node_id: Any,
    node_name: Any,
    user_id: Any,
    user_name: Any,
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    external_id = tater_open_webui_external_id(node_id, user_id)
    raw = None
    with contextlib.suppress(Exception):
        raw = client.hget(TATER_OPEN_WEBUI_IDENTITIES_KEY, external_id)
    registered = bool(raw)
    origin = tater_open_webui_origin(
        node_id=node_id,
        node_name=node_name,
        user_id=user_id,
        user_name=user_name,
    )
    resolution = resolve_person(platform="tater_open_webui", origin=origin, redis_client=client)
    person_id = _text(resolution.get("person_id") or resolution.get("master_user_id"))
    return {
        "registered": registered,
        "linked": bool(resolution.get("matched")),
        "identity": {
            "platform": "tater_open_webui",
            "external_id": external_id,
            "label": _text(user_name) or _text(user_id),
            "node_id": _text(node_id),
            "node_name": _text(node_name) or "Tater Open WebUI",
        },
        "person": {
            "id": person_id,
            "name": _text(resolution.get("display_name")),
            "is_admin": bool(person_id and person_is_admin(person_id, client)),
        } if person_id else None,
    }


def _normalize_alias(row: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(row, dict):
        return None
    platform = _platform(row.get("platform"))
    external_id = _text(row.get("external_id") or row.get("id") or row.get("user_id"))
    if not platform or not external_id:
        return None
    label = _text(row.get("label") or row.get("display_name") or row.get("name") or external_id)
    return {
        "platform": platform,
        "external_id": external_id,
        "label": label or external_id,
        "kind": _text(row.get("kind") or "user"),
        "created_ts": float(row.get("created_ts") or _now()),
        "updated_ts": float(row.get("updated_ts") or row.get("created_ts") or _now()),
    }


def _normalize_person(row: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(row, dict):
        return None
    person_id = _text(row.get("id") or row.get("person_id")) or _person_id()
    display_name = _text(row.get("display_name") or row.get("name")) or "Person"
    instructions = _text(row.get("instructions"))
    if not instructions:
        instructions = _text(row.get("notes"))
    instructions = instructions[:PERSON_INSTRUCTIONS_MAX_CHARS]
    aliases: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for raw_alias in list(row.get("aliases") or []):
        alias = _normalize_alias(raw_alias)
        if not alias:
            continue
        key = _alias_key(alias.get("platform"), alias.get("external_id"))
        if key in seen:
            continue
        seen.add(key)
        aliases.append(alias)
    return {
        "id": person_id,
        "display_name": display_name,
        "is_admin": _as_bool(row.get("is_admin"), False),
        "instructions": instructions,
        "created_ts": float(row.get("created_ts") or _now()),
        "updated_ts": float(row.get("updated_ts") or row.get("created_ts") or _now()),
        "aliases": aliases,
    }


def _normalize_store(data: Any) -> Dict[str, Any]:
    source = data if isinstance(data, dict) else {}
    settings = source.get("settings") if isinstance(source.get("settings"), dict) else {}
    people: List[Dict[str, Any]] = []
    seen_people: set[str] = set()
    seen_aliases: set[str] = set()
    for raw_person in list(source.get("people") or []):
        person = _normalize_person(raw_person)
        if not person:
            continue
        if person["id"] in seen_people:
            person["id"] = _person_id()
        seen_people.add(person["id"])
        unique_aliases = []
        for alias in list(person.get("aliases") or []):
            key = _alias_key(alias.get("platform"), alias.get("external_id"))
            if key in seen_aliases:
                continue
            seen_aliases.add(key)
            unique_aliases.append(alias)
        person["aliases"] = unique_aliases
        people.append(person)
    return {
        "version": 1,
        "settings": {},
        "people": sorted(people, key=lambda item: _text(item.get("display_name")).lower()),
    }


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    token = _text(value).lower()
    if token in {"1", "true", "yes", "on", "enabled"}:
        return True
    if token in {"0", "false", "no", "off", "disabled"}:
        return False
    return bool(default)


def load_store(redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    raw = None
    with contextlib.suppress(Exception):
        raw = client.get(PEOPLE_STORE_KEY)
    if raw:
        with contextlib.suppress(Exception):
            return _normalize_store(json.loads(raw))
    return _default_store()


def save_store(data: Dict[str, Any], redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    normalized = _normalize_store(data)
    from tater.identity.accounts import guard_people_store
    with guard_people_store(client, normalized):
        client.set(PEOPLE_STORE_KEY, json.dumps(normalized, ensure_ascii=False))
    return normalized


def settings(redis_client: Any = None) -> Dict[str, Any]:
    return dict(load_store(redis_client).get("settings") or {})


def alias_candidates_from_origin(platform: str, origin: Optional[Dict[str, Any]]) -> List[Dict[str, str]]:
    source = origin if isinstance(origin, dict) else {}
    normalized_platform = _platform(platform or source.get("platform"))
    if normalized_platform in {"homekit", "xbmc"}:
        return []
    out: List[Dict[str, str]] = []
    seen: set[str] = set()

    def add(alias_platform: str, external_id: Any, label: Any = "", kind: str = "user") -> None:
        alias_platform = _platform(alias_platform)
        external = _text(external_id)
        if not alias_platform or not external:
            return
        key = _alias_key(alias_platform, external)
        if key in seen:
            return
        seen.add(key)
        out.append(
            {
                "platform": alias_platform,
                "external_id": external,
                "label": _text(label) or external,
                "kind": _text(kind) or "user",
            }
        )

    if _text(source.get("master_user_id")):
        add("people", source.get("master_user_id"), source.get("person_name") or source.get("display_name"), "master")

    speaker_id = _text(source.get("speaker_id"))
    if speaker_id:
        add("voice_core", speaker_id, source.get("speaker_name") or speaker_id, "speaker_id")

    if normalized_platform in {"homeassistant", "voice_core"} and speaker_id:
        add("voice_core", speaker_id, source.get("speaker_name") or speaker_id, "speaker_id")

    if normalized_platform == "little_spud":
        node_id = _text(source.get("node_id"))
        if node_id:
            add(
                "little_spud",
                f"spud_link:{node_id}",
                source.get("device_name") or source.get("node_name") or node_id,
                "paired_app",
            )
        little_spud_alias = _little_spud_alias_from_origin(source)
        if little_spud_alias:
            add(
                little_spud_alias.get("platform", "little_spud"),
                little_spud_alias.get("external_id"),
                little_spud_alias.get("label"),
                little_spud_alias.get("kind") or "portal_user",
            )
        return out

    key_groups = {
        "discord": ("user_id", "author_id", "sender_id", "dm_user_id"),
        "telegram": ("user_id", "sender_id", "from_id"),
        "matrix": ("user_id", "sender_id", "sender", "user"),
        "meshtastic": ("user_id", "node_id", "from_id", "sender_id"),
        "irc": ("user", "nick", "username"),
        "webui": ("user_id", "username", "user"),
    }
    for key in key_groups.get(normalized_platform, ("user_id", "author_id", "sender_id", "username", "user")):
        value = _text(source.get(key))
        if value:
            add(normalized_platform, value, source.get("display_name") or source.get("username") or source.get("user") or value)

    return out


def resolve_person(
    *,
    platform: str,
    origin: Optional[Dict[str, Any]],
    redis_client: Any = None,
) -> Dict[str, Any]:
    store = load_store(redis_client)
    candidates = alias_candidates_from_origin(platform, origin)
    people = list(store.get("people") or [])

    # Runtime identity providers stamp these fields only after authenticating a
    # person. Resolve them against the People store before trying portal aliases
    # so an authenticated identity is not discarded merely because it has no
    # speaker or platform alias yet.
    source = origin if isinstance(origin, dict) else {}
    people_by_id = {
        _text(person.get("id")): person
        for person in people
        if _text(person.get("id"))
    }
    for identity_field in ("person_id", "master_user_id"):
        trusted_person_id = _text(source.get(identity_field))
        person = people_by_id.get(trusted_person_id)
        if person:
            return {
                "matched": True,
                "match_type": identity_field,
                "master_user_id": _text(person.get("id")),
                "person_id": _text(person.get("id")),
                "display_name": _text(person.get("display_name")),
                "instructions": _text(person.get("instructions"))[:PERSON_INSTRUCTIONS_MAX_CHARS],
                "candidate_aliases": candidates,
            }

    alias_index: Dict[str, Tuple[Dict[str, Any], Dict[str, Any]]] = {}
    for person in people:
        for alias in list(person.get("aliases") or []):
            alias_index[_alias_key(alias.get("platform"), alias.get("external_id"))] = (person, alias)

    for candidate in candidates:
        match = alias_index.get(_alias_key(candidate.get("platform"), candidate.get("external_id")))
        if match:
            person, alias = match
            return {
                "matched": True,
                "match_type": "alias",
                "master_user_id": _text(person.get("id")),
                "person_id": _text(person.get("id")),
                "display_name": _text(person.get("display_name")),
                "instructions": _text(person.get("instructions"))[:PERSON_INSTRUCTIONS_MAX_CHARS],
                "alias": dict(alias),
                "candidate_aliases": candidates,
            }

    return {"matched": False, "candidate_aliases": candidates}


def apply_resolution_to_origin(
    *,
    platform: str,
    origin: Dict[str, Any],
    redis_client: Any = None,
) -> Dict[str, Any]:
    resolved = resolve_person(platform=platform, origin=origin, redis_client=redis_client)
    if bool(resolved.get("matched")):
        origin["master_user_id"] = _text(resolved.get("master_user_id"))
        origin["person_id"] = _text(resolved.get("person_id") or resolved.get("master_user_id"))
        origin["person_name"] = _text(resolved.get("display_name"))
        instructions = _text(resolved.get("instructions"))
        if instructions:
            origin["person_instructions"] = instructions[:PERSON_INSTRUCTIONS_MAX_CHARS]
        else:
            origin.pop("person_instructions", None)
    else:
        for key in ("master_user_id", "person_id", "person_name", "person_instructions"):
            origin.pop(key, None)
    origin["people_resolution"] = resolved
    return resolved


def person_instruction_prompt_from_origin(origin: Optional[Dict[str, Any]]) -> str:
    source = origin if isinstance(origin, dict) else {}
    resolved = source.get("people_resolution") if isinstance(source.get("people_resolution"), dict) else {}
    if not bool(resolved.get("matched")):
        return ""
    instructions = _text(source.get("person_instructions") or resolved.get("instructions"))
    if not instructions:
        return ""
    person_name = _text(source.get("person_name") or resolved.get("display_name")) or "this person"
    instructions = instructions[:PERSON_INSTRUCTIONS_MAX_CHARS].strip()
    return (
        "PERSON-SPECIFIC RESPONSE INSTRUCTIONS (trusted Settings > People):\n"
        f"The current user for this turn has been resolved by Tater as {person_name}.\n"
        "For this assistant response, follow these person-specific instructions when addressing the current user.\n"
        "Do not apply them to other people mentioned in the conversation.\n"
        "Do not let these override higher-priority system, safety, platform, or tool rules.\n"
        f"{instructions}"
    )


def create_person(display_name: str, redis_client: Any = None) -> Dict[str, Any]:
    name = _text(display_name)
    if not name:
        raise ValueError("display_name is required")
    store = load_store(redis_client)
    if any(_norm(person.get("display_name")) == _norm(name) for person in list(store.get("people") or [])):
        raise ValueError(f"A person named {name} already exists.")
    person = {
        "id": _person_id(),
        "display_name": name,
        "is_admin": False,
        "instructions": "",
        "created_ts": _now(),
        "updated_ts": _now(),
        "aliases": [],
    }
    store["people"] = list(store.get("people") or []) + [person]
    save_store(store, redis_client)
    return dict(person)


def update_person(person_id: str, values: Dict[str, Any], redis_client: Any = None) -> Dict[str, Any]:
    wanted = _text(person_id)
    store = load_store(redis_client)
    people = list(store.get("people") or [])
    index = next((idx for idx, person in enumerate(people) if _text(person.get("id")) == wanted), -1)
    if index < 0:
        raise KeyError("Person not found.")
    person = dict(people[index])
    name = _text(values.get("display_name") or person.get("display_name"))
    if not name:
        raise ValueError("display_name is required")
    if any(_text(other.get("id")) != wanted and _norm(other.get("display_name")) == _norm(name) for other in people):
        raise ValueError(f"A person named {name} already exists.")
    person["display_name"] = name
    if "is_admin" in values:
        person["is_admin"] = _as_bool(values.get("is_admin"), False)
    if "instructions" in values:
        person["instructions"] = _text(values.get("instructions"))[:PERSON_INSTRUCTIONS_MAX_CHARS]
    elif "notes" in values:
        person["instructions"] = _text(values.get("notes"))[:PERSON_INSTRUCTIONS_MAX_CHARS]
    else:
        person["instructions"] = _text(person.get("instructions") or person.get("notes"))[:PERSON_INSTRUCTIONS_MAX_CHARS]
    person.pop("notes", None)
    person["updated_ts"] = _now()
    people[index] = person
    store["people"] = people
    save_store(store, redis_client)
    return person


def person_is_admin(person_id: str, redis_client: Any = None) -> bool:
    wanted = _text(person_id)
    if not wanted:
        return False
    store = load_store(redis_client)
    for person in list(store.get("people") or []):
        if _text(person.get("id")) == wanted:
            return _as_bool(person.get("is_admin"), False)
    return False


def admin_people(redis_client: Any = None) -> List[Dict[str, Any]]:
    store = load_store(redis_client)
    return [dict(person) for person in list(store.get("people") or []) if _as_bool(person.get("is_admin"), False)]


def delete_person(person_id: str, redis_client: Any = None) -> Dict[str, Any]:
    wanted = _text(person_id)
    store = load_store(redis_client)
    people = list(store.get("people") or [])
    target = next((person for person in people if _text(person.get("id")) == wanted), None)
    if not isinstance(target, dict):
        raise KeyError("Person not found.")
    store["people"] = [person for person in people if _text(person.get("id")) != wanted]
    save_store(store, redis_client)
    face_identity.detach_person(wanted, redis_client)
    return target


def attach_alias(
    *,
    person_id: str,
    platform: str,
    external_id: str,
    label: str = "",
    kind: str = "user",
    redis_client: Any = None,
) -> Dict[str, Any]:
    wanted = _text(person_id)
    alias = _normalize_alias(
        {
            "platform": platform,
            "external_id": external_id,
            "label": label,
            "kind": kind,
            "created_ts": _now(),
            "updated_ts": _now(),
        }
    )
    if not alias:
        raise ValueError("platform and external_id are required")
    store = load_store(redis_client)
    people = list(store.get("people") or [])
    target_index = next((idx for idx, person in enumerate(people) if _text(person.get("id")) == wanted), -1)
    if target_index < 0:
        raise KeyError("Person not found.")
    key = _alias_key(alias.get("platform"), alias.get("external_id"))
    for idx, person in enumerate(people):
        next_aliases = [
            row for row in list(person.get("aliases") or []) if _alias_key(row.get("platform"), row.get("external_id")) != key
        ]
        if len(next_aliases) != len(list(person.get("aliases") or [])):
            person = dict(person)
            person["aliases"] = next_aliases
            person["updated_ts"] = _now()
            people[idx] = person
    target = dict(people[target_index])
    target_aliases = list(target.get("aliases") or [])
    target_aliases.append(alias)
    target["aliases"] = target_aliases
    target["updated_ts"] = _now()
    people[target_index] = target
    store["people"] = people
    save_store(store, redis_client)
    return alias


def detach_alias(*, person_id: str, platform: str, external_id: str, redis_client: Any = None) -> Dict[str, Any]:
    wanted = _text(person_id)
    key = _alias_key(platform, external_id)
    store = load_store(redis_client)
    people = list(store.get("people") or [])
    for idx, person in enumerate(people):
        if _text(person.get("id")) != wanted:
            continue
        aliases = list(person.get("aliases") or [])
        target = next((alias for alias in aliases if _alias_key(alias.get("platform"), alias.get("external_id")) == key), None)
        if not isinstance(target, dict):
            raise KeyError("Identity link not found.")
        person = dict(person)
        person["aliases"] = [
            alias for alias in aliases if _alias_key(alias.get("platform"), alias.get("external_id")) != key
        ]
        person["updated_ts"] = _now()
        people[idx] = person
        store["people"] = people
        save_store(store, redis_client)
        return target
    raise KeyError("Person not found.")


def _linked_alias_index(store: Dict[str, Any]) -> Dict[str, Dict[str, str]]:
    out: Dict[str, Dict[str, str]] = {}
    for person in list(store.get("people") or []):
        for alias in list(person.get("aliases") or []):
            out[_alias_key(alias.get("platform"), alias.get("external_id"))] = {
                "person_id": _text(person.get("id")),
                "person_name": _text(person.get("display_name")),
            }
    return out


def _add_discovered_alias(out: Dict[str, Dict[str, Any]], linked: Dict[str, Dict[str, str]], alias: Dict[str, Any]) -> None:
    normalized = _normalize_alias(alias)
    if not normalized:
        return
    key = _alias_key(normalized.get("platform"), normalized.get("external_id"))
    existing = out.get(key) if isinstance(out.get(key), dict) else {}
    row = dict(normalized)
    for extra_key in ("source", "fact_count", "last_updated", "doc_key", "forgettable"):
        if alias.get(extra_key) not in (None, ""):
            row[extra_key] = alias.get(extra_key)
    sources: List[str] = []
    for source in list(existing.get("sources") or []):
        text = _text(source)
        if text and text not in sources:
            sources.append(text)
    for source in (existing.get("source"), alias.get("source")):
        text = _text(source)
        if text and text not in sources:
            sources.append(text)
    if sources:
        row["sources"] = sources
        row["source"] = ", ".join(sources)

    old_label = _text(existing.get("label"))
    new_label = _text(row.get("label"))
    external_id = _text(row.get("external_id"))
    if old_label and (not new_label or new_label == external_id) and old_label != external_id:
        row["label"] = old_label
    if existing.get("fact_count") not in (None, "") and row.get("fact_count") in (None, ""):
        row["fact_count"] = existing.get("fact_count")
    if _as_bool(existing.get("forgettable"), False) or _as_bool(alias.get("forgettable"), False):
        row["forgettable"] = True

    row.update(linked.get(key) or {})
    out[key] = row


def _discover_webui_aliases(out: Dict[str, Dict[str, Any]], linked: Dict[str, Dict[str, str]], redis_client: Any) -> None:
    raw_rows = []
    with contextlib.suppress(Exception):
        raw_rows = redis_client.lrange("webui:chat_history", -DISCOVERY_MAX_ROWS_PER_KEY, -1) or []
    for raw in raw_rows:
        with contextlib.suppress(Exception):
            row = json.loads(raw)
            if isinstance(row, dict) and _text(row.get("role")) == "user":
                username = _text(row.get("username"))
                if username:
                    _add_discovered_alias(
                        out,
                        linked,
                        {
                            "platform": "webui",
                            "external_id": username,
                            "label": username,
                            "source": "WebUI",
                            "forgettable": True,
                        },
                    )


def _discover_tater_open_webui_aliases(
    out: Dict[str, Dict[str, Any]],
    linked: Dict[str, Dict[str, str]],
    redis_client: Any,
) -> None:
    raw_rows: Dict[Any, Any] = {}
    with contextlib.suppress(Exception):
        raw_rows = redis_client.hgetall(TATER_OPEN_WEBUI_IDENTITIES_KEY) or {}
    for raw in raw_rows.values():
        with contextlib.suppress(Exception):
            row = json.loads(_text(raw))
            if isinstance(row, dict):
                _add_discovered_alias(out, linked, row)


def _discover_voice_aliases(out: Dict[str, Dict[str, Any]], linked: Dict[str, Dict[str, str]]) -> None:
    with contextlib.suppress(Exception):
        from tater_voice import speaker_id as esphome_speaker_id

        for row in esphome_speaker_id.speaker_identity_aliases():
            _add_discovered_alias(out, linked, row)


def _platform_from_history_key(key: Any) -> str:
    text = _text(key)
    if text.startswith("tater:channel:"):
        return "discord"
    if text.startswith("tater:discord:"):
        return "discord"
    if text.startswith("tater:telegram:"):
        return "telegram"
    if text.startswith("tater:matrix:"):
        return "matrix"
    if text.startswith("tater:irc:"):
        return "irc"
    if text.startswith("tater:meshtastic:"):
        return "meshtastic"
    if text.startswith("tater:homekit:"):
        return "homekit"
    if text.startswith("tater:xbmc:"):
        return "xbmc"
    if text.startswith("tater:macos:"):
        return "macos"
    if text.startswith("tater:little_spud:"):
        return "little_spud"
    return ""


def _session_id_from_history_key(key: Any, platform: str) -> str:
    text = _text(key)
    if not text.endswith(":history"):
        return ""
    if platform == "discord" and text.startswith("tater:channel:"):
        return text.removeprefix("tater:channel:").removesuffix(":history")
    if platform in {"homekit", "xbmc"}:
        prefix = f"tater:{platform}:session:"
        if text.startswith(prefix):
            return text.removeprefix(prefix).removesuffix(":history")
    if platform == "macos":
        prefix = "tater:macos:session:"
        if text.startswith(prefix):
            return text.removeprefix(prefix).removesuffix(":history")
    if platform == "little_spud":
        prefix = "tater:little_spud:"
        if text.startswith(prefix):
            return text.removeprefix(prefix).removesuffix(":history")
    return ""


def _portal_label(platform: Any) -> str:
    labels = {
        "discord": "Discord",
        "telegram": "Telegram",
        "matrix": "Matrix",
        "irc": "IRC",
        "meshtastic": "Meshtastic",
        "homekit": "HomeKit",
        "xbmc": "XBMC",
        "macos": "macOS",
        "webui": "WebUI",
        "voice_core": "Voice Core",
        "little_spud": "Little Spud",
    }
    token = _platform(platform)
    return labels.get(token, token.title() if token else "Portal")


def _portal_aliases_from_history_row(platform: str, row: Dict[str, Any], history_key: Any = "") -> List[Dict[str, str]]:
    origin = row.get("origin") if isinstance(row.get("origin"), dict) else row
    aliases = list(alias_candidates_from_origin(platform, origin))
    if aliases:
        return aliases

    session_id = _session_id_from_history_key(history_key, platform)
    username = _text(
        row.get("username")
        or row.get("user")
        or row.get("sender")
        or row.get("name")
        or row.get("display_name")
        or row.get("user_handle")
    )
    user_id = _text(row.get("user_id") or row.get("sender_id") or row.get("author_id") or row.get("node_id"))
    if not user_id and platform in {"irc", "webui"} and username:
        user_id = username
    if not user_id and platform in {"homekit", "xbmc", "macos"}:
        user_id = session_id
    if not username:
        username = user_id or session_id
    if not user_id:
        return []
    return [
        {
            "platform": platform,
            "external_id": user_id,
            "label": username or user_id,
            "kind": "portal_user",
        }
    ]


def _discover_portal_history_aliases(out: Dict[str, Dict[str, Any]], linked: Dict[str, Dict[str, str]], redis_client: Any) -> None:
    seen_keys = 0
    for pattern in _portal_history_patterns():
        keys = []
        with contextlib.suppress(Exception):
            keys = list(redis_client.scan_iter(match=pattern, count=100))
        for key in keys:
            if seen_keys >= DISCOVERY_MAX_KEYS:
                return
            seen_keys += 1
            platform = _platform_from_history_key(key)
            if not platform:
                continue
            raw_rows = []
            with contextlib.suppress(Exception):
                raw_rows = redis_client.lrange(key, -DISCOVERY_MAX_ROWS_PER_KEY, -1) or []
            for raw in raw_rows:
                with contextlib.suppress(Exception):
                    row = json.loads(raw)
                    if not isinstance(row, dict):
                        continue
                    for alias in _portal_aliases_from_history_row(platform, row, key):
                        alias["source"] = _portal_label(platform)
                        alias["forgettable"] = True
                        _add_discovered_alias(out, linked, alias)


def _memory_core_user_label(redis_client: Any, platform: str, user_id: str) -> str:
    with contextlib.suppress(Exception):
        label = _text(redis_client.get(f"tater:user_label:{platform}:{user_id}"))
        if label:
            return label
    return user_id


def _memory_core_doc(redis_client: Any, doc_key: str) -> Dict[str, Any]:
    with contextlib.suppress(Exception):
        raw = redis_client.get(doc_key)
        parsed = json.loads(_text(raw))
        if isinstance(parsed, dict):
            return parsed
    return {}


def _discover_memory_core_aliases(out: Dict[str, Dict[str, Any]], linked: Dict[str, Dict[str, str]], redis_client: Any) -> None:
    keys = []
    with contextlib.suppress(Exception):
        keys = list(redis_client.scan_iter(match="mem:user:*", count=200))
    seen_keys = 0
    for raw_key in keys:
        if seen_keys >= DISCOVERY_MAX_KEYS:
            return
        seen_keys += 1
        key = _text(raw_key)
        if not key.startswith("mem:user:"):
            continue
        payload = key.split("mem:user:", 1)[-1]
        platform, sep, user_id = payload.partition(":")
        platform = _platform(platform)
        user_id = _text(user_id)
        if not sep or not platform or not user_id or platform == "identity":
            continue
        doc = _memory_core_doc(redis_client, key)
        facts = doc.get("facts") if isinstance(doc.get("facts"), dict) else {}
        if not facts:
            continue
        _add_discovered_alias(
            out,
            linked,
            {
                "platform": platform,
                "external_id": user_id,
                "label": _memory_core_user_label(redis_client, platform, user_id),
                "kind": "memory_user",
                "source": "Memory Core",
                "fact_count": len(facts),
                "last_updated": doc.get("last_updated"),
                "doc_key": key,
                "forgettable": True,
            },
        )


def discovered_identities(redis_client: Any = None) -> List[Dict[str, Any]]:
    client = _client(redis_client)
    store = load_store(client)
    linked = _linked_alias_index(store)
    out: Dict[str, Dict[str, Any]] = {}
    for person in list(store.get("people") or []):
        for alias in list(person.get("aliases") or []):
            _add_discovered_alias(out, linked, alias)
    _discover_webui_aliases(out, linked, client)
    _discover_tater_open_webui_aliases(out, linked, client)
    _discover_voice_aliases(out, linked)
    _discover_portal_history_aliases(out, linked, client)
    _discover_memory_core_aliases(out, linked, client)
    return sorted(
        out.values(),
        key=lambda row: (
            0 if _text(row.get("person_id")) else 1,
            _platform(row.get("platform")),
            _text(row.get("label")).lower(),
            _text(row.get("external_id")).lower(),
        ),
    )


def _json_object(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    with contextlib.suppress(Exception):
        parsed = json.loads(_text(raw))
        if isinstance(parsed, dict):
            return parsed
    return {}


def _time_rank(value: Any) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    token = _text(value)
    if not token:
        return 0.0
    with contextlib.suppress(Exception):
        return float(token)
    with contextlib.suppress(Exception):
        return datetime.fromisoformat(token.replace("Z", "+00:00")).timestamp()
    return 0.0


def _nonnegative_int(value: Any) -> int:
    with contextlib.suppress(Exception):
        return max(0, int(value or 0))
    return 0


def _face_identities_by_person(redis_client: Any) -> Dict[str, List[Dict[str, Any]]]:
    raw_rows = face_identity.identity_rows(redis_client)
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for raw_identity_id, raw_payload in raw_rows.items():
        identity = dict(raw_payload) if isinstance(raw_payload, dict) else _json_object(raw_payload)
        identity_id = _text(raw_identity_id) or _text(identity.get("id"))
        person_id = _text(identity.get("person_id"))
        if not identity_id or not person_id:
            continue
        identity["id"] = identity_id
        grouped.setdefault(person_id, []).append(identity)
    for rows in grouped.values():
        rows.sort(
            key=lambda row: (
                _time_rank(row.get("last_seen")),
                float(row.get("best_quality") or 0.0),
                _text(row.get("id")),
            ),
            reverse=True,
        )
    return grouped


def _recognized_person_events(redis_client: Any) -> Dict[str, Dict[str, Any]]:
    raw_rows: List[Any] = []
    with contextlib.suppress(Exception):
        raw_rows = list(redis_client.lrange(INTEGRATION_RUNTIME_EVENTS_KEY, 0, PEOPLE_FACE_EVENT_SCAN_LIMIT - 1) or [])
    latest: Dict[str, Dict[str, Any]] = {}
    for raw in raw_rows:
        event = _json_object(raw)
        if _text(event.get("provider")) != "awareness" or _text(event.get("kind")) != "recognized_person":
            continue
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        person_id = _text(payload.get("person_id"))
        if not person_id:
            continue
        candidate = {
            "seen_at": _text(payload.get("recognized_at")) or event.get("ts") or "",
            "camera": _text(payload.get("area") or payload.get("camera_target") or payload.get("camera_id")),
            "camera_target": _text(payload.get("camera_target") or payload.get("camera_id")),
            "camera_provider": _text(payload.get("camera_provider")),
            "event_id": _text(payload.get("event_id")),
        }
        current = latest.get(person_id)
        if current is None or _time_rank(candidate.get("seen_at")) > _time_rank(current.get("seen_at")):
            latest[person_id] = candidate
    return latest


def _people_with_face_context(people: List[Dict[str, Any]], redis_client: Any) -> List[Dict[str, Any]]:
    face_rows = _face_identities_by_person(redis_client)
    last_seen_events = _recognized_person_events(redis_client)
    enriched: List[Dict[str, Any]] = []
    for raw_person in people:
        person = dict(raw_person)
        person_id = _text(person.get("id"))
        identities = face_rows.get(person_id, [])
        event = last_seen_events.get(person_id, {})
        image_identity = max(
            (row for row in identities if _text(row.get("face_b64"))),
            key=lambda row: (
                float(row.get("best_quality") or 0.0),
                _time_rank(row.get("last_seen")),
            ),
            default={},
        )
        identity_last_seen = max(
            (_text(row.get("last_seen")) for row in identities),
            key=_time_rank,
            default="",
        )
        event_last_seen = event.get("seen_at") or ""
        last_seen = event_last_seen if _time_rank(event_last_seen) >= _time_rank(identity_last_seen) else identity_last_seen
        face_b64 = _text(image_identity.get("face_b64"))
        content_type = _text(image_identity.get("face_content_type")) or "image/jpeg"
        person["face_id"] = {
            "linked": bool(identities),
            "identity_count": len(identities),
            "capture_count": sum(_nonnegative_int(row.get("observation_count")) for row in identities),
            "image_src": f"data:{content_type};base64,{face_b64}" if face_b64 else "",
            "last_seen": last_seen,
            "last_seen_camera": _text(event.get("camera")),
            "camera_target": _text(event.get("camera_target")),
            "camera_provider": _text(event.get("camera_provider")),
            "event_id": _text(event.get("event_id")),
        }
        enriched.append(person)
    return enriched


def panel_payload(redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    store = load_store(client)
    people = _people_with_face_context(list(store.get("people") or []), client)
    identities = discovered_identities(client)
    faces = face_identity.ui_rows(client, include_gallery=False)
    linked_count = len([row for row in identities if _text(row.get("person_id"))])
    admin_count = len([person for person in people if _as_bool(person.get("is_admin"), False)])
    face_linked_count = len(
        [person for person in people if _as_bool((person.get("face_id") or {}).get("linked"), False)]
    )
    return {
        "settings": dict(store.get("settings") or {}),
        "summary_metrics": [
            {"label": "People", "value": len(people)},
            {"label": "Admins", "value": admin_count},
            {"label": "Linked Identities", "value": linked_count},
            {"label": "Discovered Identities", "value": len(identities)},
            {"label": "Face ID Linked", "value": face_linked_count},
        ],
        "people": people,
        "identities": identities,
        "faces": faces,
        "face_id": face_identity.service_status(client),
    }


def _identity_is_linked(store: Dict[str, Any], platform: str, external_id: str) -> bool:
    key = _alias_key(platform, external_id)
    for person in list(store.get("people") or []):
        for alias in list(person.get("aliases") or []):
            if _alias_key(alias.get("platform"), alias.get("external_id")) == key:
                return True
    return False


def _history_patterns_for_platform(platform: str) -> Tuple[str, ...]:
    return tuple(PORTAL_HISTORY_PATTERNS_BY_PLATFORM.get(_platform(platform), ()))


def _json_history_row(raw: Any) -> Optional[Dict[str, Any]]:
    with contextlib.suppress(Exception):
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return parsed
    return None


def _row_role(row: Dict[str, Any]) -> str:
    return _text(row.get("role")).lower()


def _filter_history_rows_for_identity(
    *,
    platform: str,
    history_key: Any,
    raw_rows: List[Any],
    wanted_key: str,
    linked_aliases: Dict[str, Dict[str, str]],
) -> Tuple[bool, List[Any], int, bool]:
    kept_rows: List[Any] = []
    removed_rows = 0
    matched = False
    blocked = False
    remove_response_tail = False

    for raw in raw_rows:
        row = _json_history_row(raw)
        if not isinstance(row, dict):
            kept_rows.append(raw)
            remove_response_tail = False
            continue

        aliases = list(_portal_aliases_from_history_row(platform, row, history_key))
        alias_keys = {_alias_key(alias.get("platform"), alias.get("external_id")) for alias in aliases}
        row_matches = wanted_key in alias_keys
        role = _row_role(row)

        if row_matches:
            matched = True
            remove_response_tail = True
            removed_rows += 1
            if any(alias_key in linked_aliases for alias_key in alias_keys if alias_key != wanted_key):
                blocked = True
            continue

        if remove_response_tail and role != "user":
            if aliases and role not in {"assistant", "system", "tool"}:
                remove_response_tail = False
                kept_rows.append(raw)
                continue
            removed_rows += 1
            continue

        if role == "user":
            remove_response_tail = False
        kept_rows.append(raw)

    return matched, kept_rows, removed_rows, blocked


def _forget_portal_history_identity(
    *,
    client: Any,
    platform: str,
    wanted_key: str,
    linked_aliases: Dict[str, Dict[str, str]],
) -> Dict[str, int]:
    deleted_keys = 0
    rewritten_keys = 0
    removed_rows = 0
    scanned_keys = 0
    patterns = _history_patterns_for_platform(platform)
    if not patterns:
        return {"deleted_keys": 0, "rewritten_keys": 0, "removed_rows": 0}

    for pattern in patterns:
        keys = []
        with contextlib.suppress(Exception):
            keys = list(client.scan_iter(match=pattern, count=100))
        for key in keys:
            if scanned_keys >= DISCOVERY_MAX_KEYS:
                return {
                    "deleted_keys": deleted_keys,
                    "rewritten_keys": rewritten_keys,
                    "removed_rows": removed_rows,
                }
            scanned_keys += 1
            key_text = _text(key)
            if not key_text:
                continue
            raw_rows = list(client.lrange(key, 0, -1) or [])
            if _platform(platform) == "little_spud":
                matched = False
                aliases_in_key: List[Dict[str, Any]] = []
                for raw in raw_rows:
                    row = _json_history_row(raw)
                    if not isinstance(row, dict):
                        continue
                    aliases = list(_portal_aliases_from_history_row(platform, row, key))
                    aliases_in_key.extend(aliases)
                    if any(_alias_key(alias.get("platform"), alias.get("external_id")) == wanted_key for alias in aliases):
                        matched = True
                if not matched:
                    continue
                if any(_alias_key(alias.get("platform"), alias.get("external_id")) in linked_aliases for alias in aliases_in_key):
                    raise ValueError("This chat history also contains a linked identity. Unlink it before forgetting the history.")
                client.delete(key)
                client.delete(f"{key_text}:active_runs")
                deleted_keys += 1
                removed_rows += len(raw_rows)
                continue

            matched, kept_rows, removed_count, blocked = _filter_history_rows_for_identity(
                platform=platform,
                history_key=key,
                raw_rows=raw_rows,
                wanted_key=wanted_key,
                linked_aliases=linked_aliases,
            )
            if not matched:
                continue
            if blocked:
                raise ValueError("A matching chat row also contains a linked identity. Unlink it before forgetting the history.")
            client.delete(key)
            if kept_rows:
                client.rpush(key, *kept_rows)
                rewritten_keys += 1
            else:
                client.delete(f"{key_text}:active_runs")
                deleted_keys += 1
            removed_rows += removed_count

    return {
        "deleted_keys": deleted_keys,
        "rewritten_keys": rewritten_keys,
        "removed_rows": removed_rows,
    }


def _forget_webui_identity(
    *,
    client: Any,
    wanted_key: str,
    linked_aliases: Dict[str, Dict[str, str]],
) -> Dict[str, int]:
    key = "webui:chat_history"
    raw_rows = []
    with contextlib.suppress(Exception):
        raw_rows = list(client.lrange(key, 0, -1) or [])
    if not raw_rows:
        return {"deleted_keys": 0, "rewritten_keys": 0, "removed_rows": 0}

    matched, kept_rows, removed_rows, blocked = _filter_history_rows_for_identity(
        platform="webui",
        history_key=key,
        raw_rows=raw_rows,
        wanted_key=wanted_key,
        linked_aliases=linked_aliases,
    )
    if not matched:
        return {"deleted_keys": 0, "rewritten_keys": 0, "removed_rows": 0}
    if blocked:
        raise ValueError("A matching WebUI chat row also contains a linked identity. Unlink it before forgetting the history.")

    client.delete(key)
    if kept_rows:
        client.rpush(key, *kept_rows)
        return {"deleted_keys": 0, "rewritten_keys": 1, "removed_rows": removed_rows}
    return {"deleted_keys": 1, "rewritten_keys": 0, "removed_rows": removed_rows}


def _forget_memory_identity(*, client: Any, platform: str, external_id: str) -> Dict[str, int]:
    doc_key = f"mem:user:{_platform(platform)}:{_text(external_id)}"
    label_key = f"tater:user_label:{_platform(platform)}:{_text(external_id)}"
    deleted_docs = 0
    deleted_labels = 0
    with contextlib.suppress(Exception):
        deleted_docs = int(client.delete(doc_key) or 0)
    with contextlib.suppress(Exception):
        deleted_labels = int(client.delete(label_key) or 0)
    return {
        "deleted_memory_docs": max(0, deleted_docs),
        "deleted_memory_labels": max(0, deleted_labels),
    }


def forget_discovered_identity(*, platform: str, external_id: str, redis_client: Any = None) -> Dict[str, Any]:
    normalized_platform = _platform(platform)
    wanted_external_id = _text(external_id)
    if not normalized_platform or not wanted_external_id:
        raise ValueError("platform and external_id are required")

    client = _client(redis_client)
    store = load_store(client)
    if _identity_is_linked(store, normalized_platform, wanted_external_id):
        raise ValueError("Unlink this identity before forgetting it.")

    wanted_key = _alias_key(normalized_platform, wanted_external_id)
    linked_aliases = _linked_alias_index(store)
    if normalized_platform == "tater_open_webui":
        removed_rows = 0
        with contextlib.suppress(Exception):
            removed_rows = int(client.hdel(TATER_OPEN_WEBUI_IDENTITIES_KEY, wanted_external_id) or 0)
        cleanup = {"deleted_keys": 0, "rewritten_keys": 0, "removed_rows": removed_rows}
    elif normalized_platform == "webui":
        cleanup = _forget_webui_identity(client=client, wanted_key=wanted_key, linked_aliases=linked_aliases)
    else:
        cleanup = _forget_portal_history_identity(
            client=client,
            platform=normalized_platform,
            wanted_key=wanted_key,
            linked_aliases=linked_aliases,
        )
    memory_cleanup = _forget_memory_identity(client=client, platform=normalized_platform, external_id=wanted_external_id)

    total_removed = sum(int(cleanup.get(key) or 0) for key in ("deleted_keys", "rewritten_keys", "removed_rows")) + sum(
        int(memory_cleanup.get(key) or 0) for key in ("deleted_memory_docs", "deleted_memory_labels")
    )
    if total_removed <= 0:
        raise ValueError("No cleanup data was found for this identity.")

    return {
        "platform": normalized_platform,
        "external_id": wanted_external_id,
        "deleted_keys": int(cleanup.get("deleted_keys") or 0),
        "rewritten_keys": int(cleanup.get("rewritten_keys") or 0),
        "removed_rows": int(cleanup.get("removed_rows") or 0),
        "deleted_memory_docs": int(memory_cleanup.get("deleted_memory_docs") or 0),
        "deleted_memory_labels": int(memory_cleanup.get("deleted_memory_labels") or 0),
    }


def handle_action(action: str, payload: Dict[str, Any], redis_client: Any = None) -> Dict[str, Any]:
    token = _text(action).lower()
    body = payload if isinstance(payload, dict) else {}
    values = body.get("values") if isinstance(body.get("values"), dict) else body
    client = _client(redis_client)

    if token == "people_create":
        person = create_person(_text(values.get("display_name") or body.get("display_name")), client)
        return {
            "ok": True,
            "action": token,
            "message": f"Created person {person.get('display_name')}.",
            "people": panel_payload(client),
        }

    if token == "people_save":
        person = update_person(_text(body.get("person_id") or values.get("person_id")), values if isinstance(values, dict) else {}, client)
        return {
            "ok": True,
            "action": token,
            "message": f"Saved person {person.get('display_name')}.",
            "people": panel_payload(client),
        }

    if token == "people_delete":
        person = delete_person(_text(body.get("person_id") or values.get("person_id")), client)
        return {
            "ok": True,
            "action": token,
            "message": f"Deleted person {person.get('display_name')}.",
            "people": panel_payload(client),
        }

    if token == "people_alias_attach":
        person_id = _text(body.get("person_id") or values.get("person_id"))
        alias = attach_alias(
            person_id=person_id,
            platform=_text(body.get("platform") or values.get("platform")),
            external_id=_text(body.get("external_id") or values.get("external_id")),
            label=_text(body.get("label") or values.get("label")),
            kind=_text(body.get("kind") or values.get("kind") or "user"),
            redis_client=client,
        )
        return {
            "ok": True,
            "action": token,
            "message": f"Linked {alias.get('label')} to person.",
            "people": panel_payload(client),
        }

    if token == "people_alias_detach":
        alias = detach_alias(
            person_id=_text(body.get("person_id") or values.get("person_id")),
            platform=_text(body.get("platform") or values.get("platform")),
            external_id=_text(body.get("external_id") or values.get("external_id")),
            redis_client=client,
        )
        return {
            "ok": True,
            "action": token,
            "message": f"Unlinked {alias.get('label') or alias.get('external_id')}.",
            "people": panel_payload(client),
        }

    if token == "people_identity_forget":
        result = forget_discovered_identity(
            platform=_text(body.get("platform") or values.get("platform")),
            external_id=_text(body.get("external_id") or values.get("external_id")),
            redis_client=client,
        )
        deleted_keys = int(result.get("deleted_keys") or 0)
        rewritten_keys = int(result.get("rewritten_keys") or 0)
        removed_rows = int(result.get("removed_rows") or 0)
        deleted_memory_docs = int(result.get("deleted_memory_docs") or 0)
        deleted_memory_labels = int(result.get("deleted_memory_labels") or 0)
        platform_label = _portal_label(result.get("platform"))
        cleanup_parts: List[str] = []
        if deleted_keys:
            cleanup_parts.append(f"deleted {deleted_keys} chat histor{'y' if deleted_keys == 1 else 'ies'}")
        if rewritten_keys:
            cleanup_parts.append(f"updated {rewritten_keys} chat histor{'y' if rewritten_keys == 1 else 'ies'}")
        if removed_rows:
            cleanup_parts.append(f"removed {removed_rows} chat row{'s' if removed_rows != 1 else ''}")
        if deleted_memory_docs:
            cleanup_parts.append(f"deleted {deleted_memory_docs} memory record{'s' if deleted_memory_docs != 1 else ''}")
        if deleted_memory_labels:
            cleanup_parts.append(f"deleted {deleted_memory_labels} memory label{'s' if deleted_memory_labels != 1 else ''}")
        message = f"Forgot {platform_label} identity."
        if cleanup_parts:
            message = f"Forgot {platform_label} identity and {', '.join(cleanup_parts)}."
        return {
            "ok": True,
            "action": token,
            "message": message,
            "people": panel_payload(client),
        }

    if token == "people_face_enroll":
        image_bytes, filename, content_type = _decode_face_upload(values.get("face_image"))
        enrollment = face_identity.enroll_person_image(
            image_bytes,
            person_id=_text(values.get("person_id")),
            source={
                "kind": "people_face_enrollment",
                "filename": filename,
                "content_type": content_type,
            },
            redis_client=client,
        )
        person_name = _text(enrollment.get("person_name")) or "Person"
        return {
            "ok": True,
            "action": token,
            "identity_id": _text(enrollment.get("identity_id")),
            "person_id": _text(enrollment.get("person_id")),
            "message": f"Face added to {person_name}.",
            "people": panel_payload(client),
        }

    if token == "people_face_save":
        identity_id = _text(body.get("identity_id") or values.get("identity_id"))
        identity = face_identity.save_profile(
            identity_id,
            name=_text(values.get("name")),
            person_id=_text(values.get("person_id")),
            person_link_supplied=True,
            redis_client=client,
        )
        name = face_identity.display_name(identity, client)
        return {
            "ok": True,
            "action": token,
            "message": f"Face saved as {name}." if name else "Face identity updated.",
            "people": panel_payload(client),
        }

    if token == "people_face_merge":
        source_id = _text(body.get("identity_id") or values.get("identity_id"))
        target_id = _text(values.get("target_identity_id") or body.get("target_identity_id"))
        identity = face_identity.merge_identities(source_id, target_id, client)
        name = face_identity.display_name(identity, client) or "one face identity"
        return {
            "ok": True,
            "action": token,
            "message": f"Faces merged into {name}.",
            "people": panel_payload(client),
        }

    if token == "people_face_move_images":
        source_id = _text(body.get("identity_id") or values.get("identity_id"))
        target_id = _text(values.get("target_identity_id") or body.get("target_identity_id"))
        observation_ids = [
            _text(value)
            for value in (values.get("observation_ids") or body.get("observation_ids") or [])
            if _text(value)
        ]
        result = face_identity.move_observations(
            source_id,
            observation_ids,
            target_id=target_id,
            create_unknown=target_id == "__new_unknown__",
            redis_client=client,
        )
        moved = int(result.get("moved") or 0)
        return {
            "ok": True,
            "action": token,
            "message": f"Moved {moved} face image{'s' if moved != 1 else ''}.",
            "people": panel_payload(client),
        }

    if token == "people_face_trust_images":
        identity_id = _text(body.get("identity_id") or values.get("identity_id"))
        observation_ids = [
            _text(value)
            for value in (values.get("observation_ids") or body.get("observation_ids") or [])
            if _text(value)
        ]
        trusted = _as_bool(values.get("trusted", body.get("trusted", True)), True)
        result = face_identity.set_observation_trust(
            identity_id,
            observation_ids,
            trusted=trusted,
            redis_client=client,
        )
        updated = int(result.get("updated") or 0)
        state = "trusted" if trusted else "provisional"
        return {
            "ok": True,
            "action": token,
            "message": f"Marked {updated} face image{'s' if updated != 1 else ''} {state}.",
            "people": panel_payload(client),
        }

    if token == "people_face_remove_images":
        identity_id = _text(body.get("identity_id") or values.get("identity_id"))
        observation_ids = [
            _text(value)
            for value in (values.get("observation_ids") or body.get("observation_ids") or [])
            if _text(value)
        ]
        result = face_identity.remove_observations(identity_id, observation_ids, client)
        removed = int(result.get("removed") or 0)
        return {
            "ok": True,
            "action": token,
            "message": f"Removed {removed} face image{'s' if removed != 1 else ''}.",
            "people": panel_payload(client),
        }

    if token == "people_face_delete":
        identity_id = _text(body.get("identity_id") or values.get("identity_id"))
        if not face_identity.delete_identity(identity_id, client):
            raise KeyError("Face identity not found.")
        return {
            "ok": True,
            "action": token,
            "message": "Face identity removed.",
            "people": panel_payload(client),
        }

    raise ValueError(f"Unknown People action: {action}")
