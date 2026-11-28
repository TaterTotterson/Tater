"""Small, versioned projections of WebUI settings for paired phone clients."""

import hmac
import math
import re
from typing import Any
from tater.llm.model_inventory import is_decision_only


ACCESS_KEY = "tater:spudlink:settings_access:v1"
MODEL_VIEWS = ("picks", "trending", "downloads", "new")
MODEL_TASKS = ("text-generation", "image-text-to-text", "audio-text-to-text", "video-text-to-text", "decision")
MEDIA_MODEL_ROLES = ("vision", "audio", "video")
REPO_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}/[A-Za-z0-9][A-Za-z0-9_.-]{0,95}")
SHARED_FIELDS = frozenset({"wake_sound_enabled", "wake_sound", "continued_chat", "barge_in_enabled"})
ROOM_FIELDS = frozenset({"name", "area_name", "reply_playback_target", "volume_percent"})
DEVICE_FIELDS = SHARED_FIELDS | frozenset({
    "eq_preset", "eq_bands", "eq_loudness", "led_brightness", "led_color",
    "led_listening_animation", "led_thinking_animation", "led_tool_call_animation",
    "led_replying_animation", "led_music_animation", "display_brightness",
    "screen_clock_format", "screen_brightness", "screen_auto_brightness_enabled",
    "screen_auto_brightness_minimum", "screen_night_mode_enabled", "screen_night_start",
    "screen_night_end", "screen_night_display", "screen_night_brightness",
    "display_theme", "display_wallpaper_interval_minutes", "screen_text_style", "display_edge_glow",
    "audio_output_mode", "bass_guard_enabled", "bass_guard_db", "limiter_enabled",
    "limiter_threshold_db", "limiter_release_ms",
    "dnd_enabled", "dnd_schedule_enabled", "dnd_start", "dnd_end",
    "activation_mode", "announcement_volume_percent", "media_volume_percent",
})


def string(value: Any, limit: int = 200) -> str:
    return str(value if value is not None else "").strip()[:limit]


def model_roles(row: dict) -> list[str]:
    """Decision and draft GGUFs are specialized, even if their repo has media metadata."""
    if row.get("supports_decisions"):
        return ["decision"]
    if row.get("is_speculative_draft") or is_decision_only(row):
        return []
    return ["chat", *(role for role in MEDIA_MODEL_ROLES if row.get(f"supports_{role}"))]


def is_allowed(node: dict, grant: Any) -> bool:
    if isinstance(grant, bytes):
        grant = grant.decode("ascii", errors="ignore")
    token_hash = string(node.get("token_hash"))
    return bool(node.get("role") == "little_spud" and token_hash and isinstance(grant, str)
                and hmac.compare_digest(token_hash.encode(), grant.encode()))


def fields(rows: Any, allowed: frozenset) -> list[dict]:
    """Send only present, editable controls, not the underlying device config."""
    projected = []
    section = "Settings"
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, dict):
            continue
        kind = string(row.get("type") or "text")
        if kind == "section":
            section = string(row.get("label")) or "Settings"
            continue
        key = string(row.get("key"))
        if key not in allowed or row.get("readonly") or row.get("disabled"):
            continue
        if kind not in {"checkbox", "select", "number", "range", "text", "color", "equalizer", "textarea"}:
            continue
        options = []
        for item in row.get("options") or []:
            if not isinstance(item, dict):
                continue
            value = string(item.get("value"))
            # Custom Wake WAV URLs and trainer endpoints stay on the WebUI.
            if key == "wake_sound" and value == "custom":
                continue
            options.append({"value": value, "label": string(item.get("label") or value)})
        value = row.get("value")
        if kind == "checkbox":
            value = "true" if value is True or string(value).lower() in {"true", "1", "on"} else "false"
        if kind == "equalizer":
            if not isinstance(value, list) or len(value) != 8:
                continue
            value = ",".join(string(band, 12) for band in value)
        presets = {}
        if key == "eq_preset" and isinstance(row.get("presets"), dict):
            presets = {
                name: ",".join(string(band, 12) for band in curve)
                for name, curve in row["presets"].items() if isinstance(curve, list) and len(curve) == 8
            }
        projected.append({
            "key": key, "label": string(row.get("label") or key), "kind": kind,
            "section": section, "value": string(value, 1000), "options": options,
            "detail": string(row.get("description"), 260),
            **({"bands": [string(band.get("label"), 24) for band in row.get("bands") or [] if isinstance(band, dict)]}
               if kind == "equalizer" else {}),
            **({"presets": presets} if presets else {}),
            **{name: row[name] for name in ("min", "max", "step")
               if type(row.get(name)) in (int, float) and math.isfinite(row[name])},
        })
    return projected


def parse_changes(rows: list[dict], values: Any) -> dict:
    """Validate changed fields against the specific device's advertised form."""
    allowed = {row["key"]: row for row in rows}
    if not isinstance(values, dict) or not values or set(values) - allowed.keys():
        raise ValueError("One or more settings are not available on this device.")
    result = {}
    for key, value in values.items():
        row = allowed[key]
        kind = row["kind"]
        if not isinstance(value, str) or len(value) > 1000:
            raise ValueError(f"Invalid value for {row['label']}.")
        if kind == "checkbox":
            if value not in {"true", "false"}:
                raise ValueError(f"Invalid switch value for {row['label']}.")
            result[key] = value == "true"
        elif kind == "select":
            if value not in {option["value"] for option in row["options"]}:
                raise ValueError(f"Choose an available option for {row['label']}.")
            result[key] = value
        elif kind in {"number", "range", "equalizer"}:
            items = value.split(",") if kind == "equalizer" else [value]
            if len(items) != (8 if kind == "equalizer" else 1):
                raise ValueError(f"Invalid values for {row['label']}.")
            numbers = [float(item) for item in items]
            if not all(math.isfinite(num) and row.get("min", -10000) <= num <= row.get("max", 10000) for num in numbers):
                raise ValueError(f"Value is out of range for {row['label']}.")
            result[key] = numbers if kind == "equalizer" else numbers[0]
        elif kind == "color":
            if not re.fullmatch(r"#[0-9a-fA-F]{6}", value):
                raise ValueError("Choose a valid LED color.")
            result[key] = value
        else:
            result[key] = value.strip()
    if ("eq_bands" in result or "eq_loudness" in result) and "eq_preset" not in result:
        result["eq_preset"] = "manual"
    if result.get("eq_preset") not in {None, "manual"}:
        # The firmware derives the band gains and boost from a named preset.
        result.pop("eq_bands", None)
        result.pop("eq_loudness", None)
    return result


def satellite_rows(payload: dict) -> list[dict]:
    ui = payload.get("ui") or {}
    result = []
    for item in ui.get("item_forms") or []:
        if not isinstance(item, dict) or item.get("group") != "satellite" or not item.get("id"):
            continue
        room = fields(item.get("fields"), ROOM_FIELDS)
        volume = item.get("volume_control")
        if isinstance(volume, dict) and "value" in volume and not any(row["key"] == "volume_percent" for row in room):
            room += fields([{
                "key": "volume_percent", "label": "Playback volume", "type": "range",
                "value": volume["value"], "min": volume.get("min", 0), "max": volume.get("max", 100),
                "step": volume.get("step", 1),
            }], ROOM_FIELDS)
        result.append({
            "id": string(item["id"]), "title": string(item.get("title") or "Satellite"),
            "detail": string(item.get("subtitle")), "online": bool(item.get("connected")),
            "room_fields": room, "fields": fields(item.get("popup_fields"), DEVICE_FIELDS),
            "volume_action": string(volume.get("action")) if isinstance(volume, dict) else "",
        })
    return result
