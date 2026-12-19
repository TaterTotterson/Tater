from __future__ import annotations

import asyncio
import base64
import contextlib
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import HTTPException

from . import runtime as esphome_runtime
from . import airplay_input
from . import display_photos
from . import firmware as esphome_firmware
from . import native_live_settings
from . import native_satellite
from . import reply_playback as esphome_reply_playback
from . import settings as esphome_settings
from . import speaker_id as esphome_speaker_id
from . import stereo_pairs
from . import wake_trainer_link
from . import emotion_id as esphome_emotion_id

IDENTIFY_SATELLITE_TEXT = (
    "Hey, over here. This is the satellite you're looking for. Yeah, over here. Can you hear me?"
)


def _local_timestamp_label(value: Any) -> str:
    try:
        timestamp = float(value or 0.0)
    except Exception:
        timestamp = 0.0
    if timestamp <= 0.0:
        return "—"
    return datetime.fromtimestamp(timestamp).astimezone().strftime("%b %d, %Y %I:%M %p")


def settings_hash_key() -> str:
    return esphome_settings.settings_hash_key()


def settings_fields() -> List[Dict[str, Any]]:
    rows = esphome_settings.settings_fields()
    return rows if isinstance(rows, list) else []


def settings_item_form() -> Dict[str, Any]:
    form = esphome_settings.settings_item_form()
    return form if isinstance(form, dict) else {}


def model_settings_sections() -> List[Dict[str, Any]]:
    rows = esphome_settings.model_settings_sections()
    return rows if isinstance(rows, list) else []


def save_settings_values(values: Dict[str, Any]) -> Dict[str, Any]:
    result = esphome_settings.save_settings_values(values or {})
    return result if isinstance(result, dict) else {"ok": True}


def runtime_tab_spec() -> Dict[str, Any]:
    return {
        "label": "Tater Voice",
        "core_key": "voice",
        "surface_key": "voice",
        "surface_kind": "voice",
        "order": 40,
        "requires_running": False,
        "running": is_running(),
    }


def is_running() -> bool:
    return esphome_runtime.is_running()


async def startup() -> None:
    esphome_settings.cleanup_removed_user_settings()
    native_satellite.bind_runtime_loop()
    await esphome_runtime.startup()
    await asyncio.to_thread(airplay_input.startup)


async def shutdown() -> None:
    await esphome_runtime.shutdown()


def _runtime_panel_token(panel: Any = "") -> str:
    token = esphome_runtime.lower(panel)
    return token if token in {"satellites", "firmware", "stereo", "airplay", "platform", "speakerid", "emotionid", "stats"} else ""


def _native_satellite_status_snapshot() -> Dict[str, Any]:
    try:
        result = native_satellite.status_snapshot_sync()
    except Exception:
        return {}
    return result if isinstance(result, dict) else {}


def _global_satellite_settings_item_form(native_status: Dict[str, Any]) -> Dict[str, Any]:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    connected = len(
        [
            row
            for row in clients.values()
            if isinstance(row, dict) and bool(row.get("connected"))
        ]
    )
    return {
        "id": "voice_global_satellite_settings",
        "group": "global_satellite_settings",
        "title": "Voice Runtime Settings",
        "subtitle": (
            "Shared by every Tater Native satellite. Saving applies these settings immediately "
            f"to all connected satellites ({connected} connected)."
        ),
        "sections": native_live_settings.global_voice_runtime_settings_sections(),
        "save_action": "voice_global_satellite_settings_save",
        "save_label": "Apply To All Satellites",
        "remove_action": "",
    }


def _global_satellite_model_settings_item_form(native_status: Dict[str, Any]) -> Dict[str, Any]:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    connected = len(
        [
            row
            for row in clients.values()
            if isinstance(row, dict) and bool(row.get("connected"))
        ]
    )
    return {
        "id": "voice_global_satellite_model_settings",
        "group": "global_satellite_model_settings",
        "title": "Wake Word",
        "subtitle": (
            "Shared by every Tater Native satellite. Saving applies the wake model and trainer settings immediately "
            f"to all connected satellites ({connected} connected)."
        ),
        "sections": native_live_settings.global_model_settings_sections(),
        "save_action": "voice_global_satellite_settings_save",
        "save_label": "Apply To All Satellites",
        "remove_action": "",
    }


def _wake_family_connected_count(native_status: Dict[str, Any], family: str) -> int:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    count = 0
    for row in clients.values():
        if not isinstance(row, dict) or not bool(row.get("connected")):
            continue
        capabilities = row.get("capabilities") if isinstance(row.get("capabilities"), dict) else {}
        board = esphome_runtime.text(row.get("board"))
        if native_live_settings.wake_family_for(capabilities=capabilities, board=board) == family:
            count += 1
    return count


def _wake_family_model_settings_item_form(native_status: Dict[str, Any], family: str) -> Dict[str, Any]:
    echo = family == "echo"
    connected = _wake_family_connected_count(native_status, family)
    return {
        "id": f"voice_{family}_satellite_model_settings",
        "group": f"{family}_satellite_model_settings",
        "profile": family,
        "title": "Echo Wake Word" if echo else "microWakeWord Satellites",
        "subtitle": (
            "Used automatically by Echo firmware that advertises openWakeWord support. "
            if echo
            else "Used automatically by ESP and other satellites that support microWakeWord only. "
        ) + f"Changes apply immediately to {connected} connected satellite(s) in this group.",
        "sections": (
            native_live_settings.echo_model_settings_sections()
            if echo
            else native_live_settings.mww_model_settings_sections()
        ),
        "save_action": "voice_global_satellite_settings_save",
        "save_label": "Apply Wake Profile",
        "remove_action": "",
    }


def _shared_wake_model_settings_item_form(native_status: Dict[str, Any]) -> Dict[str, Any]:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    connected = sum(
        1
        for row in clients.values()
        if isinstance(row, dict) and bool(row.get("connected"))
    )
    return {
        "id": "voice_shared_wake_model_settings",
        "group": "wake_model_settings",
        "profile": "shared",
        "title": "Wake Word",
        "subtitle": (
            "One wake phrase for every satellite. ESP and other MWW-only devices use the microWakeWord model; "
            "OWW-capable devices can use the matching openWakeWord model alone or in Dual Wake mode. "
            f"Changes apply immediately to {connected} connected satellite(s)."
        ),
        "sections": native_live_settings.shared_wake_model_settings_sections(),
        "save_action": "voice_global_satellite_settings_save",
        "save_label": "Apply Wake Profile",
        "remove_action": "",
    }


def _wake_trainer_settings_item_form(native_status: Dict[str, Any]) -> Dict[str, Any]:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    connected = sum(
        1
        for row in clients.values()
        if isinstance(row, dict) and bool(row.get("connected"))
    )
    return {
        "id": "voice_global_wake_trainer_settings",
        "group": "global_wake_trainer_settings",
        "title": "Wake Word Trainer Feedback",
        "subtitle": f"Shared by all wake-capable satellites ({connected} connected).",
        "sections": native_live_settings.wake_trainer_settings_sections(),
        "save_action": "voice_global_satellite_settings_save",
        "save_label": "Apply Trainer Settings",
        "remove_action": "",
    }


def _stereo_pair_member_options(
    native_status: Dict[str, Any],
    *,
    current_selector: str = "",
) -> List[Dict[str, str]]:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    rows: List[Dict[str, str]] = [{"value": "", "label": "Select a satellite"}]
    seen = {""}
    required = {"sendspin_player", "sendspin_output_channel_selection"}
    for selector, raw in sorted(clients.items(), key=lambda item: esphome_runtime.text(item[0])):
        if not isinstance(raw, dict) or not bool(raw.get("connected")):
            continue
        token = esphome_runtime.text(selector)
        capabilities = raw.get("capabilities") if isinstance(raw.get("capabilities"), dict) else {}
        try:
            sendspin_version = int(float(capabilities.get("sendspin_version") or 0))
        except Exception:
            sendspin_version = 0
        if sendspin_version < 1 or any(not bool(capabilities.get(name)) for name in required):
            continue
        name = esphome_runtime.text(raw.get("device_name")) or token
        room = esphome_runtime.text(raw.get("room"))
        suffix = f" • {room}" if room and room.lower() != name.lower() else ""
        rows.append({"value": token, "label": f"{name}{suffix}"})
        seen.add(token)
    current = esphome_runtime.text(current_selector)
    if current and current not in seen:
        rows.append({"value": current, "label": f"{current} (offline or update required)"})
    return rows


def _stereo_pair_ready(pair: Dict[str, Any], native_status: Dict[str, Any]) -> bool:
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    for selector in (
        esphome_runtime.text(pair.get("left_selector")),
        esphome_runtime.text(pair.get("right_selector")),
    ):
        row = clients.get(selector) if isinstance(clients.get(selector), dict) else {}
        capabilities = row.get("capabilities") if isinstance(row.get("capabilities"), dict) else {}
        try:
            sendspin_version = int(float(capabilities.get("sendspin_version") or 0))
        except Exception:
            sendspin_version = 0
        if (
            not bool(row.get("connected"))
            or sendspin_version < 1
            or not bool(capabilities.get("sendspin_player"))
            or not bool(capabilities.get("sendspin_output_channel_selection"))
        ):
            return False
    return True


def _stereo_pair_fields(pair: Dict[str, Any], native_status: Dict[str, Any]) -> List[Dict[str, Any]]:
    left_selector = esphome_runtime.text(pair.get("left_selector"))
    right_selector = esphome_runtime.text(pair.get("right_selector"))
    return [
        {
            "key": "name",
            "label": "Pair Name",
            "type": "text",
            "value": esphome_runtime.text(pair.get("name")),
            "placeholder": "Master Bedroom Stereo",
            "description": "This appears as one destination throughout Tater.",
        },
        {
            "key": "left_selector",
            "label": "Left Satellite",
            "type": "select",
            "value": left_selector,
            "options": _stereo_pair_member_options(native_status, current_selector=left_selector),
        },
        {
            "key": "right_selector",
            "label": "Right Satellite",
            "type": "select",
            "value": right_selector,
            "options": _stereo_pair_member_options(native_status, current_selector=right_selector),
        },
        {
            "key": "left_volume_percent",
            "label": "Left Balance",
            "type": "number",
            "value": int(
                pair.get("left_volume_percent")
                if pair.get("left_volume_percent") is not None
                else 100
            ),
            "min": 0,
            "max": 100,
            "step": 1,
            "suffix": "%",
        },
        {
            "key": "right_volume_percent",
            "label": "Right Balance",
            "type": "number",
            "value": int(
                pair.get("right_volume_percent")
                if pair.get("right_volume_percent") is not None
                else 100
            ),
            "min": 0,
            "max": 100,
            "step": 1,
            "suffix": "%",
        },
        {
            "key": "left_delay_ms",
            "label": "Left Delay",
            "type": "number",
            "value": int(pair.get("left_delay_ms") or 0),
            "min": 0,
            "max": 250,
            "step": 1,
            "suffix": "ms",
            "description": "Optional acoustic calibration. Leave both delays at zero initially.",
        },
        {
            "key": "right_delay_ms",
            "label": "Right Delay",
            "type": "number",
            "value": int(pair.get("right_delay_ms") or 0),
            "min": 0,
            "max": 250,
            "step": 1,
            "suffix": "ms",
        },
    ]


def _stereo_pair_item_forms(native_status: Dict[str, Any]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for pair in stereo_pairs.list_pairs():
        ready = _stereo_pair_ready(pair, native_status)
        rows.append(
            {
                "id": pair.get("selector"),
                "group": "stereo_pair",
                "title": pair.get("name") or "Stereo Pair",
                "subtitle": "Sendspin left/right Tater satellite pair",
                "detail": (
                    "Ready for Sendspin synchronized playback"
                    if ready
                    else "Unavailable until both satellites are connected with current firmware"
                ),
                "connected": ready,
                "hero_badges": [
                    {"label": "Stereo", "tone": "active"},
                    {"label": "Ready" if ready else "Unavailable", "tone": "active" if ready else "warning"},
                ],
                "summary_rows": [
                    {"label": "Left", "value": pair.get("left_selector")},
                    {"label": "Right", "value": pair.get("right_selector")},
                ],
                "fields": _stereo_pair_fields(pair, native_status),
                "save_action": "voice_stereo_pair_save",
                "save_label": "Save Pair",
                "remove_action": "voice_stereo_pair_remove",
                "remove_label": "Delete Pair",
                "remove_confirm": f"Delete stereo pair {pair.get('name') or pair.get('id')}?",
                "show_entity_refresh": False,
            }
        )
    rows.append(
        {
            "id": "stereo:new",
            "group": "stereo_pair_create",
            "title": "Create Stereo Pair",
            "subtitle": "Combine two Sendspin-enabled Tater Native satellites into one synchronized destination.",
            "detail": "Choose which satellite is physically on the left and right.",
            "connected": False,
            "hero_badges": [{"label": "New Pair", "tone": "muted"}],
            "fields": _stereo_pair_fields(
                {
                    "name": "",
                    "left_volume_percent": 100,
                    "right_volume_percent": 100,
                    "left_delay_ms": 0,
                    "right_delay_ms": 0,
                },
                native_status,
            ),
            "save_action": "voice_stereo_pair_save",
            "save_label": "Create Pair",
            "show_entity_refresh": False,
        }
    )
    return rows


def _wake_trainer_link_item_form() -> Dict[str, Any]:
    link = wake_trainer_link.status()
    linked = bool(link.get("linked"))
    return {
        "id": "voice_wake_trainer_link",
        "group": "wake_trainer_link",
        "title": "Auto-training link",
        "subtitle": (
            "Optional: automatically apply newly trained wake models. "
            "Satellite audio uploads only need the trainer URL, not this link."
        ),
        "linked": linked,
        "status_label": "Linked" if linked else "Not Linked",
        "trainer_name": esphome_runtime.text(link.get("trainer_name")) or "Wake Word Trainer",
        "trainer_url": esphome_runtime.text(link.get("trainer_url")),
        "publish_base_url": esphome_runtime.text(link.get("publish_base_url")),
        "linked_at": esphome_runtime.text(link.get("linked_at")),
        "last_publish_at": esphome_runtime.text(link.get("last_publish_at")),
        "last_wake_word": esphome_runtime.text(link.get("last_wake_word")),
        "start_action": "voice_wake_trainer_link_pairing_start",
        "status_action": "voice_wake_trainer_link_pairing_status",
        "unlink_action": "voice_wake_trainer_link_unlink",
    }


def _room_verifier_snapshot(wake_engine: dict[str, Any], connected: bool) -> dict[str, Any] | None:
    """Read the satellite's on-device verifier counters independently of STT."""
    report = wake_engine.get("room_verifier")
    if not isinstance(report, dict) or not report:
        return None

    def count(key: str) -> int:
        value = report.get(key)
        return max(0, value) if type(value) is int else 0

    def measurement(key: str) -> float | int | None:
        value = report.get(key)
        return value if type(value) in (int, float) and float("-inf") < value < float("inf") else None

    mode = report.get("mode")
    mode = mode if mode in ("off", "observe", "enforce") else None
    observed = count("observed")
    rejected = min(observed, count("would_reject"))
    failures = count("failures")
    if mode == "off":
        last_score = threshold = last_ms = None
    else:
        last_score = measurement("last_score") if observed else None
        threshold = measurement("threshold")
        last_ms = measurement("last_ms") if observed else None
    last_result = None
    if last_score is not None and threshold is not None:
        rejected_last = last_score < threshold
        if mode == "enforce":
            last_result = "Rejected" if rejected_last else "Accepted"
        else:
            last_result = "Would reject" if rejected_last else "Would accept"

    if not connected:
        status = "Offline"
    elif report.get("enabled") is False:
        status = "Disabled"
    elif report.get("enabled") is True and report.get("last_error"):
        status = "Unavailable"
    elif report.get("profile_available") is False and not failures:
        status = "No verifier in wake model"
    elif mode == "off":
        status = "Off"
    elif report.get("ready") is True:
        status = {"observe": "Observe", "enforce": "Enforcing"}.get(mode, "Ready")
    else:
        status = "Unavailable" if failures else "Starting"

    return {
        "mode": mode,
        "status": status,
        "observed": observed,
        "would_accept": observed - rejected,
        "would_reject": rejected,
        "skipped": count("skipped"),
        "failures": failures,
        "arena_bytes": count("arena_bytes"),
        "last_result": last_result,
        "last_score": last_score,
        "threshold": threshold,
        "last_ms": last_ms if last_ms is not None and last_ms >= 0 else None,
    }


def _room_verifier_rows(clients: Dict[str, Any]) -> List[Dict[str, Any]]:
    rows = []
    for selector, client in clients.items():
        if not isinstance(client, dict):
            continue
        status = client.get("last_status")
        wake_engine = status.get("wake_engine") if isinstance(status, dict) else None
        if not isinstance(wake_engine, dict):
            continue
        report = _room_verifier_snapshot(wake_engine, bool(client.get("connected")))
        if report is None:
            continue
        name = (
            esphome_runtime.text(client.get("device_name"))
            or esphome_runtime.text(client.get("name"))
            or esphome_runtime.text(selector)
        )
        rows.append({"selector": selector, "satellite": name, **report})
    return sorted(rows, key=lambda row: (row["satellite"].casefold(), row["selector"]))


def _wake_verifier_controls(
    clients: Dict[str, Any], registry: Dict[str, Any], global_settings: Dict[str, Any]
) -> Dict[str, Any]:
    devices = []
    for selector in clients.keys() | registry.keys():
        live = clients.get(selector) or {}
        saved = registry.get(selector) or {}
        if not isinstance(live, dict):
            continue
        metadata = saved.get("metadata") or {}
        capabilities = live.get("capabilities") or metadata.get("capabilities") or {}
        status = live.get("last_status") or {}
        wake = status.get("wake_engine") or {}
        devices.append({
            "selector": selector,
            "satellite": live.get("device_name") or live.get("name") or saved.get("name") or selector,
            "connected": bool(live.get("connected")),
            "room_supported": capabilities.get("room_verifier_toggle") is True,
            "room_update_needed": bool(capabilities.get("wake_bundle_verifier_version") or wake.get("room_verifier")),
            "stt_supported": bool(capabilities.get("wake_verifier") or capabilities.get("wake_audio_streaming_version") or wake.get("verifier")),
            **native_live_settings.wake_verifier_overrides(selector),
        })
    return {
        "room": "on" if global_settings.get("room_verifier_enabled", True) else "off",
        "stt": global_settings["wake_verifier_mode"],
        "devices": sorted(devices, key=lambda row: (str(row["satellite"]).casefold(), row["selector"])),
    }


def _wake_verifier_item_form(native_status: Dict[str, Any]) -> Dict[str, Any]:
    try:
        from . import voice_pipeline as vp

        selected_stt_engine = esphome_runtime.text(vp._selected_stt_backend())
    except Exception:
        selected_stt_engine = ""
    clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    voice_metrics = esphome_runtime.voice_metrics_snapshot()
    metrics_devices = voice_metrics.get("devices") if isinstance(voice_metrics.get("devices"), dict) else {}
    persistent_period = float(voice_metrics.get("period_started_ts") or 0.0) > 0.0
    retention_days = int(voice_metrics.get("retention_days") or 30)
    registry = {
        esphome_runtime.text(row.get("selector")): row
        for row in esphome_runtime.load_satellite_registry()
        if isinstance(row, dict) and _is_native_satellite_row(row) and esphome_runtime.text(row.get("selector"))
    }
    client_selectors = {
        esphome_runtime.text(selector)
        for selector, row in clients.items()
        if esphome_runtime.text(selector)
        and isinstance(row, dict)
        and (
            bool(row.get("connected"))
            or (
                isinstance(row.get("wake_verifier"), dict)
                and (
                    int(row["wake_verifier"].get("count") or 0) > 0
                    or int(row["wake_verifier"].get("rejections") or 0) > 0
                    or bool(row["wake_verifier"].get("last"))
                )
            )
        )
    }
    selectors = client_selectors | {
        esphome_runtime.text(selector)
        for selector, row in metrics_devices.items()
        if esphome_runtime.text(selector).startswith("native:")
        and isinstance(row, dict)
        and (
            int(row.get("wake_verifier_checks") or 0) > 0
            or int(row.get("wake_verifier_rejections") or 0) > 0
            or int(row.get("wake_verifier_fail_open") or 0) > 0
            or bool(row.get("wake_verifier_last"))
        )
    }
    rows: List[Dict[str, Any]] = []
    total_checks = 0
    total_rejected = 0
    total_fail_open = 0
    threshold = esphome_settings.wake_verifier_threshold()
    verifier_timing = native_live_settings.settings_snapshot()

    for selector in sorted(selectors, key=esphome_runtime.text):
        raw_row = clients.get(selector) if isinstance(clients.get(selector), dict) else {}
        saved_row = registry.get(selector) if isinstance(registry.get(selector), dict) else {}
        server = raw_row.get("wake_verifier") if isinstance(raw_row.get("wake_verifier"), dict) else {}
        last = server.get("last") if isinstance(server.get("last"), dict) else {}
        last_status = raw_row.get("last_status") if isinstance(raw_row.get("last_status"), dict) else {}
        wake_engine = last_status.get("wake_engine") if isinstance(last_status.get("wake_engine"), dict) else {}
        device = wake_engine.get("verifier") if isinstance(wake_engine.get("verifier"), dict) else {}
        persisted = metrics_devices.get(selector) if isinstance(metrics_devices.get(selector), dict) else {}

        server_checks = int(server.get("count") or 0)
        server_rejected = int(server.get("rejections") or 0)
        device_checks = int(device.get("completed") or 0)
        device_rejected = int(device.get("rejections") or 0)
        if persistent_period:
            checks = int(persisted.get("wake_verifier_checks") or 0)
            rejected = min(checks, int(persisted.get("wake_verifier_rejections") or 0))
            fail_open = int(persisted.get("wake_verifier_fail_open") or 0)
            last = persisted.get("wake_verifier_last") if isinstance(persisted.get("wake_verifier_last"), dict) else {}
        else:
            checks = max(server_checks, device_checks)
            rejected = min(checks, max(server_rejected, device_rejected))
            fail_open = int(device.get("fail_open") or 0)
        accepted = max(0, checks - rejected)
        total_checks += checks
        total_rejected += rejected
        total_fail_open += fail_open

        connected = bool(raw_row.get("connected"))
        supported = bool(device) or bool(last)
        if connected and supported:
            status_label = "Ready"
        elif connected:
            status_label = "No verifier firmware"
        else:
            status_label = "Offline"

        if last:
            if not bool(last.get("available", True)):
                last_result = "Fail-open"
            else:
                last_result = "Accepted" if bool(last.get("accepted")) else "Rejected"
        else:
            reason = "" if persistent_period else esphome_runtime.text(device.get("last_reason"))
            last_result = reason.replace("_", " ").title() if reason else "—"

        transcript = esphome_runtime.text(last.get("transcript")) or "—"
        if last and bool(last.get("available", True)):
            last_threshold = max(0.5, min(1.0, float(last.get("threshold") or threshold)))
            score = (
                f"{float(last.get('score') or 0.0) * 100:.0f}% match · "
                f"{last_threshold * 100:.0f}% required"
            )
        else:
            score = "—"
        stt_ms = f"{float(last.get('stt_ms') or 0.0):.1f} ms" if last else "—"
        stt_engine = (
            esphome_runtime.text(last.get("stt_engine"))
            or esphome_runtime.text(last.get("stt_engine_selected"))
            or selected_stt_engine
            or "—"
        )
        last_selected_stt_engine = esphome_runtime.text(last.get("stt_engine_selected"))
        if last and last_selected_stt_engine and selected_stt_engine and last_selected_stt_engine != selected_stt_engine:
            stt_engine = f"{stt_engine} (previous)"
        elif (
            last
            and esphome_runtime.text(last.get("stt_fallback_reason"))
            and last_selected_stt_engine
            and stt_engine != last_selected_stt_engine
        ):
            stt_engine = f"{stt_engine} (fallback)"
        name = (
            esphome_runtime.text(raw_row.get("device_name"))
            or esphome_runtime.text(raw_row.get("name"))
            or esphome_runtime.text(saved_row.get("name"))
            or esphome_runtime.text(selector)
        )
        rows.append(
            {
                "selector": selector,
                "satellite": name,
                "status": status_label,
                "checks": checks,
                "accepted": accepted,
                "rejected": rejected,
                "fail_open": fail_open,
                "last_result": last_result,
                "transcript": transcript,
                "score": score,
                "stt_ms": stt_ms,
                "stt_engine": stt_engine,
            }
        )

    accepted_total = max(0, total_checks - total_rejected)
    mode = esphome_settings.wake_verifier_mode()
    return {
        "id": "global_wake_verifier",
        "group": "wake_verifier",
        "title": "STT Wake Verification",
        "room_verifier": _room_verifier_rows(clients),
        "controls": _wake_verifier_controls(clients, registry, verifier_timing),
        "subtitle": (
            "Observe records decisions without blocking; "
            "Enabled rejects transcript mismatches and allows listening on empty STT results, errors, or timeouts. "
            "Verification uses the STT backend selected in Model Settings."
        ),
        "sections": [
            {
                "label": "Global Mode",
                "fields": [
                    {
                        "key": esphome_settings.VOICE_WAKE_VERIFIER_MODE_KEY,
                        "label": "Wake Verifier",
                        "type": "select",
                        "value": mode,
                        "default": "off",
                        "options": [
                            {"value": "off", "label": "Disabled"},
                            {"value": "observe", "label": "Observe"},
                            {"value": "enforce", "label": "Enabled"},
                        ],
                        "description": "The selected mode is pushed immediately to all connected satellites and is sent to satellites that connect later.",
                    },
                    {
                        "key": esphome_settings.VOICE_WAKE_VERIFIER_THRESHOLD_KEY,
                        "label": "STT Match Threshold",
                        "type": "range",
                        "value": threshold,
                        "default": 0.85,
                        "min": 0.5,
                        "max": 1.0,
                        "step": 0.01,
                        "format": "percent",
                        "description": "Minimum transcript similarity required in Enabled mode. Higher is stricter; lower tolerates harmless STT substitutions. The on-device wake model remains the first check.",
                    },
                    {
                        "key": "wake_verifier_window_ms",
                        "label": "Verification audio window",
                        "type": "range",
                        "value": verifier_timing["wake_verifier_window_ms"],
                        "default": 1000,
                        "min": 500,
                        "max": 2000,
                        "step": 100,
                        "format": "milliseconds",
                        "min_label": "shorter clip",
                        "max_label": "more audio context",
                        "description": "How much buffered audio before wake detection is sent to STT. Try 2000 ms if short clips return no text. This changes the audio clip length, not how long the satellite waits for a result.",
                    },
                    {
                        "key": "wake_verifier_timeout_ms",
                        "label": "Wait for wake check",
                        "type": "range",
                        "value": verifier_timing["wake_verifier_timeout_ms"],
                        "default": 500,
                        "min": 500,
                        "max": 2000,
                        "step": 100,
                        "format": "milliseconds",
                        "min_label": "shorter wait",
                        "max_label": "more time to verify",
                        "description": "Maximum time to wait for the wake check. Try 1000 ms if checks time out. Results are used as soon as they arrive; this does not add a fixed delay. If no result arrives, listening is allowed.",
                    },
                    {
                        "key": "wake_verifier_summary",
                        "label": "Current Results",
                        "type": "text",
                        "read_only": True,
                        "value": (
                            f"{total_checks} checks • {accepted_total} accepted • {total_rejected} rejected • "
                            f"{total_fail_open} fail-open"
                        ),
                        "description": f"Stored in Redis for a {retention_days}-day statistics period and preserved across Tater and satellite restarts.",
                    },
                    {
                        "key": "wake_verifier_stt_engine",
                        "label": "Configured STT Engine",
                        "type": "text",
                        "read_only": True,
                        "value": selected_stt_engine or "Unavailable",
                        "description": "Wake verification follows the STT backend selected in Model Settings. A runtime fallback is shown per satellite when the selected local backend is unavailable.",
                    },
                ],
            },
            {
                "label": "Results By Satellite",
                "fields": [
                    {
                        "key": "wake_verifier_results",
                        "label": "Latest verifier results",
                        "type": "table",
                        "full_width": True,
                        "columns": [
                            {"key": "satellite", "label": "Satellite"},
                            {"key": "status", "label": "Status"},
                            {"key": "checks", "label": "Checks"},
                            {"key": "accepted", "label": "Accepted"},
                            {"key": "rejected", "label": "Rejected"},
                            {"key": "fail_open", "label": "Fail-open"},
                            {"key": "last_result", "label": "Last"},
                            {"key": "transcript", "label": "Transcript"},
                            {"key": "score", "label": "Match"},
                            {"key": "stt_engine", "label": "Last STT Engine"},
                            {"key": "stt_ms", "label": "STT"},
                        ],
                        "rows": rows,
                        "description": "Observe mode populates this table while allowing every wake to continue normally. Each row shows the engine used for its most recent check; run a new wake after changing STT backends to update it.",
                    }
                ],
            },
        ],
        "save_action": "voice_wake_verifier_save",
        "save_label": "Apply To All Satellites",
        "reset_action": "voice_wake_verifier_stats_reset",
        "reset_label": "Reset Verification Stats",
        "reset_confirm": (
            "Reset stored STT wake-verification statistics for every satellite and clear disconnected "
            "satellites from this table?"
        ),
        "remove_action": "",
    }


def _native_log_entries(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        seq = int(row.get("seq") or 0)
        ts_value = float(row.get("ts") or 0.0)
        level = esphome_runtime.text(row.get("level")) or "info"
        message = esphome_runtime.text(row.get("message"))
        if not message:
            continue
        timestamp = "-"
        with contextlib.suppress(Exception):
            if ts_value > 0:
                import time

                timestamp = time.strftime("%H:%M:%S", time.localtime(ts_value))
        entries.append(
            {
                "seq": seq,
                "ts": ts_value,
                "level": level,
                "message": message,
                "display": f"[{timestamp}] [{level}] {message}",
            }
        )
    return entries


def _native_logs_payload(selector: str, *, after_seq: int = 0, start: bool = False, stop: bool = False) -> Dict[str, Any]:
    if stop:
        return {"ok": True, "selector": selector, "active": False, "stopped": False, "viewer_count": 0}
    result = native_satellite.run_on_runtime_loop(
        native_satellite.logs(selector, after_seq=after_seq, limit=200),
        timeout=3.0,
    )
    if not isinstance(result, dict):
        result = {}
    rows = list(result.get("logs") or []) if isinstance(result.get("logs"), list) else []
    entries = _native_log_entries(rows)
    cursor = after_seq
    for entry in entries:
        cursor = max(cursor, int(entry.get("seq") or 0))
    if start:
        entries.insert(
            0,
            {
                "seq": 0,
                "level": "info",
                "message": "Native satellite log feed opened.",
                "display": "Native satellite log feed opened.",
            },
        )
    return {
        "ok": True,
        "selector": selector,
        "active": True,
        "connected": True,
        "cursor": cursor,
        "entries": entries,
        "viewer_count": 1,
    }


def _native_detail_row(key: str, label: str, value: Any) -> Dict[str, str]:
    if value is None:
        display = "-"
    elif isinstance(value, bool):
        display = "On" if value else "Off"
    else:
        display = str(value).strip() or "-"
    return {
        "key": key,
        "label": label,
        "value": display,
    }


def _native_queue_label(depth: Any, capacity: Any) -> Optional[str]:
    if depth is None and capacity is None:
        return None
    if capacity is None:
        return str(depth)
    return f"{depth or 0} / {capacity}"


def _native_ms_label(value: Any) -> Optional[str]:
    if value is None:
        return None
    return f"{value} ms"


def _native_first_value(*values: Any) -> Any:
    for value in values:
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        return value
    return None


def _native_number_label(value: Any) -> str:
    if value is None:
        return "Unavailable"
    try:
        number = float(value)
    except Exception:
        return esphome_runtime.text(value) or "Unavailable"
    if number.is_integer():
        return str(int(number))
    return f"{number:.3f}".rstrip("0").rstrip(".")


def _native_positive_value(value: Any) -> Any:
    try:
        return value if float(value) > 0 else None
    except Exception:
        return None


def _native_model_label(value: Any) -> str:
    token = esphome_runtime.text(value)
    if not token:
        return "Unavailable"
    if token.lower() in {"hey_tater", "hey tater"}:
        return "Hey Tater"
    return token


def _native_wake_mode(wake_engine: Dict[str, Any], live_settings: Dict[str, Any] | None = None) -> str:
    if esphome_runtime.as_bool(wake_engine.get("timer_stop_mode_active"), False):
        return "timer_stop"
    if wake_engine.get("runtime_enabled") is False:
        return "disabled"
    configured = live_settings is not None
    live_settings = live_settings or {}
    if esphome_runtime.lower(live_settings.get("wake_engine")) in {"off", "button", "disabled"}:
        return "disabled"

    raw_mode = esphome_runtime.lower(
        _native_first_value(wake_engine.get("mode"), wake_engine.get("name"))
    ).replace("+", "_").replace("-", "_")
    aliases = {
        "micro_wake_word": "mww",
        "microwakeword": "mww",
        "mww_only": "mww",
        "open_wake_word": "oww",
        "openwakeword": "oww",
        "oww_only": "oww",
        "nano_wake_word": "nww",
        "nanowakeword": "nww",
        "nww_only": "nww",
        "dual": "mww_oww",
        "dual_oww": "mww_oww",
        "dual_nww": "mww_nww",
    }
    raw_mode = aliases.get(raw_mode, raw_mode)
    if raw_mode in {"mww", "oww", "nww", "mww_oww", "mww_nww", "disabled", "off"}:
        return "disabled" if raw_mode == "off" else raw_mode

    confirmation = wake_engine.get("confirmation") if isinstance(wake_engine.get("confirmation"), dict) else {}
    openwakeword = wake_engine.get("openwakeword") if isinstance(wake_engine.get("openwakeword"), dict) else {}
    nanowakeword = wake_engine.get("nanowakeword") if isinstance(wake_engine.get("nanowakeword"), dict) else {}
    has_runtime_flags = any(
        key in wake_engine for key in ("mww_enabled", "oww_enabled", "nww_enabled")
    ) or any("enabled" in item for item in (openwakeword, nanowakeword))
    if has_runtime_flags:
        mww_enabled = esphome_runtime.as_bool(wake_engine.get("mww_enabled"), False)
        oww_enabled = esphome_runtime.as_bool(
            _native_first_value(openwakeword.get("enabled"), wake_engine.get("oww_enabled")),
            False,
        )
        nww_enabled = esphome_runtime.as_bool(
            _native_first_value(nanowakeword.get("enabled"), wake_engine.get("nww_enabled")),
            False,
        )
        if mww_enabled and nww_enabled:
            return "mww_nww"
        if mww_enabled and oww_enabled:
            return "mww_oww"
        if nww_enabled:
            return "nww"
        if oww_enabled:
            return "oww"
        if mww_enabled:
            return "mww"

    confirmation_mode = aliases.get(
        esphome_runtime.lower(confirmation.get("mode")).replace("+", "_").replace("-", "_"),
        "",
    )
    if confirmation_mode in {"oww", "nww", "mww_oww", "mww_nww"}:
        return confirmation_mode

    configured_mode = esphome_runtime.lower(live_settings.get("wake_detector_mode")).replace("+", "_").replace("-", "_")
    configured_mode = aliases.get(configured_mode, configured_mode)
    if configured_mode in {"mww", "oww", "nww", "mww_oww", "mww_nww"}:
        return configured_mode
    if esphome_runtime.as_bool(live_settings.get("wake_nww_enabled"), False):
        return "mww_nww" if esphome_runtime.as_bool(live_settings.get("wake_mww_enabled"), False) else "nww"
    if esphome_runtime.as_bool(live_settings.get("wake_oww_enabled"), False):
        return "mww_oww" if esphome_runtime.as_bool(live_settings.get("wake_mww_enabled"), False) else "oww"
    if configured or wake_engine.get("active_wake_word") or wake_engine.get("active_wake_label"):
        return "mww"
    return "unknown"


def _native_wake_mode_label(mode: str) -> str:
    return {
        "mww": "MWW only",
        "oww": "OWW only",
        "nww": "NWW only",
        "mww_oww": "MWW + OWW",
        "mww_nww": "MWW + NWW",
        "timer_stop": "Timer Stop",
        "disabled": "Disabled",
    }.get(mode, "Not reported")


def _native_detector_label(mode: str) -> str:
    return {
        "mww": "microWakeWord",
        "oww": "openWakeWord",
        "nww": "NanoWakeWord",
        "mww_oww": "microWakeWord + openWakeWord",
        "mww_nww": "microWakeWord + NanoWakeWord",
        "timer_stop": "Timer Stop wake word",
        "disabled": "Disabled",
    }.get(mode, "Wake detector")


def _native_model_source_label(source: Any) -> str:
    token = esphome_runtime.lower(source)
    return {
        "embedded": "Built into firmware",
        "internal": "Built into firmware",
        "builtin": "Built into firmware",
        "built_in": "Built into firmware",
        "built-in": "Built into firmware",
        "url": "Downloaded",
        "custom_url": "Downloaded",
        "download": "Downloaded",
        "cached": "Downloaded (cached)",
        "embedded_or_custom": "Built-in or downloaded (firmware did not specify)",
    }.get(token, esphome_runtime.text(source) or "Not reported")


def _native_wake_model_rows(
    wake_engine: Dict[str, Any],
    mode: str,
) -> tuple[List[Dict[str, str]], str, str]:
    confirmation = wake_engine.get("confirmation") if isinstance(wake_engine.get("confirmation"), dict) else {}
    openwakeword = wake_engine.get("openwakeword") if isinstance(wake_engine.get("openwakeword"), dict) else {}
    nanowakeword = wake_engine.get("nanowakeword") if isinstance(wake_engine.get("nanowakeword"), dict) else {}
    dual = mode in {"mww_oww", "mww_nww"}
    rows = [_native_detail_row("native_detector_mode", "Detector Mode", _native_wake_mode_label(mode))]
    summaries: List[str] = []
    sources: List[str] = []

    def append_lane(lane: str, runtime: Dict[str, Any], *, main: bool = False) -> None:
        prefix = lane.upper() if dual else ""
        key_prefix = f"native_{lane}"
        detector = {"mww": "microWakeWord", "oww": "openWakeWord", "nww": "NanoWakeWord"}[lane]
        if main:
            model = _native_first_value(
                wake_engine.get("model"),
                wake_engine.get("active_wake_label"),
                wake_engine.get("active_wake_word"),
            )
            source = _native_first_value(
                wake_engine.get("active_model_source"),
                wake_engine.get("source"),
            )
            threshold = _native_positive_value(wake_engine.get("threshold"))
            window = _native_positive_value(wake_engine.get("sliding_window"))
            close_miss = _native_positive_value(wake_engine.get("close_miss_threshold"))
            ready_value = wake_engine.get("ready")
            architecture = ""
            patience = None
        else:
            model = _native_first_value(
                runtime.get("model"),
                wake_engine.get(f"{lane}_model"),
                wake_engine.get("active_wake_label") if not dual else None,
                wake_engine.get("active_wake_word") if not dual else None,
            )
            source = _native_first_value(runtime.get("source"), wake_engine.get("source") if not dual else None)
            threshold = runtime.get("threshold")
            window = None
            close_miss = None
            patience = runtime.get("patience")
            ready_value = runtime.get("ready")
            architecture = esphome_runtime.text(runtime.get("architecture"))

        enabled_value = runtime.get("enabled") if not main else True
        downloading = esphome_runtime.as_bool(
            _native_first_value(runtime.get("downloading"), wake_engine.get("custom_download_running")),
            False,
        )
        last_error = esphome_runtime.text(_native_first_value(runtime.get("last_error"), wake_engine.get("last_error")))
        if downloading:
            status_label = "Downloading"
        elif enabled_value is not None and not esphome_runtime.as_bool(enabled_value, True):
            status_label = "Disabled"
        elif esphome_runtime.as_bool(ready_value, False):
            # ESP firmware also uses last_error for successful cache/load notes.
            status_label = "Ready"
        elif last_error:
            status_label = f"Error: {last_error}"
        elif ready_value is None:
            status_label = "Unavailable"
        else:
            status_label = "Ready" if esphome_runtime.as_bool(ready_value, False) else "Not Ready"

        model_label = _native_model_label(model)
        source_label = _native_model_source_label(source)
        summaries.append(f"{prefix + ': ' if prefix else ''}{model_label}")
        if source_label not in sources:
            sources.append(source_label)
        label = lambda name: f"{prefix} {name}" if prefix else name
        rows.extend(
            [
                _native_detail_row(f"{key_prefix}_detector", label("Detector"), detector),
                _native_detail_row(f"{key_prefix}_status", label("Status"), status_label),
                _native_detail_row(f"{key_prefix}_model", label("Model"), model_label),
                _native_detail_row(f"{key_prefix}_source", label("Source"), source_label),
            ]
        )
        if architecture:
            rows.append(_native_detail_row(f"{key_prefix}_architecture", label("Architecture"), architecture.upper()))
        runtime_name = esphome_runtime.text(runtime.get("runtime"))
        runtime_version = esphome_runtime.text(runtime.get("runtime_version"))
        if runtime_name or runtime_version:
            runtime_label = " ".join(bit for bit in (runtime_name, runtime_version) if bit)
            rows.append(_native_detail_row(f"{key_prefix}_runtime", label("Runtime"), runtime_label))
        if threshold is not None:
            rows.append(_native_detail_row(f"{key_prefix}_threshold", label("Threshold"), _native_number_label(threshold)))
        if window is not None:
            rows.append(_native_detail_row(f"{key_prefix}_window", label("Sliding Window"), _native_number_label(window)))
        if patience is not None:
            rows.append(_native_detail_row(f"{key_prefix}_patience", label("Patience"), _native_number_label(patience)))
        if close_miss is not None:
            rows.append(
                _native_detail_row(
                    f"{key_prefix}_close_miss",
                    label("Close-Miss Threshold"),
                    _native_number_label(close_miss),
                )
            )
        revision = esphome_runtime.text(runtime.get("revision") or (wake_engine.get("revision") if main else ""))
        if revision:
            revision_label = revision if len(revision) <= 16 else f"{revision[:12]}…"
            rows.append(_native_detail_row(f"{key_prefix}_revision", label("Revision"), revision_label))

        stats = (
            wake_engine
            if main
            else runtime.get("scorer_stats") if isinstance(runtime.get("scorer_stats"), dict) else runtime
        )
        processed = _native_first_value(
            stats.get("processed"),
            stats.get("inferences"),
            stats.get("totalChunks"),
            stats.get("chunks"),
        )
        detections = _native_first_value(stats.get("detections"), stats.get("crossings"))
        drops = _native_first_value(stats.get("dropped"), stats.get("totalDrops"), stats.get("drops"))
        errors = _native_first_value(stats.get("errors"), stats.get("totalErrors"))
        health_bits = []
        if processed is not None:
            health_bits.append(f"{processed} processed")
        if detections is not None:
            health_bits.append(f"{detections} detections")
        if drops is not None:
            health_bits.append(f"{drops} drops")
        if errors is not None:
            health_bits.append(f"{errors} errors")
        if health_bits:
            rows.append(_native_detail_row(f"{key_prefix}_health", label("Health"), " · ".join(health_bits)))
        last_score = _native_first_value(runtime.get("last_score"), stats.get("last_score"), stats.get("last_probability"))
        if last_score is not None:
            rows.append(
                _native_detail_row(
                    f"{key_prefix}_last_score",
                    label("Last Score"),
                    _native_number_label(last_score),
                )
            )
        inference_ms = _native_first_value(runtime.get("last_inference_ms"), stats.get("maxInferMs"))
        if inference_ms is not None:
            rows.append(
                _native_detail_row(
                    f"{key_prefix}_inference",
                    label("Inference Time"),
                    f"{_native_number_label(inference_ms)} ms",
                )
            )
        worker_cpu = _native_first_value(runtime.get("worker_cpu"), stats.get("affinityCpu"))
        lanes = stats.get("lanes") if isinstance(stats.get("lanes"), list) else []
        if worker_cpu is None and lanes and isinstance(lanes[0], dict):
            worker_cpu = lanes[0].get("affinityCpu")
        if worker_cpu is not None:
            rows.append(_native_detail_row(f"{key_prefix}_processor", label("Processor"), f"CPU {worker_cpu}"))
        agreement_window_ms = runtime.get("agreement_window_ms")
        if dual and agreement_window_ms is not None:
            rows.append(
                _native_detail_row(
                    f"{key_prefix}_agreement_window",
                    label("Agreement Window"),
                    f"{agreement_window_ms} ms",
                )
            )

    if mode in {"mww", "mww_oww", "mww_nww", "timer_stop"}:
        append_lane("mww", {}, main=True)
    if mode in {"oww", "mww_oww"}:
        runtime = openwakeword or (confirmation if esphome_runtime.lower(confirmation.get("name")) in {"open_wake_word", "openwakeword"} else {})
        append_lane("oww", runtime)
    if mode in {"nww", "mww_nww"}:
        runtime = nanowakeword or (confirmation if esphome_runtime.lower(confirmation.get("name")) in {"nano_wake_word", "nanowakeword"} else {})
        append_lane("nww", runtime)

    return rows, " · ".join(summaries) or "Unavailable", " + ".join(sources) or "Unavailable"


def _native_wake_companion_sections(wake_engine: Dict[str, Any], connected: bool) -> List[Dict[str, Any]]:
    boundary = wake_engine.get("boundary")
    boundary = boundary if isinstance(boundary, dict) else {}
    boundary_ready = boundary.get("ready")
    boundary_rows = [_native_detail_row(
        "native_boundary_status", "Status",
        "Offline" if not connected else
        "Ready" if boundary_ready is True else
        "Not ready" if boundary_ready is False else "Not reported",
    )]
    for key, label in (("model", "Model"), ("reason", "Last Result"), ("estimates", "Estimates"), ("failures", "Failures")):
        if boundary.get(key) is not None:
            boundary_rows.append(_native_detail_row(f"native_boundary_{key}", label, boundary[key]))
    if boundary_ready is True and (_native_positive_value(boundary.get("estimates")) or boundary.get("reason") == "estimated"):
        score = _native_first_value(boundary.get("last_score"), boundary.get("score"))
        if score is not None:
            boundary_rows.append(_native_detail_row("native_boundary_score", "Last Score", _native_number_label(score)))
        if boundary.get("last_offset_ms") is not None:
            boundary_rows.append(_native_detail_row("native_boundary_offset", "Last Offset", _native_ms_label(boundary["last_offset_ms"])))
    if boundary_ready is True and boundary.get("threshold") is not None:
        boundary_rows.append(_native_detail_row("native_boundary_threshold", "Threshold", _native_number_label(boundary["threshold"])))

    room = _room_verifier_snapshot(wake_engine, connected)
    verifier_rows = [_native_detail_row(
        "native_room_verifier_status", "Status", room["status"] if room else "Not reported" if connected else "Offline",
    )]
    if room:
        verifier = wake_engine["room_verifier"]
        if verifier.get("model"):
            verifier_rows.append(_native_detail_row("native_room_verifier_model", "Model", verifier["model"]))
        verifier_rows.extend([
            _native_detail_row("native_room_verifier_checks", "Checks", room["observed"]),
            _native_detail_row("native_room_verifier_rejected", "Rejected" if room["mode"] == "enforce" else "Would Reject", room["would_reject"]),
            _native_detail_row("native_room_verifier_skipped", "Skipped", room["skipped"]),
            _native_detail_row("native_room_verifier_failures", "Failures", room["failures"]),
        ])
        for key, label in (("last_result", "Last Result"), ("last_score", "Last Score"), ("threshold", "Threshold"), ("last_ms", "Last Check Time")):
            if room[key] is not None:
                value = _native_ms_label(room[key]) if key == "last_ms" else _native_number_label(room[key]) if key in {"threshold", "last_score"} else room[key]
                verifier_rows.append(_native_detail_row(f"native_room_verifier_{key}", label, value))

    sections = [
        {"title": "Wake Boundary", "rows": boundary_rows},
        {"title": "On-device Verifier", "rows": verifier_rows},
    ]
    stt = wake_engine.get("verifier")
    if isinstance(stt, dict) and stt:
        stt_rows = [
            _native_detail_row(f"native_stt_verifier_{key}", label, stt[key])
            for key, label in (
                ("completed", "Checks Completed"), ("rejections", "Rejections"),
                ("fail_open", "Continued Without a Result"), ("last_reason", "Last Result"),
            )
            if stt.get(key) is not None
        ]
        if stt.get("pending") is True and connected:
            stt_rows.insert(0, _native_detail_row("native_stt_verifier_status", "Status", "Checking"))
        if stt_rows:
            sections.append({"title": "STT Wake Verification", "rows": stt_rows})
    return sections


def _native_saved_crash_rows(reset: Dict[str, Any]) -> List[Dict[str, str]]:
    valid = reset.get("coredump_valid") is True
    present = valid or reset.get("coredump_present") is True
    if not present and not any(reset.get(key) for key in ("panic_reason", "crash_task", "crash_pc", "backtrace", "coredump_error")):
        return []
    rows = [_native_detail_row(
        "native_coredump", "Saved Core Dump",
        "Valid" if valid else "Present, validation unavailable or failed" if present else "Not reported",
    )]
    size = reset.get("coredump_size")
    if type(size) in (int, float) and 0 < size < float("inf"):
        rows.append(_native_detail_row("native_coredump_size", "Dump Size", f"{size:,.0f} bytes"))
    if crash_pc := reset.get("crash_pc"):
        try:
            crash_pc = f"0x{int(crash_pc):08x}"
        except (TypeError, ValueError):
            pass
        rows.append(_native_detail_row("native_crash_pc", "Crash PC", crash_pc))
    for key, label in (("panic_reason", "Panic Reason"), ("crash_task", "Crash Task"), ("backtrace", "Backtrace"), ("coredump_error", "Dump Validation Error")):
        if reset.get(key):
            rows.append(_native_detail_row(f"native_{key}", label, reset[key]))
    return rows


def _native_client_to_runtime_row(selector: str, row: Dict[str, Any]) -> Dict[str, Any]:
    status = row.get("last_status") if isinstance(row.get("last_status"), dict) else {}
    capabilities = row.get("capabilities") if isinstance(row.get("capabilities"), dict) else {}
    voice = row.get("voice") if isinstance(row.get("voice"), dict) else {}
    auth = row.get("auth") if isinstance(row.get("auth"), dict) else {}
    live_settings = row.get("live_settings") if isinstance(row.get("live_settings"), dict) else {}
    settings_result = row.get("settings_result") if isinstance(row.get("settings_result"), dict) else {}
    wake_engine = status.get("wake_engine") if isinstance(status.get("wake_engine"), dict) else {}
    reset = status.get("reset") if isinstance(status.get("reset"), dict) else {}
    transport = status.get("transport") if isinstance(status.get("transport"), dict) else {}
    usb_ethernet = status.get("usb_ethernet") if isinstance(status.get("usb_ethernet"), dict) else {}
    network = status.get("network") if isinstance(status.get("network"), dict) else {}
    audio_transport = voice.get("audio_transport") if isinstance(voice.get("audio_transport"), dict) else {}
    xmos_firmware = status.get("xmos_firmware") if isinstance(status.get("xmos_firmware"), dict) else {}
    connected = bool(row.get("connected"))
    device_state = esphome_runtime.text(status.get("state"))
    session_state = esphome_runtime.text(voice.get("state")) if voice.get("active") else ""
    state = (session_state or device_state or "Awaiting status") if connected else "Offline"
    room = esphome_runtime.text(row.get("room"))
    board = esphome_runtime.text(row.get("board")) or "native satellite"
    firmware_target = esphome_runtime.text(row.get("firmware_target")) or board
    firmware_version = esphome_runtime.text(row.get("firmware_version"))
    name = esphome_runtime.text(row.get("device_name")) or esphome_runtime.text(row.get("device_id")) or selector
    usb_ethernet_state = esphome_runtime.lower(usb_ethernet.get("state"))
    connection_transport = esphome_runtime.lower(usb_ethernet.get("transport"))
    active_interface = esphome_runtime.lower(network.get("active_interface"))
    reported_transport = {
        "usb_ethernet": "ethernet", "ethernet": "ethernet", "wifi": "wifi", "none": "unknown"
    }.get(active_interface)
    legacy_ethernet = reported_transport is None
    if reported_transport is not None:
        connection_transport = reported_transport
    elif connection_transport not in {"ethernet", "wifi"}:
        connection_transport = {
            "rescue": "wifi",
            "recovering": "ethernet",
        }.get(usb_ethernet_state, "ethernet" if usb_ethernet.get("active") is True else "unknown")
    connection_degraded = connected and legacy_ethernet and usb_ethernet_state in {"recovering", "rescue"}
    if not connected:
        connection_note = "Satellite is offline."
    elif legacy_ethernet and usb_ethernet_state == "rescue":
        reason = esphome_runtime.text(usb_ethernet.get("reason")).replace("-", " ") or "wired connection unhealthy"
        connection_note = f"Connected by Wi-Fi rescue; Ethernet {reason}."
    elif legacy_ethernet and usb_ethernet_state == "recovering":
        connection_note = "Connected by Ethernet; repairing the wired connection."
    elif active_interface == "usb_ethernet":
        connection_note = "Connected by USB Ethernet."
    elif connection_transport == "ethernet":
        interface = esphome_runtime.text(usb_ethernet.get("interface"))
        connection_note = f"Connected by Ethernet{f' on {interface}' if interface else ''}."
    elif connection_transport == "wifi":
        connection_note = "Connected by Wi-Fi."
    else:
        connection_note = "Connected; network status unavailable."

    wake_mode = _native_wake_mode(wake_engine)
    wake_mode_label = _native_wake_mode_label(wake_mode)
    wake_model_rows, active_wake_model, wake_source = _native_wake_model_rows(
        wake_engine,
        wake_mode,
    )
    configured_wake_mode = _native_wake_mode({}, live_settings)
    configured_wake_mode_label = _native_wake_mode_label(configured_wake_mode)
    wake_ready = (
        "Offline" if not connected
        else "Not reported" if wake_engine.get("ready") is None
        else "Ready" if esphome_runtime.as_bool(wake_engine.get("ready"), False) else "Not Ready"
    )
    wake_engine_status = "Offline" if not connected else (
        "Disabled" if wake_mode == "disabled" else
        wake_ready if wake_mode == "unknown" else f"{_native_detector_label(wake_mode)} · {wake_ready}"
    )
    if not connected:
        wake_model_rows.insert(0, _native_detail_row("native_wake_status", "Status", "Offline · last reported values"))
    if configured_wake_mode in {"oww", "mww_oww"}:
        configured_tuning = f"OWW {_native_number_label(live_settings.get('oww_threshold'))} / patience {_native_number_label(live_settings.get('oww_patience'))}"
    elif configured_wake_mode in {"nww", "mww_nww"}:
        configured_tuning = f"NWW {_native_number_label(live_settings.get('nww_threshold'))} / patience {_native_number_label(live_settings.get('nww_patience'))}"
    else:
        configured_tuning = f"MWW {_native_number_label(live_settings.get('wake_threshold'))} / window {_native_number_label(live_settings.get('wake_sliding_window'))}"
    if configured_wake_mode in {"mww_oww", "mww_nww"}:
        configured_tuning = (
            f"MWW {_native_number_label(live_settings.get('wake_threshold'))} / window {_native_number_label(live_settings.get('wake_sliding_window'))} · "
            f"{configured_tuning}"
        )
    configured_wake_word = (
        live_settings.get("oww_profile_name")
        if configured_wake_mode in {"oww", "nww"}
        else live_settings.get("wake_profile_name")
    ) or live_settings.get("wake_profile_name") or live_settings.get("oww_profile_name") or live_settings.get("wake_word")
    wake_sensitivity = native_live_settings.wake_sensitivity_label(live_settings.get("wake_sensitivity"))
    wake_environment = native_live_settings.wake_environment_label(live_settings.get("wake_environment"))
    wake_tuning_label = f"{wake_sensitivity} / {wake_environment}"
    capture_bits = []
    if bool(live_settings.get("capture_wake_audio")):
        capture_bits.append("good wakes")
    if bool(live_settings.get("capture_close_misses")):
        capture_bits.append("close misses")

    device_info_rows = [
        _native_detail_row("native_state", "State", state),
        _native_detail_row("native_connection", "Connection", "Connected" if bool(row.get("connected")) else "Offline"),
        _native_detail_row("native_auth", "Auth", esphome_runtime.text(auth.get("mode"))),
        _native_detail_row("native_board", "Board", board),
        _native_detail_row("native_firmware_target", "Firmware Target", firmware_target),
        _native_detail_row("native_firmware", "Firmware", firmware_version),
        _native_detail_row("native_last_message", "Last Message", row.get("last_message_type")),
    ]
    diagnostic_rows = [
        _native_detail_row("native_network_transport", "Network", connection_note.removesuffix(".")),
        _native_detail_row("native_wake_mode", "Wake Mode", wake_mode_label),
        _native_detail_row("native_wake_engine", "Wake Engine", wake_engine_status),
        _native_detail_row("native_active_wake_model", "Active Wake Model", active_wake_model),
        _native_detail_row("native_wake_source", "Wake Source", wake_source),
        _native_detail_row("native_audio_frames", "Received Binary Frames", row.get("binary_frames")),
        _native_detail_row("native_audio_bytes", "Received Binary Bytes", row.get("binary_bytes")),
        _native_detail_row("native_logs", "Buffered Logs", row.get("log_count")),
        _native_detail_row("native_queued_commands", "Queued Commands", row.get("queued_commands")),
    ]
    if settings_result:
        settings_error = esphome_runtime.text(settings_result.get("error"))
        diagnostic_rows.append(
            _native_detail_row(
                "native_settings_apply",
                "Settings Apply",
                "Applied" if bool(settings_result.get("ok")) and not settings_error else "Failed",
            )
        )
        if settings_error:
            diagnostic_rows.append(
                _native_detail_row("native_settings_error", "Settings Error", settings_error)
            )
    if bool(wake_engine.get("custom_download_running")) or any(int(wake_engine.get(key) or 0) for key in ("custom_cache_hits", "custom_cache_writes", "custom_cache_failures", "custom_download_failures")):
        diagnostic_rows.append(
            _native_detail_row(
                "native_wake_model_cache",
                "Wake Model Cache",
                f"{wake_engine.get('custom_cache_hits') or 0} hits / {wake_engine.get('custom_cache_writes') or 0} writes / {wake_engine.get('custom_cache_failures') or 0} failures",
            )
        )
    if bool(wake_engine.get("wake_sound_download_running")) or any(int(wake_engine.get(key) or 0) for key in ("wake_sound_cache_hits", "wake_sound_cache_writes", "wake_sound_cache_failures", "wake_sound_download_failures")):
        diagnostic_rows.append(
            _native_detail_row(
                "native_wake_sound_cache",
                "Wake Sound Cache",
                f"{wake_engine.get('wake_sound_cache_hits') or 0} hits / {wake_engine.get('wake_sound_cache_writes') or 0} writes / {wake_engine.get('wake_sound_cache_failures') or 0} failures",
            )
        )
    if xmos_firmware:
        xmos_installed = esphome_runtime.text(xmos_firmware.get("installed_version")) or "unknown"
        xmos_target = esphome_runtime.text(xmos_firmware.get("target_version"))
        xmos_state = esphome_runtime.text(xmos_firmware.get("update_state")) or "unknown"
        xmos_version = xmos_installed
        if xmos_target and xmos_target != xmos_installed:
            xmos_version = f"{xmos_installed} -> {xmos_target}"
        xmos_state_label = xmos_state.replace("_", " ").title()
        if xmos_state == "running" and xmos_firmware.get("progress_percent") is not None:
            xmos_state_label = f"{xmos_state_label} ({xmos_firmware.get('progress_percent')}%)"
        elif bool(xmos_firmware.get("update_required")) and xmos_state not in {"complete", "skipped"}:
            xmos_state_label = f"{xmos_state_label} (required)"
        diagnostic_rows.append(_native_detail_row("native_xmos_firmware", "XMOS Firmware", xmos_version))
        diagnostic_rows.append(_native_detail_row("native_xmos_update", "XMOS Update", xmos_state_label))
        if xmos_state in {"running", "error"}:
            diagnostic_rows.append(
                _native_detail_row(
                    "native_xmos_dfu",
                    "XMOS DFU",
                    f"{xmos_firmware.get('dfu_state')} / {xmos_firmware.get('dfu_status')}",
                )
            )
    rssi = status.get("wifi_rssi")
    if type(rssi) in (int, float) and -127 <= rssi < 0:
        label = "Wi-Fi RSSI" if connected and connection_transport == "wifi" else "Last Reported Wi-Fi RSSI"
        diagnostic_rows.append(_native_detail_row("native_wifi_rssi", label, f"{rssi} dBm"))
    if status.get("free_heap") is not None:
        diagnostic_rows.append(_native_detail_row("native_free_heap", "Free Heap", status.get("free_heap")))
    if reset_reason := esphome_runtime.lower(reset.get("reason")):
        reset_label = {
            "usb": "USB reset", "poweron": "Power on", "deepsleep": "Wake from deep sleep",
        }.get(reset_reason, reset_reason.replace("_", " ").capitalize())
        if reset.get("reason_code") is not None:
            reset_label += f" ({reset['reason_code']})"
        diagnostic_rows.append(_native_detail_row("native_reset_reason", "Last Reset", reset_label))
    crash_rows = _native_saved_crash_rows(reset)
    if connected and voice.get("active"):
        diagnostic_rows.extend([
            _native_detail_row("native_voice_session", "Voice Session", voice.get("session_id")),
            _native_detail_row("native_session_frames", "Voice Session Frames", voice.get("audio_chunks")),
            _native_detail_row("native_session_bytes", "Voice Session Bytes", voice.get("audio_bytes")),
        ])
    transport_rows = []
    if esphome_runtime.text(status.get("last_link_down")):
        age_ms = status.get("last_link_down_age_ms")
        try:
            age_label = f"{float(age_ms) / 1000.0:.1f}s ago"
        except Exception:
            age_label = "-"
        transport_rows.append(_native_detail_row("native_last_link_down", "Last Link Drop", status.get("last_link_down")))
        transport_rows.append(_native_detail_row("native_last_link_down_age", "Drop Age", age_label))
    if transport:
        transport_rows.extend(
            [
                _native_detail_row("native_audio_send_failures", "Audio Send Failures", transport.get("audio_send_failure_total")),
                _native_detail_row("native_last_audio_send", "Last Audio Send Result", transport.get("last_audio_send_result")),
                _native_detail_row(
                    "native_audio_tx_queue",
                    "Device Audio Queue",
                    _native_queue_label(transport.get("audio_tx_queue_depth"), transport.get("audio_tx_queue_capacity")),
                ),
                _native_detail_row("native_audio_tx_high_water", "Device Queue High Water", transport.get("audio_tx_high_water")),
                _native_detail_row("native_audio_tx_dropped", "Device Audio Drops", transport.get("audio_tx_dropped")),
                _native_detail_row("native_audio_tx_timeouts", "Device Send Timeouts", transport.get("audio_tx_send_timeouts")),
                _native_detail_row("native_audio_tx_last_ms", "Device Last Send Time", _native_ms_label(transport.get("audio_tx_last_send_ms"))),
                _native_detail_row("native_ws_error", "WS Error Type", transport.get("last_ws_error_type")),
                _native_detail_row("native_ws_socket_errno", "WS Socket Errno", transport.get("last_ws_sock_errno")),
                _native_detail_row("native_ws_http_status", "WS HTTP Status", transport.get("last_ws_http_status")),
            ]
        )
    if audio_transport:
        transport_rows.extend(
            [
                _native_detail_row(
                    "native_server_audio_queue",
                    "Tater Audio Queue",
                    _native_queue_label(audio_transport.get("queue_depth"), audio_transport.get("queue_capacity")),
                ),
                _native_detail_row("native_server_audio_high_water", "Tater Queue High Water", audio_transport.get("queue_high_water")),
                _native_detail_row("native_server_audio_drops", "Tater Audio Drops", audio_transport.get("queue_drops")),
                _native_detail_row("native_server_audio_drain_timeouts", "Tater Drain Timeouts", audio_transport.get("queue_drain_timeouts")),
            ]
        )
    board_token = esphome_runtime.lower(board).replace("_", "-").replace(" ", "-")
    compact_board = board_token.replace("-", "")
    has_music_led_animation = native_live_settings._board_supports_music_led_animation(board)
    settings_rows = [
        _native_detail_row("native_configured_wake_mode", "Configured Wake Mode", configured_wake_mode_label),
        _native_detail_row("native_wake_word", "Configured Wake Word", configured_wake_word),
        _native_detail_row("native_wake_tuning_label", "Wake Tuning", wake_tuning_label),
        _native_detail_row("native_wake_sensitivity", "Wake Sensitivity", wake_sensitivity),
        _native_detail_row("native_wake_environment", "Wake Environment", wake_environment),
        _native_detail_row("native_wake_tuning", "Configured Model Tuning", configured_tuning),
        _native_detail_row("native_wake_sound", "Wake Sound", live_settings.get("wake_sound") or "no_sound"),
        _native_detail_row("native_volume", "Volume", f"{live_settings.get('volume_percent', 80)}%"),
        _native_detail_row("native_led_brightness", "LED Brightness", f"{live_settings.get('led_brightness', 80)}%"),
        _native_detail_row("native_led_color", "LED Color", live_settings.get("led_color") or "#ff5a1f"),
        _native_detail_row(
            "native_led_animations",
            "LED Animations",
            " / ".join(
                [
                    esphome_runtime.text(live_settings.get("led_listening_animation")) or "directional",
                    esphome_runtime.text(live_settings.get("led_thinking_animation")) or "sparkle",
                    esphome_runtime.text(live_settings.get("led_tool_call_animation")) or "ping_pong",
                    esphome_runtime.text(live_settings.get("led_replying_animation")) or "voice_ring",
                ]
                + ([esphome_runtime.text(live_settings.get("led_music_animation")) or "music_bars"] if has_music_led_animation else [])
            ),
        ),
        _native_detail_row("native_continued_chat", "Continued Chat", "On" if bool(live_settings.get("continued_chat", True)) else "Off"),
        _native_detail_row("native_barge_in", "Barge-In", "On" if bool(live_settings.get("barge_in_enabled", False)) else "Off"),
        _native_detail_row("native_trainer_feedback", "Trainer Feedback", ", ".join(capture_bits) if capture_bits else "Off"),
    ]
    for lane, revision_key in (("mww", "wake_model_revision"), ("oww", "oww_model_revision"), ("nww", "nww_model_revision")):
        if revision := esphome_runtime.text(live_settings.get(revision_key)):
            settings_rows.append(_native_detail_row(
                f"native_configured_{lane}_revision", f"Configured {lane.upper()} Revision",
                revision if len(revision) <= 16 else f"{revision[:12]}…",
            ))
        if live_settings.get(f"{lane}_tuning_override_enabled") is True:
            settings_rows.append(_native_detail_row(
                f"native_configured_{lane}_override", f"Configured {lane.upper()} Tuning", "Tater override",
            ))
    is_s3_box = board_token in {"s3-box", "s3-box-3", "esp32-s3-box", "esp32-s3-box-3"} or compact_board in {
        "s3box",
        "s3box3",
        "esp32s3box",
        "esp32s3box3",
    }
    is_echo_display = board_token in {
        "checkers",
        "echo-show-5",
        "echo-show-5-1st-gen",
        "cronos",
        "echo-show-5-2nd-gen",
        "crown",
        "echo-show-8",
        "echo-show-8-1st-gen",
        "athena",
        "echo-show-8-2nd-gen",
        "rook",
        "echo-spot",
    } or compact_board in {
        "checkers",
        "echoshow5",
        "echoshow51stgen",
        "cronos",
        "echoshow52ndgen",
        "crown",
        "echoshow8",
        "echoshow81stgen",
        "athena",
        "echoshow82ndgen",
        "rook",
        "echospot",
    }
    if is_s3_box or is_echo_display:
        settings_rows = [
            item
            for item in settings_rows
            if esphome_runtime.text(item.get("key"))
            not in {"native_led_brightness", "native_led_color", "native_led_animations"}
        ]
    if is_echo_display:
        theme_labels = {
            "tater": "Tater Harvest",
            "ocean": "Ocean Current",
            "violet": "Violet Bloom",
            "forest": "Forest Moss",
            "sunset": "Sunset Rose",
        }
        theme_key = esphome_runtime.lower(live_settings.get("display_theme")) or "tater"
        volume_index = next(
            (
                index + 1
                for index, item in enumerate(settings_rows)
                if esphome_runtime.text(item.get("key")) == "native_volume"
            ),
            len(settings_rows),
        )
        settings_rows[volume_index:volume_index] = [
            _native_detail_row(
                "native_display_theme",
                "Display Theme",
                theme_labels.get(theme_key, "Tater Harvest"),
            )
        ]
    if is_s3_box:
        night_enabled = esphome_runtime.as_bool(live_settings.get("screen_night_mode_enabled"), False)
        night_label = "Off"
        if night_enabled:
            night_label = (
                f"{live_settings.get('screen_night_start') or '22:00'}–"
                f"{live_settings.get('screen_night_end') or '07:00'} at "
                f"{live_settings.get('screen_night_brightness', 10)}%"
            )
        volume_index = next(
            (
                index + 1
                for index, item in enumerate(settings_rows)
                if esphome_runtime.text(item.get("key")) == "native_volume"
            ),
            len(settings_rows),
        )
        settings_rows[volume_index:volume_index] = [
            _native_detail_row(
                "native_screen_brightness",
                "Screen Brightness",
                f"{live_settings.get('screen_brightness', 80)}%",
            ),
            _native_detail_row("native_screen_night_mode", "Night Dimming", night_label),
        ]

    host = esphome_runtime.text(row.get("host"))

    return {
        "selector": selector,
        "connected": bool(row.get("connected")),
        "connection_transport": connection_transport if bool(row.get("connected")) else "offline",
        "connection_degraded": connection_degraded,
        "connection_note": connection_note,
        "last_error": esphome_runtime.text(row.get("last_error")),
        "last_disconnect_ts": float(row.get("last_disconnect_ts") or 0.0),
        "host": host,
        "source": "tater_native",
        "name": name,
        "metadata": {
            "native_selected": True,
            "native_connected": bool(row.get("connected")),
            "board": board,
            "firmware_target": firmware_target,
            "capabilities": dict(capabilities),
            "area_name": room,
            "room": room,
            "room_name": room,
        },
        "capabilities": dict(capabilities),
        "device_info": {
            "name": esphome_runtime.text(row.get("device_id")) or selector,
            "friendly_name": name,
            "manufacturer": "Tater",
            "model": board,
            "project_name": "tater.native_satellite",
            "project_version": firmware_version,
        },
        "voice_api_audio_supported": True,
        "voice_speaker_supported": bool(capabilities.get("speaker", True)),
        "voice_metrics": {},
        "entity_rows": [],
        "entity_row_count": 0,
        "entity_count": 0,
        "entity_state_updated_ts": 0.0,
        "native_detail_sections": [
            {"title": "Device Info", "rows": device_info_rows},
            {"title": "Wake Model", "rows": wake_model_rows},
            *_native_wake_companion_sections(wake_engine, connected),
            {"title": "Diagnostics", "rows": diagnostic_rows},
            *([{"title": "Transport", "rows": transport_rows}] if transport_rows else []),
            *([{"title": "Saved Crash Report", "rows": crash_rows}] if crash_rows else []),
            {"title": "Settings", "rows": settings_rows},
        ],
        "log_last_line_ts": float(row.get("last_seen_ts") or 0.0) if int(row.get("log_count") or 0) > 0 else 0.0,
        "last_seen_ts": float(row.get("last_seen_ts") or 0.0),
    }


def _merge_native_satellites(status: Dict[str, Any], native_status: Dict[str, Any]) -> Dict[str, Any]:
    native_clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}
    if not native_clients:
        return status
    clients = dict(status.get("clients") if isinstance(status.get("clients"), dict) else {})
    for selector, row in native_clients.items():
        token = esphome_runtime.text(selector)
        if not token or not isinstance(row, dict):
            continue
        clients[token] = _native_client_to_runtime_row(token, row)
    merged = dict(status)
    merged["clients"] = clients
    return merged


def _has_specific_native_board(value: Any) -> bool:
    return esphome_runtime.lower(value) not in {"", "unknown", "native", "native satellite"}


def _merge_saved_native_satellites(status: Dict[str, Any]) -> Dict[str, Any]:
    clients = dict(status.get("clients") if isinstance(status.get("clients"), dict) else {})
    for saved_row in esphome_runtime.load_satellite_registry():
        if not isinstance(saved_row, dict) or not _is_native_satellite_row(saved_row):
            continue
        selector = esphome_runtime.text(saved_row.get("selector"))
        if not selector:
            continue

        saved_meta = saved_row.get("metadata") if isinstance(saved_row.get("metadata"), dict) else {}
        saved_board = esphome_runtime.text(saved_meta.get("board"))
        saved_firmware = esphome_runtime.text(saved_meta.get("firmware_version"))
        saved_name = esphome_runtime.text(saved_row.get("name")) or selector
        saved_host = esphome_runtime.text(saved_row.get("host"))
        current = dict(clients.get(selector) if isinstance(clients.get(selector), dict) else {})
        current_meta = current.get("metadata") if isinstance(current.get("metadata"), dict) else {}
        current_info = current.get("device_info") if isinstance(current.get("device_info"), dict) else {}

        metadata = {**saved_meta, **current_meta}
        # Live device metadata is authoritative for hardware/runtime details,
        # but these two values are user preferences managed by this card.
        for preference_key in ("area_name", "reply_playback_target"):
            if preference_key in saved_meta:
                metadata[preference_key] = saved_meta[preference_key]
        if saved_board and not _has_specific_native_board(metadata.get("board")):
            metadata["board"] = saved_board
        metadata.setdefault("native_selected", True)
        metadata["native_connected"] = bool(current.get("connected"))

        device_info = dict(current_info)
        current_model = device_info.get("model") or current.get("board")
        if saved_board and not _has_specific_native_board(current_model):
            device_info["model"] = saved_board
        if saved_firmware and not esphome_runtime.text(device_info.get("project_version")):
            device_info["project_version"] = saved_firmware
        device_info.setdefault("project_name", "tater.native_satellite")
        device_info.setdefault("manufacturer", "Tater")
        if not esphome_runtime.text(device_info.get("name")):
            device_info["name"] = selector
        if not esphome_runtime.text(device_info.get("friendly_name")):
            device_info["friendly_name"] = saved_name

        current.update(
            {
                "selector": selector,
                "host": esphome_runtime.text(current.get("host")) or saved_host,
                "source": esphome_runtime.text(current.get("source")) or "tater_native",
                "name": esphome_runtime.text(current.get("name")) or saved_name,
                "selected": bool(current.get("selected", metadata.get("native_selected", True))),
                "connected": bool(current.get("connected")),
                "metadata": metadata,
                "device_info": device_info,
                "last_seen_ts": float(current.get("last_seen_ts") or saved_row.get("last_seen_ts") or 0.0),
            }
        )
        clients[selector] = current

    merged = dict(status)
    merged["clients"] = clients
    return merged


def _runtime_status_with_native(native_status: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    status = esphome_runtime.status()
    native = native_status if isinstance(native_status, dict) else _native_satellite_status_snapshot()
    return _merge_saved_native_satellites(_merge_native_satellites(status, native))


def _is_native_satellite_row(row: Dict[str, Any]) -> bool:
    selector = esphome_runtime.text(row.get("selector"))
    source = esphome_runtime.text(row.get("source"))
    meta = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
    return (
        selector.startswith("native:")
        or source in {"tater_native", "native_satellite"}
        or bool(meta.get("native_selected"))
        or bool(meta.get("native_protocol"))
    )


def refresh_satellite_runtime_payload(
    payload: Dict[str, Any],
    *,
    refresh_settings: bool = False,
) -> Dict[str, Any]:
    """Overlay live status and, after a save, fresh settings on cached discovery data."""
    from . import ui_helpers

    ui = payload.get("ui") if isinstance(payload.get("ui"), dict) else {}
    forms = ui.get("item_forms") if isinstance(ui.get("item_forms"), list) else []
    if not forms:
        return payload
    native_status = native_satellite.status_snapshot_sync(include_live_settings=False)
    clients = native_status.get("clients", {})
    settings_forms = {
        "global_satellite_settings": lambda: _global_satellite_settings_item_form(native_status),
        "wake_model_settings": lambda: _shared_wake_model_settings_item_form(native_status),
        "global_wake_trainer_settings": lambda: _wake_trainer_settings_item_form(native_status),
        "wake_trainer_link": _wake_trainer_link_item_form,
        "wake_verifier": lambda: _wake_verifier_item_form(native_status),
        "settings": esphome_settings.settings_item_form,
    }
    refreshed = []
    for form in forms:
        group = form.get("group") if isinstance(form, dict) else None
        if refresh_settings and group in settings_forms:
            refreshed.append(settings_forms[group]())
            continue
        if group == "wake_verifier":
            refreshed.append({**form, "room_verifier": _room_verifier_rows(clients)})
            continue
        if group != "satellite":
            refreshed.append(form)
            continue
        selector = esphome_runtime.text(form.get("id"))
        client = clients.get(selector)
        if not selector.startswith("native:") or not isinstance(client, dict):
            refreshed.append(form)
            continue
        if refresh_settings:
            board = esphome_runtime.text(client.get("board") or form.get("board"))
            capabilities = client.get("capabilities") or {}
            popup_fields, volume_control = ui_helpers.native_satellite_control_fields(
                selector, board=board, capabilities=capabilities, host=esphome_runtime.text(client.get("host")),
            )
            settings = native_live_settings.effective_settings_snapshot(
                selector, board=board, capabilities=capabilities,
            )
            fields = [
                {**field, "value": client.get(identity_key)}
                if (identity_key := {"name": "device_name", "area_name": "room"}.get(field.get("key")))
                and identity_key in client else field
                for field in form.get("fields", [])
            ]
            form = {
                **form,
                "title": client.get("device_name") or form.get("title"),
                "fields": fields,
                "popup_fields": popup_fields,
                "volume_control": volume_control,
            }
        else:
            fields = form.get("popup_fields") if isinstance(form.get("popup_fields"), list) else []
            settings = {
                field["key"]: field["value"] for field in fields
                if isinstance(field, dict) and field.get("type") != "section"
                and field.get("key") and "value" in field
            }
        runtime = _native_client_to_runtime_row(selector, {**client, "live_settings": settings})
        refreshed.append(ui_helpers.refresh_native_satellite_item(form, runtime, refresh_settings=refresh_settings))
    metrics = payload.get("header_stats") if isinstance(payload.get("header_stats"), list) else []
    header_stats = [
        {**metric, "value": sum(bool(form.get("connected")) for form in refreshed
                                 if isinstance(form, dict) and form.get("group") == "satellite")}
        if isinstance(metric, dict) and metric.get("label") == "Connected" else metric
        for metric in metrics
    ]
    result = {**payload, "ui": {**ui, "item_forms": refreshed}, "header_stats": header_stats}
    display_sensors = payload.get("display_sensors")
    if refresh_settings and isinstance(display_sensors, dict):
        result["display_sensors"] = esphome_firmware.refresh_saved_display_sensor_profiles(display_sensors)
    return result


def get_runtime_payload(
    *,
    redis_client: Any = None,
    core_key: str = "voice",
    core_tab: Optional[Dict[str, Any]] = None,
    panel: str = "",
) -> Dict[str, Any]:
    panel_token = _runtime_panel_token(panel)
    include_satellites = panel_token in {"", "satellites"}
    include_firmware = panel_token in {"", "firmware"}
    include_stereo_pairs = panel_token in {"", "stereo"}
    include_airplay = panel_token in {"", "airplay"}
    include_speaker_id = panel_token in {"", "speakerid"}
    include_emotion_id = panel_token in {"", "emotionid"}
    include_stats = panel_token in {"", "stats"}
    native_status = _native_satellite_status_snapshot()
    status = _runtime_status_with_native(native_status)
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    voice_metrics = (
        status.get("voice_metrics")
        if isinstance(status.get("voice_metrics"), dict)
        else esphome_runtime.voice_metrics_snapshot()
    )
    satellites = [row for row in esphome_runtime.load_satellite_registry() if isinstance(row, dict) and _is_native_satellite_row(row)]
    native_clients = native_status.get("clients") if isinstance(native_status.get("clients"), dict) else {}

    connected = len([row for row in clients.values() if isinstance(row, dict) and bool(row.get("connected"))])
    selected = len(
        [row for row in native_clients.values() if isinstance(row, dict) and bool(row.get("connected"))]
    )
    known_selectors = {esphome_runtime.text(row.get("selector")) for row in satellites if isinstance(row, dict)}
    known_satellite_count = len(satellites) + len(
        [
            selector
            for selector in native_clients.keys()
            if esphome_runtime.text(selector) and esphome_runtime.text(selector) not in known_selectors
        ]
    )

    cfg = esphome_runtime.voice_config_snapshot()
    eou = cfg.get("eou") if isinstance(cfg.get("eou"), dict) else {}
    stt = cfg.get("stt") if isinstance(cfg.get("stt"), dict) else {}
    tts = cfg.get("tts") if isinstance(cfg.get("tts"), dict) else {}
    effective_stt_backend, _stt_note = esphome_runtime.resolve_stt_backend()
    effective_tts_backend, _tts_note = esphome_runtime.resolve_tts_backend()

    summary = (
        f"Selected satellites: {selected} • Connected: {connected} • "
        f"Valid turns: {int(voice_metrics.get('valid_turns') or 0)}/{int(voice_metrics.get('sessions_started') or 0)} • "
        f"False wakes: {int(voice_metrics.get('false_wake_count') or 0)} • "
        f"Low signal: {int(voice_metrics.get('low_signal_count') or 0)} • "
        f"Avg turn: {float(voice_metrics.get('avg_turn_latency_ms') or 0.0):.0f} ms • "
        "Transport: Native WebSocket • "
        f"STT: {esphome_runtime.text(stt.get('backend'))}->{effective_stt_backend} • "
        f"TTS: {esphome_runtime.text(tts.get('backend'))}->{effective_tts_backend} • "
        f"EOU: {esphome_runtime.text(eou.get('mode'))}/{esphome_runtime.text(eou.get('backend'))}"
    )
    payload = {
        "summary": summary,
        "panel": panel_token or "all",
        "header_stats": [
            {"label": "Connected", "value": connected},
            {"label": "Known Satellites", "value": known_satellite_count},
            {"label": "Transport", "value": "Native WebSocket"},
            {"label": "STT Backend", "value": effective_stt_backend},
            {"label": "TTS Backend", "value": effective_tts_backend},
        ],
        "items": [],
        "empty_message": "No native satellites connected yet. Use Add Satellite to create a pairing code, then enter it in the satellite setup page.",
        "ui": {
            "kind": "tater_native_satellite",
            "title": "Tater Satellites",
            "native_pairing": {
                "start_action": "voice_native_satellite_pairing_start",
                "status_action": "voice_native_satellite_pairing_status",
            },
        },
    }
    item_forms = [
        _global_satellite_settings_item_form(native_status),
        _shared_wake_model_settings_item_form(native_status),
        _wake_trainer_settings_item_form(native_status),
        _wake_trainer_link_item_form(),
        _wake_verifier_item_form(native_status),
    ]
    if include_satellites:
        item_forms.append(esphome_settings.settings_item_form())
        item_forms.extend(esphome_settings.satellite_item_forms(status))
        payload["display_sensors"] = esphome_firmware.display_sensor_profiles_payload(status)
    if include_stereo_pairs:
        item_forms.extend(_stereo_pair_item_forms(native_status))
    payload["ui"]["item_forms"] = item_forms

    if include_firmware:
        payload["firmware"] = esphome_firmware.firmware_panel_payload(status)

    if include_airplay:
        payload["airplay_input"] = airplay_input.panel_payload()

    if include_speaker_id:
        payload["speaker_id"] = esphome_speaker_id.panel_payload(status)

    if include_emotion_id:
        payload["emotion_id"] = esphome_emotion_id.panel_payload(status)

    if include_stats:
        voice_rows, voices_meta = esphome_runtime.load_wyoming_tts_voice_catalog()
        piper_rows, piper_meta = esphome_runtime.load_piper_tts_model_catalog()
        if effective_tts_backend == "piper":
            tts_catalog_count = len(piper_rows)
            tts_catalog_updated = piper_meta.get("updated_ts")
        elif effective_tts_backend == "wyoming":
            tts_catalog_count = len(voice_rows)
            tts_catalog_updated = voices_meta.get("updated_ts")
        else:
            tts_catalog_count = 0
            tts_catalog_updated = None
        stt_backend_rows = [
            {"backend": esphome_runtime.text(name) or "unknown", "avg_ms": f"{float(value or 0.0):.1f}"}
            for name, value in sorted(
                ((voice_metrics.get("avg_stt_latency_by_backend_ms") or {}) if isinstance(voice_metrics.get("avg_stt_latency_by_backend_ms"), dict) else {}).items(),
                key=lambda item: str(item[0]),
            )
        ]
        tts_backend_rows = [
            {"backend": esphome_runtime.text(name) or "unknown", "avg_ms": f"{float(value or 0.0):.1f}"}
            for name, value in sorted(
                ((voice_metrics.get("avg_tts_latency_by_backend_ms") or {}) if isinstance(voice_metrics.get("avg_tts_latency_by_backend_ms"), dict) else {}).items(),
                key=lambda item: str(item[0]),
            )
        ]
        device_rows = []
        for selector, row in sorted(clients.items(), key=lambda item: str(item[0])):
            if not isinstance(row, dict):
                continue
            device_info = row.get("device_info") if isinstance(row.get("device_info"), dict) else {}
            metrics_row = row.get("voice_metrics") if isinstance(row.get("voice_metrics"), dict) else {}
            title = (
                esphome_runtime.text(device_info.get("friendly_name"))
                or esphome_runtime.text(device_info.get("name"))
                or esphome_runtime.text(row.get("selector"))
                or esphome_runtime.text(selector)
            )
            device_rows.append(
                {
                    "satellite": title,
                    "host": esphome_runtime.text(row.get("host")) or "-",
                    "sessions": str(int(metrics_row.get("sessions_started") or 0)),
                    "valid": str(int(metrics_row.get("valid_turns") or 0)),
                    "no_ops": str(int(metrics_row.get("no_op_turns") or 0)),
                    "false_wakes": str(int(metrics_row.get("false_wake_count") or 0)),
                    "errors": str(int(metrics_row.get("error_count") or 0)),
                    "reconnects": str(int(metrics_row.get("reconnect_count") or 0)),
                    "avg_turn_ms": f"{float(metrics_row.get('avg_turn_latency_ms') or 0.0):.1f}",
                }
            )
        payload["stats"] = [
            {"label": "Voice Sessions", "value": int(voice_metrics.get("sessions_started") or 0)},
            {"label": "Valid Turns", "value": int(voice_metrics.get("valid_turns") or 0)},
            {"label": "No-Ops", "value": int(voice_metrics.get("no_op_turns") or 0)},
            {"label": "False Wakes", "value": int(voice_metrics.get("false_wake_count") or 0)},
            {"label": "Wake No Speech", "value": int(voice_metrics.get("wake_no_speech_count") or 0)},
            {"label": "Low Signal", "value": int(voice_metrics.get("low_signal_count") or 0)},
            {"label": "Clipped", "value": int(voice_metrics.get("clipped_ambiguous_count") or 0)},
            {"label": "Blank Wakes", "value": int(voice_metrics.get("blank_wake_count") or 0)},
            {"label": "Avg STT", "value": f"{float(voice_metrics.get('avg_stt_latency_ms') or 0.0):.0f} ms"},
            {"label": "Avg TTS", "value": f"{float(voice_metrics.get('avg_tts_latency_ms') or 0.0):.0f} ms"},
            {"label": "Continued Chat", "value": f"{float(voice_metrics.get('continued_chat_reopen_rate') or 0.0):.0f}%"},
            {"label": "STT Fallbacks", "value": int(voice_metrics.get("stt_fallback_count") or 0)},
            {"label": "TTS Fallbacks", "value": int(voice_metrics.get("tts_fallback_count") or 0)},
            {"label": "STT Backend", "value": effective_stt_backend},
            {"label": "TTS Backend", "value": effective_tts_backend},
            {"label": "TTS Catalog", "value": tts_catalog_count},
            {"label": "Last TTS Refresh", "value": esphome_runtime.text(tts_catalog_updated) or "-"},
        ]
        payload["stats_sections"] = [
            {
                "title": "Statistics Period",
                "metrics": [
                    {"label": "Retention", "value": f"{int(voice_metrics.get('retention_days') or 30)} days"},
                    {"label": "Started", "value": _local_timestamp_label(voice_metrics.get("period_started_ts"))},
                    {"label": "Automatic Reset", "value": _local_timestamp_label(voice_metrics.get("period_expires_ts"))},
                    {"label": "Storage", "value": "Redis"},
                ],
            },
            {
                "title": "Native Devices",
                "metrics": [
                    {"label": "Selected", "value": selected},
                    {"label": "Connected", "value": connected},
                    {"label": "Known Satellites", "value": known_satellite_count},
                    {"label": "Transport", "value": "Native WebSocket"},
                ],
            },
            {
                "title": "Turn Outcomes",
                "metrics": [
                    {"label": "Voice Sessions", "value": int(voice_metrics.get("sessions_started") or 0)},
                    {"label": "Valid Turns", "value": int(voice_metrics.get("valid_turns") or 0)},
                    {"label": "No-Ops", "value": int(voice_metrics.get("no_op_turns") or 0)},
                    {"label": "False Wakes", "value": int(voice_metrics.get("false_wake_count") or 0)},
                    {"label": "Wake No Speech", "value": int(voice_metrics.get("wake_no_speech_count") or 0)},
                    {"label": "Low Signal", "value": int(voice_metrics.get("low_signal_count") or 0)},
                    {"label": "Clipped", "value": int(voice_metrics.get("clipped_ambiguous_count") or 0)},
                    {"label": "Blank Wakes", "value": int(voice_metrics.get("blank_wake_count") or 0)},
                ],
            },
            {
                "title": "Latency & Conversation",
                "metrics": [
                    {"label": "Avg Turn", "value": f"{float(voice_metrics.get('avg_turn_latency_ms') or 0.0):.0f} ms"},
                    {"label": "Avg STT", "value": f"{float(voice_metrics.get('avg_stt_latency_ms') or 0.0):.0f} ms"},
                    {"label": "Avg TTS", "value": f"{float(voice_metrics.get('avg_tts_latency_ms') or 0.0):.0f} ms"},
                    {"label": "Avg Speech", "value": f"{float(voice_metrics.get('avg_speech_s') or 0.0):.2f} s"},
                    {"label": "Avg Silence", "value": f"{float(voice_metrics.get('avg_silence_s') or 0.0):.2f} s"},
                    {"label": "Continued Chat", "value": f"{float(voice_metrics.get('continued_chat_reopen_rate') or 0.0):.0f}%"},
                ],
            },
            {
                "title": "Backends & Fallbacks",
                "metrics": [
                    {"label": "STT Backend", "value": effective_stt_backend},
                    {"label": "TTS Backend", "value": effective_tts_backend},
                    {"label": "STT Fallbacks", "value": int(voice_metrics.get("stt_fallback_count") or 0)},
                    {"label": "TTS Fallbacks", "value": int(voice_metrics.get("tts_fallback_count") or 0)},
                    {"label": "TTS Catalog", "value": tts_catalog_count},
                    {"label": "Last TTS Refresh", "value": esphome_runtime.text(tts_catalog_updated) or "-"},
                ],
            },
        ]
        payload["stats_tables"] = [
            {
                "title": "STT Latency By Backend",
                "columns": [
                    {"key": "backend", "label": "Backend"},
                    {"key": "avg_ms", "label": "Avg ms"},
                ],
                "rows": stt_backend_rows,
                "empty_message": "No STT latency samples yet.",
            },
            {
                "title": "TTS Latency By Backend",
                "columns": [
                    {"key": "backend", "label": "Backend"},
                    {"key": "avg_ms", "label": "Avg ms"},
                ],
                "rows": tts_backend_rows,
                "empty_message": "No TTS latency samples yet.",
            },
            {
                "title": "Per-Satellite Voice Summary",
                "columns": [
                    {"key": "satellite", "label": "Satellite"},
                    {"key": "host", "label": "Host"},
                    {"key": "sessions", "label": "Sessions"},
                    {"key": "valid", "label": "Valid"},
                    {"key": "no_ops", "label": "No-Ops"},
                    {"key": "false_wakes", "label": "False Wakes"},
                    {"key": "errors", "label": "Errors"},
                    {"key": "reconnects", "label": "Reconnects"},
                    {"key": "avg_turn_ms", "label": "Avg Turn ms"},
                ],
                "rows": device_rows,
                "empty_message": "No satellite metrics yet.",
            },
        ]
        payload["stats_controls"] = {
            "id": "voice_statistics",
            "reset_action": "voice_statistics_reset",
            "reset_label": "Reset All Voice Statistics",
            "reset_confirm": "Reset all stored voice and STT wake-verification statistics for every satellite?",
            "description": "Statistics are stored in Redis, survive restarts, and reset automatically after the retention period.",
        }
    return payload


def _satellite_display_name(selector: str, row: Dict[str, Any], client_row: Dict[str, Any]) -> str:
    device_info = client_row.get("device_info") if isinstance(client_row.get("device_info"), dict) else {}
    return (
        esphome_runtime.text(row.get("name"))
        or esphome_runtime.text(device_info.get("friendly_name"))
        or esphome_runtime.text(device_info.get("name"))
        or esphome_runtime.text(row.get("host"))
        or selector
    )


def _identify_satellite(selector: str, *, redis_client: Any = None) -> Dict[str, Any]:
    if not selector:
        raise ValueError("selector is required")

    status = _merge_native_satellites(esphome_runtime.status(), _native_satellite_status_snapshot())
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    client_row = clients.get(selector) if isinstance(clients.get(selector), dict) else {}
    if not client_row or not bool(client_row.get("connected")):
        raise RuntimeError("Satellite is not connected.")

    row = esphome_runtime.satellite_lookup(selector)
    name = _satellite_display_name(selector, row, client_row)

    from tater.audio.settings import get_speech_settings
    from tater.audio.speech import speak_announcement_targets

    speech_settings = get_speech_settings()
    try:
        ha_config = esphome_reply_playback.load_homeassistant_config(required=False, client=redis_client)
    except Exception:
        ha_config = {"base": "", "token": ""}

    backend = esphome_runtime.text(speech_settings.get("announcement_tts_backend")) or esphome_runtime.text(
        speech_settings.get("tts_backend")
    ) or "wyoming"
    result = esphome_runtime.run_async_blocking(
        speak_announcement_targets(
            text=IDENTIFY_SATELLITE_TEXT,
            backend=backend,
            ha_base=esphome_runtime.text(ha_config.get("base")),
            token=esphome_runtime.text(ha_config.get("token")),
            targets=[selector],
            public_base_url="",
            default_backend=backend,
            tts_kind="identify",
        ),
        timeout=120.0,
    )
    if not isinstance(result, dict):
        result = {}
    if not result.get("ok") and int(result.get("sent_count") or 0) <= 0:
        raise RuntimeError(esphome_runtime.text(result.get("error")) or "Identify playback failed.")

    return {
        "ok": True,
        "selector": selector,
        "sent_count": int(result.get("sent_count") or 0),
        "backend": esphome_runtime.text(result.get("backend")) or backend,
        "message": f"Identify message played on {name}.",
    }


def handle_runtime_action(*, action: str, payload: Dict[str, Any], redis_client: Any = None, core_key: str = "voice") -> Dict[str, Any]:
    action_name = esphome_runtime.lower(action)
    body = payload if isinstance(payload, dict) else {}

    if action_name == "voice_wake_model_preview":
        return {"ok": True, "model": native_live_settings.preview_wake_model(body.get("url"))}

    firmware_result = esphome_firmware.handle_runtime_action(action_name, body)
    if isinstance(firmware_result, dict):
        return firmware_result

    runtime_status = _runtime_status_with_native()

    speaker_id_result = esphome_speaker_id.handle_runtime_action(action_name, body, runtime_status)
    if isinstance(speaker_id_result, dict):
        return speaker_id_result

    emotion_id_result = esphome_emotion_id.handle_runtime_action(action_name, body, runtime_status)
    if isinstance(emotion_id_result, dict):
        return emotion_id_result

    if action_name == "voice_airplay_input_save":
        result = airplay_input.save_settings(esphome_runtime.payload_values(body))
        return {
            "ok": True,
            "action": action_name,
            "message": "AirPlay Input settings saved.",
            **result,
            "airplay_input": airplay_input.panel_payload(),
        }

    if action_name == "voice_airplay_input_stop":
        status = airplay_input.stop_input()
        return {
            "ok": True,
            "action": action_name,
            "message": "AirPlay input stopped.",
            "status": status,
            "airplay_input": airplay_input.panel_payload(),
        }

    if action_name == "voice_wake_trainer_link_pairing_start":
        result = wake_trainer_link.start_pairing()
        return {
            "ok": True,
            "action": action_name,
            **result,
            "wake_trainer_link": _wake_trainer_link_item_form(),
        }

    if action_name == "voice_wake_trainer_link_pairing_status":
        values = esphome_runtime.payload_values(body)
        result = wake_trainer_link.pairing_status(values.get("pairing_id"))
        return {
            "ok": True,
            "action": action_name,
            **result,
            "wake_trainer_link": _wake_trainer_link_item_form(),
        }

    if action_name == "voice_wake_trainer_link_unlink":
        result = wake_trainer_link.unlink()
        return {
            "ok": True,
            "action": action_name,
            **result,
            "wake_trainer_link": _wake_trainer_link_item_form(),
        }

    if action_name == "voice_global_satellite_settings_save":
        wake_family = esphome_runtime.text(body.get("profile")).lower()
        defer_push = esphome_runtime.as_bool(body.get("defer_push"), False)
        values = native_live_settings.resolve_wake_word_source_values(
            esphome_runtime.payload_values(body)
        )
        allowed_keys = (
            native_live_settings.WAKE_FAMILY_PERSISTED_KEYS
            if wake_family in native_live_settings.WAKE_FAMILIES or wake_family == "shared"
            else set(native_live_settings.GLOBAL_SATELLITE_CONTROL_KEYS)
        )
        allowed_values = {key: value for key, value in values.items() if key in allowed_keys}
        if not allowed_values:
            raise ValueError("No global satellite settings were provided.")
        save_kwargs: Dict[str, Any] = {}
        if wake_family in native_live_settings.WAKE_FAMILIES or wake_family == "shared":
            save_kwargs["wake_family"] = wake_family
        if defer_push:
            save_kwargs["push"] = False
        save_operation = native_satellite.save_live_settings(allowed_values, **save_kwargs)
        result = native_satellite.run_on_runtime_loop(save_operation, timeout=15.0)
        if "continued_chat" in allowed_values:
            esphome_settings.save_settings_values(
                {
                    "VOICE_CONTINUED_CHAT_ENABLED": esphome_runtime.as_bool(
                        allowed_values.get("continued_chat"),
                        True,
                    )
                }
            )
        push = result.get("push") if isinstance(result, dict) and isinstance(result.get("push"), dict) else {}
        pushed_count = int(push.get("count") or 0)
        native_status = _native_satellite_status_snapshot()
        return {
            "ok": True,
            "action": action_name,
            "message": f"Applied shared voice settings to {pushed_count} connected satellite(s).",
            **(result if isinstance(result, dict) else {}),
            "global_satellite_settings": _global_satellite_settings_item_form(native_status),
            "global_satellite_model_settings": _global_satellite_model_settings_item_form(native_status),
            "wake_model_settings": _shared_wake_model_settings_item_form(native_status),
            "global_wake_trainer_settings": _wake_trainer_settings_item_form(native_status),
        }

    if action_name in {"voice_wake_verifier_stats_reset", "voice_statistics_reset"}:
        if action_name == "voice_statistics_reset":
            result = esphome_runtime.reset_voice_metrics()
            message = "All stored voice statistics were reset. A new 30-day statistics period has started."
        else:
            result = esphome_runtime.reset_wake_verifier_metrics()
            message = (
                "Stored STT wake-verification statistics were reset and disconnected satellites were "
                "cleared from the results table."
            )
        try:
            native_reset = native_satellite.run_on_runtime_loop(
                native_satellite.reset_wake_verifier_runtime_stats(),
                timeout=5.0,
            )
        except Exception:
            native_reset = {"ok": False, "cleared_clients": 0}
        return {
            "ok": True,
            "action": action_name,
            "message": message,
            **result,
            "native": native_reset,
        }

    if action_name == "voice_wake_verifier_mode_save":
        selector = esphome_runtime.text(body.get("selector"))
        kind = esphome_runtime.text(body.get("kind"))
        mode = esphome_runtime.text(body.get("mode"))
        native_status = _native_satellite_status_snapshot()
        if selector:
            controls = _wake_verifier_item_form(native_status)["controls"]
            device = next((row for row in controls["devices"] if row["selector"] == selector), None)
            if not device:
                raise ValueError("Satellite not found.")
            if kind in {"room", "stt"} and not device[f"{kind}_supported"]:
                raise ValueError("This satellite's firmware does not support this verifier control.")
        native_live_settings.save_wake_verifier_mode(kind, mode, selector=selector)
        push = native_satellite.run_on_runtime_loop(native_satellite.push_live_settings(selector), timeout=10.0)
        return {
            "ok": True,
            "action": action_name,
            "message": "Wake verifier settings saved.",
            "push": push,
            "wake_verifier": _wake_verifier_item_form(_native_satellite_status_snapshot()),
        }

    if action_name == "voice_wake_verifier_save":
        values = esphome_runtime.payload_values(body)
        mode_key = esphome_settings.VOICE_WAKE_VERIFIER_MODE_KEY
        mode = esphome_runtime.lower(values[mode_key]) if mode_key in values else esphome_settings.wake_verifier_mode()
        if mode not in esphome_settings.VOICE_WAKE_VERIFIER_MODES:
            raise ValueError("Wake verifier mode must be Disabled, Observe, or Enabled.")
        try:
            threshold = float(
                values.get(
                    esphome_settings.VOICE_WAKE_VERIFIER_THRESHOLD_KEY,
                    esphome_settings.wake_verifier_threshold(),
                )
            )
        except (TypeError, ValueError) as exc:
            raise ValueError("STT match threshold must be between 50% and 100%.") from exc
        if not 0.5 <= threshold <= 1.0:
            raise ValueError("STT match threshold must be between 50% and 100%.")
        timings = {
            key: values[key]
            for key in ("wake_verifier_window_ms", "wake_verifier_timeout_ms")
            if key in values
        }
        timing_result = native_live_settings.save_wake_verifier_timings(timings) if timings else {}
        stt_values = {esphome_settings.VOICE_WAKE_VERIFIER_THRESHOLD_KEY: threshold}
        if mode_key in values:
            stt_values[mode_key] = mode
        result = esphome_settings.save_settings_values(stt_values)
        if timing_result:
            result["updated_count"] = int(result.get("updated_count") or 0) + timing_result["updated_count"]
            result["changed_keys"] = list(result.get("changed_keys") or []) + timing_result["changed_keys"]
        push = native_satellite.run_on_runtime_loop(
            native_satellite.push_live_settings(),
            timeout=10.0,
        )
        label = {"off": "Disabled", "observe": "Observe", "enforce": "Enabled"}[mode]
        pushed_count = int((push or {}).get("count") or 0) if isinstance(push, dict) else 0
        return {
            "ok": True,
            "action": action_name,
            "message": (
                f"Wake verification set to {label} at {threshold * 100:.0f}% for "
                f"{pushed_count} connected satellite(s)."
                if mode_key in values else "STT tuning saved."
            ),
            **result,
            "push": push,
            "wake_verifier": _wake_verifier_item_form(_native_satellite_status_snapshot()),
        }

    if action_name == "voice_settings_save":
        values = esphome_runtime.payload_values(body)
        result = esphome_settings.save_settings_values(values)
        updated = int(result.get("updated_count") or 0)
        message = f"Saved {updated} setting(s)." if updated > 0 else "No settings changed."
        return {"ok": True, "action": action_name, "message": message, **result, "status": _runtime_status_with_native()}

    if action_name == "voice_settings_reset_defaults":
        result = esphome_settings.reset_settings_defaults()
        updated = int(result.get("updated_count") or 0)
        message = f"Restored {updated} setting(s) to defaults." if updated > 0 else "Settings already use defaults."
        return {"ok": True, "action": action_name, "message": message, **result, "status": _runtime_status_with_native()}

    if action_name == "voice_native_satellite_pairing_start":
        result = native_satellite.start_pairing_session()
        result["action"] = action_name
        result["message"] = "Pairing code created."
        return result

    if action_name == "voice_native_satellite_pairing_status":
        pairing_id = esphome_runtime.text(body.get("pairing_id") or body.get("id"))
        result = native_satellite.pairing_status(pairing_id)
        result["action"] = action_name
        return result

    if action_name == "voice_stereo_pair_save":
        selector = esphome_runtime.payload_selector(body)
        values = esphome_runtime.payload_values(body)
        compatibility = native_satellite.run_on_runtime_loop(
            native_satellite.sendspin_stereo_pair_compatibility(
                esphome_runtime.text(values.get("left_selector")),
                esphome_runtime.text(values.get("right_selector")),
            ),
            timeout=8.0,
        )
        if not isinstance(compatibility, dict) or not bool(compatibility.get("ok")):
            raise ValueError(
                esphome_runtime.text((compatibility or {}).get("error"))
                or "The selected satellites are not ready for stereo pairing."
            )
        existing_id = stereo_pairs.pair_id_from_selector(selector)
        previous = stereo_pairs.get_pair(existing_id) if existing_id else {}
        saved = stereo_pairs.save_pair(values, pair_id=existing_id)
        affected_members = [
            previous.get("left_selector"),
            previous.get("right_selector"),
            saved.get("left_selector"),
            saved.get("right_selector"),
        ]
        push = native_satellite.run_on_runtime_loop(
            native_satellite.push_stereo_pair_settings(affected_members),
            timeout=10.0,
        )
        return {
            "ok": True,
            "action": action_name,
            "selector": saved.get("selector"),
            "pair": saved,
            "push": push,
            "message": f"Saved stereo pair {saved.get('name')}.",
        }

    if action_name == "voice_stereo_pair_remove":
        selector = esphome_runtime.payload_selector(body)
        previous = stereo_pairs.get_pair(selector)
        removed = stereo_pairs.remove_pair(selector)
        push = native_satellite.run_on_runtime_loop(
            native_satellite.push_stereo_pair_settings(
                [previous.get("left_selector"), previous.get("right_selector")]
            ),
            timeout=10.0,
        )
        return {
            "ok": True,
            "action": action_name,
            **removed,
            "push": push,
            "message": "Stereo pair deleted." if removed.get("removed") else "Stereo pair was already removed.",
        }

    if action_name == "voice_native_display_photo_upload":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        encoded = esphome_runtime.text(body.get("data_base64"))
        if "," in encoded and encoded.lower().startswith("data:image/"):
            encoded = encoded.split(",", 1)[1]
        try:
            contents = base64.b64decode(encoded, validate=True)
        except Exception as exc:
            raise ValueError("Tater could not read that uploaded photo.") from exc
        photo = display_photos.save_photo(
            selector,
            contents,
            filename=esphome_runtime.text(body.get("filename")),
            content_type=esphome_runtime.text(body.get("content_type")),
        )
        push = native_satellite.run_on_runtime_loop(
            native_satellite.push_live_settings(selector),
            timeout=5.0,
        )
        return {
            "ok": True,
            "action": action_name,
            "selector": selector,
            "photo": photo,
            "photos": display_photos.list_photos(selector),
            "push": push,
            "message": "Display photo uploaded. The satellite now rotates only your uploaded photos.",
        }

    if action_name == "voice_native_display_photo_remove":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        removed = display_photos.remove_photo(selector, esphome_runtime.text(body.get("photo_id")))
        photos = display_photos.list_photos(selector)
        push = native_satellite.run_on_runtime_loop(
            native_satellite.push_live_settings(selector),
            timeout=5.0,
        )
        return {
            "ok": True,
            "action": action_name,
            "selector": selector,
            "removed": removed,
            "photos": photos,
            "push": push,
            "message": "Display photo removed." if photos else "Display photo removed. The seven built-in scenes are active again.",
        }

    if action_name == "voice_native_satellite_settings_save":
        selector = esphome_runtime.payload_selector(body)
        values = esphome_runtime.payload_values(body)
        if not selector:
            raise ValueError("selector is required")
        result = native_satellite.run_on_runtime_loop(
            native_satellite.save_live_settings(values, selector=selector),
            timeout=5.0,
        )
        changed = result.get("changed_keys") if isinstance(result, dict) else []
        changed_count = len(changed or [])
        message = f"Saved {changed_count} native live setting(s)." if changed_count else "No native live settings changed."
        status = _merge_native_satellites(esphome_runtime.status(), _native_satellite_status_snapshot())
        return {
            "ok": True,
            "action": action_name,
            "selector": selector,
            "message": message,
            **(result if isinstance(result, dict) else {}),
            "status": status,
        }

    if action_name == "voice_native_satellite_setup_mode":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        result = native_satellite.run_on_runtime_loop(
            native_satellite.enter_setup_mode_and_forget(selector),
            timeout=5.0,
        )
        return {
            "ok": True,
            "action": action_name,
            "selector": selector,
            "message": "Satellite unpaired. It will reboot into setup mode and must be paired again before Tater can use it.",
            **(result if isinstance(result, dict) else {}),
            "status": esphome_runtime.status(),
        }

    if action_name == "voice_satellite_save":
        selector = esphome_runtime.payload_selector(body)
        values = esphome_runtime.payload_values(body)
        existing = esphome_runtime.satellite_lookup(selector) if selector else {}
        host = esphome_runtime.lower(values.get("host")) or esphome_runtime.lower(existing.get("host")) or esphome_runtime.satellite_host_from_selector(selector)
        if not selector and host:
            selector = f"host:{host}"
        if not selector:
            raise ValueError("selector is required")
        metadata = dict(existing.get("metadata") or {})
        if selector.startswith("native:"):
            current_name = esphome_runtime.text(existing.get("name"))
            current_room = esphome_runtime.text(metadata.get("room"))
            name_value = values.get("name", current_name)
            room_value = values.get("area_name", current_room)
            if name_value != current_name or room_value != current_room:
                result = native_satellite.run_on_runtime_loop(native_satellite.update_identity(selector, name_value, room_value), timeout=15.0)
                values = {**values, "name": result["device_name"], "area_name": result["room"]}
                metadata.update(room=result["room"], room_name=result["room"], area_name=result["room"])
        if "area_name" in values:
            metadata["area_name"] = esphome_runtime.text(values.get("area_name"))
        if "reply_playback_target" in values:
            metadata["reply_playback_target"] = esphome_reply_playback.normalize_reply_playback_target(
                values.get("reply_playback_target")
            )
        name = esphome_runtime.text(values.get("name")) or esphome_runtime.text(existing.get("name")) or host or selector
        source = esphome_runtime.text(existing.get("source")) or "manual"
        esphome_runtime.upsert_satellite({"selector": selector, "host": host, "name": name, "source": source, "metadata": metadata})
        return {"ok": True, "action": action_name, "selector": selector, "message": f"Saved satellite {name}.", "status": esphome_runtime.status()}

    if action_name == "voice_satellite_remove":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        native_cleanup: Dict[str, Any] = {}
        if esphome_runtime.lower(selector).startswith("native:"):
            result = native_satellite.run_on_runtime_loop(
                native_satellite.forget(selector),
                timeout=5.0,
            )
            native_cleanup = result if isinstance(result, dict) else {}
            removed = bool(native_cleanup.get("removed"))
        else:
            removed = esphome_runtime.remove_satellite(selector)
        return {
            "ok": True,
            "action": action_name,
            "selector": selector,
            "removed": bool(removed),
            "native_cleanup": native_cleanup,
            "message": "Satellite forgotten." if removed else "Satellite was already absent.",
            "status": esphome_runtime.status(),
        }

    if action_name == "voice_satellite_identify":
        selector = esphome_runtime.payload_selector(body)
        result = _identify_satellite(selector, redis_client=redis_client)
        return {"action": action_name, "status": esphome_runtime.status(), **result}

    if action_name == "voice_refresh":
        status = _runtime_status_with_native()
        return {
            "ok": True,
            "action": action_name,
            "count": 0,
            "status": status,
            "message": "Native satellite status refreshed. Add new devices with pairing.",
        }

    if action_name == "voice_logs_start":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        if not esphome_runtime.lower(selector).startswith("native:"):
            raise ValueError("Only Tater Native satellite logs are supported.")
        result = _native_logs_payload(selector, start=True)
        result["action"] = action_name
        return result

    if action_name == "voice_logs_poll":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        after_seq = esphome_runtime.as_int(body.get("after_seq"), 0, minimum=0)
        if not esphome_runtime.lower(selector).startswith("native:"):
            raise ValueError("Only Tater Native satellite logs are supported.")
        result = _native_logs_payload(selector, after_seq=after_seq)
        result["action"] = action_name
        return result

    if action_name == "voice_logs_stop":
        selector = esphome_runtime.payload_selector(body)
        if not selector:
            raise ValueError("selector is required")
        if not esphome_runtime.lower(selector).startswith("native:"):
            raise ValueError("Only Tater Native satellite logs are supported.")
        result = _native_logs_payload(selector, stop=True)
        result["action"] = action_name
        return result

    raise ValueError(f"Unknown action: {action_name}")


def include_routes(app: Any) -> None:
    esphome_runtime.include_routes(app)


def raise_unavailable_settings_error() -> None:
    raise HTTPException(status_code=500, detail="Built-in native satellite services are unavailable.")
