from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import inspect
import json
import os
import re
import secrets
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from fastapi import WebSocket, WebSocketDisconnect

MAX_LOG_ROWS = 200
PROTOCOL_VERSION = 1
DEFAULT_STALE_AFTER_S = 15.0
PAIRING_CODE_LEN = 6
PAIRING_CODE_TTL_S = 600
PAIRING_RETRY_GRACE_S = 30
PAIRING_MAX_FAILED_GUESSES = 5
SETUP_STATES = {"provisioning", "setup", "setup_mode", "pairing"}
TOOL_TTS_KINDS = {"tool", "tool_progress"}
NATIVE_AUDIO_QUEUE_MAX_CHUNKS = 120
NATIVE_AUDIO_QUEUE_DRAIN_TIMEOUT_S = 2.0
NATIVE_WEBSOCKET_TASK_CANCEL_TIMEOUT_S = 1.0
NATIVE_WEBSOCKET_BRIDGE_CLOSE_TIMEOUT_S = 3.0
NATIVE_WEBSOCKET_DISCONNECT_TIMEOUT_S = 1.0
NATIVE_MEDIA_DISCONNECT_GRACE_S = 6.0
NATIVE_SCREEN_WEATHER_REFRESH_S = 60.0
NATIVE_SCREEN_CLIMATE_REFRESH_S = 15.0
NATIVE_TIMEZONE_REFRESH_S = 15 * 60.0
_NATIVE_WAKE_PREROLL_BOUNDARY = object()

VOICE_EVENT_STATE = {
    "RUN_START": "listening",
    "STT_START": "listening",
    "STT_VAD_END": "thinking",
    "INTENT_START": "thinking",
    "INTENT_END": "thinking",
    "TOOL_CALL_START": "tool_call",
    "TTS_START": "speaking",
    "TTS_END": "speaking",
    "RUN_END": "idle",
    "ERROR": "error",
}

_clients_lock = asyncio.Lock()
_clients: Dict[str, Dict[str, Any]] = {}
_client_loop: Optional[asyncio.AbstractEventLoop] = None
_client_loop_lock = threading.RLock()
_state_change_lock = threading.RLock()
_state_change_listeners: list[Callable[[str, str], Any]] = []
_pairing_lock = threading.RLock()
_pairing_sessions: Dict[str, Dict[str, Any]] = {}
_stereo_sessions: Dict[str, Dict[str, Any]] = {}
_stereo_adjust_tasks: Dict[str, asyncio.Task] = {}
_media_disconnect_tasks: Dict[str, asyncio.Task] = {}

NATIVE_SELECTOR_ALIASES_KEY = "tater:voice:native_selector_aliases:v1"
NATIVE_MEDIA_RENDER_LATENCY_KEY = "tater:voice:native_media_render_latency:v1"

STEREO_CLOCK_PROBE_COUNT = 5
STEREO_START_LEAD_MS = 750
STEREO_CLOCK_REFRESH_S = 60.0
STEREO_ADJUST_INTERVAL_S = 2.0
STEREO_ADJUST_THRESHOLD_FRAMES = 48
STEREO_ADJUST_MAX_FRAMES = 96
STEREO_ADJUST_SETTLE_MS = 4000
STEREO_STARTUP_ADJUST_WINDOW_S = 10.0
STEREO_STARTUP_ADJUST_THRESHOLD_FRAMES = 24
STEREO_STARTUP_ADJUST_MAX_FRAMES = 240
STEREO_STARTUP_ADJUST_SETTLE_MS = 2000
STEREO_STARTUP_REALIGN_THRESHOLD_US = 40_000
STEREO_STARTUP_REALIGN_MAX_US = 2_000_000
STEREO_REJOIN_REALIGN_THRESHOLD_FRAMES = 480
STEREO_REJOIN_REALIGN_MAX_FRAMES = 480_000
STEREO_MUSIC_REJOIN_REALIGN_MAX_FRAMES = 24_000
STEREO_PHASE_EMA_ALPHA = 0.25
STEREO_PHASE_STABLE_SAMPLES = 2
MEDIA_RENDER_START_GUARD_MS = 250
MEDIA_RENDER_LATENCY_EMA_ALPHA = 0.25
MEDIA_RENDER_LATENCY_MAX_FRAMES = 24_000
MEDIA_RENDER_LATENCY_LEARN_SAMPLES = 3
STEREO_REPLY_DIRECTION_DEGREES = 0.0


def _vp():
    from . import voice_pipeline as vp

    return vp


def bind_runtime_loop(loop: Optional[asyncio.AbstractEventLoop] = None) -> asyncio.AbstractEventLoop:
    """Bind native client state to the server loop that owns its WebSockets."""
    global _client_loop
    target = loop
    if target is None:
        try:
            target = asyncio.get_running_loop()
        except RuntimeError as exc:
            raise RuntimeError("Native satellite runtime loop must be bound from async startup") from exc
    if target.is_closed():
        raise RuntimeError("Cannot bind native satellite runtime to a closed event loop")
    with _client_loop_lock:
        owner = _client_loop
        if owner is not None and owner is not target and owner.is_running() and not owner.is_closed():
            raise RuntimeError("Native satellite runtime is already bound to a different event loop")
        _client_loop = target
    return target


def release_runtime_loop(loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
    """Release the server loop binding during application shutdown."""
    global _client_loop
    for task in list(_media_disconnect_tasks.values()):
        if isinstance(task, asyncio.Task) and not task.done():
            task.cancel()
    _media_disconnect_tasks.clear()
    with _client_loop_lock:
        if loop is None or _client_loop is loop:
            _client_loop = None


def add_state_change_listener(listener: Callable[[str, str], Any]) -> None:
    if not callable(listener):
        raise ValueError("listener must be callable")
    with _state_change_lock:
        if listener not in _state_change_listeners:
            _state_change_listeners.append(listener)


def remove_state_change_listener(listener: Callable[[str, str], Any]) -> None:
    with _state_change_lock:
        if listener in _state_change_listeners:
            _state_change_listeners.remove(listener)


def _notify_state_change(event: str, selector: str = "") -> None:
    event_token = _text(event)
    selector_token = _text(selector)
    if not event_token:
        return
    with _state_change_lock:
        listeners = list(_state_change_listeners)
    for listener in listeners:
        try:
            listener(event_token, selector_token)
        except Exception:
            continue


def _runtime_loop() -> Optional[asyncio.AbstractEventLoop]:
    with _client_loop_lock:
        loop = _client_loop
    if loop is not None and loop.is_running() and not loop.is_closed():
        return loop
    return None


def _close_awaitable(awaitable: Any) -> None:
    if inspect.iscoroutine(awaitable):
        awaitable.close()


def run_on_runtime_loop(awaitable: Any, *, timeout: float = 20.0) -> Any:
    """Run native client work on the loop that owns its locks and WebSockets."""
    owner = _runtime_loop()
    try:
        current = asyncio.get_running_loop()
    except RuntimeError:
        current = None

    if owner is current and current is not None:
        _close_awaitable(awaitable)
        raise RuntimeError("Cannot synchronously wait for native satellite work on its runtime loop")

    timeout_seconds = max(0.1, float(timeout or 20.0))
    if owner is not None:
        future = asyncio.run_coroutine_threadsafe(
            asyncio.wait_for(awaitable, timeout=timeout_seconds),
            owner,
        )
        try:
            return future.result(timeout=timeout_seconds + 1.0)
        except TimeoutError:
            future.cancel()
            raise TimeoutError("Timed out waiting for native satellite action") from None

    if current is not None and current.is_running():
        _close_awaitable(awaitable)
        raise RuntimeError("Native satellite runtime loop has not been bound")
    return asyncio.run(asyncio.wait_for(awaitable, timeout=timeout_seconds))


def _text(value: Any) -> str:
    return str(value or "").strip()


def _hardware_id(value: Any) -> str:
    token = "".join(char for char in _text(value).lower() if char in "0123456789abcdef")
    return token if len(token) == 12 else ""


def _selector_mac_suffix(value: Any) -> str:
    token = _text(value).lower().rsplit("-", 1)[-1]
    return token if len(token) == 6 and all(char in "0123456789abcdef" for char in token) else ""


def _same_native_hardware(
    old_selector: Any,
    old_hardware_id: Any,
    new_selector: Any,
    new_hardware_id: Any,
) -> bool:
    old_hardware = _hardware_id(old_hardware_id)
    new_hardware = _hardware_id(new_hardware_id)
    if old_hardware and new_hardware:
        return old_hardware == new_hardware
    old_suffix = _selector_mac_suffix(old_selector)
    new_suffix = _selector_mac_suffix(new_selector)
    return bool(old_suffix and new_suffix and old_suffix == new_suffix)


def _load_selector_aliases() -> Dict[str, str]:
    try:
        raw = _vp().redis_client.get(NATIVE_SELECTOR_ALIASES_KEY)
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        parsed = json.loads(str(raw)) if raw else {}
    except Exception:
        parsed = {}
    return {
        _text(key): _text(value)
        for key, value in (parsed.items() if isinstance(parsed, dict) else [])
        if _text(key) and _text(value)
    }


def _save_selector_alias(old_selector: Any, new_selector: Any) -> None:
    old_token = _text(old_selector)
    new_token = _text(new_selector)
    if not old_token or not new_token or old_token == new_token:
        return
    aliases = _load_selector_aliases()
    aliases[old_token] = new_token
    with contextlib.suppress(Exception):
        _vp().redis_client.set(NATIVE_SELECTOR_ALIASES_KEY, json.dumps(aliases, ensure_ascii=False))


def _load_media_render_latencies() -> Dict[str, Dict[str, Any]]:
    try:
        raw = _vp().redis_client.get(NATIVE_MEDIA_RENDER_LATENCY_KEY)
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        parsed = json.loads(str(raw)) if raw else {}
    except Exception:
        parsed = {}
    return {
        _text(selector): {
            "frames": max(
                0,
                min(
                    MEDIA_RENDER_LATENCY_MAX_FRAMES,
                    _as_int(row.get("frames"), 0),
                ),
            ),
            "samples": max(0, _as_int(row.get("samples"), 0)),
            "updated_ts": float(row.get("updated_ts") or 0.0),
        }
        for selector, row in (parsed.items() if isinstance(parsed, dict) else [])
        if _text(selector) and isinstance(row, dict)
    }


def _learned_media_render_latency_frames(selector: Any) -> int:
    row = _load_media_render_latencies().get(_canonical_selector(selector), {})
    if not isinstance(row, dict) or _as_int(row.get("samples"), 0) <= 0:
        return 0
    return max(
        0,
        min(MEDIA_RENDER_LATENCY_MAX_FRAMES, _as_int(row.get("frames"), 0)),
    )


def _record_media_render_latency(selector: Any, observed_frames: int) -> int:
    token = _canonical_selector(selector)
    observed = max(0, min(MEDIA_RENDER_LATENCY_MAX_FRAMES, int(observed_frames)))
    if not token or observed <= 0:
        return 0
    profiles = _load_media_render_latencies()
    previous = profiles.get(token) if isinstance(profiles.get(token), dict) else {}
    previous_samples = max(0, _as_int(previous.get("samples"), 0))
    previous_frames = max(0, _as_int(previous.get("frames"), observed))
    learned = observed if previous_samples <= 0 else int(
        round(
            ((1.0 - MEDIA_RENDER_LATENCY_EMA_ALPHA) * previous_frames)
            + (MEDIA_RENDER_LATENCY_EMA_ALPHA * observed)
        )
    )
    profiles[token] = {
        "frames": max(0, min(MEDIA_RENDER_LATENCY_MAX_FRAMES, learned)),
        "samples": previous_samples + 1,
        "updated_ts": _now(),
    }
    with contextlib.suppress(Exception):
        _vp().redis_client.set(
            NATIVE_MEDIA_RENDER_LATENCY_KEY,
            json.dumps(profiles, ensure_ascii=False, separators=(",", ":")),
        )
    return learned


def _remove_selector_aliases(selector: Any) -> int:
    token = _text(selector)
    if not token:
        return 0
    aliases = _load_selector_aliases()
    remove_keys: set[str] = set()
    for alias in aliases:
        current = alias
        seen: set[str] = set()
        while current and current not in seen:
            if current == token:
                remove_keys.add(alias)
                break
            seen.add(current)
            current = _text(aliases.get(current))
    if not remove_keys:
        return 0
    cleaned = {key: value for key, value in aliases.items() if key not in remove_keys}
    try:
        _vp().redis_client.set(
            NATIVE_SELECTOR_ALIASES_KEY,
            json.dumps(cleaned, ensure_ascii=False),
        )
    except Exception:
        return 0
    return len(remove_keys)


def _canonical_selector(selector: Any) -> str:
    token = _text(selector)
    aliases = _load_selector_aliases()
    seen: set[str] = set()
    while token in aliases and token not in seen:
        seen.add(token)
        token = _text(aliases.get(token)) or token
    return token


def _default_name_for_board(board: Any) -> str:
    token = _text(board).lower().replace("_", "-")
    return {
        "satellite1": "Tater Sat1",
        "satellite1-beta-rev41": "Tater Sat1 Beta.1",
        "respeaker-xvf3800": "Tater ReSpeaker XVF3800",
        "s3-box": "Tater S3 Box",
        "biscuit": "Tater Echo Dot 2",
        "radar": "Tater Echo 2",
        "checkers": "Tater Echo Show 5",
        "cronos": "Tater Echo Show 5 (2nd Gen)",
        "crown": "Tater Crown",
        "athena": "Tater Athena",
        "rook": "Tater Echo Spot",
    }.get(token, "Tater Voice PE" if token == "voice-pe" else "")


def _device_name_from_hello(payload: Dict[str, Any], fallback: Any = "") -> str:
    name = _text(payload.get("device_name") or payload.get("name"))
    board = _text(payload.get("board"))
    if name == "Tater Voice PE" and board and board != "voice-pe":
        name = _default_name_for_board(board) or name
    return name or _text(fallback)


def _lower(value: Any) -> str:
    return _text(value).lower()


def _tool_visual_requested(data: Dict[str, Any], tts_kind: str = "") -> bool:
    kind = _lower(tts_kind or data.get("tts_kind"))
    visual_mode = _lower(data.get("visual_mode"))
    state_after = _lower(data.get("state_after"))
    return kind in TOOL_TTS_KINDS or visual_mode == "tool_call" or state_after == "tool_call"


def _now() -> float:
    return time.time()


def _pairing_ttl_s() -> int:
    try:
        return max(60, min(3600, int(float(os.getenv("TATER_NATIVE_PAIRING_TTL_S", PAIRING_CODE_TTL_S)))))
    except Exception:
        return PAIRING_CODE_TTL_S


def _stale_after_s() -> float:
    try:
        return max(5.0, float(os.getenv("TATER_NATIVE_SATELLITE_STALE_S", DEFAULT_STALE_AFTER_S)))
    except Exception:
        return DEFAULT_STALE_AFTER_S


def _status_state(payload: Dict[str, Any]) -> str:
    if not isinstance(payload, dict):
        return ""
    return _lower(payload.get("state") or payload.get("mode"))


def _is_setup_state(payload: Dict[str, Any]) -> bool:
    return _status_state(payload) in SETUP_STATES


def _as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    token = _lower(value)
    if not token:
        return bool(default)
    if token in {"1", "true", "yes", "on", "enabled"}:
        return True
    if token in {"0", "false", "no", "off", "disabled"}:
        return False
    return bool(default)


def _as_int(
    value: Any,
    default: int = 0,
    *,
    minimum: Optional[int] = None,
    maximum: Optional[int] = None,
) -> int:
    try:
        parsed = int(value)
    except Exception:
        parsed = int(default)
    if minimum is not None:
        parsed = max(int(minimum), parsed)
    if maximum is not None:
        parsed = min(int(maximum), parsed)
    return parsed


def _envelope(message_type: str, payload: Optional[Dict[str, Any]] = None, *, message_id: str = "", session_id: str = "") -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "v": PROTOCOL_VERSION,
        "type": message_type,
        "id": message_id or uuid.uuid4().hex,
        "ts": _now(),
        "payload": payload if isinstance(payload, dict) else {},
    }
    if session_id:
        out["session_id"] = session_id
    return out


def _parse_json_text(text: Any) -> Dict[str, Any]:
    if isinstance(text, bytes):
        text = text.decode("utf-8", errors="replace")
    parsed = json.loads(str(text or "{}"))
    if not isinstance(parsed, dict):
        raise ValueError("message must be a JSON object")
    return parsed


def _message_payload(message: Dict[str, Any]) -> Dict[str, Any]:
    payload = message.get("payload")
    return payload if isinstance(payload, dict) else {}


def _screen_weather_supported(payload: Dict[str, Any]) -> bool:
    capabilities = payload.get("capabilities")
    return isinstance(capabilities, dict) and _as_bool(capabilities.get("screen_weather"), False)


def _screen_climate_supported(payload: Dict[str, Any]) -> bool:
    capabilities = payload.get("capabilities")
    return isinstance(capabilities, dict) and _as_bool(capabilities.get("screen_climate"), False)


def _screen_cameras_supported(payload: Dict[str, Any]) -> bool:
    capabilities = payload.get("capabilities")
    return isinstance(capabilities, dict) and _as_bool(capabilities.get("screen_cameras"), False)


CAMERA_FRAME_PREFIX = b"TCAM1"
MAX_CAMERA_FRAME_BYTES = 4 * 1024 * 1024
_screen_camera_tasks: Dict[str, asyncio.Task] = {}
_native_camera_relay_lock = asyncio.Lock()
_native_camera_relays: Dict[str, Dict[str, Any]] = {}


def _echo_camera_profile_for_boards(source_board: Any, target_board: Any) -> str:
    source = _text(source_board).lower().replace("_", "-")
    target = _text(target_board).lower().replace("_", "-")
    large_displays = {"checkers", "cronos", "crown", "athena"}
    if source in large_displays and target in large_displays:
        return "echo-balanced"
    return "echo-low"


async def _native_camera_stream_profile(source: str, target: str) -> str:
    source_token = _canonical_selector(source)
    target_token = _canonical_selector(target)
    boards: Dict[str, str] = {}
    async with _clients_lock:
        for selector in {source_token, target_token}:
            row = _clients.get(selector)
            hello = row.get("hello") if isinstance(row, dict) and isinstance(row.get("hello"), dict) else {}
            payload = hello.get("payload") if isinstance(hello.get("payload"), dict) else {}
            boards[selector] = _text(payload.get("board"))
    return _echo_camera_profile_for_boards(boards.get(source_token), boards.get(target_token))


async def _native_camera_relay_worker(source: str, queue: asyncio.Queue) -> None:
    try:
        while True:
            frame = await queue.get()
            async with _native_camera_relay_lock:
                relay = _native_camera_relays.get(source)
                targets = sorted(relay.get("targets") or []) if isinstance(relay, dict) else []
            if not targets:
                continue
            await asyncio.gather(
                *(send_binary(target, frame) for target in targets),
                return_exceptions=True,
            )
    except asyncio.CancelledError:
        raise


async def _subscribe_native_camera(source: str, target: str) -> asyncio.Event:
    source_token = _canonical_selector(source)
    target_token = _canonical_selector(target)
    if not source_token or not target_token:
        raise ValueError("Native camera source and display target are required.")
    profile = await _native_camera_stream_profile(source_token, target_token)
    async with _native_camera_relay_lock:
        relay = _native_camera_relays.get(source_token)
        first = not isinstance(relay, dict)
        if first:
            queue: asyncio.Queue = asyncio.Queue(maxsize=1)
            ended = asyncio.Event()
            relay = {"queue": queue, "ended": ended, "targets": set()}
            relay["task"] = asyncio.create_task(_native_camera_relay_worker(source_token, queue))
            _native_camera_relays[source_token] = relay
        relay["targets"].add(target_token)
        if first:
            try:
                result = await send_request(
                    source_token,
                    "camera.stream.start",
                    {"profile": profile, "reason": "room_vision"},
                    timeout_s=4.0,
                )
                if not _as_bool(result.get("ok"), False):
                    raise RuntimeError(_text(result.get("error")) or "Echo camera stream did not start.")
            except Exception:
                _native_camera_relays.pop(source_token, None)
                relay["task"].cancel()
                raise
        return relay["ended"]


async def _unsubscribe_native_camera(source: str, target: str) -> None:
    source_token = _canonical_selector(source)
    target_token = _canonical_selector(target)
    stop_source = False
    task: Optional[asyncio.Task] = None
    async with _native_camera_relay_lock:
        relay = _native_camera_relays.get(source_token)
        if not isinstance(relay, dict):
            return
        targets = relay.get("targets")
        if isinstance(targets, set):
            targets.discard(target_token)
        if not targets:
            _native_camera_relays.pop(source_token, None)
            task = relay.get("task") if isinstance(relay.get("task"), asyncio.Task) else None
            stop_source = True
    if task is not None:
        task.cancel()
    if stop_source:
        with contextlib.suppress(Exception):
            await send_request(source_token, "camera.stream.stop", {}, timeout_s=2.0)


async def _queue_native_camera_frame(source: str, frame: bytes) -> None:
    payload = bytes(frame or b"")
    if (
        not payload.startswith(CAMERA_FRAME_PREFIX)
        or len(payload) <= len(CAMERA_FRAME_PREFIX) + 3
        or len(payload) - len(CAMERA_FRAME_PREFIX) > MAX_CAMERA_FRAME_BYTES
        or payload[len(CAMERA_FRAME_PREFIX):len(CAMERA_FRAME_PREFIX) + 2] != b"\xff\xd8"
    ):
        return
    async with _native_camera_relay_lock:
        relay = _native_camera_relays.get(_canonical_selector(source))
        queue = relay.get("queue") if isinstance(relay, dict) else None
        if not isinstance(queue, asyncio.Queue):
            return
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)


async def _native_camera_source_ended(source: str) -> None:
    source_token = _canonical_selector(source)
    async with _native_camera_relay_lock:
        relay = _native_camera_relays.pop(source_token, None)
    if not isinstance(relay, dict):
        return
    ended = relay.get("ended")
    if isinstance(ended, asyncio.Event):
        ended.set()
    task = relay.get("task")
    if isinstance(task, asyncio.Task):
        task.cancel()


def _screen_camera_payload(
    *,
    selected_id: str = "",
    loading: bool = False,
    error: str = "",
    stream_url: str = "",
    stream_active: bool = False,
) -> Dict[str, Any]:
    from . import display_cameras

    try:
        payload = dict(display_cameras.build_camera_directory(include_satellites=False))
    except Exception:
        _vp().logger.warning("[native-satellite] screen camera directory refresh failed", exc_info=True)
        payload = {"available": False, "cameras": []}
        error = error or "Camera directory is unavailable."
    selected = next(
        (row for row in list(payload.get("cameras") or []) if _text((row or {}).get("id")) == _text(selected_id)),
        {},
    )
    payload.update(
        {
            "selected_id": _text(selected.get("id")),
            "selected_name": _text(selected.get("name")),
            "selected_room": _text(selected.get("room")),
            "selected_talkback": _as_bool(selected.get("talkback"), False),
            "stream_url": _text(stream_url) if selected else "",
            "stream_active": bool(stream_active and selected),
            "loading": bool(loading and selected),
            "error": _text(error),
        }
    )
    return payload


async def _stop_screen_camera_stream(selector: str) -> None:
    task = _screen_camera_tasks.pop(_canonical_selector(selector), None)
    if isinstance(task, asyncio.Task) and task is not asyncio.current_task():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task


async def _run_screen_camera_stream(selector: str, camera_id: str, *, prefer_stream: bool = False) -> None:
    from . import display_cameras

    token = _canonical_selector(selector)
    failures = 0
    stream_url = ""
    native_source = ""
    native_ended: Optional[asyncio.Event] = None
    try:
        if prefer_stream:
            try:
                opened_url, stream_format, _row = await asyncio.to_thread(display_cameras.open_stream, camera_id)
                if stream_format == "tater-native-mjpeg":
                    native_source = opened_url
                    native_ended = await _subscribe_native_camera(native_source, token)
                else:
                    stream_url = opened_url
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                _vp().logger.info(
                    "[native-satellite] live camera stream unavailable selector=%s camera=%s; using snapshots: %s",
                    token,
                    camera_id,
                    exc,
                )
        await send_command(
            token,
            "display.cameras",
            await asyncio.to_thread(
                _screen_camera_payload,
                selected_id=camera_id,
                stream_url=stream_url,
                stream_active=bool(stream_url or native_ended is not None),
            ),
        )
        if native_ended is not None:
            await native_ended.wait()
            await send_command(
                token,
                "display.cameras",
                await asyncio.to_thread(
                    _screen_camera_payload,
                    selected_id=camera_id,
                    error="Live camera stream ended; using snapshot fallback.",
                ),
            )
        while True:
            started = time.monotonic()
            try:
                image, content_type, _row = await asyncio.to_thread(display_cameras.capture_frame, camera_id)
                if not _text(content_type).lower().startswith("image/"):
                    raise RuntimeError("The camera returned an unsupported frame.")
                await send_binary(token, CAMERA_FRAME_PREFIX + image)
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failures += 1
                if failures == 1 or failures % 5 == 0:
                    _vp().logger.warning(
                        "[native-satellite] camera frame failed selector=%s camera=%s: %s",
                        token,
                        camera_id,
                        exc,
                    )
                await send_command(
                    token,
                    "display.cameras",
                    await asyncio.to_thread(
                        _screen_camera_payload,
                        selected_id=camera_id,
                        error=_text(exc) or "Camera frame failed.",
                        stream_url=stream_url,
                        stream_active=bool(stream_url),
                    ),
                )
                await asyncio.sleep(min(5.0, 0.75 * failures))
                continue
            interval = 1.0 if stream_url else 0.35
            await asyncio.sleep(max(0.05, interval - (time.monotonic() - started)))
    finally:
        if native_source:
            await _unsubscribe_native_camera(native_source, token)
        if _screen_camera_tasks.get(token) is asyncio.current_task():
            _screen_camera_tasks.pop(token, None)


def _screen_notifications_supported(payload: Dict[str, Any]) -> bool:
    capabilities = payload.get("capabilities")
    return isinstance(capabilities, dict) and _as_bool(capabilities.get("screen_notifications"), False)


def _screen_last_event_supported(payload: Dict[str, Any]) -> bool:
    capabilities = payload.get("capabilities")
    return isinstance(capabilities, dict) and _as_bool(capabilities.get("screen_last_event"), False)


def _screen_weather_payload(selector: str = "") -> Dict[str, Any]:
    from . import display_feed

    try:
        weather = dict(display_feed.build_weather_summary(selector=selector))
    except Exception:
        _vp().logger.warning("[native-satellite] screen weather refresh failed", exc_info=True)
        weather = {"available": False}
    weather["assistant_name"] = display_feed._assistant_first_name()
    return weather


def _screen_climate_payload(selector: str = "", preferred_room: str = "") -> Dict[str, Any]:
    from . import display_climate

    try:
        return dict(
            display_climate.build_climate_summary(
                selector=selector,
                preferred_room=preferred_room,
            )
        )
    except Exception:
        _vp().logger.warning("[native-satellite] screen climate refresh failed", exc_info=True)
        return {"available": False, "room_temperatures": []}


def _native_display_targets(selector: str, hello_payload: Dict[str, Any]) -> set[str]:
    values = {
        "all",
        _lower(selector),
        _lower(hello_payload.get("device_id")),
        _lower(hello_payload.get("device_name")),
        _lower(hello_payload.get("room")),
    }
    normalized = {
        re.sub(r"[^a-z0-9]+", "_", value).strip("_")
        for value in values
        if value
    }
    return {value for value in values.union(normalized) if value}


def _native_display_event_matches(event: Dict[str, Any], targets: set[str]) -> bool:
    event_targets = {_lower(event.get("target") or "all")}
    for value in event.get("targets") or []:
        token = _lower(value)
        if token:
            event_targets.add(token)
    normalized = {
        re.sub(r"[^a-z0-9]+", "_", value).strip("_")
        for value in event_targets
        if value
    }
    return bool(event_targets.union(normalized).intersection(targets))


def _native_display_snapshot_image(image_url: Any) -> Dict[str, str]:
    match = re.fullmatch(
        r"/tater-ha/v1/display/snapshots/([A-Fa-f0-9]{16,64})",
        _text(image_url),
    )
    if match is None:
        return {}
    try:
        raw = _vp().redis_client.get(f"awareness:event_snapshot:{match.group(1)}")
        parsed = json.loads(_text(raw))
    except Exception:
        return {}
    if not isinstance(parsed, dict):
        return {}
    data = _text(parsed.get("data_b64") or parsed.get("data"))
    if not data or len(data) > 3 * 1024 * 1024:
        return {}
    content_type = _text(parsed.get("content_type") or "image/jpeg").split(";", 1)[0].lower()
    if not content_type.startswith("image/"):
        content_type = "image/jpeg"
    return {"image_data_b64": data, "image_content_type": content_type}


def _native_display_notification_payload(event: Dict[str, Any]) -> Dict[str, Any]:
    meta = event.get("meta") if isinstance(event.get("meta"), dict) else {}
    title = _text(event.get("title"))
    try:
        created_at = float(event.get("created_at") or 0.0)
    except Exception:
        created_at = 0.0
    try:
        expires_at = float(event.get("expires_at") or 0.0)
    except Exception:
        expires_at = 0.0
    payload: Dict[str, Any] = {
        "id": _text(event.get("id")),
        "seq": _as_int(event.get("seq"), 0),
        "kind": _text(event.get("kind") or "notification"),
        "priority": _text(event.get("priority") or "normal"),
        "title": title,
        "camera_name": _text(meta.get("camera_name") or meta.get("camera") or title),
        "description": _text(event.get("description") or event.get("message")),
        "created_at": created_at,
        "expires_at": expires_at,
        "ttl_seconds": _as_int(event.get("ttl_seconds"), 90),
        "source": _text(event.get("source")),
    }
    image_url = _text(event.get("image_url"))
    if image_url:
        payload["image_url"] = image_url
        payload.update(_native_display_snapshot_image(image_url))
    return payload


def _message_type(message: Dict[str, Any]) -> str:
    return _text(message.get("type"))


def _credentials_path() -> Path:
    raw = _text(os.getenv("TATER_NATIVE_SATELLITE_CREDENTIALS_PATH"))
    if raw:
        return Path(raw).expanduser()
    return Path.home() / ".taterassistant" / "native_satellite_credentials.json"


def _allow_unpaired_open_connections() -> bool:
    return _as_bool(os.getenv("TATER_NATIVE_SATELLITE_ALLOW_UNPAIRED"), False)


def _load_credentials_unlocked() -> Dict[str, Any]:
    path = _credentials_path()
    try:
        raw = path.read_text(encoding="utf-8")
        path.chmod(0o600)
        data = json.loads(raw)
    except FileNotFoundError:
        return {"version": 1, "devices": {}}
    except Exception:
        return {"version": 1, "devices": {}}
    if not isinstance(data, dict):
        data = {}
    devices = data.get("devices")
    if not isinstance(devices, dict):
        devices = {}
    return {"version": 1, "devices": devices}


def _save_credentials_unlocked(data: Dict[str, Any]) -> None:
    path = _credentials_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    payload = {
        "version": 1,
        "updated_ts": _now(),
        "devices": data.get("devices") if isinstance(data.get("devices"), dict) else {},
    }
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        json.dump(payload, stream, indent=2, sort_keys=True)
    os.replace(tmp, path)


def _token_hash(token: Any) -> str:
    value = _text(token)
    if not value:
        return ""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _normalize_pairing_code(value: Any) -> str:
    return "".join(ch for ch in _text(value) if ch in "0123456789")


def _rejected_pairing_credential_hash(value: Any) -> str:
    """Treat formatting changes to a six-digit code as the same failed guess."""
    credential = _text(value)
    compact = "".join(credential.split()).replace("-", "")
    if len(compact) == PAIRING_CODE_LEN and compact.isascii() and compact.isdigit():
        credential = compact
    return _token_hash(credential)


def _record_failed_pairing_guess(token: str) -> None:
    """Invalidate active pairing codes after five distinct, not repeated, guesses."""
    fingerprint = _rejected_pairing_credential_hash(token)
    with _pairing_lock:
        _prune_pairing_sessions_unlocked()
        now_ts = _now()
        for session in _pairing_sessions.values():
            state = _text(session.get("state"))
            if state not in {"waiting", "paired"}:
                continue
            if float(session.get("expires_ts") or 0.0) <= now_ts:
                continue
            if state == "paired" and not session.get("device_token"):
                continue
            # Failed requests cannot identify which pending code they target.
            # Apply the limit to every active session under the same lock.
            guesses = session.setdefault("failed_guesses", set())
            guesses.add(fingerprint)
            if len(guesses) >= PAIRING_MAX_FAILED_GUESSES:
                session["state"] = "expired"
                session["reason"] = "too_many_guesses"
                session["expires_ts"] = now_ts
                session.pop("device_token", None)


def _new_pairing_code() -> str:
    upper = 10**PAIRING_CODE_LEN
    return f"{secrets.randbelow(upper):0{PAIRING_CODE_LEN}d}"


def _display_pairing_code(code: str) -> str:
    token = _normalize_pairing_code(code)
    return " ".join(token[idx : idx + 3] for idx in range(0, len(token), 3))


def _new_device_token() -> str:
    return "tns_" + secrets.token_urlsafe(32)


def _pairing_public_unlocked(session: Dict[str, Any]) -> Dict[str, Any]:
    now_ts = _now()
    expires_ts = float(session.get("expires_ts") or 0.0)
    state = _text(session.get("state")) or "waiting"
    if state == "waiting" and expires_ts > 0 and now_ts >= expires_ts:
        session["state"] = "expired"
        state = "expired"
    return {
        "ok": True,
        "pairing_id": _text(session.get("id")),
        "code": _text(session.get("display_code")),
        "display_code": _text(session.get("display_code")),
        "expires_at": expires_ts,
        "expires_in_s": max(0, int(expires_ts - now_ts)) if expires_ts else 0,
        "state": state,
        "paired": state == "paired",
        "expired": state == "expired",
        "reason": _text(session.get("reason")),
        "selector": _text(session.get("selector")),
        "device_id": _text(session.get("device_id")),
        "device_name": _text(session.get("device_name")),
    }


def _prune_pairing_sessions_unlocked() -> None:
    now_ts = _now()
    stale_cutoff = now_ts - 3600.0
    for session_id, session in list(_pairing_sessions.items()):
        if not isinstance(session, dict):
            _pairing_sessions.pop(session_id, None)
            continue
        expires_ts = float(session.get("expires_ts") or 0.0)
        if _text(session.get("state")) == "waiting" and expires_ts > 0 and now_ts >= expires_ts:
            session["state"] = "expired"
        if _text(session.get("state")) == "paired" and expires_ts > 0 and now_ts >= expires_ts:
            session.pop("device_token", None)
        if _text(session.get("state")) != "waiting" and expires_ts < stale_cutoff:
            _pairing_sessions.pop(session_id, None)


def start_pairing_session() -> Dict[str, Any]:
    ttl_s = _pairing_ttl_s()
    with _pairing_lock:
        _prune_pairing_sessions_unlocked()
        active_hashes = {
            _text(row.get("code_hash"))
            for row in _pairing_sessions.values()
            if isinstance(row, dict) and _text(row.get("state")) == "waiting"
        }
        code = _new_pairing_code()
        while _token_hash(code) in active_hashes:
            code = _new_pairing_code()
        session_id = uuid.uuid4().hex
        session = {
            "id": session_id,
            "code_hash": _token_hash(code),
            "display_code": _display_pairing_code(code),
            "created_ts": _now(),
            "expires_ts": _now() + ttl_s,
            "state": "waiting",
        }
        _pairing_sessions[session_id] = session
        return _pairing_public_unlocked(session)


def pairing_status(pairing_id: str) -> Dict[str, Any]:
    token = _text(pairing_id)
    if not token:
        raise ValueError("pairing_id is required")
    with _pairing_lock:
        _prune_pairing_sessions_unlocked()
        session = _pairing_sessions.get(token)
        if not isinstance(session, dict):
            return {"ok": True, "pairing_id": token, "state": "expired", "paired": False, "expired": True, "expires_in_s": 0}
        return _pairing_public_unlocked(session)


def _credential_row(selector: str, payload: Dict[str, Any], token_hash: str) -> Dict[str, Any]:
    return {
        "selector": selector,
        "device_id": _text(payload.get("device_id") or payload.get("id") or selector),
        "hardware_id": _hardware_id(payload.get("hardware_id")),
        "device_name": _device_name_from_hello(payload, selector),
        "board": _text(payload.get("board")),
        "firmware_target": _text(payload.get("firmware_target")),
        "firmware_version": _text(payload.get("firmware_version")),
        "room": _text(payload.get("room") or payload.get("area_name") or payload.get("room_name")),
        "token_hash": token_hash,
        "created_ts": _now(),
        "last_seen_ts": _now(),
    }


def _save_device_credential(selector: str, payload: Dict[str, Any], device_token: str) -> None:
    token_hash = _token_hash(device_token)
    if not token_hash:
        raise ValueError("device token is empty")
    with _pairing_lock:
        data = _load_credentials_unlocked()
        devices = data.get("devices")
        if not isinstance(devices, dict):
            devices = {}
            data["devices"] = devices
        existing = devices.get(selector) if isinstance(devices.get(selector), dict) else {}
        row = _credential_row(selector, payload, token_hash)
        if existing.get("created_ts"):
            row["created_ts"] = existing.get("created_ts")
        devices[selector] = row
        _save_credentials_unlocked(data)


def _saved_board_for_selector(selector: Any) -> str:
    """Return the last reported board when a known satellite is offline."""
    token = _canonical_selector(selector)
    if not token:
        return ""
    with _pairing_lock:
        data = _load_credentials_unlocked()
        devices = data.get("devices") if isinstance(data.get("devices"), dict) else {}
        row = devices.get(token) if isinstance(devices.get(token), dict) else {}
        board = _text(row.get("board"))
        if board:
            return board
        for candidate in devices.values():
            if not isinstance(candidate, dict):
                continue
            if _canonical_selector(candidate.get("selector")) != token:
                continue
            board = _text(candidate.get("board"))
            if board:
                return board
    with contextlib.suppress(Exception):
        for candidate in _vp()._load_satellite_registry():
            if not isinstance(candidate, dict):
                continue
            if _canonical_selector(candidate.get("selector")) != token:
                continue
            metadata = candidate.get("metadata") if isinstance(candidate.get("metadata"), dict) else {}
            board = _text(metadata.get("board") or candidate.get("board"))
            if board:
                return board
    return ""


def _remove_device_credentials(selector: Any) -> int:
    token = _text(selector)
    if not token:
        return 0
    with _pairing_lock:
        data = _load_credentials_unlocked()
        devices = data.get("devices") if isinstance(data.get("devices"), dict) else {}
        remove_keys = [
            key
            for key, row in devices.items()
            if _text(key) == token
            or (isinstance(row, dict) and _text(row.get("selector")) == token)
        ]
        if not remove_keys:
            return 0
        for key in remove_keys:
            devices.pop(key, None)
        data["devices"] = devices
        _save_credentials_unlocked(data)
        return len(remove_keys)


def _pairing_session_matches_device(
    session: Dict[str, Any],
    selector: str,
    payload: Dict[str, Any],
) -> bool:
    device_id = _text(payload.get("device_id") or payload.get("id"))
    hardware_id = _hardware_id(payload.get("hardware_id"))
    if _text(session.get("selector")) != selector:
        return False
    if _text(session.get("device_id")) != device_id:
        return False
    expected_hardware_id = _hardware_id(session.get("hardware_id"))
    return not expected_hardware_id or expected_hardware_id == hardware_id


def _paired_auth_result(session: Dict[str, Any], device_token: str) -> Dict[str, Any]:
    return {
        "mode": "paired",
        "pairing_id": _text(session.get("id")),
        "device_token": device_token,
        "selector": _text(session.get("selector")),
        "device_id": _text(session.get("device_id")),
        "device_name": _text(session.get("device_name")),
    }


def _valid_device_credential(token: str, selector: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    supplied_hash = _token_hash(token)
    if not supplied_hash:
        return None
    device_id = _text(payload.get("device_id") or payload.get("id"))
    hardware_id = _hardware_id(payload.get("hardware_id"))
    with _pairing_lock:
        data = _load_credentials_unlocked()
        devices = data.get("devices") if isinstance(data.get("devices"), dict) else {}
        matched_key = ""
        matched_row: Optional[Dict[str, Any]] = None
        for key, row in list(devices.items()):
            if not isinstance(row, dict):
                continue
            row_hash = _text(row.get("token_hash"))
            if not row_hash or not hmac.compare_digest(row_hash, supplied_hash):
                continue
            row_selector = _text(row.get("selector") or key)
            row_device_id = _text(row.get("device_id"))
            if selector and row_selector and row_selector != selector:
                if (
                    not device_id
                    or row_device_id != device_id
                ) and not _same_native_hardware(
                    row_selector,
                    row.get("hardware_id"),
                    selector,
                    hardware_id,
                ):
                    continue
            matched_key = _text(key) or selector
            matched_row = dict(row)
            break
        if not matched_row:
            return None
        row = devices.get(matched_key)
        if isinstance(row, dict):
            row.update(
                {
                    "selector": selector or _text(row.get("selector")),
                    "device_id": device_id or _text(row.get("device_id")),
                    "hardware_id": hardware_id or _hardware_id(row.get("hardware_id")),
                    "device_name": _device_name_from_hello(payload, row.get("device_name")),
                    "board": _text(payload.get("board")) or _text(row.get("board")),
                    "firmware_target": _text(payload.get("firmware_target")) or _text(row.get("firmware_target")),
                    "firmware_version": _text(payload.get("firmware_version")) or _text(row.get("firmware_version")),
                    "last_seen_ts": _now(),
                }
            )
            if selector and matched_key != selector:
                devices.pop(matched_key, None)
                devices[selector] = row
            _save_credentials_unlocked(data)
            matched_row = dict(row)
        for pairing_session in _pairing_sessions.values():
            if (
                isinstance(pairing_session, dict)
                and _text(pairing_session.get("state")) == "paired"
                and _pairing_session_matches_device(pairing_session, selector, payload)
            ):
                pairing_session.pop("device_token", None)
        return matched_row


def _redeem_pairing_code(token: str, selector: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    code = _normalize_pairing_code(token)
    if len(code) != PAIRING_CODE_LEN:
        return None
    code_hash = _token_hash(code)
    with _pairing_lock:
        _prune_pairing_sessions_unlocked()
        now_ts = _now()
        session: Optional[Dict[str, Any]] = None
        for row in _pairing_sessions.values():
            if not isinstance(row, dict):
                continue
            if not hmac.compare_digest(_text(row.get("code_hash")), code_hash):
                continue
            state = _text(row.get("state"))
            if state == "waiting":
                session = row
                break
            if (
                state == "paired"
                and float(row.get("expires_ts") or 0.0) > now_ts
                and _pairing_session_matches_device(row, selector, payload)
            ):
                device_token = _text(row.get("device_token"))
                if device_token:
                    return _paired_auth_result(row, device_token)
        if not session:
            return None
        device_token = _new_device_token()
        _save_device_credential(selector, payload, device_token)
        session["state"] = "paired"
        session["selector"] = selector
        session["device_id"] = _text(payload.get("device_id") or payload.get("id") or selector)
        session["hardware_id"] = _hardware_id(payload.get("hardware_id"))
        session["device_name"] = _device_name_from_hello(payload, selector)
        session["device_token"] = device_token
        session["paired_ts"] = now_ts
        session["expires_ts"] = now_ts + PAIRING_RETRY_GRACE_S
        return _paired_auth_result(session, device_token)


def _event_name(event_type: Any) -> str:
    name = _text(getattr(event_type, "name", "")) or _text(event_type)
    if "." in name:
        name = name.rsplit(".", 1)[-1]
    if name.startswith("VOICE_ASSISTANT_"):
        name = name[len("VOICE_ASSISTANT_") :]
    return name.upper()


def _queue_command(queue: asyncio.Queue, message: Dict[str, Any]) -> None:
    try:
        queue.put_nowait(message)
        return
    except asyncio.QueueFull:
        with contextlib.suppress(Exception):
            queue.get_nowait()
    with contextlib.suppress(asyncio.QueueFull):
        queue.put_nowait(message)


def _capabilities(payload: Dict[str, Any]) -> Dict[str, Any]:
    raw = payload.get("capabilities")
    if isinstance(raw, (list, tuple, set)):
        return {
            name: True
            for item in raw
            if (name := _text(item))
        }
    if not isinstance(raw, dict):
        return {}
    capabilities: Dict[str, Any] = {}
    for key, value in raw.items():
        name = _text(key)
        if not name:
            continue
        if isinstance(value, str) and _lower(value) in {
            "0",
            "1",
            "true",
            "false",
            "yes",
            "no",
            "on",
            "off",
            "enabled",
            "disabled",
        }:
            capabilities[name] = _as_bool(value)
        elif isinstance(value, (bool, int, float, str)):
            capabilities[name] = value
    return capabilities


def _satellite_ducking_payload() -> Dict[str, int]:
    try:
        from tater.audio.settings import get_speech_settings

        settings = get_speech_settings()
    except Exception:
        settings = {}

    return {
        "target_percent": _as_int(
            settings.get("satellite_ducking_target_percent"),
            20,
            minimum=0,
            maximum=100,
        ),
        "attack_ms": _as_int(
            settings.get("satellite_ducking_attack_ms"),
            150,
            minimum=0,
            maximum=10000,
        ),
        "release_ms": _as_int(
            settings.get("satellite_ducking_release_ms"),
            350,
            minimum=0,
            maximum=10000,
        ),
    }


def _live_settings_payload(
    selector: str = "",
    *,
    board: str = "",
    capabilities: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    from . import native_live_settings

    return native_live_settings.effective_settings_snapshot(
        selector,
        board=board,
        capabilities=capabilities,
    )


def _sendspin_output_channel_mode(selector: str = "") -> str:
    from . import stereo_pairs

    token = _canonical_selector(selector)
    if not token:
        return "stereo"
    for pair in stereo_pairs.list_pairs():
        if _canonical_selector(pair.get("left_selector")) == token:
            return "left"
        if _canonical_selector(pair.get("right_selector")) == token:
            return "right"
    return "stereo"


def _firmware_settings_payload(
    selector: str = "",
    *,
    board: str = "",
    capabilities: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    from . import native_live_settings

    caps = capabilities or {}
    accepts_bundle = (
        _as_int(caps.get("wake_bundle_version"), 0, minimum=0, maximum=100) >= 4
        or _as_int(caps.get("wake_bundle_verifier_version"), 0, minimum=0, maximum=100) >= 1
    )
    accepts_boundary = _as_bool(caps.get("wake_boundary"), False) or (
        _as_int(caps.get("wake_boundary_version"), 0, minimum=0, maximum=100) >= 1
    )
    settings = native_live_settings.firmware_settings_snapshot(
        selector,
        board=board,
        capabilities=capabilities,
    )
    settings["output_channel_mode"] = _sendspin_output_channel_mode(selector)
    if native_live_settings._board_supports_display_photos(board):
        settings["display_wallpaper_urls"] = []
        try:
            from . import display_photos

            row = _clients.get(_canonical_selector(selector))
            peer_host = _text(row.get("client_host")) if isinstance(row, dict) else ""
            service_url = _vp()._service_base_url_for_peer(peer_host)
            settings["display_wallpaper_urls"] = display_photos.firmware_urls(selector, service_url)
        except (OSError, RuntimeError, ValueError) as exc:
            _vp().logger.warning(
                "[native-satellite] could not prepare display photos selector=%s: %s",
                selector or "-",
                exc,
            )
    family = native_live_settings.wake_family_for(capabilities=capabilities, board=board)
    if family != "echo":
        shared = native_live_settings.shared_wake_settings_snapshot()
        bundle_source = _text(shared.get("wake_bundle_url"))
        bundle_schema = _as_int(shared.get("wake_bundle_schema_version"), 0, minimum=0, maximum=100)
        bundle_boundary = _as_bool(shared.get("wake_bundle_has_boundary"), False)
        paired_custom_bundle = (
            _lower(shared.get("wake_detector_mode")) in {"oww", "nww", "mww_oww", "mww_nww", "dual"}
            and _lower(shared.get("oww_wake_word")) == "custom_url"
        )
        if not bundle_source and _lower(shared.get("oww_wake_word")) == "custom_url":
            # Previously saved shared profiles recorded the bundle on the companion lane.
            bundle_boundary = _as_bool(shared.get("bundle_has_boundary"), False)
            if paired_custom_bundle or bundle_boundary:
                bundle_source = _text(shared.get("oww_wake_word_url"))
                bundle_schema = 4 if bundle_boundary else 0
        detector_source = _text(settings.get("wake_word_url"))
        redirected_legacy = (
            _lower(settings.get("wake_word")) == "custom_url"
            and bool(detector_source)
            and _text(shared.get("wake_profile_download_url")) not in {"", detector_source}
        )
        if bundle_source or redirected_legacy:
            row = _clients.get(_canonical_selector(selector))
            peer_host = _text(row.get("client_host")) if isinstance(row, dict) else ""
            try:
                from . import wake_package_proxy

                service_url = _vp()._service_base_url_for_peer(peer_host)
                revision = _text(shared.get("wake_model_revision"))
                if bundle_source:
                    manifest_url, bundle_url = wake_package_proxy.register_dual_bundle(
                        service_url, bundle_source, revision=revision,
                    )
                    settings["wake_word"] = "custom_url"
                    settings["wake_word_url"] = (
                        bundle_url
                        if bundle_schema == 4 and (accepts_bundle or (accepts_boundary and bundle_boundary))
                        else manifest_url
                    )
                else:
                    settings["wake_word_url"] = wake_package_proxy.register_manifest(service_url, detector_source, revision=revision)
            except (ValueError, RuntimeError) as exc:
                _vp().logger.warning(
                    "[native-satellite] could not prepare MWW half of shared wake bundle selector=%s: %s",
                    selector or "-",
                    exc,
                )
        return settings
    mode = _lower(settings.get("wake_detector_mode"))
    if mode == "dual":
        mode = "mww_oww"
    if mode not in {"mww", "oww", "nww", "mww_oww", "mww_nww"}:
        flags_present = any(key in settings for key in ("wake_mww_enabled", "wake_oww_enabled", "wake_nww_enabled"))
        mww_enabled = _as_bool(settings.get("wake_mww_enabled"), False)
        oww_enabled = _as_bool(settings.get("wake_oww_enabled"), False)
        nww_enabled = _as_bool(settings.get("wake_nww_enabled"), False)
        if flags_present:
            mode = (
                "mww_nww" if mww_enabled and nww_enabled
                else "mww_oww" if mww_enabled and oww_enabled
                else "nww" if nww_enabled
                else "oww" if oww_enabled
                else "mww"
            )
        else:
            mode = "mww_oww" if _text(settings.get("oww_wake_word") or settings.get("oww_wake_word_url")) else "mww"
    settings["wake_detector_mode"] = mode
    settings["wake_mww_enabled"] = mode in {"mww", "mww_oww", "mww_nww"}
    settings["wake_oww_enabled"] = mode in {"oww", "mww_oww"}
    settings["wake_nww_enabled"] = mode in {"nww", "mww_nww"}
    if mode == "mww":
        for key in (
            "oww_wake_word", "oww_wake_word_url", "oww_model_revision",
            "nww_wake_word", "nww_wake_word_url", "nww_model_revision", "nww_architecture",
        ):
            settings.pop(key, None)
    elif mode in {"oww", "nww"}:
        for key in ("wake_word", "wake_word_url", "wake_model_revision"):
            settings.pop(key, None)
    paired_custom_bundle = (
        mode in {"mww_oww", "mww_nww"}
        and bool(_text(settings.get("oww_wake_word_url") or settings.get("nww_wake_word_url")))
    )
    mww_source_url = _text(settings.get("wake_word_url")) if _lower(settings.get("wake_word")) == "custom_url" else ""
    oww_source_url = _text(settings.get("oww_wake_word_url")) if _lower(settings.get("oww_wake_word")) == "custom_url" else ""
    nww_source_url = _text(settings.get("nww_wake_word_url")) if _lower(settings.get("nww_wake_word")) == "custom_url" else ""
    if not mww_source_url and not oww_source_url and not nww_source_url:
        return settings
    row = _clients.get(_canonical_selector(selector))
    peer_host = _text(row.get("client_host")) if isinstance(row, dict) else ""
    try:
        from . import wake_package_proxy

        service_url = _vp()._service_base_url_for_peer(peer_host)
        if paired_custom_bundle:
            bundle_source_url = nww_source_url if mode == "mww_nww" else oww_source_url
            manifest_url, bundle_url = wake_package_proxy.register_dual_bundle(
                service_url, bundle_source_url, revision=_text(settings.get("wake_model_revision")),
            )
            settings["wake_word"] = "custom_url"
            settings["wake_word_url"] = bundle_url if accepts_bundle else manifest_url
            if mode == "mww_nww":
                settings["nww_wake_word"] = "custom_url"
                settings["nww_wake_word_url"] = bundle_url
            else:
                settings["oww_wake_word"] = "paired_bundle"
                settings["oww_wake_word_url"] = bundle_url
        elif mww_source_url:
            shared = native_live_settings.shared_wake_settings_snapshot()
            bundle_source = _text(shared.get("wake_bundle_url"))
            revision = _text(settings.get("wake_model_revision"))
            if bundle_source:
                manifest_url, bundle_url = wake_package_proxy.register_dual_bundle(service_url, bundle_source, revision=revision)
                bundle_schema = _as_int(shared.get("wake_bundle_schema_version"), 0, minimum=0, maximum=100)
                boundary = _as_bool(shared.get("wake_bundle_has_boundary"), False)
                settings["wake_word_url"] = bundle_url if bundle_schema == 4 and (accepts_bundle or (accepts_boundary and boundary)) else manifest_url
            elif accepts_boundary and mww_source_url.lower().split("?", 1)[0].endswith(".wake-bundle.json"):
                settings["wake_word_url"] = wake_package_proxy.register_bundle(service_url, mww_source_url, revision=revision)
            else:
                settings["wake_word_url"] = wake_package_proxy.register_manifest(service_url, mww_source_url, revision=revision)
        if oww_source_url and not paired_custom_bundle:
            settings["oww_wake_word_url"] = wake_package_proxy.register_bundle(service_url, oww_source_url, revision=_text(settings.get("oww_model_revision")))
        if nww_source_url and not paired_custom_bundle:
            settings["nww_wake_word_url"] = wake_package_proxy.register_bundle(service_url, nww_source_url, revision=_text(settings.get("nww_model_revision")))
    except (ValueError, RuntimeError) as exc:
        _vp().logger.warning(
            "[native-satellite] could not prepare local wake package selector=%s: %s",
            selector or "-",
            exc,
        )
    return settings


async def _handle_streamed_wake_audio(selector: str, data: bytes, queue: asyncio.Queue, websocket: WebSocket) -> None:
    from . import native_live_settings, wake_audio_stream
    try:
        if bytes(data[:4]) in {b"TWA2", b"TWA3"}:
            async with _clients_lock:
                row = _clients.get(selector)
                if not isinstance(row, dict) or row.get("websocket") is not websocket:
                    return
                hello = _message_payload(row.get("hello") or {})
                if _capabilities(hello).get("wake_audio_streaming_version") != (3 if data[:4] == b"TWA3" else 2):
                    raise ValueError("Chunked wake audio was not negotiated")
                assembler = row.get("wake_audio_assembler")
                if assembler is None:
                    assembler = row["wake_audio_assembler"] = wake_audio_stream.ChunkAssembler()
                events = assembler.feed(data)
            if events.get("verify"):
                await _handle_wake_verifier_packet(selector, events["verify"], queue, websocket)
            packet = events.get("capture")
            if packet is None:
                return
        else:
            packet = wake_audio_stream.parse_packet(data)
    except ValueError as exc:
        request_id = int.from_bytes(data[8:12], "little") if len(data) >= 12 else 0
        if getattr(exc, "verification_failed", True):
            _queue_command(queue, _envelope("wake.verify.result", {"request_id": request_id,
                "accepted": True, "available": False, "reason": "invalid_stream_fail_open"}))
        _queue_command(queue, _envelope("wake.capture.result", {"request_id": request_id,
            "ok": False, "reason": str(exc)}))
        return

    async def upload() -> None:
        async with _clients_lock:
            row = _clients.get(selector)
            hello = _message_payload((row or {}).get("hello") or {})
            supported = _capabilities(hello).get("wake_audio_streaming_version") == packet.get("streaming_version", 1)
            claimed = bool(isinstance(row, dict) and row.get("websocket") is websocket
                           and supported and not row.get("wake_capture_relay_running"))
            if claimed:
                row["wake_capture_relay_running"] = True
            source = _text(hello.get("device_name")) or selector
        result = {"request_id": packet["request_id"], "ok": False, "reason": "capture relay unavailable or busy"}
        if claimed:
            try:
                import httpx
                settings = await asyncio.to_thread(native_live_settings.settings_snapshot, selector)
                target, headers, pcm = wake_audio_stream.capture_request(packet, settings.get("trainer_app_url", ""), source_device=source)
                async with httpx.AsyncClient(timeout=httpx.Timeout(10, connect=2)) as client:
                    async with client.stream("POST", target, content=pcm, headers=headers) as response:
                        response.raise_for_status()
                result.update(ok=True, reason="uploaded")
            except Exception as exc:
                result["reason"] = f"trainer upload failed: {type(exc).__name__}"
            finally:
                async with _clients_lock:
                    current = _clients.get(selector)
                    if isinstance(current, dict) and current.get("websocket") is websocket:
                        current["wake_capture_relay_running"] = False
        async with _clients_lock:
            current = _clients.get(selector)
            connected = isinstance(current, dict) and current.get("websocket") is websocket
        if connected:
            _queue_command(queue, _envelope("wake.capture.result", result))
        _vp().logger.info("[wake-capture] selector=%s event=%s samples=%s ok=%s reason=%s",
            selector, packet["capture_event"], packet["sample_count"], result["ok"], result["reason"])

    tasks = []
    if packet["verify"]:
        tasks.append(_handle_wake_verifier_packet(selector, wake_audio_stream.verifier_packet(packet), queue, websocket))
    if packet["capture_event"]:
        tasks.append(upload())
    await asyncio.gather(*tasks)


async def _handle_wake_verifier_packet(
    selector: str,
    data: bytes,
    queue: asyncio.Queue,
    websocket: WebSocket,
) -> None:
    from . import native_live_settings, wake_verifier

    if bytes(data[:4]) in {b"TWA1", b"TWA2", b"TWA3"}:
        await _handle_streamed_wake_audio(selector, data, queue, websocket)
        return
    mode = native_live_settings.wake_verifier_mode_for(selector)
    if mode == "off":
        packet = wake_verifier.parse_packet(data)
        _queue_command(queue, _envelope("wake.verify.result", {
            "request_id": packet["request_id"],
            "accepted": True,
            "available": False,
            "reason": "wake_verifier_disabled_fail_open",
        }))
        return

    result = await wake_verifier.verify_packet(data, selector=selector)
    async with _clients_lock:
        row = _clients.get(selector)
        if isinstance(row, dict) and row.get("websocket") is websocket:
            row["wake_verifier_count"] = int(row.get("wake_verifier_count") or 0) + 1
            if not bool(result.get("accepted")):
                row["wake_verifier_rejections"] = int(row.get("wake_verifier_rejections") or 0) + 1
            row["wake_verifier_last"] = dict(result)
            row["last_seen_ts"] = _now()
            row["last_message_type"] = "wake.verify"
    _vp().logger.info(
        "[wake-verifier] selector=%s request=%s mode=%s engine=%s selected_engine=%s accepted=%s available=%s score=%.3f stt_ms=%.1f total_ms=%.1f transcript=%r reason=%s",
        selector,
        result.get("request_id"),
        "enforce" if result.get("enforce") else "observe",
        _text(result.get("stt_engine")),
        _text(result.get("stt_engine_selected")),
        bool(result.get("accepted")),
        bool(result.get("available")),
        float(result.get("score") or 0.0),
        float(result.get("stt_ms") or 0.0),
        float(result.get("total_ms") or 0.0),
        _text(result.get("transcript")),
        _text(result.get("reason")),
    )
    device_result = {**result, "accepted": True} if mode == "observe" and result.get("enforce") else result
    _queue_command(queue, _envelope("wake.verify.result", device_result))
    try:
        await _vp().run_background(
            _vp()._voice_metrics_record_wake_verification,
            selector,
            result,
        )
    except Exception as exc:
        _vp().logger.debug("[wake-verifier] metrics persist skipped selector=%s: %s", selector, exc)


class _NativeVoiceAssistantEventType:
    VOICE_ASSISTANT_RUN_START = "RUN_START"
    RUN_START = "RUN_START"
    VOICE_ASSISTANT_RUN_END = "RUN_END"
    RUN_END = "RUN_END"
    VOICE_ASSISTANT_STT_START = "STT_START"
    STT_START = "STT_START"
    VOICE_ASSISTANT_STT_VAD_END = "STT_VAD_END"
    STT_VAD_END = "STT_VAD_END"
    VOICE_ASSISTANT_STT_END = "STT_END"
    STT_END = "STT_END"
    VOICE_ASSISTANT_INTENT_START = "INTENT_START"
    INTENT_START = "INTENT_START"
    VOICE_ASSISTANT_INTENT_END = "INTENT_END"
    INTENT_END = "INTENT_END"
    VOICE_ASSISTANT_TOOL_CALL_START = "TOOL_CALL_START"
    TOOL_CALL_START = "TOOL_CALL_START"
    VOICE_ASSISTANT_TOOL_CALL_END = "TOOL_CALL_END"
    TOOL_CALL_END = "TOOL_CALL_END"
    VOICE_ASSISTANT_TTS_START = "TTS_START"
    TTS_START = "TTS_START"
    VOICE_ASSISTANT_TTS_END = "TTS_END"
    TTS_END = "TTS_END"
    VOICE_ASSISTANT_ERROR = "ERROR"
    ERROR = "ERROR"


class _NativeVoiceAssistantModule:
    VoiceAssistantEventType = _NativeVoiceAssistantEventType


class _NativeVoiceAssistantClient:
    def __init__(
        self,
        selector: str,
        queue: asyncio.Queue,
        on_inactive: Optional[Callable[[], None]] = None,
    ):
        self.address = selector
        self._selector = selector
        self._queue = queue
        self._on_inactive = on_inactive
        self._callbacks: Dict[str, Optional[Callable[..., Any]]] = {}
        self._connected = True
        self._tts_kind = ""

    def is_connected(self) -> bool:
        return bool(self._connected)

    def disconnect(self) -> None:
        self._connected = False

    def callback(self, name: str) -> Optional[Callable[..., Any]]:
        cb = self._callbacks.get(name)
        return cb if callable(cb) else None

    async def send_conversation_display(self, payload: Optional[Dict[str, Any]] = None) -> None:
        """Send a display-only conversation snapshot without changing voice state."""
        data = dict(payload) if isinstance(payload, dict) else {}
        _queue_command(self._queue, _envelope("display.conversation", data))

    def subscribe_voice_assistant(
        self,
        *,
        handle_start: Callable[..., Any],
        handle_stop: Callable[..., Any],
        handle_audio: Optional[Callable[..., Any]] = None,
        handle_announcement_finished: Optional[Callable[..., Any]] = None,
    ) -> Callable[[], None]:
        self._callbacks = {
            "handle_start": handle_start,
            "handle_stop": handle_stop,
            "handle_audio": handle_audio,
            "handle_announcement_finished": handle_announcement_finished,
        }

        def _unsubscribe() -> None:
            self._callbacks.clear()

        return _unsubscribe

    async def send_voice_assistant_event(self, event_type: Any, payload: Optional[Dict[str, Any]] = None) -> None:
        event = _event_name(event_type)
        data = payload if isinstance(payload, dict) else {}
        if event == "TTS_START":
            self._tts_kind = _text(data.get("tts_kind"))
        tts_kind = _text(data.get("tts_kind")) or self._tts_kind
        tool_visual = _tool_visual_requested(data, tts_kind)
        _queue_command(self._queue, _envelope("voice.event", {"event": event, "data": data}))

        state = VOICE_EVENT_STATE.get(event)
        if state == "speaking" and tool_visual:
            state = "tool_call"
        if state:
            _queue_command(self._queue, _envelope("state", {"state": state, "event": event}))

        url = _text(data.get("url"))
        if event == "TTS_END" and url:
            play_payload: Dict[str, Any] = {
                "url": url,
                "ducking": _satellite_ducking_payload(),
            }
            if tts_kind:
                play_payload["tts_kind"] = tts_kind
            if tool_visual:
                play_payload["state_after"] = "tool_call"
                play_payload["visual_mode"] = "tool_call"
            _queue_command(self._queue, _envelope("play.url", play_payload))
            self._tts_kind = ""
        elif event in {"RUN_END", "ERROR"}:
            self._tts_kind = ""
            if callable(self._on_inactive):
                with contextlib.suppress(Exception):
                    self._on_inactive()


class _NativeVoicePipelineBridge:
    def __init__(self, selector: str, queue: asyncio.Queue):
        self.selector = selector
        self.client = _NativeVoiceAssistantClient(selector, queue, self._mark_inactive)
        self.module = _NativeVoiceAssistantModule()
        self.unsubscribe: Optional[Callable[[], None]] = None
        self._audio_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=NATIVE_AUDIO_QUEUE_MAX_CHUNKS)
        self._audio_task: Optional[asyncio.Task] = None
        self._audio_drops = 0
        self._audio_drain_timeouts = 0
        self._audio_high_water = 0
        self._last_audio_drop_log_ts = 0.0
        self.active = False

    def _mark_inactive(self) -> None:
        self.active = False

    def _ensure_audio_task(self) -> None:
        if self._audio_task is None or self._audio_task.done():
            self._audio_task = asyncio.create_task(self._audio_worker())

    async def _audio_worker(self) -> None:
        while True:
            item = await self._audio_queue.get()
            try:
                if item is _NATIVE_WAKE_PREROLL_BOUNDARY:
                    await _vp()._native_mark_wake_preroll_complete(self.selector)
                else:
                    await self._process_audio(bytes(item or b""))
            except asyncio.CancelledError:
                raise
            except Exception:
                _vp().logger.warning(
                    "[native-satellite] audio worker failed selector=%s depth=%s",
                    self.selector,
                    self._audio_queue.qsize(),
                    exc_info=True,
                )
            finally:
                self._audio_queue.task_done()

    async def _process_audio(self, data: bytes) -> None:
        cb = self.client.callback("handle_audio")
        if not callable(cb):
            return
        result = cb(bytes(data or b""))
        if hasattr(result, "__await__"):
            await result

    async def _wait_audio_drained(self) -> None:
        if self._audio_queue.empty():
            return
        try:
            await asyncio.wait_for(self._audio_queue.join(), timeout=NATIVE_AUDIO_QUEUE_DRAIN_TIMEOUT_S)
        except asyncio.TimeoutError:
            self._audio_drain_timeouts += 1
            _vp().logger.warning(
                "[native-satellite] audio queue drain timeout selector=%s depth=%s drops=%s timeouts=%s",
                self.selector,
                self._audio_queue.qsize(),
                self._audio_drops,
                self._audio_drain_timeouts,
            )

    def _clear_audio_queue(self) -> None:
        while True:
            try:
                self._audio_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                self._audio_queue.task_done()

    async def start(self) -> None:
        if self.unsubscribe is not None:
            return
        self.unsubscribe = await _vp()._esphome_subscribe_voice_assistant(
            self.selector,
            self.client,
            self.module,
            api_audio_supported=True,
        )
        self._ensure_audio_task()

    async def voice_start(self, payload: Dict[str, Any]) -> Optional[int]:
        cb = self.client.callback("handle_start")
        if not callable(cb):
            raise RuntimeError("Voice pipeline is not subscribed.")
        self._clear_audio_queue()
        self._ensure_audio_task()
        audio_settings = _audio_settings_from_payload(payload)
        flags = _as_int(payload.get("request_flags", payload.get("flags")), 0)
        wake_word = _text(
            payload.get("wake_word")
            or payload.get("wake_word_phrase")
            or payload.get("wake_phrase")
        )
        conversation_id = _text(payload.get("conversation_id") or payload.get("conversation"))
        result = cb(conversation_id, flags, audio_settings, wake_word or None)
        if hasattr(result, "__await__"):
            result = await result
        self.active = result is not None
        return result

    async def audio(self, data: bytes) -> None:
        payload = bytes(data or b"")
        if not payload:
            return
        self._ensure_audio_task()
        try:
            self._audio_queue.put_nowait(payload)
            depth = self._audio_queue.qsize()
            if depth > self._audio_high_water:
                self._audio_high_water = depth
            return
        except asyncio.QueueFull:
            with contextlib.suppress(asyncio.QueueEmpty):
                self._audio_queue.get_nowait()
                self._audio_queue.task_done()
            self._audio_drops += 1
            with contextlib.suppress(asyncio.QueueFull):
                self._audio_queue.put_nowait(payload)
            depth = self._audio_queue.qsize()
            if depth > self._audio_high_water:
                self._audio_high_water = depth
            now_ts = _now()
            if now_ts - self._last_audio_drop_log_ts >= 2.0:
                self._last_audio_drop_log_ts = now_ts
                _vp().logger.warning(
                    "[native-satellite] audio queue overflow selector=%s depth=%s drops=%s",
                    self.selector,
                    self._audio_queue.qsize(),
                    self._audio_drops,
                )

    async def wake_preroll_boundary(self) -> None:
        # This marker shares the audio worker queue so every saved wake frame
        # is classified before command audio is allowed into VAD. STT retains
        # the ordered wake frames so speech crossing the boundary stays whole.
        self._ensure_audio_task()
        await self._audio_queue.put(_NATIVE_WAKE_PREROLL_BOUNDARY)

    def audio_stats(self) -> Dict[str, Any]:
        return {
            "queue_depth": self._audio_queue.qsize(),
            "queue_capacity": self._audio_queue.maxsize,
            "queue_high_water": self._audio_high_water,
            "queue_drops": self._audio_drops,
            "queue_drain_timeouts": self._audio_drain_timeouts,
        }

    async def voice_stop(self, payload: Dict[str, Any]) -> None:
        cb = self.client.callback("handle_stop")
        if not callable(cb):
            return
        await self._wait_audio_drained()
        abort = _as_bool(payload.get("abort"), False)
        result = cb(abort)
        if hasattr(result, "__await__"):
            await result
        self.active = False

    async def announcement_finished(self) -> None:
        cb = self.client.callback("handle_announcement_finished")
        if not callable(cb):
            return
        result = cb()
        if hasattr(result, "__await__"):
            await result

    async def close(self) -> None:
        if self.active:
            with contextlib.suppress(Exception):
                await self.voice_stop({"abort": True})
        if self.unsubscribe is not None:
            with contextlib.suppress(Exception):
                self.unsubscribe()
            self.unsubscribe = None
        if self._audio_task is not None:
            self._audio_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._audio_task
            self._audio_task = None
        self._clear_audio_queue()
        self.client.disconnect()
        self.active = False


def _audio_settings_from_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    body = payload if isinstance(payload, dict) else {}
    nested = body.get("audio_format")
    out: Dict[str, Any] = dict(nested) if isinstance(nested, dict) else {}
    aliases = (
        "rate",
        "sample_rate",
        "sample_rate_hz",
        "width",
        "sample_width",
        "sample_width_bytes",
        "channels",
        "num_channels",
        "wake_preroll_boundary",
    )
    for key in aliases:
        if key in body and body.get(key) is not None:
            out[key] = body.get(key)
    return out


def _voice_snapshot(selector: str) -> Dict[str, Any]:
    out: Dict[str, Any] = {"active": False}
    with contextlib.suppress(Exception):
        runtime = _vp()._selector_runtime(selector)
        session = runtime.get("session") if isinstance(runtime, dict) else None
        session_type = getattr(_vp(), "VoiceSessionRuntime", None)
        if session_type is not None and isinstance(session, session_type):
            out.update(
                {
                    "active": True,
                    "session_id": _text(getattr(session, "session_id", "")),
                    "conversation_id": _text(getattr(session, "conversation_id", "")),
                    "state": _text(getattr(session, "state", "")),
                    "wake_word": _text(getattr(session, "wake_word", "")),
                    "audio_chunks": int(getattr(session, "audio_chunks", 0) or 0),
                    "audio_bytes": int(getattr(session, "audio_bytes", 0) or 0),
                    "processing": bool(getattr(session, "processing", False)),
                    "awaiting_announcement": bool(runtime.get("awaiting_announcement")),
                }
            )
    return out


def _selector_from_hello(payload: Dict[str, Any], websocket: WebSocket) -> str:
    for key in ("device_id", "id", "selector"):
        value = _text(payload.get(key))
        if value:
            return f"native:{value}" if not value.startswith("native:") else value
    client_host = getattr(websocket.client, "host", "") if websocket.client is not None else ""
    fallback = _text(client_host) or uuid.uuid4().hex[:12]
    return f"native:{fallback}"


def _auth_enabled() -> bool:
    settings = _vp()._voice_settings()
    return _as_bool(settings.get("API_AUTH_ENABLED"), False)


def _expected_auth_token() -> str:
    settings = _vp()._voice_settings()
    return _text(settings.get("API_AUTH_KEY") or os.getenv("TATER_NATIVE_SATELLITE_TOKEN"))


def _auth_token_from_websocket(websocket: WebSocket) -> str:
    auth_header = _text(websocket.headers.get("authorization"))
    if auth_header.lower().startswith("bearer "):
        return auth_header.split(None, 1)[1].strip()
    for key in ("x-tater-token", "x-tater-satellite-token"):
        token = _text(websocket.headers.get(key))
        if token:
            return token
    return _text(websocket.query_params.get("token"))


async def _require_websocket_auth(websocket: WebSocket) -> Optional[str]:
    if not _auth_enabled():
        return None
    expected = _expected_auth_token()
    if not expected:
        return "API auth is enabled but no satellite/API token is configured."
    if _auth_token_from_websocket(websocket) != expected:
        return "Invalid or missing satellite token."
    return None


def _authorize_websocket_hello(
    websocket: WebSocket, selector: str, payload: Dict[str, Any]
) -> Dict[str, Any]:
    supplied = _auth_token_from_websocket(websocket)
    expected = _expected_auth_token()
    if (
        expected
        and supplied
        and hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))
    ):
        return {"ok": True, "mode": "api_key"}

    credential = _valid_device_credential(supplied, selector, payload) if supplied else None
    if credential:
        return {"ok": True, "mode": "device_token", "credential": credential}

    pairing = _redeem_pairing_code(supplied, selector, payload) if supplied else None
    if pairing:
        return {"ok": True, **pairing}

    if _allow_unpaired_open_connections():
        return {"ok": True, "mode": "open"}

    _record_failed_pairing_guess(supplied)
    if not supplied:
        return {"ok": False, "error": "Missing satellite pairing code or device token."}
    return {"ok": False, "error": "Invalid satellite token or expired pairing code."}


def _registry_metadata_from_hello(payload: Dict[str, Any], *, connected: bool) -> Dict[str, Any]:
    board = _text(payload.get("board"))
    room = _text(payload.get("room")) if "room" in payload else _text(payload.get("area_name") or payload.get("room_name"))
    caps = _capabilities(payload)
    meta: Dict[str, Any] = {
        "native_selected": True,
        "native_connected": connected,
        "native_protocol": PROTOCOL_VERSION,
        "native_transport": "websocket",
        "native_last_seen_ts": _now(),
        "firmware_version": _text(payload.get("firmware_version")),
        "firmware_target": _text(payload.get("firmware_target")),
        "board": board,
        "device_id": _text(payload.get("device_id") or payload.get("id")),
        "hardware_id": _hardware_id(payload.get("hardware_id")),
        "capabilities": caps,
    }
    if room or "room" in payload:
        meta["room"] = room
        meta["room_name"] = room
        meta["area_name"] = room
    return meta


def _upsert_registry_from_hello(selector: str, payload: Dict[str, Any], *, connected: bool) -> Dict[str, Any]:
    name = _device_name_from_hello(payload, selector)
    hardware_id = _hardware_id(payload.get("hardware_id"))
    with contextlib.suppress(Exception):
        current = _vp()._load_satellite_registry()
        for existing in current:
            old_selector = _text(existing.get("selector")) if isinstance(existing, dict) else ""
            old_metadata = existing.get("metadata") if isinstance(existing, dict) and isinstance(existing.get("metadata"), dict) else {}
            if (
                old_selector
                and old_selector != selector
                and _same_native_hardware(
                    old_selector,
                    old_metadata.get("hardware_id"),
                    selector,
                    hardware_id,
                )
            ):
                _save_selector_alias(old_selector, selector)
                from . import native_live_settings, stereo_pairs

                native_live_settings.migrate_selector(old_selector, selector)
                stereo_pairs.migrate_member_selector(old_selector, selector)
                _vp()._remove_satellite(old_selector)
    row = {
        "selector": selector,
        "host": "",
        "name": name,
        "source": "tater_native",
        "metadata": _registry_metadata_from_hello(payload, connected=connected),
        "last_seen_ts": _now(),
    }
    return _vp()._upsert_satellite(row)


def _client_snapshot(
    selector: str, row: Dict[str, Any], *, include_live_settings: bool = True
) -> Dict[str, Any]:
    hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
    payload = hello.get("payload") if isinstance(hello.get("payload"), dict) else {}
    queue = row.get("queue")
    logs = row.get("logs")
    connected = bool(row.get("connected"))
    auth = row.get("auth") if isinstance(row.get("auth"), dict) else {}
    voice = _voice_snapshot(selector)
    bridge = row.get("voice_bridge")
    if isinstance(bridge, _NativeVoicePipelineBridge):
        voice["audio_transport"] = bridge.audio_stats()
    snapshot = {
        "selector": selector,
        "connected": connected,
        "host": _text(row.get("client_host")),
        "device_id": _text(payload.get("device_id") or selector),
        "hardware_id": _hardware_id(payload.get("hardware_id")),
        "device_name": _device_name_from_hello(payload, row.get("name") or selector),
        "board": _text(payload.get("board")),
        "firmware_target": _text(payload.get("firmware_target")),
        "firmware_version": _text(payload.get("firmware_version")),
        "room": _text(payload.get("room") or payload.get("area_name") or payload.get("room_name")),
        "capabilities": _capabilities(payload),
        "connected_ts": float(row.get("connected_ts") or 0.0),
        "last_seen_ts": float(row.get("last_seen_ts") or 0.0),
        "last_disconnect_ts": float(row.get("last_disconnect_ts") or 0.0),
        "last_error": _text(row.get("last_error")),
        "last_message_type": _text(row.get("last_message_type")),
        "last_status": row.get("last_status") if isinstance(row.get("last_status"), dict) else {},
        "settings_result": (
            dict(row.get("last_settings_result"))
            if isinstance(row.get("last_settings_result"), dict)
            else {}
        ),
        "media_session": (
            dict(row.get("media_session"))
            if isinstance(row.get("media_session"), dict)
            else {"active": False}
        ),
        "audio_overlay": (
            dict(row.get("audio_overlay"))
            if isinstance(row.get("audio_overlay"), dict)
            else {"active": False}
        ),
        "auth": {
            "mode": _text(auth.get("mode")) or "open",
            "paired": _text(auth.get("mode")) in {"paired", "device_token"},
        },
        "log_count": len(logs) if isinstance(logs, deque) else 0,
        "queued_commands": queue.qsize() if isinstance(queue, asyncio.Queue) else 0,
        "binary_frames": int(row.get("binary_frames") or 0),
        "binary_bytes": int(row.get("binary_bytes") or 0),
        "egress": (
            dict(row.get("egress"))
            if isinstance(row.get("egress"), dict)
            else {}
        ),
        "wake_verifier": {
            "count": int(row.get("wake_verifier_count") or 0),
            "rejections": int(row.get("wake_verifier_rejections") or 0),
            "last": row.get("wake_verifier_last") if isinstance(row.get("wake_verifier_last"), dict) else {},
        },
        "ble": dict(row.get("ble")) if isinstance(row.get("ble"), dict) else {},
        "voice": voice,
    }
    if include_live_settings:
        _hydrate_status_live_settings({selector: snapshot})
    return snapshot


def _hydrate_status_live_settings(clients: Dict[str, Dict[str, Any]]) -> None:
    # Settings use synchronous Redis reads. Never run this while holding the
    # async client lock or on the media-relay event loop.
    for selector, snapshot in clients.items():
        snapshot["live_settings"] = _live_settings_payload(
            selector, board=snapshot["board"], capabilities=snapshot["capabilities"]
        )


async def status(*, include_live_settings: bool = True) -> Dict[str, Any]:
    now_ts = _now()
    stale_after = _stale_after_s()
    registry_updates: list[tuple[str, Dict[str, Any]]] = []
    disconnected_selectors: list[str] = []
    async with _clients_lock:
        for selector, row in _clients.items():
            if not isinstance(row, dict) or not bool(row.get("connected")):
                continue
            last_seen = float(row.get("last_seen_ts") or 0.0)
            if last_seen <= 0.0 or (now_ts - last_seen) <= stale_after:
                continue
            row["connected"] = False
            row["last_disconnect_ts"] = now_ts
            row["last_error"] = "stale heartbeat"
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            hello_payload = _message_payload(hello)
            if hello_payload:
                registry_updates.append((selector, hello_payload))
            disconnected_selectors.append(selector)
        clients = {
            selector: _client_snapshot(selector, row, include_live_settings=False)
            for selector, row in _clients.items()
            if isinstance(row, dict)
        }
    for selector, hello_payload in registry_updates:
        _upsert_registry_from_hello(selector, hello_payload, connected=False)
    for selector in disconnected_selectors:
        _schedule_media_disconnect_abort(selector, reason="stale heartbeat")
        _notify_state_change("disconnected", selector)
        from . import sat_chat

        await sat_chat.disconnected(selector)
    if include_live_settings and clients:
        await asyncio.to_thread(_hydrate_status_live_settings, clients)
    return {"ok": True, "protocol": PROTOCOL_VERSION, "clients": clients, "count": len(clients)}


def status_snapshot_sync(*, include_live_settings: bool = True) -> Dict[str, Any]:
    clients = {
        selector: _client_snapshot(selector, row, include_live_settings=include_live_settings)
        for selector, row in list(_clients.items())
        if isinstance(row, dict)
    }
    return {"ok": True, "protocol": PROTOCOL_VERSION, "clients": clients, "count": len(clients)}


async def forget(selector: str) -> Dict[str, Any]:
    token = _text(selector)
    if not token:
        raise ValueError("selector is required")
    if not token.startswith("native:"):
        raise ValueError("Only Tater Native satellites can be forgotten here.")

    pending_futures: list[asyncio.Future] = []
    async with _clients_lock:
        row = _clients.get(token)
        if isinstance(row, dict) and bool(row.get("connected")):
            raise RuntimeError(f"Connected native satellite cannot be forgotten: {token}")
        removed_runtime = _clients.pop(token, None) is not None
        pending = row.get("pending_requests") if isinstance(row, dict) else None
        if isinstance(pending, dict):
            pending_futures = [
                future
                for future in pending.values()
                if isinstance(future, asyncio.Future) and not future.done()
            ]
            pending.clear()

    for future in pending_futures:
        future.set_exception(RuntimeError(f"Native satellite forgotten: {token}"))

    removed_registry = bool(_vp()._remove_satellite(token))
    removed_credentials = _remove_device_credentials(token)
    removed_aliases = _remove_selector_aliases(token)
    removed = bool(
        removed_runtime
        or removed_registry
        or removed_credentials
        or removed_aliases
    )
    if removed:
        _notify_state_change("forgotten", token)
    return {
        "ok": True,
        "selector": token,
        "removed": removed,
        "runtime_removed": removed_runtime,
        "registry_removed": removed_registry,
        "credentials_removed": removed_credentials,
        "aliases_removed": removed_aliases,
    }


async def enter_setup_mode_and_forget(selector: str) -> Dict[str, Any]:
    """Reset a connected satellite to setup mode and remove its Tater pairing."""
    token = _canonical_selector(selector)
    if not token:
        raise ValueError("selector is required")
    reset = await send_command(
        token,
        "setup.reset",
        {"reason": "user_requested_setup_mode"},
    )
    # The command sender owns the queue after this call. Yield once so it can
    # flush setup.reset before forget() removes the live registry entry.
    await asyncio.sleep(0)
    cleanup = await forget(token)
    return {
        "ok": True,
        "selector": token,
        "reset": reset,
        "forgotten": cleanup,
        "removed": bool(cleanup.get("removed")),
    }


async def client_service_base_url(selector: str) -> str:
    """Return the Tater address reachable over this satellite's connection."""
    token = _canonical_selector(selector)
    async with _clients_lock:
        row = _clients.get(token)
        if not row or not row.get("connected"):
            return ""
        host = _text(row.get("client_host"))
    return await asyncio.to_thread(_vp()._service_base_url_for_peer, host)


async def client_has_capability(selector: str, capability: str) -> bool:
    token = _canonical_selector(selector)
    cap = _text(capability)
    if not token or not cap:
        return False
    async with _clients_lock:
        row = _clients.get(token)
        hello = row.get("hello") if isinstance(row, dict) and isinstance(row.get("hello"), dict) else {}
        payload = _message_payload(hello)
    caps = _capabilities(payload)
    return bool(caps.get(cap))


async def client_media_session_active(selector: str) -> bool:
    token = _canonical_selector(selector)
    if not token:
        return False
    async with _clients_lock:
        row = _clients.get(token)
        session = row.get("media_session") if isinstance(row, dict) else {}
        return bool(isinstance(session, dict) and session.get("active"))


async def live_settings(selector: str = "") -> Dict[str, Any]:
    from . import native_live_settings

    token = _canonical_selector(selector)
    board = ""
    capabilities: Dict[str, Any] = {}
    async with _clients_lock:
        row = _clients.get(token) if token else {}
        hello = row.get("hello") if isinstance(row, dict) and isinstance(row.get("hello"), dict) else {}
        payload = _message_payload(hello)
        board = _text(payload.get("board"))
        capabilities = _capabilities(payload)
    return {
        "ok": True,
        "selector": token,
        "settings": native_live_settings.settings_snapshot(token, board=board),
        "fields": native_live_settings.settings_fields(
            token,
            board=board,
            capabilities=capabilities,
        ),
    }


async def logs(selector: str, *, after_seq: int = 0, limit: int = 100) -> Dict[str, Any]:
    token = _canonical_selector(selector)
    max_rows = max(1, min(500, int(limit or 100)))
    async with _clients_lock:
        row = _clients.get(token) or {}
        log_rows = list(row.get("logs") or [])
    rows = [item for item in log_rows if int((item or {}).get("seq") or 0) > int(after_seq or 0)]
    return {"ok": True, "selector": token, "logs": rows[:max_rows], "count": len(rows[:max_rows])}


async def update_identity(selector: str, name: Any, room: Any) -> Dict[str, Any]:
    """Persist editable identity on the satellite without replacing its ID."""
    from .satellite_identity import identity_text

    values = {"device_name": identity_text(name, required=True), "room": identity_text(room, required=False)}
    if not await client_has_capability(selector, "identity_update"):
        raise ValueError("Update this satellite's firmware to change its name and room")
    try:
        result = await send_request(selector, "identity.set", values, timeout_s=10.0)
    except asyncio.TimeoutError as exc:
        raise RuntimeError("Satellite did not confirm saving its name and room; refresh before retrying") from exc
    if result.get("ok") is not True:
        raise RuntimeError(_text(result.get("error")) or "Satellite could not save its name and room")
    return {"ok": True, "device_name": identity_text(result.get("device_name"), required=True), "room": identity_text(result.get("room"), required=False)}


async def send_command(selector: str, message_type: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    token = _canonical_selector(selector)
    command_type = _text(message_type)
    if not token:
        raise ValueError("selector is required")
    if not command_type:
        raise ValueError("type is required")
    message = _envelope(command_type, payload if isinstance(payload, dict) else {})
    setup_reset_requested = command_type in {"setup.reset", "provisioning.reset"}
    hello_payload: Dict[str, Any] = {}
    async with _clients_lock:
        row = _clients.get(token)
        if not isinstance(row, dict) or not bool(row.get("connected")):
            raise RuntimeError(f"Native satellite is not connected: {token}")
        queue = row.get("queue")
        if not isinstance(queue, asyncio.Queue):
            raise RuntimeError(f"Native satellite command queue unavailable: {token}")
        queue.put_nowait(message)
        if setup_reset_requested:
            row["connected"] = False
            row["last_disconnect_ts"] = _now()
            row["last_error"] = "setup mode requested"
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            hello_payload = _message_payload(hello)
    if hello_payload:
        _upsert_registry_from_hello(token, hello_payload, connected=False)
    if setup_reset_requested:
        _notify_state_change("disconnected", token)
    return {"ok": True, "selector": token, "message": message}


async def send_binary(selector: str, data: bytes) -> Dict[str, Any]:
    """Send one live PCM frame to a connected native satellite."""
    token = _text(selector)
    payload = bytes(data or b"")
    if not token:
        raise ValueError("selector is required")

    # Live PCM/video peers are stored by their canonical selector already.
    # Avoid a synchronous Redis alias read for every media packet; a slow
    # Redis call here stalls the asyncio media loop shared by the whole call.
    # Migrated/legacy selectors retain the established alias behavior through
    # the off-loop fallback below.
    async with _clients_lock:
        row = _clients.get(token)
        sender = row.get("send_binary") if isinstance(row, dict) and bool(row.get("connected")) else None
    if not callable(sender):
        canonical = await asyncio.to_thread(_canonical_selector, token)
        token = canonical or token
        async with _clients_lock:
            row = _clients.get(token)
            if not isinstance(row, dict) or not bool(row.get("connected")):
                raise RuntimeError(f"Native satellite is not connected: {token}")
            sender = row.get("send_binary")
    if not payload:
        return {"ok": True, "selector": token, "bytes": 0}
    if not callable(sender):
        raise RuntimeError(f"Native satellite binary sender unavailable: {token}")
    await sender(payload)
    return {"ok": True, "selector": token, "bytes": len(payload)}


async def send_request(
    selector: str,
    message_type: str,
    payload: Optional[Dict[str, Any]] = None,
    *,
    timeout_s: float = 3.0,
) -> Dict[str, Any]:
    """Send a command and wait for the satellite's matching result message."""
    token = _canonical_selector(selector)
    command_type = _text(message_type)
    if not token:
        raise ValueError("selector is required")
    if not command_type:
        raise ValueError("type is required")

    message = _envelope(command_type, payload if isinstance(payload, dict) else {})
    request_id = _text(message.get("id"))
    loop = asyncio.get_running_loop()
    future: asyncio.Future = loop.create_future()

    async with _clients_lock:
        row = _clients.get(token)
        if not isinstance(row, dict) or not bool(row.get("connected")):
            raise RuntimeError(f"Native satellite is not connected: {token}")
        queue = row.get("queue")
        if not isinstance(queue, asyncio.Queue):
            raise RuntimeError(f"Native satellite command queue unavailable: {token}")
        pending = row.setdefault("pending_requests", {})
        if not isinstance(pending, dict):
            pending = {}
            row["pending_requests"] = pending
        pending[request_id] = future
        try:
            queue.put_nowait(message)
        except Exception:
            pending.pop(request_id, None)
            raise

    try:
        result = await asyncio.wait_for(asyncio.shield(future), timeout=max(0.25, float(timeout_s or 3.0)))
        return result if isinstance(result, dict) else {}
    finally:
        async with _clients_lock:
            row = _clients.get(token)
            pending = row.get("pending_requests") if isinstance(row, dict) else None
            if isinstance(pending, dict):
                pending.pop(request_id, None)
        if not future.done():
            future.cancel()


def _media_session_members(selectors: Any) -> list[str]:
    """Expand Native stereo destinations into their physical members."""
    from . import stereo_pairs

    members: list[str] = []
    raw_selectors = [selectors] if isinstance(selectors, str) else list(selectors or [])
    for raw_selector in raw_selectors:
        selector = _canonical_selector(raw_selector)
        if not selector:
            continue
        pair = stereo_pairs.get_pair(selector) if stereo_pairs.is_stereo_selector(selector) else {}
        candidates = (
            [_text(pair.get("left_selector")), _text(pair.get("right_selector"))]
            if isinstance(pair, dict) and pair
            else [selector]
        )
        for candidate in candidates:
            member = _canonical_selector(candidate)
            if member and member not in members:
                members.append(member)
    return members


def _media_target_setting(
    settings: Optional[Dict[str, Any]],
    selector: str,
    default: int,
) -> int:
    source = settings if isinstance(settings, dict) else {}
    aliases = [selector, f"voice_core:{selector}"]
    for alias in aliases:
        if alias in source:
            return max(0, min(100, _as_int(source.get(alias), default)))
    return max(0, min(100, _as_int(default, 100)))


async def _current_media_session(selector: str) -> Dict[str, Any]:
    token = _canonical_selector(selector)
    async with _clients_lock:
        row = _clients.get(token) if token else {}
        session = row.get("media_session") if isinstance(row, dict) else {}
        return dict(session) if isinstance(session, dict) else {}


async def _queue_media_stop_if_matches(
    selector: str,
    session_id: str,
    *,
    reason: str,
) -> bool:
    """Atomically queue an unconditional firmware stop only for its owner."""
    token = _canonical_selector(selector)
    expected = _text(session_id)
    if not token or not expected:
        return False
    async with _clients_lock:
        row = _clients.get(token)
        session = row.get("media_session") if isinstance(row, dict) else {}
        if (
            not isinstance(row, dict)
            or not bool(row.get("connected"))
            or not isinstance(session, dict)
            or not bool(session.get("active"))
            or _text(session.get("session_id")) != expected
        ):
            return False
        queue = row.get("queue")
        if not isinstance(queue, asyncio.Queue):
            return False
        queue.put_nowait(
            _envelope(
                "media.session.stop",
                {"session_id": expected, "reason": _text(reason)},
            )
        )
        return True


async def fade_and_stop_media_session_if_matches(
    selector: str,
    session_id: str,
    *,
    volume_percent: int = 100,
    fade_ms: int = 180,
    reason: str = "playback_handoff",
) -> Dict[str, Any]:
    """Fade and stop a session without touching a newer replacement."""
    token = _canonical_selector(selector)
    expected = _text(session_id)
    current = await _current_media_session(token)
    if (
        not token
        or not expected
        or not bool(current.get("active"))
        or _text(current.get("session_id")) != expected
    ):
        return {"ok": True, "selector": token, "session_id": expected, "stopped": False}

    duration_ms = max(0, min(750, _as_int(fade_ms, 180)))
    start_volume = max(0, min(100, _as_int(volume_percent, 100)))
    steps = 3 if duration_ms > 0 and start_volume > 0 else 0
    if steps:
        step_delay = duration_ms / steps / 1000.0
        for remaining in range(steps - 1, -1, -1):
            value = int(round(start_volume * remaining / steps))
            try:
                result = await send_request(
                    token,
                    "media.session.volume",
                    {"session_id": expected, "volume_percent": value},
                    timeout_s=1.5,
                )
            except Exception:
                break
            if not _as_bool(result.get("ok"), False):
                break
            if step_delay > 0:
                await asyncio.sleep(step_delay)

    stopped = await _queue_media_stop_if_matches(token, expected, reason=reason)
    return {
        "ok": True,
        "selector": token,
        "session_id": expected,
        "stopped": stopped,
    }


async def handoff_media_sessions(
    selectors: Any,
    *,
    target_volume_percent: Optional[Dict[str, Any]] = None,
    volume_percent: int = 100,
    fade_ms: int = 180,
    reason: str = "newer_playback",
) -> Dict[str, Any]:
    """Relinquish active sessions on the requested physical satellites."""
    members = _media_session_members(selectors)
    owners: list[Dict[str, Any]] = []
    for member in members:
        session = await _current_media_session(member)
        session_id = _text(session.get("session_id"))
        if bool(session.get("active")) and session_id:
            owners.append({"selector": member, "session_id": session_id})

    results = await asyncio.gather(
        *(
            fade_and_stop_media_session_if_matches(
                owner["selector"],
                owner["session_id"],
                volume_percent=_media_target_setting(
                    target_volume_percent,
                    owner["selector"],
                    volume_percent,
                ),
                fade_ms=fade_ms,
                reason=reason,
            )
            for owner in owners
        )
    )
    return {
        "ok": True,
        "selectors": [owner["selector"] for owner in owners],
        "sessions": owners,
        "stopped_selectors": [
            _text(result.get("selector"))
            for result in results
            if isinstance(result, dict) and bool(result.get("stopped"))
        ],
    }


async def fade_media_sessions_if_matches(
    sessions: Any,
    *,
    target_volume_percent: Optional[Dict[str, Any]] = None,
    volume_percent: int = 100,
    fade_ms: int = 180,
    wait_timeout_s: float = 2.5,
) -> Dict[str, Any]:
    """Fade newly-started owned sessions from silence to their target volume."""
    owners: list[Dict[str, str]] = []
    for raw in list(sessions or []):
        row = raw if isinstance(raw, dict) else {}
        session_id = _text(row.get("session_id"))
        for member in _media_session_members(row.get("selectors") or [row.get("target")]):
            if session_id and not any(owner["selector"] == member for owner in owners):
                owners.append({"selector": member, "session_id": session_id})

    async def fade(owner: Dict[str, str]) -> Dict[str, Any]:
        deadline = time.monotonic() + max(0.1, min(5.0, float(wait_timeout_s or 2.5)))
        while time.monotonic() < deadline:
            current = await _current_media_session(owner["selector"])
            if (
                bool(current.get("active"))
                and _text(current.get("session_id")) == owner["session_id"]
            ):
                break
            await asyncio.sleep(0.025)
        else:
            return {**owner, "ok": False, "error": "replacement session did not start"}

        target = _media_target_setting(
            target_volume_percent,
            owner["selector"],
            volume_percent,
        )
        duration_ms = max(0, min(750, _as_int(fade_ms, 180)))
        steps = 3 if duration_ms > 0 and target > 0 else 1
        for index in range(1, steps + 1):
            value = int(round(target * index / steps))
            result = await send_request(
                owner["selector"],
                "media.session.volume",
                {"session_id": owner["session_id"], "volume_percent": value},
                timeout_s=1.5,
            )
            if not _as_bool(result.get("ok"), False):
                return {**owner, "ok": False, "error": _text(result.get("error"))}
            if duration_ms > 0:
                await asyncio.sleep(duration_ms / steps / 1000.0)
        return {**owner, "ok": True, "volume_percent": target}

    results = await asyncio.gather(*(fade(owner) for owner in owners))
    return {
        "ok": all(bool(result.get("ok")) for result in results),
        "sessions": results,
    }


async def set_media_sessions_volume_if_matches(
    sessions: Any,
    *,
    target_volume_percent: Optional[Dict[str, Any]] = None,
    volume_percent: int = 100,
    wait_timeout_s: float = 2.5,
) -> Dict[str, Any]:
    """Set one owned media group volume without touching replacement sessions."""
    owners: list[Dict[str, str]] = []
    for raw in list(sessions or []):
        row = raw if isinstance(raw, dict) else {}
        session_id = _text(row.get("session_id"))
        for member in _media_session_members(row.get("selectors") or [row.get("target")]):
            if session_id and not any(owner["selector"] == member for owner in owners):
                owners.append({"selector": member, "session_id": session_id})

    async def set_volume(owner: Dict[str, str]) -> Dict[str, Any]:
        deadline = time.monotonic() + max(0.1, min(5.0, float(wait_timeout_s or 2.5)))
        while time.monotonic() < deadline:
            current = await _current_media_session(owner["selector"])
            if (
                bool(current.get("active"))
                and _text(current.get("session_id")) == owner["session_id"]
            ):
                break
            await asyncio.sleep(0.025)
        else:
            return {**owner, "ok": False, "error": "media session is no longer active"}

        target = _media_target_setting(
            target_volume_percent,
            owner["selector"],
            volume_percent,
        )
        result = await send_request(
            owner["selector"],
            "media.session.volume",
            {"session_id": owner["session_id"], "volume_percent": target},
            timeout_s=1.5,
        )
        updated = _as_bool(result.get("ok"), False)
        if updated:
            async with _clients_lock:
                row = _clients.get(owner["selector"])
                session = row.get("media_session") if isinstance(row, dict) else {}
                if (
                    isinstance(session, dict)
                    and _text(session.get("session_id")) == owner["session_id"]
                ):
                    session["volume_percent"] = target
        return {
            **owner,
            "ok": updated,
            "volume_percent": target,
            "error": _text(result.get("error")),
        }

    results = await asyncio.gather(*(set_volume(owner) for owner in owners))
    return {
        "ok": all(bool(result.get("ok")) for result in results),
        "sessions": results,
    }


def _monotonic_us() -> int:
    return int(time.monotonic_ns() // 1000)


async def _stereo_clock_probe(selector: str) -> Dict[str, Any]:
    token = _canonical_selector(selector)
    best: Dict[str, Any] = {}
    for _index in range(STEREO_CLOCK_PROBE_COUNT):
        server_send_us = _monotonic_us()
        try:
            result = await send_request(
                token,
                "audio.clock.sync",
                {"server_send_us": server_send_us},
                timeout_s=2.0,
            )
        except Exception:
            continue
        server_receive_us = _monotonic_us()
        if not _as_bool(result.get("ok"), False):
            continue
        satellite_receive_us = _as_int(result.get("satellite_receive_us"), 0)
        satellite_send_us = _as_int(result.get("satellite_send_us"), 0)
        if satellite_receive_us <= 0 or satellite_send_us < satellite_receive_us:
            continue
        satellite_processing_us = satellite_send_us - satellite_receive_us
        round_trip_us = max(
            0,
            (server_receive_us - server_send_us) - satellite_processing_us,
        )
        offset_us = int(
            round(
                (
                    (satellite_receive_us - server_send_us)
                    + (satellite_send_us - server_receive_us)
                )
                / 2.0
            )
        )
        sample = {
            "selector": token,
            "offset_us": offset_us,
            "round_trip_us": round_trip_us,
            "server_sample_us": int((server_send_us + server_receive_us) // 2),
            "satellite_sample_us": int((satellite_receive_us + satellite_send_us) // 2),
        }
        if not best or round_trip_us < int(best.get("round_trip_us") or 0):
            best = sample
        await asyncio.sleep(0)
    if not best:
        raise RuntimeError(f"Could not synchronize the playback clock for {token}.")
    return best


async def stereo_pair_compatibility(left_selector: str, right_selector: str) -> Dict[str, Any]:
    left = _canonical_selector(left_selector)
    right = _canonical_selector(right_selector)
    if not left.startswith("native:") or not right.startswith("native:"):
        return {"ok": False, "error": "Stereo pairs require two Tater Native satellites."}
    if left == right:
        return {"ok": False, "error": "Left and right satellites must be different."}

    missing: list[str] = []
    disconnected: list[str] = []
    async with _clients_lock:
        for selector in (left, right):
            row = _clients.get(selector)
            if not isinstance(row, dict) or not bool(row.get("connected")):
                disconnected.append(selector)
                continue
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            capabilities = _capabilities(_message_payload(hello))
            required = {
                "synchronized_media_sessions",
                "stereo_channel_selection",
                "media_playhead_telemetry",
                "media_drift_correction",
            }
            absent = sorted(name for name in required if not bool(capabilities.get(name)))
            try:
                session_version = int(float(capabilities.get("audio_session_version") or 0))
            except Exception:
                session_version = 0
            if session_version < 2:
                absent.append("audio_session_version_2")
            if absent:
                missing.append(f"{selector} ({', '.join(absent)})")
    if disconnected:
        return {
            "ok": False,
            "error": f"Both stereo satellites must be connected: {', '.join(disconnected)}.",
            "disconnected": disconnected,
        }
    if missing:
        return {
            "ok": False,
            "error": "Update satellite firmware before creating this stereo pair: " + "; ".join(missing),
            "missing_capabilities": missing,
        }
    return {"ok": True, "left_selector": left, "right_selector": right}


async def sendspin_stereo_pair_compatibility(left_selector: str, right_selector: str) -> Dict[str, Any]:
    left = _canonical_selector(left_selector)
    right = _canonical_selector(right_selector)
    if not left.startswith("native:") or not right.startswith("native:"):
        return {"ok": False, "error": "Stereo pairs require two Tater Native satellites."}
    if left == right:
        return {"ok": False, "error": "Left and right satellites must be different."}

    missing: list[str] = []
    disconnected: list[str] = []
    async with _clients_lock:
        for selector in (left, right):
            row = _clients.get(selector)
            if not isinstance(row, dict) or not bool(row.get("connected")):
                disconnected.append(selector)
                continue
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            capabilities = _capabilities(_message_payload(hello))
            absent = sorted(
                name
                for name in ("sendspin_player", "sendspin_output_channel_selection")
                if not bool(capabilities.get(name))
            )
            try:
                sendspin_version = int(float(capabilities.get("sendspin_version") or 0))
            except Exception:
                sendspin_version = 0
            if sendspin_version < 1:
                absent.append("sendspin_version_1")
            if absent:
                missing.append(f"{selector} ({', '.join(absent)})")
    if disconnected:
        return {
            "ok": False,
            "error": f"Both stereo satellites must be connected: {', '.join(disconnected)}.",
            "disconnected": disconnected,
        }
    if missing:
        return {
            "ok": False,
            "error": "Update satellite firmware before creating this Sendspin stereo pair: " + "; ".join(missing),
            "missing_capabilities": missing,
        }
    return {"ok": True, "left_selector": left, "right_selector": right}


async def sendspin_stereo_pair_targets(pair: Dict[str, Any]) -> list[Dict[str, Any]]:
    pair_row = pair if isinstance(pair, dict) else {}
    left = _canonical_selector(pair_row.get("left_selector"))
    right = _canonical_selector(pair_row.get("right_selector"))
    compatibility = await sendspin_stereo_pair_compatibility(left, right)
    if not compatibility.get("ok"):
        raise RuntimeError(_text(compatibility.get("error")) or "Stereo pair is unavailable.")

    targets: list[Dict[str, Any]] = []
    async with _clients_lock:
        for selector, channel in ((left, "left"), (right, "right")):
            row = _clients.get(selector) if isinstance(_clients.get(selector), dict) else {}
            host = _text(row.get("client_host"))
            if not host:
                raise RuntimeError(f"{selector} has no reachable Sendspin host address.")
            targets.append(
                {
                    "selector": selector,
                    "host": host,
                    "port": 8928,
                    "channel": channel,
                }
            )
    return targets


async def sendspin_targets_for_selectors(selectors: list[Any]) -> list[Dict[str, Any]]:
    """Expand native destinations into reachable Sendspin player endpoints."""
    from . import native_live_settings, stereo_pairs

    expanded: list[Dict[str, Any]] = []
    seen: set[str] = set()
    for raw_selector in list(selectors or []):
        logical_selector = _text(raw_selector)
        if logical_selector.startswith("voice_core:"):
            logical_selector = logical_selector.removeprefix("voice_core:")
        pair = (
            stereo_pairs.get_pair(logical_selector)
            if stereo_pairs.is_stereo_selector(logical_selector)
            else {}
        )
        if isinstance(pair, dict) and pair:
            members = (
                (
                    _canonical_selector(pair.get("left_selector")),
                    "left",
                    _as_int(pair.get("left_delay_ms"), 0),
                    max(0, min(100, _as_int(pair.get("left_volume_percent"), 100))),
                ),
                (
                    _canonical_selector(pair.get("right_selector")),
                    "right",
                    _as_int(pair.get("right_delay_ms"), 0),
                    max(0, min(100, _as_int(pair.get("right_volume_percent"), 100))),
                ),
            )
        else:
            members = ((_canonical_selector(logical_selector), "stereo", 0, 100),)
        for member, channel, delay_ms, volume_percent in members:
            if not member or not member.startswith("native:"):
                raise RuntimeError(f"{logical_selector or raw_selector} is not a native satellite destination.")
            if member in seen:
                continue
            seen.add(member)
            expanded.append(
                {
                    "selector": member,
                    "logical_selector": logical_selector,
                    "channel": channel,
                    "delay_ms": max(0, min(2000, int(delay_ms))),
                    "volume_percent": volume_percent,
                    "requires_channel_selection": channel in {"left", "right"},
                }
            )

    if not expanded:
        raise RuntimeError("No native Sendspin satellites were selected.")

    missing: list[str] = []
    disconnected: list[str] = []
    dnd_blocked: list[str] = []
    dnd_stereo_pair = False
    targets: list[Dict[str, Any]] = []
    async with _clients_lock:
        for expanded_row in expanded:
            selector = _text(expanded_row.get("selector"))
            row = _clients.get(selector) if isinstance(_clients.get(selector), dict) else {}
            if not row or not bool(row.get("connected")):
                disconnected.append(selector)
                continue
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            hello_payload = _message_payload(hello)
            capabilities = _capabilities(hello_payload)
            board = _text(hello_payload.get("board"))
            if native_live_settings.dnd_active(selector, board=board):
                dnd_blocked.append(selector)
                if _text(expanded_row.get("channel")) in {"left", "right"}:
                    dnd_stereo_pair = True
                continue
            absent: list[str] = []
            if not bool(capabilities.get("sendspin_player")):
                absent.append("sendspin_player")
            try:
                sendspin_version = int(float(capabilities.get("sendspin_version") or 0))
            except Exception:
                sendspin_version = 0
            if sendspin_version < 1:
                absent.append("sendspin_version_1")
            if bool(expanded_row.get("requires_channel_selection")) and not bool(
                capabilities.get("sendspin_output_channel_selection")
            ):
                absent.append("sendspin_output_channel_selection")
            host = _text(row.get("client_host"))
            if not host:
                absent.append("reachable_host")
            if absent:
                missing.append(f"{selector} ({', '.join(absent)})")
                continue
            targets.append(
                {
                    **expanded_row,
                    "host": host,
                    "port": 8928,
                }
            )
    if disconnected:
        raise RuntimeError(
            "Sendspin satellites must be connected: " + ", ".join(disconnected)
        )
    if missing:
        raise RuntimeError(
            "Update satellite firmware before using Sendspin playback: "
            + "; ".join(missing)
        )
    if dnd_stereo_pair:
        raise RuntimeError(
            "Do Not Disturb is active on a stereo-pair member: " + ", ".join(dnd_blocked)
        )
    if dnd_blocked and not targets:
        raise RuntimeError(
            "Do Not Disturb is active on the selected satellite"
            + ("s: " if len(dnd_blocked) != 1 else ": ")
            + ", ".join(dnd_blocked)
        )
    return targets


async def media_group_member_status(selectors: list[str]) -> Dict[str, Any]:
    members: list[str] = []
    for raw_selector in list(selectors or []):
        selector = _canonical_selector(raw_selector)
        if selector and selector not in members:
            members.append(selector)
    if not members or any(not selector.startswith("native:") for selector in members):
        return {
            "ok": False,
            "error": "Synchronized media groups require Tater Native satellites.",
            "ready_selectors": [],
            "unavailable": [],
        }

    ready: list[str] = []
    disconnected: list[str] = []
    incompatible: list[Dict[str, Any]] = []
    async with _clients_lock:
        for selector in members:
            row = _clients.get(selector)
            if not isinstance(row, dict) or not bool(row.get("connected")):
                disconnected.append(selector)
                continue
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            capabilities = _capabilities(_message_payload(hello))
            required = {
                "synchronized_media_sessions",
                "media_playhead_telemetry",
                "media_drift_correction",
            }
            absent = sorted(name for name in required if not bool(capabilities.get(name)))
            try:
                session_version = int(float(capabilities.get("audio_session_version") or 0))
            except Exception:
                session_version = 0
            if session_version < 2:
                absent.append("audio_session_version_2")
            if absent:
                incompatible.append(
                    {
                        "selector": selector,
                        "missing_capabilities": absent,
                        "reason": "missing " + ", ".join(absent),
                    }
                )
            else:
                ready.append(selector)
    unavailable = [
        {"selector": selector, "reason": "offline"}
        for selector in disconnected
    ]
    unavailable.extend(dict(row) for row in incompatible)
    return {
        "ok": bool(ready),
        "selectors": members,
        "ready_selectors": ready,
        "disconnected": disconnected,
        "incompatible": incompatible,
        "unavailable": unavailable,
    }


async def media_group_compatibility(selectors: list[str]) -> Dict[str, Any]:
    status = await media_group_member_status(selectors)
    members = list(status.get("selectors") or [])
    ready = list(status.get("ready_selectors") or [])
    disconnected = list(status.get("disconnected") or [])
    incompatible = [
        dict(row)
        for row in list(status.get("incompatible") or [])
        if isinstance(row, dict)
    ]
    if not members:
        return {
            "ok": False,
            "error": _text(status.get("error")) or "Synchronized media groups require Tater Native satellites.",
        }
    if disconnected:
        return {
            "ok": False,
            "error": "All synchronized satellites must be connected: " + ", ".join(disconnected) + ".",
            "disconnected": disconnected,
        }
    if incompatible:
        missing = [
            f"{_text(row.get('selector'))} ({', '.join(row.get('missing_capabilities') or [])})"
            for row in incompatible
        ]
        return {
            "ok": False,
            "error": "Update satellite firmware before using synchronized multi-room playback: "
            + "; ".join(missing),
            "missing_capabilities": missing,
        }
    return {"ok": len(ready) == len(members), "selectors": ready}


async def _stop_stereo_members(selectors: list[str], *, session_id: str = "") -> None:
    async def _stop(selector: str) -> None:
        with contextlib.suppress(Exception):
            await send_command(
                selector,
                "media.session.stop",
                {"session_id": _text(session_id), "reason": "stereo_group_stop"},
            )

    await asyncio.gather(*(_stop(selector) for selector in selectors))


async def prepare_stereo_media_session(
    pair: Dict[str, Any],
    *,
    session_id: str,
    media_url: str,
    volume_percent: int = 100,
    start_position_ms: int = 0,
    loop: bool = False,
    content_type: str = "music",
    title: str = "",
    artist: str = "",
    album: str = "",
    channel_mode: str = "stereo",
    wait_for_completion: bool = False,
    completion_timeout_s: float = 180.0,
) -> Dict[str, Any]:
    pair_row = pair if isinstance(pair, dict) else {}
    left = _canonical_selector(pair_row.get("left_selector"))
    right = _canonical_selector(pair_row.get("right_selector"))
    compatibility = await stereo_pair_compatibility(left, right)
    if not compatibility.get("ok"):
        raise RuntimeError(_text(compatibility.get("error")) or "Stereo pair is unavailable.")
    if not _text(session_id) or not _text(media_url):
        raise ValueError("session_id and media_url are required")

    group_id = _text(pair_row.get("id")) or uuid.uuid4().hex[:12]
    base_volume = max(0, min(100, _as_int(volume_percent, 100)))
    mono = _lower(channel_mode) in {"mono", "center", "tts"}
    member_rows = [
        {
            "selector": left,
            "channel": "mono" if mono else "left",
            "delay_ms": max(0, min(250, _as_int(pair_row.get("left_delay_ms"), 0))),
            "stereo_member": True,
            "volume_percent": int(
                round(base_volume * max(0, min(100, _as_int(pair_row.get("left_volume_percent"), 100))) / 100.0)
            ),
        },
        {
            "selector": right,
            "channel": "mono" if mono else "right",
            "delay_ms": max(0, min(250, _as_int(pair_row.get("right_delay_ms"), 0))),
            "stereo_member": True,
            "volume_percent": int(
                round(base_volume * max(0, min(100, _as_int(pair_row.get("right_volume_percent"), 100))) / 100.0)
            ),
        },
    ]
    result = await prepare_group_media_session(
        member_rows,
        group_id=group_id,
        group_selector=_text(pair_row.get("selector")),
        session_id=session_id,
        media_url=media_url,
        start_position_ms=start_position_ms,
        loop=loop,
        content_type=content_type,
        title=title,
        artist=artist,
        album=album,
        channel_mode="mono" if mono else "stereo",
        compatibility_checked=True,
        wait_for_completion=wait_for_completion,
        completion_timeout_s=completion_timeout_s,
        direction_degrees=STEREO_REPLY_DIRECTION_DEGREES,
    )
    result["stereo_session_started"] = True
    return result


async def prepare_group_media_session(
    members: list[Dict[str, Any]],
    *,
    group_id: str,
    session_id: str,
    media_url: str,
    group_selector: str = "",
    start_position_ms: int = 0,
    loop: bool = False,
    content_type: str = "music",
    title: str = "",
    artist: str = "",
    album: str = "",
    channel_mode: str = "mono",
    start_lead_ms: int = STEREO_START_LEAD_MS,
    compatibility_checked: bool = False,
    wait_for_completion: bool = False,
    completion_timeout_s: float = 180.0,
    direction_degrees: Optional[float] = None,
) -> Dict[str, Any]:
    member_rows: list[Dict[str, Any]] = []
    seen: set[str] = set()
    for raw_member in list(members or []):
        member = raw_member if isinstance(raw_member, dict) else {}
        selector = _canonical_selector(member.get("selector"))
        if not selector or selector in seen:
            continue
        seen.add(selector)
        member_rows.append(
            {
                "selector": selector,
                "channel": _lower(member.get("channel")) or "mono",
                "delay_ms": max(0, min(2000, _as_int(member.get("delay_ms"), 0))),
                "volume_percent": max(0, min(100, _as_int(member.get("volume_percent"), 100))),
                "stereo_member": _as_bool(member.get("stereo_member"), False),
            }
        )
    selectors = [member["selector"] for member in member_rows]
    if not compatibility_checked:
        compatibility = await media_group_compatibility(selectors)
        if not compatibility.get("ok"):
            raise RuntimeError(_text(compatibility.get("error")) or "The synchronized media group is unavailable.")
    async with _clients_lock:
        render_clock_support = {}
        startup_realign_support = {}
        capability_latency_frames: Dict[str, int] = {}
        capability_sample_rates: Dict[str, int] = {}
        for selector in selectors:
            row = _clients.get(selector) if isinstance(_clients.get(selector), dict) else {}
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            capabilities = _capabilities(_message_payload(hello))
            render_clock_support[selector] = bool(capabilities.get("media_render_clock"))
            startup_realign_support[selector] = bool(
                capabilities.get("media_startup_realign")
            )
            capability_latency_frames[selector] = max(
                0,
                min(
                    MEDIA_RENDER_LATENCY_MAX_FRAMES,
                    _as_int(capabilities.get("media_output_latency_frames"), 0),
                ),
            )
            capability_sample_rates[selector] = max(
                1,
                _as_int(capabilities.get("media_sample_rate_hz"), 48000),
            )
    use_rendered_clock = bool(selectors) and all(render_clock_support.values())
    startup_realign_supported = bool(selectors) and all(
        startup_realign_support.values()
    )
    if any(render_clock_support.values()) and not use_rendered_clock:
        _vp().logger.warning(
            "[native-media] synchronized group uses the common source clock because "
            "rendered-clock support is mixed group=%s members=%s",
            _text(group_id) or "pending",
            ",".join(
                f"{selector}:{'rendered' if supported else 'source'}"
                for selector, supported in render_clock_support.items()
            ),
        )
    group_token = _text(group_id) or uuid.uuid4().hex[:12]
    group_session_id = _text(session_id)
    if not group_session_id or not _text(media_url):
        raise ValueError("session_id and media_url are required")

    media_content_type = _lower(content_type) or "music"
    transient_tts = media_content_type in {"tts", "speech", "announcement"}
    clocks = await asyncio.gather(*(_stereo_clock_probe(selector) for selector in selectors))
    clock_by_selector = {row["selector"]: row for row in clocks}

    async def _prepare(member: Dict[str, Any]) -> Dict[str, Any]:
        prepare_payload = {
            "session_id": group_session_id,
            "group_id": group_token,
            "media": {
                "url": media_url,
                "volume_percent": member["volume_percent"],
                "start_position_ms": max(0, _as_int(start_position_ms, 0)),
                "loop": bool(loop),
                "content_type": media_content_type,
                "title": _text(title),
                "artist": _text(artist),
                "album": _text(album),
            },
            "routing": {
                "channel": member["channel"],
                "pair_selector": _text(group_selector),
            },
        }
        if transient_tts:
            prepare_payload["visual_mode"] = "speaking"
            prepare_payload["state_after"] = "idle"
            if direction_degrees is not None:
                prepare_payload["direction_degrees"] = float(direction_degrees) % 360.0
        seek_prepare_timeout_s = min(
            60.0,
            max(15.0, 8.0 + (max(0, _as_int(start_position_ms, 0)) / 15000.0)),
        )
        try:
            result = await send_request(
                member["selector"],
                "media.session.prepare",
                prepare_payload,
                timeout_s=seek_prepare_timeout_s,
            )
        except asyncio.TimeoutError as exc:
            raise RuntimeError(
                f"{member['selector']} timed out preparing media after "
                f"{seek_prepare_timeout_s:.1f} seconds"
            ) from exc
        if not _as_bool(result.get("ok"), False):
            raise RuntimeError(_text(result.get("error")) or f"{member['selector']} did not prepare audio.")
        return result

    try:
        prepared = await asyncio.gather(*(_prepare(member) for member in member_rows))
        prepared_by_selector = {
            member["selector"]: result
            for member, result in zip(member_rows, prepared)
            if isinstance(result, dict)
        }
        render_latency_frames: Dict[str, int] = {}
        render_sample_rates: Dict[str, int] = {}
        render_latency_us: Dict[str, int] = {}
        for member in member_rows:
            selector = member["selector"]
            prepared_row = prepared_by_selector.get(selector, {})
            sample_rate = max(
                1,
                _as_int(
                    prepared_row.get("sample_rate_hz"),
                    capability_sample_rates.get(selector, 48000),
                ),
            )
            reported_frames = max(
                0,
                min(
                    MEDIA_RENDER_LATENCY_MAX_FRAMES,
                    _as_int(prepared_row.get("output_latency_frames"), 0),
                ),
            )
            learned_frames = _learned_media_render_latency_frames(selector)
            latency_frames = (
                learned_frames
                or reported_frames
                or capability_latency_frames.get(selector, 0)
            ) if use_rendered_clock else 0
            render_sample_rates[selector] = sample_rate
            render_latency_frames[selector] = latency_frames
            render_latency_us[selector] = int(round(latency_frames * 1_000_000.0 / sample_rate))

        requested_lead_ms = max(
            250,
            min(5000, _as_int(start_lead_ms, STEREO_START_LEAD_MS)),
        )
        required_lead_ms = max(render_latency_us.values(), default=0) // 1000
        lead_ms = max(requested_lead_ms, required_lead_ms + MEDIA_RENDER_START_GUARD_MS)
        lead_ms = min(5000, lead_ms)
        start_server_us = _monotonic_us() + (lead_ms * 1000)
        start_unix_ms = int(
            round((time.time() * 1000.0) + ((start_server_us - _monotonic_us()) / 1000.0))
        )

        async def _commit(member: Dict[str, Any]) -> Dict[str, Any]:
            clock = clock_by_selector[member["selector"]]
            selector = member["selector"]
            start_at_us = (
                start_server_us
                + int(clock["offset_us"])
                + (int(member["delay_ms"]) * 1000)
                - render_latency_us.get(selector, 0)
            )
            result = await send_request(
                selector,
                "media.session.commit",
                {
                    "session_id": group_session_id,
                    "group_id": group_token,
                    "start_at_us": start_at_us,
                    "audible_start_at_us": (
                        start_server_us
                        + int(clock["offset_us"])
                        + (int(member["delay_ms"]) * 1000)
                    ),
                    "output_latency_frames": render_latency_frames.get(selector, 0),
                },
                timeout_s=3.0,
            )
            if not _as_bool(result.get("ok"), False):
                raise RuntimeError(_text(result.get("error")) or f"{member['selector']} rejected synchronized start.")
            return {**result, "start_at_us": start_at_us}

        committed = await asyncio.gather(*(_commit(member) for member in member_rows))
    except Exception:
        await _stop_stereo_members(selectors, session_id=group_session_id)
        raise

    completion_future = asyncio.get_running_loop().create_future()
    _stereo_sessions[group_token] = {
        "group_id": group_token,
        "pair_selector": _text(group_selector),
        "session_id": group_session_id,
        "selectors": selectors,
        "stereo_members": [
            member["selector"]
            for member in member_rows
            if _as_bool(member.get("stereo_member"), False)
        ],
        "reference_selector": selectors[0],
        "left_selector": selectors[0],
        "right_selector": selectors[1] if len(selectors) > 1 else "",
        "clock_offsets_us": {selector: int(row.get("offset_us") or 0) for selector, row in clock_by_selector.items()},
        "clock_round_trip_us": {
            selector: int(row.get("round_trip_us") or 0) for selector, row in clock_by_selector.items()
        },
        "member_delays_ms": {member["selector"]: int(member.get("delay_ms") or 0) for member in member_rows},
        "render_latency_frames": dict(render_latency_frames),
        "render_sample_rates": dict(render_sample_rates),
        "audible_start_server_us": start_server_us,
        "start_position_frames": {
            selector: int(
                round(
                    max(0, _as_int(start_position_ms, 0))
                    * render_sample_rates.get(selector, 48000)
                    / 1000.0
                )
            )
            for selector in selectors
        },
        "actual_starts_us": {},
        "latency_learning_samples": {},
        "observed_render_latency_frames": {},
        "clock_sync_server_us": _monotonic_us(),
        "playheads": {},
        "phase_error_ema_frames": {},
        "phase_error_directions": {},
        "phase_error_stable_samples": {},
        "phase_sample_times_us": {},
        "last_phase_sample_server_us": 0,
        "last_adjust_server_us": 0,
        "use_rendered_clock": use_rendered_clock,
        "startup_realign_supported": startup_realign_supported,
        "startup_realign_scheduled": False,
        "created_server_us": _monotonic_us(),
        "loop": bool(loop),
        "content_type": media_content_type,
        "channel_mode": _lower(channel_mode) or "mono",
        "completion_future": completion_future,
    }
    result = {
        "ok": True,
        "group_session_started": True,
        "group_id": group_token,
        "session_id": group_session_id,
        "members": member_rows,
        "prepared": prepared,
        "committed": committed,
        "start_server_us": start_server_us,
        "start_unix_ms": start_unix_ms,
        "audible_start_server_us": start_server_us,
        "audible_start_unix_ms": start_unix_ms,
        "render_latency_frames": dict(render_latency_frames),
        "render_latency_ms": {
            selector: round(render_latency_us.get(selector, 0) / 1000.0, 3)
            for selector in selectors
        },
        "start_lead_ms": lead_ms,
        "use_rendered_clock": use_rendered_clock,
        "startup_realign_supported": startup_realign_supported,
        "clock_samples": clocks,
        "playback_completed": False,
    }
    if wait_for_completion:
        timeout_s = max(1.0, min(600.0, float(completion_timeout_s or 180.0)))
        try:
            completion = await asyncio.wait_for(asyncio.shield(completion_future), timeout=timeout_s)
        except asyncio.TimeoutError as exc:
            await _stop_stereo_members(selectors, session_id=group_session_id)
            stale = _stereo_sessions.pop(group_token, None)
            task = _stereo_adjust_tasks.pop(group_token, None)
            if isinstance(task, asyncio.Task) and not task.done():
                task.cancel()
            if isinstance(stale, dict):
                future = stale.get("completion_future")
                if isinstance(future, asyncio.Future) and not future.done():
                    future.cancel()
            raise RuntimeError("Timed out waiting for synchronized group playback to finish.") from exc
        result["playback_completed"] = True
        result["playback_ok"] = _as_bool((completion or {}).get("ok"), False)
        result["finished_members"] = list((completion or {}).get("members") or [])
    return result


def _stereo_pair_session(pair: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    pair_row = pair if isinstance(pair, dict) else {}
    pair_selector = _text(pair_row.get("selector"))
    pair_members = {
        selector
        for selector in (
            _text(pair_row.get("left_selector")),
            _text(pair_row.get("right_selector")),
        )
        if selector
    }
    if len(pair_members) != 2:
        return None

    candidates: list[tuple[int, int, Dict[str, Any]]] = []
    for index, session in enumerate(_stereo_sessions.values()):
        if not isinstance(session, dict):
            continue
        session_members = set(_session_members(session))
        if (
            _text(session.get("pair_selector")) != pair_selector
            and not pair_members.issubset(session_members)
        ):
            continue
        candidates.append(
            (
                _as_int(session.get("created_server_us"), 0),
                index,
                session,
            )
        )
    if not candidates:
        return _recover_stereo_pair_session_from_clients(pair_row)
    return max(candidates, key=lambda row: (row[0], row[1]))[2]


def _recover_stereo_pair_session_from_clients(
    pair: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Rebuild coordinator state when both pair members still report one live session."""
    pair_row = pair if isinstance(pair, dict) else {}
    pair_selector = _text(pair_row.get("selector"))
    left = _canonical_selector(pair_row.get("left_selector"))
    right = _canonical_selector(pair_row.get("right_selector"))
    if not left or not right or left == right:
        return None

    member_sessions: Dict[str, Dict[str, Any]] = {}
    render_clock_support: Dict[str, bool] = {}
    for selector in (left, right):
        row = _clients.get(selector)
        if not isinstance(row, dict) or not bool(row.get("connected")):
            return None
        media_session = row.get("media_session")
        if not isinstance(media_session, dict) or not bool(media_session.get("active")):
            return None
        session_id = _text(media_session.get("session_id"))
        group_id = _text(media_session.get("group_id"))
        if not session_id or not group_id:
            return None
        member_sessions[selector] = dict(media_session)
        hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
        render_clock_support[selector] = bool(
            _capabilities(_message_payload(hello)).get("media_render_clock")
        )

    session_ids = {
        _text(media_session.get("session_id"))
        for media_session in member_sessions.values()
    }
    group_ids = {
        _text(media_session.get("group_id"))
        for media_session in member_sessions.values()
    }
    if len(session_ids) != 1 or len(group_ids) != 1:
        return None

    session_id = next(iter(session_ids))
    group_id = next(iter(group_ids))
    recovered = {
        "group_id": group_id,
        "pair_selector": pair_selector,
        "session_id": session_id,
        "selectors": [left, right],
        "reference_selector": left,
        "left_selector": left,
        "right_selector": right,
        "clock_offsets_us": {},
        "clock_round_trip_us": {},
        "clock_sync_server_us": 0,
        "member_delays_ms": {
            left: max(0, min(250, _as_int(pair_row.get("left_delay_ms"), 0))),
            right: max(0, min(250, _as_int(pair_row.get("right_delay_ms"), 0))),
        },
        "playheads": {
            selector: dict(media_session.get("playhead"))
            for selector, media_session in member_sessions.items()
            if isinstance(media_session.get("playhead"), dict)
        },
        "created_server_us": _monotonic_us(),
        "use_rendered_clock": all(render_clock_support.values()),
        "recovered_from_live_state": True,
        "completion_future": None,
    }
    _stereo_sessions[group_id] = recovered
    _vp().logger.info(
        "[native-media] recovered synchronized pair state from live members "
        "pair=%s group=%s session=%s members=%s",
        pair_selector or "unknown",
        group_id,
        session_id,
        ",".join((left, right)),
    )
    return recovered


def stereo_pair_media_active(pair: Dict[str, Any]) -> bool:
    return _stereo_pair_session(pair) is not None


async def start_stereo_overlay(
    pair: Dict[str, Any],
    *,
    overlay_id: str,
    foreground_url: str,
    foreground_kind: str = "tts",
    foreground_volume_percent: int = 100,
    ducking: Optional[Dict[str, Any]] = None,
    start_server_us: int = 0,
    stop_media_when_finished: bool = False,
    background_fade_out_ms: int = 0,
    wait_for_completion: bool = False,
    completion_timeout_s: float = 180.0,
) -> Dict[str, Any]:
    pair_row = pair if isinstance(pair, dict) else {}
    left = _text(pair_row.get("left_selector"))
    right = _text(pair_row.get("right_selector"))
    compatibility = await stereo_pair_compatibility(left, right)
    if not compatibility.get("ok"):
        raise RuntimeError(_text(compatibility.get("error")) or "Stereo pair is unavailable.")

    session = _stereo_pair_session(pair_row)
    if not isinstance(session, dict):
        raise RuntimeError("The stereo pair does not have an active synchronized media session.")

    overlay_token = _text(overlay_id)
    if not overlay_token:
        raise ValueError("overlay_id is required")
    previous_future = session.get("overlay_completion_future")
    if isinstance(previous_future, asyncio.Future) and not previous_future.done():
        previous_members = _overlay_session_members(session)
        previous_future.set_result(
            {
                "ok": False,
                "members": sorted(previous_members),
                "overlay_id": _text(session.get("active_overlay_id")),
                "group_id": _text(session.get("group_id")),
                "error": "The stereo overlay was replaced by a newer reply.",
            }
        )
    completion_future = (
        asyncio.get_running_loop().create_future()
        if wait_for_completion
        else None
    )
    session["active_overlay_id"] = overlay_token
    session["overlay_target_selectors"] = [left, right]
    session["overlay_finished_selectors"] = []
    session["overlay_finished_ok"] = {}
    session["overlay_completion_future"] = completion_future
    session["overlay_stop_media_when_finished"] = bool(stop_media_when_finished)
    session["stop_on_overlay_id"] = overlay_token if stop_media_when_finished else ""
    session["stop_requested"] = False

    requested_start_server_us = _as_int(start_server_us, 0)
    minimum_start_server_us = _monotonic_us() + 100_000
    if requested_start_server_us >= minimum_start_server_us:
        offsets = (
            session.get("clock_offsets_us")
            if isinstance(session.get("clock_offsets_us"), dict)
            else {}
        )
        clocks = [
            {"selector": left, "offset_us": _as_int(offsets.get(left), 0)},
            {"selector": right, "offset_us": _as_int(offsets.get(right), 0)},
        ]
        synchronized_start_server_us = requested_start_server_us
    else:
        clocks = await asyncio.gather(_stereo_clock_probe(left), _stereo_clock_probe(right))
        session["clock_offsets_us"] = {
            _text(clock.get("selector")): _as_int(clock.get("offset_us"), 0)
            for clock in clocks
            if isinstance(clock, dict) and _text(clock.get("selector"))
        }
        session["clock_round_trip_us"] = {
            _text(clock.get("selector")): _as_int(clock.get("round_trip_us"), 0)
            for clock in clocks
            if isinstance(clock, dict) and _text(clock.get("selector"))
        }
        session["clock_sync_server_us"] = _monotonic_us()
        synchronized_start_server_us = _monotonic_us() + (STEREO_START_LEAD_MS * 1000)
    duck = ducking if isinstance(ducking, dict) else {}
    base_volume = max(0, min(100, _as_int(foreground_volume_percent, 100)))
    member_settings = {
        left: {
            "delay_ms": max(0, min(250, _as_int(pair_row.get("left_delay_ms"), 0))),
            "volume_percent": int(
                round(base_volume * max(0, min(100, _as_int(pair_row.get("left_volume_percent"), 100))) / 100.0)
            ),
        },
        right: {
            "delay_ms": max(0, min(250, _as_int(pair_row.get("right_delay_ms"), 0))),
            "volume_percent": int(
                round(base_volume * max(0, min(100, _as_int(pair_row.get("right_volume_percent"), 100))) / 100.0)
            ),
        },
    }

    async def _start(clock: Dict[str, Any]) -> Dict[str, Any]:
        selector = _text(clock.get("selector"))
        settings = member_settings.get(selector) or {}
        start_at_us = (
            synchronized_start_server_us
            + int(clock.get("offset_us") or 0)
            + (_as_int(settings.get("delay_ms"), 0) * 1000)
        )
        command_payload = {
            "overlay_id": _text(overlay_id),
            "foreground": {
                "url": _text(foreground_url),
                "kind": _text(foreground_kind) or "tts",
                "volume_percent": _as_int(settings.get("volume_percent"), base_volume),
            },
            "ducking": dict(duck),
            "finish": {
                "stop_media": bool(stop_media_when_finished),
                "fade_ms": max(0, min(10000, _as_int(background_fade_out_ms, 0))),
            },
            "start_at_us": start_at_us,
            "group_id": _text(session.get("group_id")),
        }
        # A bearing measured on one chassis is not meaningful on its partner:
        # the pair can be placed at different rotations. Point synchronized
        # reply animations at the physical front of each speaker instead.
        command_payload["direction_degrees"] = STEREO_REPLY_DIRECTION_DEGREES
        result = await send_command(
            selector,
            "audio.overlay.start",
            command_payload,
        )
        return {**result, "start_at_us": start_at_us}

    try:
        members = await asyncio.gather(*(_start(clock) for clock in clocks))
    except Exception:
        if _text(session.get("active_overlay_id")) == overlay_token:
            session["active_overlay_id"] = ""
            session["overlay_target_selectors"] = []
            session["overlay_completion_future"] = None
            session["overlay_stop_media_when_finished"] = False
            session["stop_on_overlay_id"] = ""
        if isinstance(completion_future, asyncio.Future) and not completion_future.done():
            completion_future.cancel()
        raise

    result = {
        "ok": True,
        "stereo_overlay_started": True,
        "overlay_id": overlay_token,
        "group_id": _text(session.get("group_id")),
        "start_server_us": synchronized_start_server_us,
        "stop_media_when_finished": bool(stop_media_when_finished),
        "members": members,
        "playback_completed": False,
    }
    if wait_for_completion and isinstance(completion_future, asyncio.Future):
        timeout_s = max(1.0, min(600.0, float(completion_timeout_s or 180.0)))
        try:
            completion = await asyncio.wait_for(
                asyncio.shield(completion_future),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError as exc:
            if _text(session.get("active_overlay_id")) == overlay_token:
                session["active_overlay_id"] = ""
                session["overlay_target_selectors"] = []
                session["overlay_completion_future"] = None
                session["overlay_stop_media_when_finished"] = False
                session["stop_on_overlay_id"] = ""
            if not completion_future.done():
                completion_future.cancel()
            raise RuntimeError(
                "Timed out waiting for both stereo speakers to finish the reply."
            ) from exc
        result["playback_completed"] = True
        result["playback_ok"] = _as_bool((completion or {}).get("ok"), False)
        result["finished_members"] = list((completion or {}).get("members") or [])
    return result


async def start_single_overlay(
    selector: str,
    *,
    group_id: str,
    overlay_id: str,
    foreground_url: str,
    foreground_kind: str = "tts",
    foreground_volume_percent: int = 100,
    ducking: Optional[Dict[str, Any]] = None,
    start_server_us: int = 0,
    stop_media_when_finished: bool = False,
    background_fade_out_ms: int = 0,
    wait_for_completion: bool = False,
    completion_timeout_s: float = 180.0,
) -> Dict[str, Any]:
    token = _canonical_selector(selector)
    group_token = _text(group_id)
    overlay_token = _text(overlay_id)
    foreground = _text(foreground_url)
    if not token or not group_token or not overlay_token or not foreground:
        raise ValueError("selector, group_id, overlay_id, and foreground_url are required")

    session = _stereo_sessions.get(group_token)
    if not isinstance(session, dict) or token not in set(_session_members(session)):
        raise RuntimeError("The satellite does not have the prepared media session.")

    previous_future = session.get("overlay_completion_future")
    if isinstance(previous_future, asyncio.Future) and not previous_future.done():
        previous_future.set_result(
            {
                "ok": False,
                "members": _overlay_session_members(session),
                "overlay_id": _text(session.get("active_overlay_id")),
                "group_id": group_token,
                "error": "The overlay was replaced by a newer reply.",
            }
        )
    completion_future = (
        asyncio.get_running_loop().create_future()
        if wait_for_completion
        else None
    )
    session["active_overlay_id"] = overlay_token
    session["overlay_target_selectors"] = [token]
    session["overlay_finished_selectors"] = []
    session["overlay_finished_ok"] = {}
    session["overlay_completion_future"] = completion_future
    session["overlay_stop_media_when_finished"] = bool(stop_media_when_finished)
    session["stop_on_overlay_id"] = overlay_token if stop_media_when_finished else ""
    session["stop_requested"] = False

    requested_start_server_us = _as_int(start_server_us, 0)
    minimum_start_server_us = _monotonic_us() + 100_000
    if requested_start_server_us >= minimum_start_server_us:
        offsets = (
            session.get("clock_offsets_us")
            if isinstance(session.get("clock_offsets_us"), dict)
            else {}
        )
        offset_us = _as_int(offsets.get(token), 0)
        synchronized_start_server_us = requested_start_server_us
    else:
        clock = await _stereo_clock_probe(token)
        offset_us = _as_int(clock.get("offset_us"), 0)
        session["clock_offsets_us"] = {token: offset_us}
        session["clock_round_trip_us"] = {
            token: _as_int(clock.get("round_trip_us"), 0)
        }
        session["clock_sync_server_us"] = _monotonic_us()
        synchronized_start_server_us = _monotonic_us() + (STEREO_START_LEAD_MS * 1000)

    start_at_us = synchronized_start_server_us + offset_us
    duck = ducking if isinstance(ducking, dict) else {}
    try:
        member = await send_command(
            token,
            "audio.overlay.start",
            {
                "overlay_id": overlay_token,
                "foreground": {
                    "url": foreground,
                    "kind": _text(foreground_kind) or "tts",
                    "volume_percent": max(
                        0,
                        min(100, _as_int(foreground_volume_percent, 100)),
                    ),
                },
                "ducking": dict(duck),
                "finish": {
                    "stop_media": bool(stop_media_when_finished),
                    "fade_ms": max(0, min(10000, _as_int(background_fade_out_ms, 0))),
                },
                "start_at_us": start_at_us,
                "group_id": group_token,
            },
        )
    except Exception:
        session["active_overlay_id"] = ""
        session["overlay_target_selectors"] = []
        session["overlay_completion_future"] = None
        session["overlay_stop_media_when_finished"] = False
        session["stop_on_overlay_id"] = ""
        if isinstance(completion_future, asyncio.Future) and not completion_future.done():
            completion_future.cancel()
        await _stop_stereo_members([token], session_id=_text(session.get("session_id")))
        raise

    member_result = member if isinstance(member, dict) else {}
    result = {
        "ok": True,
        "single_overlay_started": True,
        "overlay_id": overlay_token,
        "group_id": group_token,
        "start_server_us": synchronized_start_server_us,
        "stop_media_when_finished": bool(stop_media_when_finished),
        "members": [{**member_result, "selector": token, "start_at_us": start_at_us}],
        "playback_completed": False,
    }
    if wait_for_completion and isinstance(completion_future, asyncio.Future):
        timeout_s = max(1.0, min(600.0, float(completion_timeout_s or 180.0)))
        try:
            completion = await asyncio.wait_for(
                asyncio.shield(completion_future),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError as exc:
            if _text(session.get("active_overlay_id")) == overlay_token:
                session["active_overlay_id"] = ""
                session["overlay_target_selectors"] = []
                session["overlay_completion_future"] = None
                session["overlay_stop_media_when_finished"] = False
                session["stop_on_overlay_id"] = ""
            if not completion_future.done():
                completion_future.cancel()
            await _stop_stereo_members([token], session_id=_text(session.get("session_id")))
            raise RuntimeError(
                "Timed out waiting for the satellite to finish the reply."
            ) from exc
        result["playback_completed"] = True
        result["playback_ok"] = _as_bool((completion or {}).get("ok"), False)
        result["finished_members"] = list((completion or {}).get("members") or [])
    return result


def _session_members(session: Dict[str, Any]) -> list[str]:
    members: list[str] = []
    raw_members = session.get("selectors") if isinstance(session.get("selectors"), list) else []
    for raw_selector in [*raw_members, session.get("left_selector"), session.get("right_selector")]:
        selector = _text(raw_selector)
        if selector and selector not in members:
            members.append(selector)
    return members


def _overlay_session_members(session: Dict[str, Any]) -> list[str]:
    targets = (
        session.get("overlay_target_selectors")
        if isinstance(session.get("overlay_target_selectors"), list)
        else []
    )
    members = [_text(selector) for selector in targets if _text(selector)]
    return list(dict.fromkeys(members)) or _session_members(session)


def _media_group_ids_for_selector(selector: str) -> list[str]:
    token = _canonical_selector(selector)
    if not token:
        return []
    return [
        group_id
        for group_id, session in _stereo_sessions.items()
        if isinstance(session, dict) and token in set(_session_members(session))
    ]


def _cancel_media_disconnect_abort(selector: str) -> bool:
    token = _canonical_selector(selector)
    task = _media_disconnect_tasks.pop(token, None)
    if not isinstance(task, asyncio.Task) or task.done():
        return False
    task.cancel()
    _vp().logger.info(
        "[native-media] synchronized member rejoined during disconnect grace "
        "selector=%s groups=%s",
        token,
        ",".join(_media_group_ids_for_selector(token)) or "none",
    )
    return True


async def _abort_media_groups_after_disconnect_grace(
    selector: str,
    *,
    reason: str,
) -> None:
    token = _canonical_selector(selector)
    current_task = asyncio.current_task()
    try:
        await asyncio.sleep(NATIVE_MEDIA_DISCONNECT_GRACE_S)
        async with _clients_lock:
            row = _clients.get(token)
            reconnected = isinstance(row, dict) and bool(row.get("connected"))
        if reconnected:
            return
        aborted = await _abort_media_groups_for_disconnect(token, reason=reason)
        if aborted:
            _vp().logger.warning(
                "[native-media] synchronized member disconnect grace expired "
                "selector=%s grace_s=%.1f groups=%d",
                token,
                NATIVE_MEDIA_DISCONNECT_GRACE_S,
                aborted,
            )
    finally:
        if _media_disconnect_tasks.get(token) is current_task:
            _media_disconnect_tasks.pop(token, None)


def _schedule_media_disconnect_abort(selector: str, *, reason: str) -> bool:
    token = _canonical_selector(selector)
    group_ids = _media_group_ids_for_selector(token)
    if not token or not group_ids:
        return False
    previous = _media_disconnect_tasks.pop(token, None)
    if isinstance(previous, asyncio.Task) and not previous.done():
        previous.cancel()
    _media_disconnect_tasks[token] = asyncio.create_task(
        _abort_media_groups_after_disconnect_grace(token, reason=reason)
    )
    _vp().logger.warning(
        "[native-media] synchronized member disconnected; holding session for reconnect "
        "selector=%s groups=%s grace_s=%.1f",
        token,
        ",".join(group_ids),
        NATIVE_MEDIA_DISCONNECT_GRACE_S,
    )
    return True


async def _abort_media_groups_for_disconnect(selector: str, *, reason: str) -> int:
    """Stop a synchronized group instead of letting its remaining members drift alone."""
    token = _canonical_selector(selector)
    aborted: list[tuple[str, Dict[str, Any], list[str]]] = []
    for group_id, session in list(_stereo_sessions.items()):
        if not isinstance(session, dict) or token not in set(_session_members(session)):
            continue
        _stereo_sessions.pop(group_id, None)
        task = _stereo_adjust_tasks.pop(group_id, None)
        if isinstance(task, asyncio.Task) and not task.done():
            task.cancel()
        remaining = [member for member in _session_members(session) if member != token]
        completion_future = session.get("completion_future")
        if isinstance(completion_future, asyncio.Future) and not completion_future.done():
            completion_future.set_result(
                {
                    "ok": False,
                    "members": sorted(_session_members(session)),
                    "session_id": _text(session.get("session_id")),
                    "group_id": group_id,
                    "disconnected_selector": token,
                    "error": f"{token} disconnected during synchronized playback.",
                }
            )
        overlay_future = session.get("overlay_completion_future")
        if isinstance(overlay_future, asyncio.Future) and not overlay_future.done():
            overlay_future.set_result(
                {
                    "ok": False,
                    "members": sorted(_session_members(session)),
                    "overlay_id": _text(session.get("active_overlay_id")),
                    "group_id": group_id,
                    "disconnected_selector": token,
                    "error": f"{token} disconnected during stereo reply playback.",
                }
            )
        aborted.append((group_id, session, remaining))

    for group_id, session, remaining in aborted:
        if remaining:
            await _stop_stereo_members(
                remaining,
                session_id=_text(session.get("session_id")),
            )
        _vp().logger.warning(
            "[native-media] synchronized group aborted group=%s disconnected=%s reason=%s remaining=%s",
            group_id,
            token,
            _text(reason) or "disconnect",
            ",".join(remaining) or "none",
        )
    return len(aborted)


async def _refresh_stereo_clocks(session: Dict[str, Any]) -> None:
    selectors = _session_members(session)
    clocks = await asyncio.gather(
        *(_stereo_clock_probe(selector) for selector in selectors),
        return_exceptions=True,
    )
    offsets = dict(session.get("clock_offsets_us") or {})
    round_trips = dict(session.get("clock_round_trip_us") or {})
    updated = False
    for row in clocks:
        if not isinstance(row, dict):
            continue
        selector = _text(row.get("selector"))
        if not selector:
            continue
        offsets[selector] = int(row.get("offset_us") or 0)
        round_trips[selector] = int(row.get("round_trip_us") or 0)
        updated = True
    if updated:
        session["clock_offsets_us"] = offsets
        session["clock_round_trip_us"] = round_trips
        session["clock_sync_server_us"] = _monotonic_us()


async def _adjust_audible_timeline_session(
    group_id: str,
    session: Dict[str, Any],
    *,
    now_us: int,
) -> None:
    """Keep every rendered playhead on Tater's server-owned audible timeline."""
    selectors = _session_members(session)
    playheads = session.get("playheads") if isinstance(session.get("playheads"), dict) else {}
    if not selectors or any(
        not isinstance(playheads.get(selector), dict) for selector in selectors
    ):
        return
    pending_rejoin = session.setdefault("pending_rejoin_realign", {})
    if not isinstance(pending_rejoin, dict):
        pending_rejoin = {}
        session["pending_rejoin_realign"] = pending_rejoin
    if now_us - int(session.get("last_phase_sample_server_us") or 0) < int(
        STEREO_ADJUST_INTERVAL_S * 1_000_000
    ):
        return

    offsets = session.get("clock_offsets_us") if isinstance(session.get("clock_offsets_us"), dict) else {}
    member_delays = (
        session.get("member_delays_ms")
        if isinstance(session.get("member_delays_ms"), dict)
        else {}
    )
    start_positions = (
        session.get("start_position_frames")
        if isinstance(session.get("start_position_frames"), dict)
        else {}
    )
    audible_start_server_us = _as_int(session.get("audible_start_server_us"), 0)
    if audible_start_server_us <= 0:
        return

    phase_ema = session.setdefault("phase_error_ema_frames", {})
    phase_directions = session.setdefault("phase_error_directions", {})
    phase_stable_samples = session.setdefault("phase_error_stable_samples", {})
    phase_sample_times = session.setdefault("phase_sample_times_us", {})
    if not isinstance(phase_ema, dict):
        phase_ema = {}
        session["phase_error_ema_frames"] = phase_ema
    if not isinstance(phase_directions, dict):
        phase_directions = {}
        session["phase_error_directions"] = phase_directions
    if not isinstance(phase_stable_samples, dict):
        phase_stable_samples = {}
        session["phase_error_stable_samples"] = phase_stable_samples
    if not isinstance(phase_sample_times, dict):
        phase_sample_times = {}
        session["phase_sample_times_us"] = phase_sample_times

    startup = now_us - audible_start_server_us < int(
        STEREO_STARTUP_ADJUST_WINDOW_S * 1_000_000
    )
    threshold_frames = (
        STEREO_STARTUP_ADJUST_THRESHOLD_FRAMES
        if startup
        else STEREO_ADJUST_THRESHOLD_FRAMES
    )
    maximum_frames = (
        STEREO_STARTUP_ADJUST_MAX_FRAMES
        if startup
        else STEREO_ADJUST_MAX_FRAMES
    )
    settle_ms = (
        STEREO_STARTUP_ADJUST_SETTLE_MS
        if startup
        else STEREO_ADJUST_SETTLE_MS
    )
    corrections: Dict[str, int] = {}
    correction_modes: Dict[str, str] = {}
    phase_errors: Dict[str, float] = {}
    raw_phase_errors: Dict[str, float] = {}
    sampled_phase = False
    stereo_members = {
        _text(member)
        for member in list(session.get("stereo_members") or [])
        if _text(member)
    }
    is_music_session = _lower(session.get("content_type")) in {
        "music",
        "audio",
        "song",
        "media",
    }
    for selector in selectors:
        row = playheads.get(selector) if isinstance(playheads.get(selector), dict) else {}
        rebuffering = _as_bool(row.get("rebuffering"), False)
        if (
            not row
            or _text(row.get("session_id")) != _text(session.get("session_id"))
            or "rendered_frames" not in row
            # A jump consumes already-decoded frames. Issuing one while the
            # decoder is empty prevents its normal underrun recovery and can
            # turn a brief dropout into a watchdog failure.
            or rebuffering
        ):
            continue
        satellite_time_us = _as_int(row.get("satellite_time_us"), 0)
        if satellite_time_us <= _as_int(phase_sample_times.get(selector), 0):
            continue
        phase_sample_times[selector] = satellite_time_us
        sampled_phase = True

        sample_rate = max(1, _as_int(row.get("sample_rate_hz"), 48000))
        event_server_us = satellite_time_us - _as_int(offsets.get(selector), 0)
        audible_member_start_us = (
            audible_start_server_us
            + (_as_int(member_delays.get(selector), 0) * 1000)
        )
        elapsed_us = max(0, event_server_us - audible_member_start_us)
        expected_frames = float(_as_int(start_positions.get(selector), 0)) + (
            float(elapsed_us) * float(sample_rate) / 1_000_000.0
        )
        rendered_frames = float(max(0, _as_int(row.get("rendered_frames"), 0)))
        phase_error_frames = expected_frames - rendered_frames
        try:
            previous_ema = float(phase_ema.get(selector, phase_error_frames))
        except (TypeError, ValueError):
            previous_ema = phase_error_frames
        smoothed_error_frames = (
            ((1.0 - STEREO_PHASE_EMA_ALPHA) * previous_ema)
            + (STEREO_PHASE_EMA_ALPHA * phase_error_frames)
        )
        phase_ema[selector] = smoothed_error_frames
        if selector in pending_rejoin:
            if phase_error_frames > STEREO_REJOIN_REALIGN_THRESHOLD_FRAMES:
                rejoin_max_frames = (
                    STEREO_MUSIC_REJOIN_REALIGN_MAX_FRAMES
                    if is_music_session and selector in stereo_members
                    else STEREO_REJOIN_REALIGN_MAX_FRAMES
                )
                correction = min(
                    rejoin_max_frames,
                    int(round(phase_error_frames)),
                )
                corrections[selector] = correction
                correction_modes[selector] = "jump"
                phase_errors[selector] = phase_error_frames
                raw_phase_errors[selector] = phase_error_frames
                continue
            pending_rejoin.pop(selector, None)
        if abs(smoothed_error_frames) < threshold_frames:
            phase_directions[selector] = 0
            phase_stable_samples[selector] = 0
            continue
        direction = 1 if smoothed_error_frames > 0 else -1
        previous_direction = _as_int(phase_directions.get(selector), 0)
        stable_samples = (
            _as_int(phase_stable_samples.get(selector), 0) + 1
            if direction == previous_direction
            else 1
        )
        phase_directions[selector] = direction
        phase_stable_samples[selector] = stable_samples
        if stable_samples < STEREO_PHASE_STABLE_SAMPLES:
            continue
        correction = int(round(smoothed_error_frames))
        corrections[selector] = max(-maximum_frames, min(maximum_frames, correction))
        correction_modes[selector] = "slew"
        phase_errors[selector] = smoothed_error_frames
        raw_phase_errors[selector] = phase_error_frames

    if sampled_phase:
        session["last_phase_sample_server_us"] = now_us
    if not corrections:
        return

    async def _adjust(selector: str, correction: int) -> tuple[str, int, Dict[str, Any]]:
        row = _clients.get(selector) if isinstance(_clients.get(selector), dict) else {}
        hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
        supports_slew = bool(_capabilities(_message_payload(hello)).get("media_rate_slew"))
        requested_mode = correction_modes.get(selector) or "slew"
        mode = "jump" if requested_mode == "jump" else "slew" if supports_slew else "legacy"
        result = await send_request(
            selector,
            "media.session.adjust",
            {
                "session_id": _text(session.get("session_id")),
                "group_id": group_id,
                "correction_frames": correction,
                "mode": mode,
                "settle_ms": settle_ms if mode == "slew" else 0,
                "reference_selector": "tater:audible-timeline",
                "audible_start_server_us": audible_start_server_us,
                "reason": "rejoin_realign" if mode == "jump" else "timeline_drift",
            },
            timeout_s=2.0,
        )
        return selector, correction, result

    results = await asyncio.gather(
        *(_adjust(selector, correction) for selector, correction in corrections.items()),
        return_exceptions=True,
    )
    applied = {
        selector: correction
        for row in results
        if isinstance(row, tuple) and len(row) == 3
        for selector, correction, result in [row]
        if _as_bool(result.get("ok"), False)
    }
    if applied:
        rejoin_applied = {
            selector: correction
            for selector, correction in applied.items()
            if correction_modes.get(selector) == "jump"
        }
        for selector in rejoin_applied:
            # One jump per confirmed rejoin. A persistent network stall must
            # recover at the decoder rather than trigger repeated skips.
            pending_rejoin.pop(selector, None)
        if rejoin_applied:
            _vp().logger.warning(
                "[native-media] realigned playback after rejoin group=%s corrections=%s",
                group_id,
                ",".join(
                    f"{selector}:{frames}" for selector, frames in rejoin_applied.items()
                ),
            )
        session["last_adjust_server_us"] = now_us
        session["last_correction_frames"] = applied
        session["last_phase_error_frames"] = {
            selector: phase_errors[selector]
            for selector in applied
            if selector in phase_errors
        }
        session["last_raw_phase_error_frames"] = {
            selector: raw_phase_errors[selector]
            for selector in applied
            if selector in raw_phase_errors
        }


async def _adjust_stereo_session(group_id: str) -> None:
    try:
        session = _stereo_sessions.get(group_id)
        if not isinstance(session, dict):
            return
        now_us = _monotonic_us()
        last_clock_sync_us = int(session.get("clock_sync_server_us") or 0)
        if now_us - last_clock_sync_us >= int(STEREO_CLOCK_REFRESH_S * 1_000_000):
            await _refresh_stereo_clocks(session)
            now_us = _monotonic_us()

        playheads = session.get("playheads") if isinstance(session.get("playheads"), dict) else {}
        selectors = _session_members(session)
        if _as_bool(session.get("use_rendered_clock"), False):
            await _adjust_audible_timeline_session(
                group_id,
                session,
                now_us=now_us,
            )
            return
        if len(selectors) < 2:
            return
        reference = _text(session.get("reference_selector")) or selectors[0]
        reference_row = playheads.get(reference) if isinstance(playheads.get(reference), dict) else {}
        follower_rows = {
            selector: playheads.get(selector)
            for selector in selectors
            if selector != reference and isinstance(playheads.get(selector), dict)
        }
        if not reference_row or len(follower_rows) != len(selectors) - 1:
            return
        if _as_bool(reference_row.get("rebuffering"), False):
            return
        if any(
            _text(row.get("session_id")) != _text(session.get("session_id"))
            for row in [reference_row, *follower_rows.values()]
        ):
            return
        if now_us - int(session.get("last_phase_sample_server_us") or 0) < int(
            STEREO_ADJUST_INTERVAL_S * 1_000_000
        ):
            return
        use_rendered_clock = _as_bool(session.get("use_rendered_clock"), False)
        if use_rendered_clock and any(
            "rendered_frames" not in row for row in [reference_row, *follower_rows.values()]
        ):
            return

        offsets = session.get("clock_offsets_us") if isinstance(session.get("clock_offsets_us"), dict) else {}

        def _projected_source_frames(selector: str, row: Dict[str, Any]) -> float:
            sample_rate = max(1, _as_int(row.get("sample_rate_hz"), 48000))
            satellite_time_us = _as_int(row.get("satellite_time_us"), 0)
            server_event_us = satellite_time_us - _as_int(offsets.get(selector), 0)
            age_us = max(0, min(2_000_000, now_us - server_event_us))
            reported_frames = _as_int(
                row.get("rendered_frames") if use_rendered_clock else row.get("source_frames"),
                0,
            )
            try:
                playback_rate = float(row.get("playback_rate") or 1.0)
            except (TypeError, ValueError):
                playback_rate = 1.0
            playback_rate = max(0.98, min(1.02, playback_rate))
            return float(reported_frames) + (
                float(age_us) * float(sample_rate) * playback_rate / 1_000_000.0
            )

        reference_frames = _projected_source_frames(reference, reference_row)
        member_delays = (
            session.get("member_delays_ms")
            if isinstance(session.get("member_delays_ms"), dict)
            else {}
        )
        sample_rate = max(1, _as_int(reference_row.get("sample_rate_hz"), 48000))
        phase_ema = session.setdefault("phase_error_ema_frames", {})
        phase_directions = session.setdefault("phase_error_directions", {})
        phase_stable_samples = session.setdefault("phase_error_stable_samples", {})
        phase_sample_times = session.setdefault("phase_sample_times_us", {})
        if not isinstance(phase_ema, dict):
            phase_ema = {}
            session["phase_error_ema_frames"] = phase_ema
        if not isinstance(phase_directions, dict):
            phase_directions = {}
            session["phase_error_directions"] = phase_directions
        if not isinstance(phase_stable_samples, dict):
            phase_stable_samples = {}
            session["phase_error_stable_samples"] = phase_stable_samples
        if not isinstance(phase_sample_times, dict):
            phase_sample_times = {}
            session["phase_sample_times_us"] = phase_sample_times
        corrections: Dict[str, int] = {}
        phase_errors: Dict[str, float] = {}
        raw_phase_errors: Dict[str, float] = {}
        sampled_phase = False
        for follower, follower_row in follower_rows.items():
            if _as_bool(follower_row.get("rebuffering"), False):
                continue
            reference_sample_us = _as_int(reference_row.get("satellite_time_us"), 0)
            follower_sample_us = _as_int(follower_row.get("satellite_time_us"), 0)
            previous_sample = (
                phase_sample_times.get(follower)
                if isinstance(phase_sample_times.get(follower), dict)
                else {}
            )
            if previous_sample and (
                reference_sample_us <= _as_int(previous_sample.get("reference"), 0)
                or follower_sample_us <= _as_int(previous_sample.get("follower"), 0)
            ):
                continue
            phase_sample_times[follower] = {
                "reference": reference_sample_us,
                "follower": follower_sample_us,
            }
            sampled_phase = True
            follower_frames = _projected_source_frames(follower, follower_row)
            target_delta_frames = (
                (_as_int(member_delays.get(follower), 0) - _as_int(member_delays.get(reference), 0))
                * sample_rate
                / 1000.0
            )
            phase_error_frames = (reference_frames - follower_frames) - target_delta_frames
            try:
                previous_ema = float(phase_ema.get(follower, phase_error_frames))
            except (TypeError, ValueError):
                previous_ema = phase_error_frames
            smoothed_error_frames = (
                (1.0 - STEREO_PHASE_EMA_ALPHA) * previous_ema
                + STEREO_PHASE_EMA_ALPHA * phase_error_frames
            )
            phase_ema[follower] = smoothed_error_frames
            if abs(smoothed_error_frames) < STEREO_ADJUST_THRESHOLD_FRAMES:
                phase_directions[follower] = 0
                phase_stable_samples[follower] = 0
                continue
            direction = 1 if smoothed_error_frames > 0 else -1
            previous_direction = _as_int(phase_directions.get(follower), 0)
            stable_samples = (
                _as_int(phase_stable_samples.get(follower), 0) + 1
                if direction == previous_direction
                else 1
            )
            phase_directions[follower] = direction
            phase_stable_samples[follower] = stable_samples
            if stable_samples < STEREO_PHASE_STABLE_SAMPLES:
                continue
            correction = int(round(smoothed_error_frames))
            corrections[follower] = max(
                -STEREO_ADJUST_MAX_FRAMES,
                min(STEREO_ADJUST_MAX_FRAMES, correction),
            )
            phase_errors[follower] = smoothed_error_frames
            raw_phase_errors[follower] = phase_error_frames
        if sampled_phase:
            session["last_phase_sample_server_us"] = now_us
        if not corrections:
            return

        async def _adjust(follower: str, correction: int) -> tuple[str, int, Dict[str, Any]]:
            row = _clients.get(follower) if isinstance(_clients.get(follower), dict) else {}
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            supports_slew = bool(_capabilities(_message_payload(hello)).get("media_rate_slew"))
            result = await send_request(
                follower,
                "media.session.adjust",
                {
                    "session_id": _text(session.get("session_id")),
                    "group_id": group_id,
                    "correction_frames": correction,
                    "mode": "slew" if supports_slew else "legacy",
                    "settle_ms": STEREO_ADJUST_SETTLE_MS if supports_slew else 0,
                    "reference_selector": reference,
                },
                timeout_s=2.0,
            )
            return follower, correction, result

        results = await asyncio.gather(
            *(_adjust(selector, correction) for selector, correction in corrections.items()),
            return_exceptions=True,
        )
        applied = {
            selector: correction
            for row in results
            if isinstance(row, tuple) and len(row) == 3
            for selector, correction, result in [row]
            if _as_bool(result.get("ok"), False)
        }
        if applied:
            session["last_adjust_server_us"] = now_us
            session["last_correction_frames"] = applied
            session["last_phase_error_frames"] = {
                selector: phase_errors[selector] for selector in applied if selector in phase_errors
            }
            session["last_raw_phase_error_frames"] = {
                selector: raw_phase_errors[selector]
                for selector in applied
                if selector in raw_phase_errors
            }
    finally:
        _stereo_adjust_tasks.pop(group_id, None)


def _record_stereo_playhead(selector: str, payload: Dict[str, Any]) -> None:
    group_id = _text(payload.get("group_id"))
    session = _stereo_sessions.get(group_id)
    if not group_id or not isinstance(session, dict):
        return
    if selector not in set(_session_members(session)):
        return
    playheads = session.setdefault("playheads", {})
    if not isinstance(playheads, dict):
        playheads = {}
        session["playheads"] = playheads
    received_server_us = _monotonic_us()
    playheads[selector] = {**dict(payload), "received_server_us": received_server_us}
    learning_samples = session.setdefault("latency_learning_samples", {})
    observed_latencies = session.setdefault("observed_render_latency_frames", {})
    actual_starts = session.get("actual_starts_us") if isinstance(session.get("actual_starts_us"), dict) else {}
    start_positions = session.get("start_position_frames") if isinstance(session.get("start_position_frames"), dict) else {}
    learned_sample_count = (
        _as_int(learning_samples.get(selector), 0)
        if isinstance(learning_samples, dict)
        else 0
    )
    actual_start_us = _as_int(actual_starts.get(selector), 0)
    satellite_time_us = _as_int(payload.get("satellite_time_us"), 0)
    sample_rate = max(1, _as_int(payload.get("sample_rate_hz"), 48000))
    if (
        _as_bool(session.get("use_rendered_clock"), False)
        and isinstance(learning_samples, dict)
        and isinstance(observed_latencies, dict)
        and learned_sample_count < MEDIA_RENDER_LATENCY_LEARN_SAMPLES
        and not _as_bool(payload.get("rebuffering"), False)
        and _as_int(session.get("last_adjust_server_us"), 0) <= 0
        and actual_start_us > 0
        and satellite_time_us > actual_start_us
        and "rendered_frames" in payload
    ):
        elapsed_frames = int(
            round((satellite_time_us - actual_start_us) * sample_rate / 1_000_000.0)
        )
        rendered_elapsed_frames = max(
            0,
            _as_int(payload.get("rendered_frames"), 0)
            - _as_int(start_positions.get(selector), 0),
        )
        observed_frames = elapsed_frames - rendered_elapsed_frames
        if 0 < observed_frames <= MEDIA_RENDER_LATENCY_MAX_FRAMES:
            previous_observed = _as_int(observed_latencies.get(selector), observed_frames)
            smoothed_observed = observed_frames if learned_sample_count <= 0 else int(
                round(
                    ((1.0 - MEDIA_RENDER_LATENCY_EMA_ALPHA) * previous_observed)
                    + (MEDIA_RENDER_LATENCY_EMA_ALPHA * observed_frames)
                )
            )
            observed_latencies[selector] = smoothed_observed
            learning_samples[selector] = learned_sample_count + 1
            _record_media_render_latency(selector, smoothed_observed)
    health_rows = session.setdefault("playhead_health", {})
    if not isinstance(health_rows, dict):
        health_rows = {}
        session["playhead_health"] = health_rows
    previous = health_rows.get(selector) if isinstance(health_rows.get(selector), dict) else {}
    current_health = {
        "rebuffering": _as_bool(payload.get("rebuffering"), False),
        "underrun_events": max(0, _as_int(payload.get("underrun_events"), 0)),
        "overlay_underrun_events": max(
            0,
            _as_int(payload.get("overlay_underrun_events"), 0),
        ),
        "background_underrun_events": max(
            0,
            _as_int(payload.get("background_underrun_events"), 0),
        ),
        "foreground_underrun_events": max(
            0,
            _as_int(payload.get("foreground_underrun_events"), 0),
        ),
        "rejoin_count": max(0, _as_int(payload.get("rejoin_count"), 0)),
        "rejoin_frames": max(0, _as_int(payload.get("rejoin_frames"), 0)),
        "correction_frames": _as_int(payload.get("correction_frames"), 0),
        "buffered_frames": max(0, _as_int(payload.get("buffered_frames"), 0)),
        "output_latency_frames": max(
            0,
            _as_int(
                payload.get("output_latency_frames"),
                (observed_latencies.get(selector) or 0)
                if isinstance(observed_latencies, dict)
                else 0,
            ),
        ),
    }
    health_rows[selector] = current_health
    pending_rejoin = session.setdefault("pending_rejoin_realign", {})
    if not isinstance(pending_rejoin, dict):
        pending_rejoin = {}
        session["pending_rejoin_realign"] = pending_rejoin

    was_rebuffering = _as_bool(previous.get("rebuffering"), False)
    is_rebuffering = current_health["rebuffering"]
    rejoin_count_advanced = current_health["rejoin_count"] > _as_int(
        previous.get("rejoin_count"),
        0,
    )
    rejoin_frames_advanced = (
        current_health["rejoin_frames"] >= STEREO_REJOIN_REALIGN_THRESHOLD_FRAMES
        and current_health["rejoin_frames"]
        > _as_int(previous.get("rejoin_frames"), 0)
    )
    inferred_rejoin = (
        (was_rebuffering and not is_rebuffering)
        or rejoin_frames_advanced
    )
    if rejoin_count_advanced or inferred_rejoin:
        pending_rejoin[selector] = max(
            1,
            current_health["rejoin_count"],
            current_health["rejoin_frames"],
        )
    health_changed = (
        current_health["rebuffering"] != was_rebuffering
        or current_health["underrun_events"] > _as_int(previous.get("underrun_events"), 0)
        or current_health["rejoin_count"] > _as_int(previous.get("rejoin_count"), 0)
    )
    if health_changed:
        _vp().logger.warning(
            "[native-media] playback recovery selector=%s group=%s buffered_frames=%d "
            "rebuffering=%s underruns=%d background_underruns=%d "
            "foreground_underruns=%d overlay_window_underruns=%d rejoins=%d "
            "rejoin_frames=%d correction_frames=%d",
            selector,
            group_id,
            current_health["buffered_frames"],
            current_health["rebuffering"],
            current_health["underrun_events"],
            current_health["background_underrun_events"],
            current_health["foreground_underrun_events"],
            current_health["overlay_underrun_events"],
            current_health["rejoin_count"],
            current_health["rejoin_frames"],
            current_health["correction_frames"],
        )
    # Render-clock sessions follow Tater's audible timeline even when AirPlay is
    # the only other destination. Source-clock compatibility sessions still
    # need a second native playhead because they compare members to each other.
    if (
        len(_session_members(session)) < 2
        and not _as_bool(session.get("use_rendered_clock"), False)
    ):
        return
    task = _stereo_adjust_tasks.get(group_id)
    if isinstance(task, asyncio.Task) and not task.done():
        return
    _stereo_adjust_tasks[group_id] = asyncio.create_task(_adjust_stereo_session(group_id))


async def _realign_stereo_startup(group_id: str) -> None:
    """Jump late members onto the shared audible timeline after a missed start."""
    session = _stereo_sessions.get(group_id)
    if not isinstance(session, dict) or not _as_bool(
        session.get("startup_realign_supported"),
        False,
    ):
        return
    selectors = _session_members(session)
    actual_starts = (
        session.get("actual_starts_us")
        if isinstance(session.get("actual_starts_us"), dict)
        else {}
    )
    if not selectors or any(
        _as_int(actual_starts.get(selector), 0) <= 0 for selector in selectors
    ):
        return

    offsets = (
        session.get("clock_offsets_us")
        if isinstance(session.get("clock_offsets_us"), dict)
        else {}
    )
    latency_frames = (
        session.get("render_latency_frames")
        if isinstance(session.get("render_latency_frames"), dict)
        else {}
    )
    sample_rates = (
        session.get("render_sample_rates")
        if isinstance(session.get("render_sample_rates"), dict)
        else {}
    )
    member_delays = (
        session.get("member_delays_ms")
        if isinstance(session.get("member_delays_ms"), dict)
        else {}
    )
    normalized_audible_starts: Dict[str, int] = {}
    for selector in selectors:
        sample_rate = max(1, _as_int(sample_rates.get(selector), 48000))
        latency_us = int(
            round(
                max(0, _as_int(latency_frames.get(selector), 0))
                * 1_000_000.0
                / sample_rate
            )
        )
        normalized_audible_starts[selector] = (
            _as_int(actual_starts.get(selector), 0)
            - _as_int(offsets.get(selector), 0)
            + latency_us
            - (_as_int(member_delays.get(selector), 0) * 1000)
        )

    reference = min(
        selectors,
        key=lambda selector: normalized_audible_starts[selector],
    )
    reference_start_us = normalized_audible_starts[reference]
    corrections: Dict[str, int] = {}
    for selector in selectors:
        late_us = normalized_audible_starts[selector] - reference_start_us
        if late_us < STEREO_STARTUP_REALIGN_THRESHOLD_US:
            continue
        capped_late_us = min(STEREO_STARTUP_REALIGN_MAX_US, late_us)
        sample_rate = max(1, _as_int(sample_rates.get(selector), 48000))
        corrections[selector] = int(
            round(capped_late_us * sample_rate / 1_000_000.0)
        )
    if not corrections:
        session["startup_realign_applied"] = False
        session["startup_spread_us"] = (
            max(normalized_audible_starts.values()) - reference_start_us
        )
        return

    async def _jump(
        selector: str,
        correction_frames: int,
    ) -> tuple[str, int, Dict[str, Any]]:
        result = await send_request(
            selector,
            "media.session.adjust",
            {
                "session_id": _text(session.get("session_id")),
                "group_id": group_id,
                "correction_frames": correction_frames,
                "mode": "jump",
                "settle_ms": 0,
                "reference_selector": reference,
                "reason": "startup_realign",
            },
            timeout_s=2.0,
        )
        return selector, correction_frames, result

    results = await asyncio.gather(
        *(_jump(selector, correction) for selector, correction in corrections.items()),
        return_exceptions=True,
    )
    current = _stereo_sessions.get(group_id)
    if current is not session:
        return
    applied = {
        selector: correction
        for row in results
        if isinstance(row, tuple) and len(row) == 3
        for selector, correction, result in [row]
        if _as_bool(result.get("ok"), False)
    }
    session["startup_spread_us"] = (
        max(normalized_audible_starts.values()) - reference_start_us
    )
    session["startup_realign_frames"] = applied
    session["startup_realign_applied"] = bool(applied)
    if applied:
        _vp().logger.warning(
            "[native-media] corrected late synchronized start group=%s reference=%s "
            "spread_ms=%.1f corrections=%s",
            group_id,
            reference,
            session["startup_spread_us"] / 1000.0,
            ",".join(f"{selector}:{frames}" for selector, frames in applied.items()),
        )


def _record_stereo_started(selector: str, payload: Dict[str, Any]) -> None:
    group_id = _text(payload.get("group_id"))
    session = _stereo_sessions.get(group_id)
    if not group_id or not isinstance(session, dict) or selector not in set(_session_members(session)):
        return
    actual_starts = session.setdefault("actual_starts_us", {})
    if isinstance(actual_starts, dict):
        actual_starts[selector] = _as_int(payload.get("actual_start_us"), 0)
        selectors = _session_members(session)
        ready = bool(selectors) and all(
            _as_int(actual_starts.get(member), 0) > 0 for member in selectors
        )
        if (
            ready
            and _as_bool(session.get("startup_realign_supported"), False)
            and not _as_bool(session.get("startup_realign_scheduled"), False)
        ):
            session["startup_realign_scheduled"] = True
            asyncio.create_task(_realign_stereo_startup(group_id))


def _record_stereo_finished(selector: str, payload: Dict[str, Any]) -> None:
    session_id = _text(payload.get("session_id"))
    for group_id, session in list(_stereo_sessions.items()):
        if not isinstance(session, dict) or _text(session.get("session_id")) != session_id:
            continue
        finished = session.setdefault("finished_selectors", [])
        if not isinstance(finished, list):
            finished = []
            session["finished_selectors"] = finished
        if selector not in finished:
            finished.append(selector)
        finished_ok = session.setdefault("finished_ok", {})
        if not isinstance(finished_ok, dict):
            finished_ok = {}
            session["finished_ok"] = finished_ok
        finished_ok[selector] = _as_bool(payload.get("ok"), False)
        members = set(_session_members(session))
        if members and members.issubset(set(finished)):
            completion_future = session.get("completion_future")
            completion = {
                "ok": all(_as_bool(finished_ok.get(member), False) for member in members),
                "members": sorted(members),
                "session_id": session_id,
                "group_id": group_id,
            }
            if isinstance(completion_future, asyncio.Future) and not completion_future.done():
                completion_future.set_result(completion)
            overlay_future = session.get("overlay_completion_future")
            if isinstance(overlay_future, asyncio.Future) and not overlay_future.done():
                overlay_future.set_result(
                    {
                        "ok": False,
                        "members": sorted(_overlay_session_members(session)),
                        "overlay_id": _text(session.get("active_overlay_id")),
                        "group_id": group_id,
                        "error": "The stereo media session ended before its reply overlay completed.",
                    }
                )
            _stereo_sessions.pop(group_id, None)
            task = _stereo_adjust_tasks.pop(group_id, None)
            if isinstance(task, asyncio.Task) and not task.done():
                task.cancel()


def _record_stereo_overlay_finished(selector: str, payload: Dict[str, Any]) -> None:
    overlay_id = _text(payload.get("overlay_id"))
    if not overlay_id:
        return
    for session in list(_stereo_sessions.values()):
        if not isinstance(session, dict) or _text(
            session.get("active_overlay_id") or session.get("stop_on_overlay_id")
        ) != overlay_id:
            continue
        members = set(_overlay_session_members(session))
        if selector not in members:
            continue
        finished = session.setdefault("overlay_finished_selectors", [])
        if not isinstance(finished, list):
            finished = []
            session["overlay_finished_selectors"] = finished
        if selector not in finished:
            finished.append(selector)
        finished_ok = session.setdefault("overlay_finished_ok", {})
        if not isinstance(finished_ok, dict):
            finished_ok = {}
            session["overlay_finished_ok"] = finished_ok
        finished_ok[selector] = _as_bool(payload.get("ok"), False)
        if members and members.issubset(set(finished)):
            completion = {
                "ok": all(_as_bool(finished_ok.get(member), False) for member in members),
                "members": sorted(members),
                "overlay_id": overlay_id,
                "group_id": _text(session.get("group_id")),
            }
            completion_future = session.get("overlay_completion_future")
            if isinstance(completion_future, asyncio.Future) and not completion_future.done():
                completion_future.set_result(completion)
            should_stop_media = _as_bool(
                session.get("overlay_stop_media_when_finished"),
                False,
            )
            if should_stop_media and not _as_bool(session.get("stop_requested"), False):
                session["stop_requested"] = True
                asyncio.create_task(
                    _stop_stereo_members(
                        sorted(members),
                        session_id=_text(session.get("session_id")),
                    )
                )
            session["active_overlay_id"] = ""
            session["overlay_target_selectors"] = []
            session["overlay_completion_future"] = None
            session["overlay_stop_media_when_finished"] = False
            session["stop_on_overlay_id"] = ""


async def push_live_settings(selector: str = "") -> Dict[str, Any]:
    token = _canonical_selector(selector)
    response_board = ""
    response_capabilities: Dict[str, Any] = {}
    pushed: list[str] = []
    async with _clients_lock:
        targets = {token: _clients.get(token)} if token else dict(_clients)
        if token and isinstance(targets.get(token), dict):
            hello = targets[token].get("hello") if isinstance(targets[token].get("hello"), dict) else {}
            response_payload = _message_payload(hello)
            response_board = _text(response_payload.get("board"))
            response_capabilities = _capabilities(response_payload)
        for target_selector, row in targets.items():
            if not isinstance(row, dict) or not bool(row.get("connected")):
                continue
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            payload = _message_payload(hello)
            board = _text(payload.get("board"))
            queue = row.get("queue")
            if not isinstance(queue, asyncio.Queue):
                continue
            capabilities = _capabilities(payload)
            queued = _envelope(
                "settings",
                _firmware_settings_payload(
                    str(target_selector),
                    board=board,
                    capabilities=capabilities,
                ),
            )
            _queue_command(queue, queued)
            from . import native_bluetooth

            native_bluetooth.configure(str(target_selector), queued["payload"].get("ble_continuous_scan") is True)
            pushed.append(str(target_selector))
    settings = _live_settings_payload(
        token,
        board=response_board,
        capabilities=response_capabilities or None,
    )
    firmware_settings = _firmware_settings_payload(
        token,
        board=response_board,
        capabilities=response_capabilities,
    )
    return {"ok": True, "settings": settings, "firmware_settings": firmware_settings, "pushed": pushed, "count": len(pushed)}


async def push_stereo_pair_settings(selectors: list[str]) -> Dict[str, Any]:
    members: list[str] = []
    for raw_selector in list(selectors or []):
        selector = _canonical_selector(raw_selector)
        if selector.startswith("native:") and selector not in members:
            members.append(selector)
    results = [await push_live_settings(selector) for selector in members]
    pushed = sorted(
        {
            pushed_selector
            for result in results
            for pushed_selector in list(result.get("pushed") or [])
        }
    )
    return {
        "ok": True,
        "members": members,
        "pushed": pushed,
        "count": len(pushed),
    }


async def save_live_settings(
    values: Dict[str, Any],
    *,
    selector: str = "",
    wake_family: str = "",
    push: bool = True,
) -> Dict[str, Any]:
    from . import native_live_settings

    token = _canonical_selector(selector)
    board = ""
    async with _clients_lock:
        row = _clients.get(token) if token else {}
        hello = row.get("hello") if isinstance(row, dict) and isinstance(row.get("hello"), dict) else {}
        board = _text(_message_payload(hello).get("board"))
    if token and not board:
        board = _saved_board_for_selector(token)
    if wake_family:
        if token:
            raise ValueError("Wake-family settings cannot be saved as a device override.")
        result = (
            native_live_settings.save_shared_wake_settings(values or {})
            if wake_family == "shared"
            else native_live_settings.save_wake_family_settings(wake_family, values or {})
        )
    else:
        result = native_live_settings.save_settings(values or {}, selector=token, board=board)
    push_result = (
        await push_live_settings(token)
        if push
        else {"ok": True, "pushed": [], "count": 0, "deferred": True}
    )
    result["push"] = push_result
    _notify_state_change("settings", token)
    return result


async def _record_client(
    selector: str,
    websocket: WebSocket,
    hello: Dict[str, Any],
    auth: Optional[Dict[str, Any]] = None,
    *,
    send_binary: Optional[Callable[[bytes], Any]] = None,
) -> asyncio.Queue:
    _cancel_media_disconnect_abort(selector)
    payload = _message_payload(hello)
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    voice_bridge = _NativeVoicePipelineBridge(selector, queue)
    now_ts = _now()
    client_host = getattr(websocket.client, "host", "") if websocket.client is not None else ""
    row = {
        "selector": selector,
        "name": _device_name_from_hello(payload, selector),
        "client_host": _text(client_host),
        "websocket": websocket,
        "send_binary": send_binary,
        "queue": queue,
        "voice_bridge": voice_bridge,
        "hello": hello,
        "auth": {
            "mode": _text((auth or {}).get("mode")) or "open",
            "pairing_id": _text((auth or {}).get("pairing_id")),
        },
        "connected": True,
        "connected_ts": now_ts,
        "last_seen_ts": now_ts,
        "last_message_type": "hello",
        "last_status": {},
        "last_settings_result": {},
        "media_session": {"active": False},
        "audio_overlay": {"active": False},
        "logs": deque(maxlen=MAX_LOG_ROWS),
        "log_seq": 0,
        "binary_frames": 0,
        "binary_bytes": 0,
        "wake_verifier_count": 0,
        "wake_verifier_rejections": 0,
        "wake_verifier_last": {},
        "pending_requests": {},
    }
    _upsert_registry_from_hello(selector, payload, connected=True)
    aliases = _load_selector_aliases()
    async with _clients_lock:
        for old_selector, canonical in aliases.items():
            if canonical == selector and old_selector != selector:
                _clients.pop(old_selector, None)
        previous = _clients.get(selector)
        if isinstance(previous, dict):
            previous_logs = previous.get("logs")
            if isinstance(previous_logs, deque):
                # OTA completion is reported immediately before the satellite
                # reboots. Keep the connection log ring across that reconnect
                # so firmware polling cannot lose the final status message.
                row["logs"] = deque(previous_logs, maxlen=MAX_LOG_ROWS)
                row["log_seq"] = int(previous.get("log_seq") or 0)
            row["last_disconnect_ts"] = float(previous.get("last_disconnect_ts") or 0.0)
        _clients[selector] = row
    _notify_state_change("connected", selector)
    return queue


async def reset_wake_verifier_runtime_stats() -> Dict[str, Any]:
    cleared = 0
    async with _clients_lock:
        for row in _clients.values():
            if not isinstance(row, dict):
                continue
            row["wake_verifier_count"] = 0
            row["wake_verifier_rejections"] = 0
            row["wake_verifier_last"] = {}
            cleared += 1
    _notify_state_change("wake_verifier_stats_reset", "")
    return {"ok": True, "cleared_clients": cleared}


async def _voice_bridge(selector: str) -> Optional[_NativeVoicePipelineBridge]:
    async with _clients_lock:
        row = _clients.get(selector)
        bridge = row.get("voice_bridge") if isinstance(row, dict) else None
    return bridge if isinstance(bridge, _NativeVoicePipelineBridge) else None


async def _voice_bridge_for_websocket(selector: str, websocket: WebSocket) -> Optional[_NativeVoicePipelineBridge]:
    async with _clients_lock:
        row = _clients.get(selector)
        if not isinstance(row, dict) or row.get("websocket") is not websocket:
            return None
        bridge = row.get("voice_bridge")
    return bridge if isinstance(bridge, _NativeVoicePipelineBridge) else None


async def _mark_disconnected(selector: str, reason: str, *, websocket: Optional[WebSocket] = None) -> bool:
    hello_payload: Dict[str, Any] = {}
    pending_futures: list[asyncio.Future] = []
    connection_changed = False
    async with _clients_lock:
        row = _clients.get(selector)
        if isinstance(row, dict):
            if websocket is not None and row.get("websocket") is not websocket:
                return False
            connection_changed = bool(row.get("connected"))
            row.pop("wake_audio_assembler", None)
            row["connected"] = False
            row["last_disconnect_ts"] = _now()
            row["last_error"] = reason
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            hello_payload = _message_payload(hello)
            pending = row.get("pending_requests")
            if isinstance(pending, dict):
                pending_futures = [
                    future
                    for future in pending.values()
                    if isinstance(future, asyncio.Future) and not future.done()
                ]
                pending.clear()
    for future in pending_futures:
        future.set_exception(RuntimeError(f"Native satellite disconnected: {selector}"))
    if connection_changed:
        from . import native_bluetooth

        native_bluetooth.disconnected(selector)
        _schedule_media_disconnect_abort(selector, reason=reason)
    if hello_payload:
        _upsert_registry_from_hello(selector, hello_payload, connected=False)
    if connection_changed:
        _notify_state_change("disconnected", selector)
    return bool(hello_payload)


async def _cancel_websocket_tasks(tasks: Any, *, selector: str, label: str) -> None:
    active = [task for task in tuple(tasks or ()) if isinstance(task, asyncio.Task) and not task.done()]
    for task in active:
        task.cancel()
    if not active:
        return
    done, pending = await asyncio.wait(
        active,
        timeout=NATIVE_WEBSOCKET_TASK_CANCEL_TIMEOUT_S,
    )
    for task in done:
        with contextlib.suppress(asyncio.CancelledError, Exception):
            task.result()
    if pending:
        _vp().logger.warning(
            "[native-satellite] websocket %s cleanup timed out selector=%s pending=%s",
            label,
            selector or "-",
            len(pending),
        )


async def _record_client_activity(
    selector: str,
    websocket: WebSocket,
    *,
    recover: bool = True,
) -> bool:
    """Fresh traffic on the current socket can recover a heartbeat-only timeout."""
    recovered = False
    hello_payload: Dict[str, Any] = {}
    async with _clients_lock:
        row = _clients.get(selector)
        if not isinstance(row, dict) or row.get("websocket") is not websocket:
            return False
        assembler = row.get("wake_audio_assembler")
        if assembler is not None:
            assembler.expire()
        row["last_seen_ts"] = _now()
        if recover and not row.get("connected") and row.get("last_error") == "stale heartbeat":
            row["connected"] = True
            row["last_error"] = ""
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            hello_payload = _message_payload(hello)
            recovered = True
    if recovered:
        _cancel_media_disconnect_abort(selector)
        if hello_payload:
            _upsert_registry_from_hello(selector, hello_payload, connected=True)
        _notify_state_change("connected", selector)
        _vp().logger.info("[native-satellite] heartbeat resumed selector=%s", selector)
    return True


async def _handle_text_message(
    selector: str,
    message: Dict[str, Any],
    *,
    websocket: Optional[WebSocket] = None,
) -> Optional[Dict[str, Any]]:
    msg_type = _message_type(message)
    payload = _message_payload(message)
    reply_to = _text(payload.get("reply_to")) if msg_type.endswith(".result") else ""
    setup_state_seen = msg_type == "status" and _is_setup_state(payload)
    if websocket is not None and not await _record_client_activity(
        selector, websocket, recover=not setup_state_seen
    ):
        return None
    setup_connection_changed = False
    hello_payload: Dict[str, Any] = {}
    response_future: Optional[asyncio.Future] = None
    reported_volume: Any = None
    reported_volume_changed = False
    reported_volume_board = ""
    reported_text_style: Any = None
    reported_text_style_board = ""
    reported_equalizer: Dict[str, Any] | None = None
    reported_equalizer_board = ""
    reported_activation: Dict[str, Any] = {}
    reported_activation_board = ""
    reported_activation_caps: Dict[str, Any] = {}
    settings_result_changed = False
    identity_payload: Optional[Dict[str, Any]] = None
    ble_metadata: Optional[Dict[str, Any]] = None
    ble_owner: Optional[Dict[str, Any]] = None
    async with _clients_lock:
        row = _clients.get(selector)
        if not isinstance(row, dict):
            return None
        if websocket is not None and row.get("websocket") is not websocket:
            return None
        row["last_seen_ts"] = _now()
        row["last_message_type"] = msg_type
        if msg_type == "identity.result" and payload.get("ok") is True:
            from .satellite_identity import identity_text

            try:
                name = identity_text(payload.get("device_name"), required=True)
                room = identity_text(payload.get("room"), required=False)
            except ValueError:
                pass
            else:
                hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
                # Keep the live hello object shared by display/event tasks.
                identity_payload = _message_payload(hello)
                identity_payload.update(device_name=name, room=room, room_name=room, area_name=room)
                hello["payload"] = identity_payload
                row["hello"] = hello
                row["name"] = name
        if msg_type in {"status", "settings.changed"}:
            reported_settings = (
                payload.get("settings")
                if isinstance(payload.get("settings"), dict)
                else payload
            )
            if not payload.get("error") and payload.get("ok") is not False:
                hello_values = _message_payload(row.get("hello") or {})
                reported_activation = {
                    key: reported_settings[key]
                    for key in ("activation_mode",) if key in reported_settings
                }
                reported_activation_board = _text(hello_values.get("board"))
                reported_activation_caps = hello_values.get("capabilities") or {}
            if msg_type == "settings.changed":
                settings_error = _text(payload.get("error"))
                settings_ok = _as_bool(payload.get("ok"), not bool(settings_error))
                if settings_ok and not settings_error and "eq_preset" in reported_settings:
                    hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
                    hello_values = _message_payload(hello)
                    capabilities = hello_values.get("capabilities") or {}
                    if isinstance(capabilities, dict) and capabilities.get("eq_presets") is True:
                        reported_equalizer = dict(reported_settings)
                        reported_equalizer_board = _text(hello_values.get("board"))
                if settings_ok and not settings_error and "screen_text_style" in reported_settings:
                    hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
                    hello_values = _message_payload(hello)
                    capabilities = hello_values.get("capabilities") or {}
                    if isinstance(capabilities, dict) and capabilities.get("screen_text_style") is True:
                        reported_text_style = reported_settings["screen_text_style"]
                        reported_text_style_board = _text(hello_values.get("board"))
                # Physical controls also report small settings.changed deltas.
                # Only a full live-settings acknowledgement (wake_word is
                # always present) or a failure should replace this diagnostic.
                if settings_error or "wake_word" in reported_settings:
                    row["last_settings_result"] = {
                        "ok": settings_ok,
                        "error": settings_error,
                        "ts": _now(),
                    }
                    settings_result_changed = True
            if "volume_percent" in reported_settings:
                reported_volume = reported_settings.get("volume_percent")
                reported_volume_changed = (
                    row.get("reported_volume_percent") != reported_volume
                )
                row["reported_volume_percent"] = reported_volume
                hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
                reported_volume_board = _text(_message_payload(hello).get("board"))
        if msg_type == "status":
            row["last_status"] = payload
            if setup_state_seen:
                setup_connection_changed = bool(row.get("connected"))
                row["connected"] = False
                row["last_disconnect_ts"] = _now()
                row["last_error"] = f"setup state: {_status_state(payload)}"
                hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
                hello_payload = _message_payload(hello)
        elif msg_type == "media.session.started":
            row["media_session"] = {
                "active": True,
                "session_id": _text(payload.get("session_id")),
                "group_id": _text(payload.get("group_id")),
                "channel": _text(payload.get("channel")) or "stereo",
                "sample_rate_hz": _as_int(payload.get("sample_rate_hz"), 48000),
                "scheduled_start_us": _as_int(payload.get("scheduled_start_us"), 0),
                "actual_start_us": _as_int(payload.get("actual_start_us"), 0),
                "late_by_us": _as_int(payload.get("late_by_us"), 0),
                "started_ts": _now(),
            }
            _record_stereo_started(selector, payload)
        elif msg_type == "media.session.playhead":
            previous = row.get("media_session") if isinstance(row.get("media_session"), dict) else {}
            row["media_session"] = {
                **previous,
                "active": True,
                "session_id": _text(payload.get("session_id") or previous.get("session_id")),
                "group_id": _text(payload.get("group_id") or previous.get("group_id")),
                "channel": _text(payload.get("channel") or previous.get("channel")) or "stereo",
                "playhead": dict(payload),
                "playhead_ts": _now(),
            }
            _record_stereo_playhead(selector, payload)
        elif msg_type == "media.session.finished":
            previous = row.get("media_session") if isinstance(row.get("media_session"), dict) else {}
            row["media_session"] = {
                **previous,
                "active": False,
                "session_id": _text(payload.get("session_id") or previous.get("session_id")),
                "ok": _as_bool(payload.get("ok"), False),
                "finished_ts": _now(),
            }
            row["audio_overlay"] = {"active": False}
            _record_stereo_finished(selector, payload)
        elif msg_type == "audio.overlay.started":
            row["audio_overlay"] = {
                "active": True,
                "overlay_id": _text(payload.get("overlay_id")),
                "started_ts": _now(),
            }
        elif msg_type == "audio.overlay.finished":
            previous = row.get("audio_overlay") if isinstance(row.get("audio_overlay"), dict) else {}
            row["audio_overlay"] = {
                **previous,
                "active": False,
                "overlay_id": _text(payload.get("overlay_id") or previous.get("overlay_id")),
                "ok": _as_bool(payload.get("ok"), False),
                "finished_ts": _now(),
            }
            _record_stereo_overlay_finished(selector, payload)
        elif msg_type == "ble.advertisements":
            hello = row.get("hello") if isinstance(row.get("hello"), dict) else {}
            ble_hello = _message_payload(hello)
            ble_owner = row
            # BLE metadata is not a setup/disconnect transition. Reusing
            # hello_payload here marked the registry offline and performed
            # synchronous Redis/disk I/O on every advertisement batch.
            ble_metadata = {
                "device_id": _text(ble_hello.get("device_id")),
                "device_name": _device_name_from_hello(ble_hello, selector),
                "board": _text(ble_hello.get("board")),
                "room": _text(ble_hello.get("room") or ble_hello.get("area_name") or ble_hello.get("room_name")),
            }
        elif msg_type in {"log", "ota.status"}:
            logs_deque = row.get("logs")
            if isinstance(logs_deque, deque):
                row["log_seq"] = int(row.get("log_seq") or 0) + 1
                level = _text(payload.get("level") or "info")
                message = _text(payload.get("message"))
                if msg_type == "ota.status":
                    status_text = _text(payload.get("status"))
                    progress = _as_int(payload.get("progress"), -1)
                    level = "error" if status_text == "error" else "info"
                    if not message:
                        if progress >= 0:
                            message = f"OTA {status_text or 'status'}: {progress}%"
                        else:
                            message = f"OTA {status_text or 'status'}"
                logs_deque.append(
                    {
                        "seq": row["log_seq"],
                        "ts": _now(),
                        "level": level,
                        "message": message,
                        "type": msg_type,
                        "payload": payload,
                    }
                )
        if reply_to:
            pending = row.get("pending_requests")
            if isinstance(pending, dict):
                candidate = pending.pop(reply_to, None)
                if isinstance(candidate, asyncio.Future):
                    response_future = candidate
    if identity_payload is not None:
        await asyncio.to_thread(_upsert_registry_from_hello, selector, identity_payload, connected=True)
        _notify_state_change("identity", selector)
    if response_future is not None and not response_future.done():
        response_future.set_result(payload)
        return None
    if msg_type == "ble.gatt.event":
        from . import native_bluetooth

        native_bluetooth.ingest_event(selector, payload)
    if ble_metadata is not None:
        from . import native_bluetooth

        ble_result = await asyncio.to_thread(
            native_bluetooth.ingest_advertisements, selector, payload, metadata=ble_metadata
        )
        async with _clients_lock:
            current = _clients.get(selector)
            if current is ble_owner and (websocket is None or current.get("websocket") is websocket):
                current["ble"] = ble_result
        return None
    if hello_payload:
        _upsert_registry_from_hello(selector, hello_payload, connected=False)
    if setup_connection_changed:
        _notify_state_change("disconnected", selector)
    if reported_volume_changed:
        from . import native_live_settings

        if native_live_settings.adopt_reported_device_volume(
            reported_volume,
            selector=selector,
            board=reported_volume_board,
        ):
            _notify_state_change("settings", selector)
    if settings_result_changed:
        _notify_state_change("settings_result", selector)
    if reported_activation:
        from . import native_live_settings

        if await asyncio.to_thread(
            native_live_settings.adopt_reported_device_activation,
            reported_activation, selector=selector, board=reported_activation_board,
            capabilities=reported_activation_caps,
        ):
            _notify_state_change("settings", selector)
    if reported_text_style is not None:
        from . import native_live_settings

        if await asyncio.to_thread(
            native_live_settings.adopt_reported_device_text_style,
            reported_text_style,
            selector=selector,
            board=reported_text_style_board,
        ):
            _notify_state_change("settings", selector)
    if reported_equalizer is not None:
        from . import native_live_settings

        if await asyncio.to_thread(
            native_live_settings.adopt_reported_device_equalizer,
            reported_equalizer,
            selector=selector,
            board=reported_equalizer_board,
        ):
            _notify_state_change("settings", selector)
    if msg_type == "camera.stream.ended":
        await _native_camera_source_ended(selector)
        return None
    if msg_type == "ambient.observation.request":
        from . import reachy_ambient

        result = reachy_ambient.schedule(selector, payload)
        return _envelope(
            "ambient.observation.ack",
            result,
            message_id=_text(message.get("id")),
        )
    if msg_type == "music.reaction.request":
        from . import reachy_music

        result = reachy_music.schedule(selector, payload)
        return _envelope(
            "music.reaction.ack",
            result,
            message_id=_text(message.get("id")),
        )
    if msg_type == "display.climate.action":
        from . import display_climate

        preferred_room = ""
        async with _clients_lock:
            client = _clients.get(selector)
            hello = client.get("hello") if isinstance(client, dict) and isinstance(client.get("hello"), dict) else {}
            preferred_room = _text(_message_payload(hello).get("room"))
        result = await asyncio.to_thread(
            display_climate.run_climate_action,
            payload,
            selector=selector,
            preferred_room=preferred_room,
        )
        climate = await asyncio.to_thread(_screen_climate_payload, selector, preferred_room)
        climate = display_climate.apply_action_to_summary(climate, payload)
        await send_command(selector, "display.climate", climate)
        return _envelope(
            "display.climate.action.ack",
            result,
            message_id=_text(message.get("id")),
        )
    if msg_type == "display.cameras.open":
        directory = await asyncio.to_thread(_screen_camera_payload)
        await send_command(selector, "display.cameras", directory)
        return _envelope(
            "display.cameras.open.ack",
            {"ok": True},
            message_id=_text(message.get("id")),
        )
    if msg_type == "display.camera.select":
        camera_id = _text(payload.get("camera_id") or payload.get("id"))
        directory = await asyncio.to_thread(_screen_camera_payload, selected_id=camera_id, loading=True)
        if not _text(directory.get("selected_id")):
            raise KeyError("Camera is unavailable or no longer configured.")
        await _stop_screen_camera_stream(selector)
        await send_command(selector, "display.cameras", directory)
        selected = next(
            (
                row
                for row in list(directory.get("cameras") or [])
                if _text((row or {}).get("id")) == camera_id
            ),
            {},
        )
        prefer_stream = _as_bool(selected.get("stream"), False) and await client_has_capability(
            selector,
            "screen_camera_stream",
        )
        task = asyncio.create_task(_run_screen_camera_stream(selector, camera_id, prefer_stream=prefer_stream))
        _screen_camera_tasks[_canonical_selector(selector)] = task
        return _envelope(
            "display.camera.select.ack",
            {"ok": True, "camera_id": camera_id, "streaming": prefer_stream},
            message_id=_text(message.get("id")),
        )
    if msg_type == "display.camera.close":
        await _stop_screen_camera_stream(selector)
        await send_command(selector, "display.cameras", await asyncio.to_thread(_screen_camera_payload))
        return _envelope(
            "display.camera.close.ack",
            {"ok": True},
            message_id=_text(message.get("id")),
        )
    if msg_type in {
        "display.video.pause",
        "display.video.resume",
        "display.video.stop",
        "display.video.progress",
        "display.video.ended",
        "display.video.error",
    }:
        from . import display_video

        result = await display_video.handle_device_action(selector, msg_type, payload)
        return _envelope(
            f"{msg_type}.ack",
            result,
            message_id=_text(message.get("id")),
        )
    if msg_type.startswith("sat_chat."):
        from . import sat_chat

        result = await sat_chat.handle_device_message(selector, msg_type, payload)
        if result is not None:
            return _envelope(
                f"{msg_type}.ack",
                result,
                message_id=_text(message.get("id")),
            )
    if msg_type in {"voice.start", "audio.start"}:
        from . import reachy_ambient
        from . import reachy_music

        reachy_ambient.cancel(selector)
        reachy_music.cancel(selector)
        bridge = await _voice_bridge(selector)
        if bridge is None:
            raise RuntimeError(f"Native satellite voice bridge unavailable: {selector}")
        result = await bridge.voice_start(payload)
        return _envelope(
            "voice.start.ack",
            {"ok": result is not None, "result": result},
            message_id=_text(message.get("id")),
        )

    if msg_type == "voice.audio_boundary":
        kind = _lower(payload.get("kind"))
        version = _as_int(payload.get("version"), 0)
        if kind == "wake_preroll_end" and version >= 1:
            bridge = await _voice_bridge(selector)
            if bridge is not None:
                await bridge.wake_preroll_boundary()
        return None

    if msg_type in {"voice.stop", "audio.stop"}:
        bridge = await _voice_bridge(selector)
        if bridge is not None:
            await bridge.voice_stop(payload)
        return _envelope("voice.stop.ack", {"ok": True}, message_id=_text(message.get("id")))

    if msg_type in {
        "announcement.finished",
        "playback.finished",
        "tts.finished",
        "audio.overlay.finished",
    }:
        if not _as_bool(payload.get("ok"), True):
            logger.warning(
                "[native-satellite] playback failed selector=%s error=%s",
                selector,
                _text(payload.get("error")) or "unknown playback error",
            )
        bridge = await _voice_bridge(selector)
        if bridge is not None:
            await bridge.announcement_finished()
        if msg_type == "audio.overlay.finished":
            ack_type = "audio.overlay.finished.ack"
        else:
            ack_type = "announcement.finished.ack"
        return _envelope(ack_type, {"ok": True}, message_id=_text(message.get("id")))

    if msg_type == "timer.event":
        from . import native_timers

        result = await native_timers.handle_device_event(selector, payload)
        return _envelope("timer.event.ack", result, message_id=_text(message.get("id")))

    if msg_type == "ping":
        return _envelope("pong", {"ok": True}, message_id=_text(message.get("id")))

    return None


async def handle_websocket(websocket: WebSocket) -> None:
    bind_runtime_loop()
    await websocket.accept()

    selector = ""
    command_sender: Optional[asyncio.Task] = None
    screen_weather_sender: Optional[asyncio.Task] = None
    screen_climate_sender: Optional[asyncio.Task] = None
    screen_notification_sender: Optional[asyncio.Task] = None
    timezone_settings_sender: Optional[asyncio.Task] = None
    wake_verifier_tasks: set[asyncio.Task] = set()
    client_row: Optional[Dict[str, Any]] = None
    client_host = getattr(websocket.client, "host", "unknown") if websocket.client is not None else "unknown"
    send_lock = asyncio.Lock()
    egress: Dict[str, Any] = {}

    def observe_egress(kind: str, size: int, queued: float, acquired: float, finished: float) -> None:
        prefix = "binary" if kind == "binary" else "json"
        egress[f"{prefix}_frames"] = int(egress.get(f"{prefix}_frames") or 0) + 1
        egress[f"{prefix}_bytes"] = int(egress.get(f"{prefix}_bytes") or 0) + max(0, int(size))
        egress[f"{prefix}_maximum_lock_wait_ms"] = round(
            max(
                float(egress.get(f"{prefix}_maximum_lock_wait_ms") or 0.0),
                (acquired - queued) * 1000.0,
            ),
            3,
        )
        egress[f"{prefix}_maximum_write_ms"] = round(
            max(
                float(egress.get(f"{prefix}_maximum_write_ms") or 0.0),
                (finished - acquired) * 1000.0,
            ),
            3,
        )
        egress[f"{prefix}_maximum_total_ms"] = round(
            max(
                float(egress.get(f"{prefix}_maximum_total_ms") or 0.0),
                (finished - queued) * 1000.0,
            ),
            3,
        )

    async def send_json(message: Dict[str, Any]) -> None:
        queued = time.monotonic()
        async with send_lock:
            acquired = time.monotonic()
            await websocket.send_json(message)
            observe_egress("json", len(json.dumps(message, separators=(",", ":"))), queued, acquired, time.monotonic())

    async def send_binary_frame(data: bytes) -> None:
        queued = time.monotonic()
        async with send_lock:
            acquired = time.monotonic()
            await websocket.send_bytes(data)
            observe_egress("binary", len(data), queued, acquired, time.monotonic())

    try:
        first = await asyncio.wait_for(websocket.receive_text(), timeout=10.0)
        hello = _parse_json_text(first)
        if _message_type(hello) != "hello":
            _vp().logger.warning(
                "[native-satellite] rejected websocket from %s: first message was %s",
                getattr(websocket.client, "host", "unknown") if websocket.client is not None else "unknown",
                _message_type(hello) or "-",
            )
            await send_json(_envelope("error", {"ok": False, "error": "First message must be hello."}))
            await websocket.close(code=1002)
            return

        payload = _message_payload(hello)
        selector = _selector_from_hello(payload, websocket)
        auth = _authorize_websocket_hello(websocket, selector, payload)
        if not bool(auth.get("ok")):
            _vp().logger.warning(
                "[native-satellite] rejected websocket selector=%s device_id=%s host=%s token_present=%s reason=%s",
                selector,
                _text(payload.get("device_id") or payload.get("id")) or "-",
                getattr(websocket.client, "host", "unknown") if websocket.client is not None else "unknown",
                bool(_auth_token_from_websocket(websocket)),
                _text(auth.get("error")) or "Unauthorized.",
            )
            await send_json(_envelope("error", {"ok": False, "error": _text(auth.get("error")) or "Unauthorized."}))
            await websocket.close(code=1008)
            return

        # Finish the protocol handshake before registry and voice-pipeline
        # setup. Pairing credentials are delivered in this acknowledgement,
        # so delaying it can make a satellite's recovery watchdog close the
        # socket before the device has saved its permanent token.
        controller_capabilities = {
            "settings": True,
            "state": True,
            "led": True,
            "play_url": True,
            "voice_stream": True,
            "pcm_binary": True,
            "timers": True,
            "ota": True,
            "sat_chat": True,
            "sat_chat_audio": True,
            "conversation_display": True,
        }
        # Echo a device's output_chain claim in the acknowledgement so speaker
        # processing ownership remains explicit in both directions. Native
        # playback is unprocessed; the satellite runs EQ, bass guard, and the
        # limiter exactly once at its final hardware output.
        if _capabilities(payload).get("output_chain"):
            controller_capabilities["output_chain"] = True
        ack_payload = {
            "ok": True,
            "protocol": PROTOCOL_VERSION,
            "selector": selector,
            "server": "tater",
            "capabilities": controller_capabilities,
        }
        device_token = _text(auth.get("device_token"))
        if device_token:
            ack_payload["device_token"] = device_token
        await send_json(
            _envelope(
                "hello.ack",
                ack_payload,
                message_id=_text(hello.get("id")),
            )
        )

        queue = await _record_client(
            selector,
            websocket,
            hello,
            auth,
            send_binary=send_binary_frame,
        )
        async with _clients_lock:
            row = _clients.get(selector)
            client_row = row if isinstance(row, dict) and row.get("websocket") is websocket else None
            if isinstance(client_row, dict):
                client_row["egress"] = egress
        bridge = client_row.get("voice_bridge") if isinstance(client_row, dict) else None
        bridge = bridge if isinstance(bridge, _NativeVoicePipelineBridge) else None
        if bridge is not None:
            await bridge.start()
        _vp().logger.info(
            "[native-satellite] connected selector=%s board=%s firmware=%s room=%s auth=%s",
            selector,
            _text(payload.get("board")) or "-",
            _text(payload.get("firmware_version")) or "-",
            _text(payload.get("room")) or "-",
            _text(auth.get("mode")) or "open",
        )

        await send_json(_envelope("state", {"state": "idle"}))
        # An older screen may have a local custom curve that Tater has never
        # stored. Adopt it before the first defaults can overwrite that file.
        restored_equalizer = payload.get("eq_settings")
        if _capabilities(payload).get("eq_presets") is True and isinstance(restored_equalizer, dict):
            from . import native_live_settings

            await asyncio.to_thread(
                native_live_settings.adopt_reported_device_equalizer,
                restored_equalizer,
                selector=selector,
                board=_text(payload.get("board")),
                only_if_missing=True,
            )
        initial_firmware_settings = _firmware_settings_payload(
            selector,
            board=_text(payload.get("board")),
            capabilities=_capabilities(payload),
        )
        await send_json(_envelope("settings", initial_firmware_settings))
        from . import native_bluetooth

        native_bluetooth.configure(selector, initial_firmware_settings.get("ble_continuous_scan") is True)

        async def refresh_timezone_settings() -> None:
            previous_offset = _as_int(initial_firmware_settings.get("utc_offset_seconds"), 0)
            while True:
                await asyncio.sleep(NATIVE_TIMEZONE_REFRESH_S)
                refreshed = _firmware_settings_payload(
                    selector,
                    board=_text(payload.get("board")),
                    capabilities=_capabilities(payload),
                )
                current_offset = _as_int(refreshed.get("utc_offset_seconds"), 0)
                if current_offset == previous_offset:
                    continue
                await send_json(_envelope("settings", refreshed))
                native_bluetooth.configure(selector, refreshed.get("ble_continuous_scan") is True)
                previous_offset = current_offset

        timezone_settings_sender = asyncio.create_task(refresh_timezone_settings())

        from . import sat_chat

        asyncio.create_task(sat_chat.refresh_directories())

        if _screen_weather_supported(payload):
            first_weather = await asyncio.to_thread(_screen_weather_payload, selector)
            await send_json(_envelope("display.weather", first_weather))

            async def send_screen_weather() -> None:
                previous = json.dumps(first_weather, sort_keys=True, separators=(",", ":"))
                while True:
                    await asyncio.sleep(NATIVE_SCREEN_WEATHER_REFRESH_S)
                    weather = await asyncio.to_thread(_screen_weather_payload, selector)
                    encoded = json.dumps(weather, sort_keys=True, separators=(",", ":"))
                    if encoded == previous:
                        continue
                    await send_json(_envelope("display.weather", weather))
                    previous = encoded

            screen_weather_sender = asyncio.create_task(send_screen_weather())

        if _screen_climate_supported(payload):
            preferred_room = _text(payload.get("room") or payload.get("room_name") or payload.get("area_name"))
            first_climate = await asyncio.to_thread(_screen_climate_payload, selector, preferred_room)
            await send_json(_envelope("display.climate", first_climate))

            async def send_screen_climate() -> None:
                previous = json.dumps(first_climate, sort_keys=True, separators=(",", ":"))
                while True:
                    await asyncio.sleep(NATIVE_SCREEN_CLIMATE_REFRESH_S)
                    current_room = _text(payload.get("room"))
                    climate = await asyncio.to_thread(_screen_climate_payload, selector, current_room)
                    encoded = json.dumps(climate, sort_keys=True, separators=(",", ":"))
                    if encoded == previous:
                        continue
                    await send_json(_envelope("display.climate", climate))
                    previous = encoded

            screen_climate_sender = asyncio.create_task(send_screen_climate())

        if _screen_cameras_supported(payload):
            await send_json(_envelope("display.cameras", await asyncio.to_thread(_screen_camera_payload)))

        if bool(_capabilities(payload).get("screen_video_playback")):
            from . import display_video

            active_video = display_video.session_payload(selector)
            await send_json(_envelope("display.video", active_video))

        if _screen_notifications_supported(payload):
            from . import display_bus

            display_targets = _native_display_targets(selector, payload)
            initial_after_seq = 0
            if _screen_last_event_supported(payload):
                last_event = await asyncio.to_thread(
                    display_bus.latest_display_event,
                    targets=display_targets,
                )
                if isinstance(last_event, dict) and last_event:
                    initial_after_seq = _as_int(last_event.get("seq"), 0)
                    last_notification = await asyncio.to_thread(
                        _native_display_notification_payload,
                        last_event,
                    )
                    await send_json(_envelope("display.last_event", last_notification))

            async def send_screen_notifications() -> None:
                after_seq = initial_after_seq
                while True:
                    current_targets = _native_display_targets(selector, payload)
                    result = await asyncio.to_thread(
                        display_bus.list_display_events,
                        after_seq=after_seq,
                        target="",
                        limit=50,
                    )
                    events = result.get("events") if isinstance(result.get("events"), list) else []
                    for event in events:
                        if not isinstance(event, dict):
                            continue
                        after_seq = max(after_seq, _as_int(event.get("seq"), 0))
                        if not _native_display_event_matches(event, current_targets):
                            continue
                        notification = await asyncio.to_thread(_native_display_notification_payload, event)
                        await send_json(_envelope("display.notification", notification))
                    await asyncio.sleep(0.75)

            screen_notification_sender = asyncio.create_task(send_screen_notifications())

        async def send_commands() -> None:
            while True:
                message = await queue.get()
                try:
                    await send_json(message)
                except Exception:
                    _vp().logger.warning(
                        "[native-satellite] command sender stopped selector=%s host=%s",
                        selector or "-",
                        client_host,
                        exc_info=True,
                    )
                    raise

        command_sender = asyncio.create_task(send_commands())
        while True:
            raw = await websocket.receive()
            raw_type = _text(raw.get("type"))
            if raw_type == "websocket.disconnect":
                _vp().logger.info(
                    "[native-satellite] websocket disconnect selector=%s host=%s code=%s reason=%s",
                    selector or "-",
                    client_host,
                    raw.get("code"),
                    _text(raw.get("reason")) or "-",
                )
                break
            if raw.get("text") is not None:
                try:
                    message = _parse_json_text(raw.get("text"))
                except Exception as exc:
                    await send_json(_envelope("error", {"ok": False, "error": f"Invalid JSON: {exc}"}))
                    continue
                try:
                    response = await _handle_text_message(selector, message, websocket=websocket)
                except Exception as exc:
                    await send_json(
                        _envelope(
                            "error",
                            {"ok": False, "error": str(exc) or type(exc).__name__},
                            message_id=_text(message.get("id")),
                        )
                    )
                    continue
                if response:
                    await send_json(response)
                continue
            binary = raw.get("bytes")
            if binary is not None:
                binary_received_at = time.monotonic()
                if not await _record_client_activity(selector, websocket):
                    continue
                data = bytes(binary or b"")
                if isinstance(client_row, dict):
                    client_row["binary_frames"] = int(client_row.get("binary_frames") or 0) + 1
                    client_row["binary_bytes"] = int(client_row.get("binary_bytes") or 0) + len(data)
                    client_row["last_seen_ts"] = _now()
                    client_row["last_message_type"] = "binary"
                if data.startswith(CAMERA_FRAME_PREFIX):
                    await _queue_native_camera_frame(selector, data)
                    continue
                from . import sat_chat
                from . import wake_verifier

                if await sat_chat.route_audio(selector, data, received_at=binary_received_at):
                    continue
                if wake_verifier.is_wake_verifier_packet(data):
                    task = asyncio.create_task(
                        _handle_wake_verifier_packet(selector, data, queue, websocket)
                    )
                    wake_verifier_tasks.add(task)
                    task.add_done_callback(wake_verifier_tasks.discard)
                elif bridge is not None:
                    await bridge.audio(data)
    except WebSocketDisconnect:
        pass
    except asyncio.TimeoutError:
        _vp().logger.warning(
            "[native-satellite] websocket hello timeout host=%s selector=%s",
            client_host,
            selector or "-",
        )
        with contextlib.suppress(Exception):
            await websocket.close(code=1002)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        _vp().logger.exception(
            "[native-satellite] websocket handler failed selector=%s host=%s",
            selector or "-",
            client_host,
        )
        with contextlib.suppress(Exception):
            await send_json(_envelope("error", {"ok": False, "error": str(exc) or type(exc).__name__}))
    finally:
        if selector:
            await _stop_screen_camera_stream(selector)
            await _native_camera_source_ended(selector)
        await _cancel_websocket_tasks(
            wake_verifier_tasks,
            selector=selector,
            label="wake verifier",
        )
        if command_sender is not None:
            await _cancel_websocket_tasks(
                (command_sender,),
                selector=selector,
                label="command sender",
            )
        if screen_weather_sender is not None:
            await _cancel_websocket_tasks(
                (screen_weather_sender,),
                selector=selector,
                label="screen weather sender",
            )
        if screen_climate_sender is not None:
            await _cancel_websocket_tasks(
                (screen_climate_sender,),
                selector=selector,
                label="screen climate sender",
            )
        if screen_notification_sender is not None:
            await _cancel_websocket_tasks(
                (screen_notification_sender,),
                selector=selector,
                label="screen notification sender",
            )
        if timezone_settings_sender is not None:
            await _cancel_websocket_tasks(
                (timezone_settings_sender,),
                selector=selector,
                label="timezone settings sender",
            )
        if selector:
            bridge = None
            try:
                bridge = await asyncio.wait_for(
                    _voice_bridge_for_websocket(selector, websocket),
                    timeout=NATIVE_WEBSOCKET_DISCONNECT_TIMEOUT_S,
                )
            except asyncio.TimeoutError:
                _vp().logger.warning(
                    "[native-satellite] websocket voice lookup timed out selector=%s",
                    selector,
                )
            if bridge is not None:
                try:
                    await asyncio.wait_for(
                        bridge.close(),
                        timeout=NATIVE_WEBSOCKET_BRIDGE_CLOSE_TIMEOUT_S,
                    )
                except asyncio.TimeoutError:
                    _vp().logger.warning(
                        "[native-satellite] websocket voice cleanup timed out selector=%s",
                        selector,
                    )
                except Exception:
                    _vp().logger.warning(
                        "[native-satellite] websocket voice cleanup failed selector=%s",
                        selector,
                        exc_info=True,
                    )
            disconnected = False
            try:
                disconnected = await asyncio.wait_for(
                    _mark_disconnected(selector, "disconnect", websocket=websocket),
                    timeout=NATIVE_WEBSOCKET_DISCONNECT_TIMEOUT_S,
                )
            except asyncio.TimeoutError:
                _vp().logger.warning(
                    "[native-satellite] websocket registry cleanup timed out selector=%s",
                    selector,
                )
            if disconnected:
                from . import sat_chat

                await sat_chat.disconnected(selector)
                _vp().logger.info("[native-satellite] disconnected selector=%s", selector)
