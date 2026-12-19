from __future__ import annotations

import contextlib
import copy
import gzip
import hashlib
import ipaddress
import importlib.util
import json
import logging
import os
import re
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib import parse as urllib_parse, request as urllib_request

from tater.llm.runtime import redis_client
from tater.runtime.paths import agent_lab_path

from . import display_bus, display_feed
from . import runtime as esphome_runtime
from . import ui_helpers as esphome_ui_helpers

logger = logging.getLogger(__name__)

FIRMWARE_INSTALLED_VERSION_HASH_KEY = "tater:esphome:firmware:installed_versions:v1"
FIRMWARE_OTA_MIGRATION_HASH_KEY = "tater:firmware:ota_migrations:v1"
DISPLAY_PROFILE_HASH_KEY = "tater:display:profiles:v1"
FIRMWARE_WORKSPACE_ROOT = agent_lab_path("firmware")
FIRMWARE_WEB_FLASH_ROOT = FIRMWARE_WORKSPACE_ROOT / "web_flash"
FIRMWARE_PREBUILT_ROOT = FIRMWARE_WORKSPACE_ROOT / "prebuilt_firmware"
_REMOTE_TEMPLATE_FETCH_TIMEOUT_SECONDS = 3.0
_REMOTE_JSON_CACHE_TTL_SECONDS = 15 * 60.0
_REMOTE_JSON_CACHE: Dict[str, Dict[str, Any]] = {}
_REMOTE_JSON_LOCK = threading.Lock()
_TATER_SENSOR_OPTIONS_CACHE_TTL_SECONDS = 60.0
_TATER_SENSOR_OPTIONS_CACHE: Dict[str, Any] = {"ts": 0.0, "options": []}
_TATER_SENSOR_OPTIONS_LOCK = threading.Lock()
_FIRMWARE_SESSION_MAX_ENTRIES = 4000
_FIRMWARE_SESSION_TTL_SECONDS = 45 * 60.0
_FIRMWARE_DEVICE_LOG_RETRY_SECONDS = 2.5
_NATIVE_OTA_VERIFY_TIMEOUT_SECONDS = 5 * 60.0
_SAT1_RPI_NATIVE_OTA_VERIFY_TIMEOUT_SECONDS = 60 * 60.0
_NATIVE_OTA_BACKGROUND_HANDOFF_TEMPLATE_KEYS = {
    "satellite1_rpi_satellite",
    "satellite1_rpi_standalone",
    "thirdreality_s420",
}
_SAT1_RPI_SELF_OTA_STATE_ENV = "TATER_SAT1_SELF_OTA_STATE_DIR"
_SAT1_RPI_SELF_OTA_HANDOFF_NAME = "tater-self-ota-session.json"
_SAT1_RPI_SELF_OTA_SUCCESS_NAME = "last-success.json"
_SAT1_RPI_SELF_OTA_FAILURE_NAME = "last-failure.json"
_FIRMWARE_USB_RECOVERY_SELECTOR = "__usb_recovery__"
_FIRMWARE_SESSIONS: Dict[str, Dict[str, Any]] = {}
_FIRMWARE_SESSION_LOCK = threading.Lock()
_ANSI_ESCAPE_RE = re.compile(r"\x1B(?:\[[0-?]*[ -/]*[@-~]|[@-Z\\-_])")
_WAKE_WORD_REQUESTS_URL = "https://github.com/TaterTotterson/Tater-Wake-Words"
_NATIVE_FIRMWARE_GITHUB_OWNER = "TaterTotterson"
_NATIVE_FIRMWARE_GITHUB_REPO = "Tater-Native-Firmware"
_NATIVE_FIRMWARE_GITHUB_REF = "main"
_NATIVE_FIRMWARE_RAW_BASE_URL = str(
    os.getenv(
        "TATER_NATIVE_FIRMWARE_RAW_BASE_URL",
        f"https://raw.githubusercontent.com/{_NATIVE_FIRMWARE_GITHUB_OWNER}/{_NATIVE_FIRMWARE_GITHUB_REPO}/{_NATIVE_FIRMWARE_GITHUB_REF}",
    )
    or ""
).strip().rstrip("/")
_NATIVE_FIRMWARE_LATEST_URL = str(
    os.getenv(
        "TATER_NATIVE_FIRMWARE_LATEST_URL",
        f"https://github.com/{_NATIVE_FIRMWARE_GITHUB_OWNER}/{_NATIVE_FIRMWARE_GITHUB_REPO}/releases/latest/download/latest.json",
    )
    or ""
).strip()
_S420_FIRMWARE_GITHUB_OWNER = "TaterTotterson"
_S420_FIRMWARE_GITHUB_REPO = "Tater-ThirdReality-Voice-Firmware"
_S420_FIRMWARE_GITHUB_REF = "main"
_S420_FIRMWARE_RAW_BASE_URL = str(
    os.getenv(
        "TATER_S420_FIRMWARE_RAW_BASE_URL",
        f"https://raw.githubusercontent.com/{_S420_FIRMWARE_GITHUB_OWNER}/{_S420_FIRMWARE_GITHUB_REPO}/{_S420_FIRMWARE_GITHUB_REF}",
    )
    or ""
).strip().rstrip("/")
_S420_FIRMWARE_LATEST_URL = str(
    os.getenv(
        "TATER_S420_FIRMWARE_LATEST_URL",
        f"https://github.com/{_S420_FIRMWARE_GITHUB_OWNER}/{_S420_FIRMWARE_GITHUB_REPO}/releases/latest/download/latest.json",
    )
    or ""
).strip()
_SAT1_RPI_FIRMWARE_GITHUB_OWNER = "TaterTotterson"
_SAT1_RPI_FIRMWARE_GITHUB_REPO = "Tater-SAT1-RPi"
_SAT1_RPI_FIRMWARE_GITHUB_REF = "main"
_SAT1_RPI_FIRMWARE_RAW_BASE_URL = str(
    os.getenv(
        "TATER_SAT1_RPI_FIRMWARE_RAW_BASE_URL",
        f"https://raw.githubusercontent.com/{_SAT1_RPI_FIRMWARE_GITHUB_OWNER}/{_SAT1_RPI_FIRMWARE_GITHUB_REPO}/{_SAT1_RPI_FIRMWARE_GITHUB_REF}",
    )
    or ""
).strip().rstrip("/")
_SAT1_RPI_FIRMWARE_LATEST_URL = str(
    os.getenv(
        "TATER_SAT1_RPI_FIRMWARE_LATEST_URL",
        f"https://github.com/{_SAT1_RPI_FIRMWARE_GITHUB_OWNER}/{_SAT1_RPI_FIRMWARE_GITHUB_REPO}/releases/latest/download/latest.json",
    )
    or ""
).strip()
_ECHO_FIRMWARE_GITHUB_OWNER = "TaterTotterson"
_ECHO_FIRMWARE_GITHUB_REPO = "Tater-Echo-Firmware"
_ECHO_FIRMWARE_RELEASE_BASE_URL = str(
    os.getenv(
        "TATER_ECHO_FIRMWARE_RELEASE_BASE_URL",
        f"https://github.com/{_ECHO_FIRMWARE_GITHUB_OWNER}/{_ECHO_FIRMWARE_GITHUB_REPO}/releases/latest/download",
    )
    or ""
).strip().rstrip("/")
_ECHO_FIRMWARE_MANIFEST_URL = str(
    os.getenv(
        "TATER_ECHO_FIRMWARE_MANIFEST_URL",
        f"{_ECHO_FIRMWARE_RELEASE_BASE_URL}/firmware-manifest.json",
    )
    or ""
).strip()
_SOURCE_ROOT = Path(__file__).resolve().parents[1]
_NATIVE_FIRMWARE_LOCAL_ROOTS = tuple(
    root
    for root in (
        Path(os.getenv("TATER_NATIVE_FIRMWARE_LOCAL_ROOT", "")).expanduser()
        if os.getenv("TATER_NATIVE_FIRMWARE_LOCAL_ROOT")
        else None,
        _SOURCE_ROOT.parent / "Tater-Native-Firmware",
        Path.home() / "Scripts" / "Tater-Native-Firmware",
        Path.home() / "Tater-Native-Firmware",
    )
    if isinstance(root, Path)
)
_NATIVE_FIRMWARE_LOCAL_LATEST = next(
    (
        root / "prebuilt_firmware" / "latest.json"
        for root in _NATIVE_FIRMWARE_LOCAL_ROOTS
        if (root / "prebuilt_firmware" / "latest.json").is_file()
    ),
    (_NATIVE_FIRMWARE_LOCAL_ROOTS[0] / "prebuilt_firmware" / "latest.json")
    if _NATIVE_FIRMWARE_LOCAL_ROOTS
    else _SOURCE_ROOT / "prebuilt_firmware" / "latest.json",
)
_S420_FIRMWARE_LOCAL_ROOTS = tuple(
    root
    for root in (
        Path(os.getenv("TATER_S420_FIRMWARE_LOCAL_ROOT", "")).expanduser()
        if os.getenv("TATER_S420_FIRMWARE_LOCAL_ROOT")
        else None,
        _SOURCE_ROOT.parent / "Tater-ThirdReality-Voice-Firmware",
        Path.home() / "Scripts" / "Tater-ThirdReality-Voice-Firmware",
        Path.home() / "Tater-ThirdReality-Voice-Firmware",
    )
    if isinstance(root, Path)
)
_S420_FIRMWARE_LOCAL_LATEST = next(
    (
        root / "release_assets" / "latest.json"
        for root in _S420_FIRMWARE_LOCAL_ROOTS
        if (root / "release_assets" / "latest.json").is_file()
    ),
    (_S420_FIRMWARE_LOCAL_ROOTS[0] / "release_assets" / "latest.json")
    if _S420_FIRMWARE_LOCAL_ROOTS
    else _SOURCE_ROOT / "release_assets" / "latest.json",
)
_SAT1_RPI_FIRMWARE_LOCAL_ROOTS = tuple(
    root
    for root in (
        Path(os.getenv("TATER_SAT1_RPI_FIRMWARE_LOCAL_ROOT", "")).expanduser()
        if os.getenv("TATER_SAT1_RPI_FIRMWARE_LOCAL_ROOT")
        else None,
        _SOURCE_ROOT.parent / "Tater-SAT1-RPi",
        Path.home() / "Scripts" / "Tater-SAT1-RPi",
        Path.home() / "Tater-SAT1-RPi",
    )
    if isinstance(root, Path)
)
_SAT1_RPI_FIRMWARE_LOCAL_LATEST = next(
    (
        root / "release_assets" / "latest.json"
        for root in _SAT1_RPI_FIRMWARE_LOCAL_ROOTS
        if (root / "release_assets" / "latest.json").is_file()
    ),
    (_SAT1_RPI_FIRMWARE_LOCAL_ROOTS[0] / "release_assets" / "latest.json")
    if _SAT1_RPI_FIRMWARE_LOCAL_ROOTS
    else _SOURCE_ROOT / "release_assets" / "latest.json",
)
_ECHO_FIRMWARE_LOCAL_ROOTS = tuple(
    root
    for root in (
        Path(os.getenv("TATER_ECHO_FIRMWARE_LOCAL_ROOT", "")).expanduser()
        if os.getenv("TATER_ECHO_FIRMWARE_LOCAL_ROOT")
        else None,
        _SOURCE_ROOT.parent / "Tater-Echo-Firmware",
        Path.home() / "Scripts" / "Tater-Echo-Firmware",
        Path.home() / "Tater-Echo-Firmware",
    )
    if isinstance(root, Path)
)
_ECHO_FIRMWARE_LOCAL_MANIFEST = next(
    (
        root / "release" / "firmware-manifest.json"
        for root in _ECHO_FIRMWARE_LOCAL_ROOTS
        if (root / "release" / "firmware-manifest.json").is_file()
    ),
    (_ECHO_FIRMWARE_LOCAL_ROOTS[0] / "release" / "firmware-manifest.json")
    if _ECHO_FIRMWARE_LOCAL_ROOTS
    else _SOURCE_ROOT / "release" / "firmware-manifest.json",
)
_NATIVE_FIRMWARE_TEMPLATE_TO_MANIFEST_KEY = {
    "s3box_display": "s3_box",
}
_NATIVE_FIRMWARE_MANIFEST_TO_TEMPLATE_KEY = {
    manifest_key: template_key
    for template_key, manifest_key in _NATIVE_FIRMWARE_TEMPLATE_TO_MANIFEST_KEY.items()
}
_NATIVE_FIRMWARE_TEMPLATE_KEYS = {
    "atom_echo",
    "biscuit",
    "checkers",
    "cronos",
    "crown",
    "athena",
    "radar",
    "rook",
    "satellite1_rpi_satellite",
    "satellite1_rpi_standalone",
    "thirdreality_s420",
    "voicepe",
    "satellite1",
    "satellite1_beta_rev41",
    "respeaker_xvf3800",
    "s3box_display",
    "s3_box",
}
_PREBUILT_FIRMWARE_DOWNLOAD_TIMEOUT_SECONDS = 120.0
_PREBUILT_FIRMWARE_DOWNLOAD_CHUNK_BYTES = 1024 * 1024
_PREBUILT_OTA_PORT = 3232
_PREBUILT_OTA_BLOCK_SIZE = 8192
_PREBUILT_FIRMWARE_TEMPLATE_KEYS = set(_NATIVE_FIRMWARE_TEMPLATE_KEYS)
_ECHO_FACTORY_GUIDE_DIRECTORIES = {
    "biscuit": "biscuit",
    "checkers": "checkers-linux",
    "cronos": "cronos-linux",
    "crown": "crown-linux",
    "athena": "athena-linux",
    "radar": "radar",
    "rook": "rook-linux",
}
_ECHO_FIRMWARE_TARGETS = {"biscuit", "checkers", "cronos", "crown", "athena", "radar", "rook"}
_NATIVE_SCREEN_TARGETS = {"checkers", "cronos", "crown", "athena", "rook"}

_S3BOX_SENSOR_FIELD_LABELS: Dict[str, str] = {
    "sensor_temp_out": "Outdoor Temperature",
    "sensor_temp_in": "Indoor Temperature",
    "sensor_humidity_out": "Outdoor Humidity",
    "sensor_humidity_in": "Indoor Humidity",
    "sensor_wind_speed": "Wind Speed",
    "sensor_rain_rate": "Rain Rate",
    "sensor_lightning_strikes": "Lightning Strikes",
}
_S3BOX_DISPLAY_SLOT_KEYS: Dict[str, str] = {
    "temp_out": "sensor_temp_out",
    "temp_in": "sensor_temp_in",
    "humidity_out": "sensor_humidity_out",
    "humidity_in": "sensor_humidity_in",
    "wind_speed": "sensor_wind_speed",
    "rain_rate": "sensor_rain_rate",
    "lightning_strikes": "sensor_lightning_strikes",
}
_ROOK_DISPLAY_SLOT_ALIASES: Tuple[str, ...] = (
    "temp_out",
    "humidity_out",
    "temp_in",
    "humidity_in",
)
_DISPLAY_ROOM_TEMPERATURE_SLOT_KEYS: Dict[str, str] = {
    f"room_temp_{index}": f"sensor_room_temp_{index}"
    for index in range(1, 7)
}
_INTEGRATION_SOURCE_LABELS: Dict[str, str] = {
    "environment": "Environment Core",
    "homeassistant": "Home Assistant",
    "unifi_protect": "UniFi Protect",
    "unifi_network": "UniFi Network",
    "hue": "Philips Hue",
    "ecobee_homekit": "Ecobee HomeKit",
    "weather_api": "WeatherAPI.com",
    "wunderground": "Weather Underground",
}
_ENVIRONMENT_SELECTED_SENSORS_KEY = "environment:selected_sensors"
_ENVIRONMENT_DISPLAY_SENSOR_CATEGORIES = {
    "air",
    "condition",
    "forecast",
    "humidity",
    "lightning",
    "pressure",
    "rain",
    "rain_rate",
    "solar",
    "temperature",
    "wind",
    "wind_direction",
    "wind_speed",
}

_TEMPLATE_SPECS: tuple[Dict[str, Any], ...] = (
    {
        "key": "rook",
        "label": "Tater Echo Spot (2017)",
        "usb_recovery": False,
        "match_tokens": {
            "rook",
            "echo spot 2017",
            "echo spot 1st generation",
            "amazon echo spot",
            "tater echo spot",
        },
    },
    {
        "key": "radar",
        "label": "Tater Echo 2",
        "usb_recovery": False,
        "match_tokens": {
            "radar",
            "echo 2",
            "echo 2nd generation",
            "echo 2 2017",
            "amazon echo 2",
            "tater echo 2",
        },
    },
    {
        "key": "biscuit",
        "label": "Tater Echo Dot 2",
        "usb_recovery": False,
        "match_tokens": {
            "biscuit",
            "echo dot 2",
            "echo dot 2nd generation",
            "echo dot gen 2",
            "amazon echo dot 2",
            "tater echo dot",
        },
    },
    {
        "key": "athena",
        "label": "Tater Echo Show 8 (2nd Gen)",
        "usb_recovery": False,
        "match_tokens": {
            "athena",
            "a8h3n2",
            "echo show 8 2nd gen",
            "echo show 8 2nd generation",
            "echo show 8 2021",
            "amazon echo show 8 2nd generation",
            "tater athena",
        },
    },
    {
        "key": "crown",
        "label": "Tater Echo Show 8 (1st Gen)",
        "usb_recovery": False,
        "match_tokens": {
            "crown",
            "echo show 8",
            "echo show 8 1st generation",
            "amazon echo show 8",
            "tater crown",
            "tater echo show 8",
        },
    },
    {
        "key": "cronos",
        "label": "Tater Echo Show 5 (2nd Gen)",
        "usb_recovery": False,
        "match_tokens": {
            "cronos",
            "c76n8s",
            "echo show 5 2nd gen",
            "echo show 5 2nd generation",
            "echo show 5 2021",
            "amazon echo show 5 2nd generation",
            "tater cronos",
            "tater echo show 5 2nd gen",
        },
    },
    {
        "key": "checkers",
        "label": "Tater Echo Show 5",
        "usb_recovery": False,
        "match_tokens": {
            "checkers",
            "echo show 5",
            "echo show 5 1st generation",
            "amazon echo show 5",
            "tater echo show",
        },
    },
    {
        "key": "satellite1_rpi_standalone",
        "label": "Tater SAT1 Raspberry Pi — Standalone",
        "match_tokens": {
            "satellite1_rpi_standalone",
            "satellite1-rpi-standalone",
            "sat1 rpi standalone",
            "tater sat1 standalone",
        },
    },
    {
        "key": "satellite1_rpi_satellite",
        "label": "Tater SAT1 Raspberry Pi — Satellite",
        "match_tokens": {
            "satellite1_rpi_satellite",
            "satellite1-rpi-satellite",
            "sat1 rpi satellite",
            "tater sat1 satellite",
        },
    },
    {
        "key": "thirdreality_s420",
        "label": "Tater ThirdReality S420",
        "match_tokens": {
            "s420",
            "tater-s420",
            "tater s420",
            "thirdreality-s420",
            "thirdreality s420",
            "third reality s420",
        },
    },
    {
        "key": "atom_echo",
        "label": "M5Stack Atom Echo",
        # Exact hardware identities below avoid matching Atom EchoS3R.
        "match_tokens": set(),
    },
    {
        "key": "voicepe",
        "label": "VoicePE",
        "match_tokens": {
            "voicepe",
            "voice-pe",
            "voice pe",
            "tatervpe",
            "vpe",
        },
    },
    {
        "key": "satellite1_beta_rev41",
        "label": "Satellite1 Beta.1 / rev4.1",
        "match_tokens": {
            "satellite1-beta-rev41",
            "satellite1 beta rev4.1",
            "satellite1 beta",
            "sat1-beta-rev41",
            "sat1 beta rev4.1",
            "sat1 beta",
            "sat1beta",
            "tater sat1 beta.1",
        },
    },
    {
        "key": "satellite1",
        "label": "Satellite1",
        "match_tokens": {
            "satellite1",
            "sat 1",
            "sat1",
            "tatersat1",
            "tater_sat1",
            "tater sat1",
            "core board",
        },
    },
    {
        "key": "respeaker_lite",
        "label": "ReSpeaker Lite",
        "match_tokens": {
            "respeaker lite",
            "respeaker_lite",
            "respeakerlite",
            "tater-respeaker-lite",
            "tater respeaker lite",
            "tater.respeaker_lite",
        },
    },
    {
        "key": "koala",
        "label": "Koala Satellite",
        "match_tokens": {
            "koala",
            "koala satellite",
            "tater-koala",
            "tater koala",
            "tater.koala",
        },
    },
    {
        "key": "respeaker_xvf3800",
        "label": "ReSpeaker XVF3800",
        "match_tokens": {
            "respeaker xvf3800",
            "respeaker_xvf3800",
            "respeakerxvf3800",
            "xvf3800",
            "tater-respeaker-xvf3800",
            "tater respeaker xvf3800",
            "tater.respeaker_xvf3800",
        },
    },
    {
        "key": "s3box_display",
        "label": "Tater ESP32-S3-BOX-3 Display",
        "match_tokens": {
            "s3box",
            "s3_box",
            "s3_box_3",
            "s3 box",
            "s3-box",
            "esp32-s3-box",
            "esp32-s3-box-3",
            "esp32_s3_box",
            "esp32_s3_box_3",
            "esp32s3box",
            "esp32s3box3",
            "esp32 s3 box",
            "esp32 s3 box 3",
            "box-3",
            "box 3",
            "taters3box",
            "tater-s3box",
            "tater s3box",
            "tater-s3box-display",
        },
    },
)


def _text(value: Any) -> str:
    return esphome_runtime.text(value)


def _lower(value: Any) -> str:
    return esphome_runtime.lower(value)


def _as_bool(value: Any, default: bool = False) -> bool:
    return esphome_runtime.as_bool(value, default)


def _as_int(value: Any, default: int = 0, *, minimum: Optional[int] = None, maximum: Optional[int] = None) -> int:
    return esphome_runtime.as_int(value, default, minimum=minimum, maximum=maximum)


def _repo_siblings_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _sanitize_token(value: Any) -> str:
    token = _text(value)
    if not token:
        return "device"
    clean = re.sub(r"[^A-Za-z0-9._-]+", "_", token)
    return clean.strip("._-") or "device"


def _humanize_key(key: str) -> str:
    token = _text(key)
    if not token:
        return "Value"
    label = token.replace("_", " ").strip()
    special = {
        "ha": "HA",
        "ip": "IP",
        "id": "ID",
        "ssid": "SSID",
        "wifi": "Wi-Fi",
        "xmos": "XMOS",
        "fw": "FW",
    }
    parts = []
    for raw in label.split():
        lower = raw.lower()
        parts.append(special.get(lower, raw.capitalize()))
    return " ".join(parts) or token


def _firmware_field_label(key: str) -> str:
    if key == "ha_voice_ip":
        return "Satellite IP"
    return _S3BOX_SENSOR_FIELD_LABELS.get(key, _humanize_key(key))


def _current_tater_first_name() -> str:
    try:
        return _text(redis_client.get("tater:first_name")) or "Tater"
    except Exception:
        return "Tater"


def _normalize_http_base_url(value: Any, *, default_scheme: str = "http") -> str:
    token = _text(value)
    if not token:
        return ""
    token = re.sub(r"\s+", "", token)
    lower = token.lower()
    if lower.startswith("http:") and not lower.startswith("http://"):
        token = f"http://{token[5:].lstrip('/')}"
    elif lower.startswith("https:") and not lower.startswith("https://"):
        token = f"https://{token[6:].lstrip('/')}"
    elif "://" not in token:
        scheme = _lower(default_scheme) or "http"
        token = f"{scheme}://{token.lstrip('/')}"
    return token.rstrip("/")


def _main_app_port(default: int = 8501) -> int:
    try:
        port = int(_text(os.getenv("HTMLUI_PORT") or default) or default)
    except Exception:
        port = int(default)
    if port < 1 or port > 65535:
        port = int(default)
    return int(port)


def _host_from_url_or_host(value: Any) -> str:
    token = _text(value).strip()
    if not token:
        return ""
    candidate = token if "://" in token else f"//{token}"
    try:
        parsed = urllib_parse.urlparse(candidate)
        return _text(parsed.hostname) or token.split(":", 1)[0]
    except Exception:
        return token.split(":", 1)[0]


def _format_url_host(host: str) -> str:
    token = _text(host).strip()
    if ":" in token and not token.startswith("["):
        return f"[{token}]"
    return token


def _tater_display_base_url_for_peer(peer_host: Any) -> str:
    configured = _text(os.getenv("VOICE_CORE_PUBLIC_BASE_URL") or os.getenv("VOICE_CORE_PUBLIC_HOST")).rstrip("/")
    if configured:
        if configured.startswith(("http://", "https://")):
            return _normalize_http_base_url(configured)
        return f"http://{configured}:{_main_app_port()}"

    htmlui_host = _text(os.getenv("HTMLUI_HOST", "0.0.0.0"))
    if htmlui_host and htmlui_host not in {"0.0.0.0", "::", "127.0.0.1", "localhost"}:
        return f"http://{_format_url_host(htmlui_host)}:{_main_app_port()}"

    peer = _host_from_url_or_host(peer_host)
    local_ip = ""
    targets = [peer] if peer and not peer.startswith("127.") else []
    targets.append("8.8.8.8")
    for target in targets:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.settimeout(0.2)
                sock.connect((target, 80))
                candidate = _text(sock.getsockname()[0])
                if candidate and not candidate.startswith("127."):
                    local_ip = candidate
                    break
        except Exception:
            continue

    if not local_ip:
        with contextlib.suppress(Exception):
            local_ip = _text(socket.gethostbyname(socket.gethostname()))
    if not local_ip or local_ip.startswith("127."):
        local_ip = "tater.local"

    return f"http://{_format_url_host(local_ip)}:{_main_app_port()}"


def _selector_host(selector: Any) -> str:
    token = _text(selector)
    if not token:
        return ""
    host = _text(esphome_runtime.satellite_host_from_selector(token))
    if host:
        return host
    if token.startswith("host:"):
        return token[5:]
    status = esphome_runtime.status()
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    row = clients.get(token) if isinstance(clients.get(token), dict) else {}
    return _text(row.get("host"))


def _tater_display_base_url_for_selector(selector: Any) -> str:
    return _tater_display_base_url_for_peer(_selector_host(selector))


def _integration_source_label(provider: Any) -> str:
    token = _text(provider).strip()
    if not token:
        return "Tater"
    return _INTEGRATION_SOURCE_LABELS.get(token, _humanize_key(token))


def _json_from_redis_key(key: str, default: Any) -> Any:
    try:
        raw = redis_client.get(key)
    except Exception:
        return copy.deepcopy(default)
    if raw in (None, ""):
        return copy.deepcopy(default)
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    try:
        return json.loads(str(raw))
    except Exception:
        return copy.deepcopy(default)


def _environment_provider_label(provider: Any) -> str:
    return _INTEGRATION_SOURCE_LABELS.get(_lower(provider), _integration_source_label(provider))


def _environment_core_installed() -> bool:
    try:
        from tater.extensions import cores as core_registry

        core_dir = getattr(core_registry, "CORE_DIR", None)
        if core_dir is not None and (Path(core_dir) / "environment_core.py").exists():
            return True
    except Exception:
        pass
    try:
        return importlib.util.find_spec("cores.environment_core") is not None
    except Exception:
        return False


def _environment_combined_readings(provider_snapshots: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    readings: List[Dict[str, Any]] = []
    for provider, snapshot in provider_snapshots.items():
        if not isinstance(snapshot, dict):
            continue
        provider_token = _lower(snapshot.get("provider")) or _lower(provider)
        source_id = _text(snapshot.get("source_id")) or provider_token
        source_name = _text(snapshot.get("model") or snapshot.get("stationtype")) or _environment_provider_label(provider_token)
        for row in snapshot.get("readings") or []:
            if not isinstance(row, dict):
                continue
            key = _text(row.get("key"))
            if not key:
                continue
            next_row = dict(row)
            next_row.setdefault("provider", provider_token)
            next_row.setdefault("provider_label", _environment_provider_label(provider_token))
            next_row.setdefault("source_id", source_id)
            next_row.setdefault("source_name", source_name)
            readings.append(next_row)
    return readings


def _environment_selected_sensor_labels() -> Dict[str, Dict[str, str]]:
    raw = _json_from_redis_key(_ENVIRONMENT_SELECTED_SENSORS_KEY, [])
    rows = raw if isinstance(raw, list) else []
    selected: Dict[str, Dict[str, str]] = {}
    for item in rows:
        if not isinstance(item, dict):
            continue
        key = _text(item.get("key"))
        if not key:
            continue
        selected[key] = {
            "label": _text(item.get("label")),
            "area": _text(item.get("area")),
            "provider": _lower(item.get("provider")),
            "category": _lower(item.get("category")),
        }
    return selected


def _environment_reading_state_id(row: Dict[str, Any]) -> str:
    provider = _lower(row.get("provider")) or "environment"
    source_id = _text(row.get("source_id")) or provider
    key = _text(row.get("key"))
    return f"{provider}:{source_id}:{key}" if key else ""


def _environment_sensor_options_from_core() -> Dict[str, Dict[str, str]]:
    options: Dict[str, Dict[str, str]] = {}
    provider_snapshots = display_feed.environment_provider_snapshots(redis_client)
    selected = _environment_selected_sensor_labels()
    for row in _environment_combined_readings(provider_snapshots):
        category = _lower(row.get("category")) or "other"
        if category not in _ENVIRONMENT_DISPLAY_SENSOR_CATEGORIES:
            continue
        state_id = _environment_reading_state_id(row)
        if not state_id:
            continue
        value = f"environment:{state_id}"
        source_key = _text(row.get("source_id"))
        selection = selected.get(source_key) or selected.get(_text(row.get("key"))) or {}
        label = _text(selection.get("label")) or _text(row.get("label")) or _text(row.get("key")) or state_id
        area = _text(selection.get("area")) or _text(row.get("area"))
        provider_label = _text(row.get("provider_label")) or _environment_provider_label(row.get("provider"))
        display = _text(row.get("display"))
        label_parts = []
        if area:
            label_parts.append(area)
        label_parts.append(label)
        if display:
            label_parts.append(display)
        label_text = " - ".join(part for part in label_parts if part)
        if provider_label:
            label_text = f"{label_text} ({provider_label})"
        options[value] = {
            "value": value,
            "label": label_text,
            "source": "environment",
            "source_label": "Environment Core",
            "category": category,
            "area": area,
        }
    return options


def _environment_sensor_picker_state() -> Dict[str, Any]:
    if not _environment_core_installed():
        return {
            "ready": False,
            "options": [],
            "message": "Install Environment Core to choose display sensors.",
        }
    options = _environment_sensor_options_from_core()
    if not options:
        return {
            "ready": False,
            "options": [],
            "message": "Environment Core is installed, but no readings are available yet. Open Environment Core, run discovery or add a source, then refresh this firmware tab.",
        }
    return {"ready": True, "options": options, "message": ""}


def _tater_sensor_options() -> List[Dict[str, str]]:
    now = time.time()
    with _TATER_SENSOR_OPTIONS_LOCK:
        cached_ts = float(_TATER_SENSOR_OPTIONS_CACHE.get("ts") or 0.0)
        cached_options = _TATER_SENSOR_OPTIONS_CACHE.get("options")
        if isinstance(cached_options, list) and (now - cached_ts) < _TATER_SENSOR_OPTIONS_CACHE_TTL_SECONDS:
            return copy.deepcopy(cached_options)

    picker = _environment_sensor_picker_state()
    options_by_value = picker.get("options") if isinstance(picker.get("options"), dict) else {}

    options = sorted(
        options_by_value.values(),
        key=lambda row: (
            _lower(row.get("source_label")),
            _lower(row.get("area")),
            _lower(row.get("category")),
            _lower(row.get("label")),
            _lower(row.get("value")),
        ),
    )
    with _TATER_SENSOR_OPTIONS_LOCK:
        _TATER_SENSOR_OPTIONS_CACHE["ts"] = now
        _TATER_SENSOR_OPTIONS_CACHE["options"] = copy.deepcopy(options)
    return options


def _tater_sensor_select_state(current_value: Any) -> Dict[str, Any]:
    current = _text(current_value)
    sensor_options = _tater_sensor_options()
    known_values = {_text(row.get("value")) for row in sensor_options if isinstance(row, dict)}
    options: List[Dict[str, Any]] = [{"value": "", "label": "Do not show"}]
    if current and current not in known_values:
        options.append({"value": current, "label": f"{current} (current)"})
    if sensor_options:
        grouped: Dict[str, List[Dict[str, str]]] = {}
        source_labels: Dict[str, str] = {}
        for row in sensor_options:
            if not isinstance(row, dict):
                continue
            source = _text(row.get("source")) or "tater"
            grouped.setdefault(source, []).append(row)
            source_labels[source] = _text(row.get("source_label")) or _integration_source_label(source)
        for source in sorted(grouped, key=lambda item: _lower(source_labels.get(item) or item)):
            options.append({"label": source_labels.get(source) or _integration_source_label(source), "options": grouped[source]})
    picker = _environment_sensor_picker_state()
    return {
        "ready": bool(sensor_options) and bool(picker.get("ready")),
        "options": options,
        "message": _text(picker.get("message")),
    }


def _room_temperature_sensor_select_state(current_value: Any = "") -> Dict[str, Any]:
    current = _text(current_value)
    rows: List[Dict[str, Any]] = []
    try:
        from tater.extensions.integrations import get_integration_device_registry

        registry = get_integration_device_registry(redis_client)
        for device in registry.get("devices") or []:
            if not isinstance(device, dict):
                continue
            raw_categories = device.get("category_ids") or device.get("capabilities") or []
            if not isinstance(raw_categories, (list, tuple, set)):
                raw_categories = [raw_categories]
            categories = {_lower(value) for value in raw_categories if _text(value)}
            if not categories.intersection({"temperature", "climate"}):
                continue
            integration_id = _text(device.get("integration_id"))
            device_id = _text(device.get("id") or device.get("ref"))
            if not integration_id or not device_id:
                continue
            room = _text(device.get("room") or device.get("area")) or "Unassigned"
            name = _text(device.get("name") or device.get("display_name") or device.get("friendly_name") or device_id)
            rows.append(
                {
                    "source": integration_id,
                    "source_label": _integration_source_label(integration_id),
                    "room": room,
                    "name": name,
                    "value": f"{integration_id}::{device_id}",
                    "label": f"{room} — {name}",
                }
            )
    except Exception:
        logger.debug("Could not load integrated temperature sensors", exc_info=True)

    rows.sort(key=lambda row: (_lower(row.get("source_label")), _lower(row.get("room")), _lower(row.get("name"))))
    known = {_text(row.get("value")) for row in rows}
    options: List[Dict[str, Any]] = [{"value": "", "label": "Do not show"}]
    if current and current not in known:
        options.append({"value": current, "label": f"{current} (current)"})
    grouped: Dict[str, List[Dict[str, str]]] = {}
    labels: Dict[str, str] = {}
    for row in rows:
        source = _text(row.get("source"))
        grouped.setdefault(source, []).append({"value": _text(row.get("value")), "label": _text(row.get("label"))})
        labels[source] = _text(row.get("source_label"))
    for source in sorted(grouped, key=lambda value: _lower(labels.get(value) or value)):
        options.append({"label": labels.get(source) or _integration_source_label(source), "options": grouped[source]})
    return {
        "ready": bool(rows),
        "options": options,
        "message": "" if rows else "Assign temperature sensors to rooms in Integrations to show room temperatures.",
    }


def _thermostat_select_state(current_value: Any = "") -> Dict[str, Any]:
    current = _text(current_value)
    rows: List[Dict[str, Any]] = []
    try:
        from tater.extensions.integrations import get_integration_device_registry

        registry = get_integration_device_registry(redis_client)
        for device in registry.get("devices") or []:
            if not isinstance(device, dict):
                continue
            raw_categories = device.get("category_ids") or device.get("capabilities") or []
            if not isinstance(raw_categories, (list, tuple, set)):
                raw_categories = [raw_categories]
            categories = {_lower(value) for value in raw_categories if _text(value)}
            raw_actions = device.get("actions") or []
            if not isinstance(raw_actions, (list, tuple, set)):
                raw_actions = [raw_actions]
            actions = {
                _lower(value).replace("-", "_").replace(" ", "_")
                for value in raw_actions
                if _text(value)
            }
            if "climate" not in categories or not actions.intersection({"set_temperature", "set_hvac_mode"}):
                continue
            integration_id = _text(device.get("integration_id"))
            device_id = _text(device.get("id") or device.get("ref"))
            if not integration_id or not device_id:
                continue
            room = _text(device.get("room") or device.get("area")) or "Unassigned"
            name = _text(device.get("name") or device.get("display_name") or device.get("friendly_name") or device_id)
            rows.append(
                {
                    "source": integration_id,
                    "source_label": _integration_source_label(integration_id),
                    "room": room,
                    "name": name,
                    "value": f"{integration_id}::{device_id}",
                    "label": f"{room} — {name}",
                }
            )
    except Exception:
        logger.debug("Could not load integrated thermostats", exc_info=True)

    rows.sort(key=lambda row: (_lower(row.get("source_label")), _lower(row.get("room")), _lower(row.get("name"))))
    known = {_text(row.get("value")) for row in rows}
    options: List[Dict[str, Any]] = [
        {"value": "", "label": "Automatic (recommended)"},
        {"value": "__none__", "label": "None — disable Climate panel"},
    ]
    if current and current != "__none__" and current not in known:
        options.append({"value": current, "label": f"{current} (unavailable)"})
    grouped: Dict[str, List[Dict[str, str]]] = {}
    labels: Dict[str, str] = {}
    for row in rows:
        source = _text(row.get("source"))
        grouped.setdefault(source, []).append({"value": _text(row.get("value")), "label": _text(row.get("label"))})
        labels[source] = _text(row.get("source_label"))
    for source in sorted(grouped, key=lambda value: _lower(labels.get(value) or value)):
        options.append({"label": labels.get(source) or _integration_source_label(source), "options": grouped[source]})
    return {
        "ready": bool(rows),
        "options": options,
        "message": "" if rows else "Connect a thermostat integration to choose a thermostat.",
    }


def _clean_terminal_text(value: Any) -> str:
    text_value = _text(value)
    if not text_value:
        return ""
    clean = _ANSI_ESCAPE_RE.sub("", text_value).replace("\r", "")
    clean = "".join(ch for ch in clean if ch == "\t" or ord(ch) >= 32)
    return clean.strip()


def _ensure_agent_labs_dirs() -> None:
    for path in (
        FIRMWARE_WORKSPACE_ROOT,
        FIRMWARE_WEB_FLASH_ROOT,
        FIRMWARE_PREBUILT_ROOT,
    ):
        path.mkdir(parents=True, exist_ok=True)


def _active_flash_session_summaries() -> List[str]:
    summaries: List[str] = []
    with _FIRMWARE_SESSION_LOCK:
        for session in list(_FIRMWARE_SESSIONS.values()):
            if not isinstance(session, dict) or not bool(session.get("active")):
                continue
            label = _text(session.get("display_name")) or _text(session.get("selector")) or "firmware session"
            summaries.append(label)
    return summaries


def _clean_firmware_workspace() -> Dict[str, Any]:
    active = _active_flash_session_summaries()
    if active:
        joined = ", ".join(active[:3])
        more = "" if len(active) <= 3 else f" and {len(active) - 3} more"
        raise RuntimeError(f"Stop the active firmware session(s) first: {joined}{more}.")

    legacy_paths = (
        FIRMWARE_WORKSPACE_ROOT / "firmware_configs",
        FIRMWARE_WORKSPACE_ROOT / "firmware_builds",
        FIRMWARE_WORKSPACE_ROOT / "runner",
        FIRMWARE_WORKSPACE_ROOT / "platformio",
        FIRMWARE_WORKSPACE_ROOT / "home",
        FIRMWARE_WORKSPACE_ROOT / "cache",
    )
    removed: List[str] = []
    for path in (FIRMWARE_WEB_FLASH_ROOT, FIRMWARE_PREBUILT_ROOT, *legacy_paths):
        if path.exists():
            shutil.rmtree(path, ignore_errors=True)
            removed.append(path.name)
    _ensure_agent_labs_dirs()
    return {
        "ok": True,
        "removed": removed,
        "message": (
            "Cleaned firmware cache: "
            + (", ".join(removed) if removed else "nothing to remove")
            + "."
        ),
    }


def _semver_tuple(value: Any) -> tuple[int, int, int, int]:
    token = _lower(value)
    if not token:
        return (0, 0, 0, 0)
    if token.startswith("v"):
        token = token[1:].strip()
    matches = list(re.finditer(r"[0-9]+(?:\.[0-9]+){0,2}", token))
    dotted_matches = [item for item in matches if "." in item.group(0)]
    match = dotted_matches[-1] if dotted_matches else (matches[-1] if matches else None)
    core = match.group(0) if match else "0.0.0"
    parts = (core.split(".") + ["0", "0", "0"])[:3]
    suffix = token[match.end() :] if match else ""
    revision_match = re.search(r"(?:rev|r)[._-]?(\d+)", suffix)
    try:
        return (
            int(parts[0]),
            int(parts[1]),
            int(parts[2]),
            int(revision_match.group(1)) if revision_match else 0,
        )
    except Exception:
        return (0, 0, 0, 0)


def _known_firmware_version(value: Any) -> str:
    token = _text(value)
    if _lower(token) in {"unknown", "unavailable", "none", "null"}:
        return ""
    return token


def _installed_version_key(selector: Any, template_key: Any) -> str:
    selector_token = _text(selector)
    template_token = _text(template_key)
    if not selector_token or not template_token:
        return ""
    return f"{selector_token}|{template_token}"


def _load_recorded_firmware_version(selector: Any, template_key: Any) -> Dict[str, str]:
    key = _installed_version_key(selector, template_key)
    if not key:
        return {}
    with contextlib.suppress(Exception):
        raw = redis_client.hget(FIRMWARE_INSTALLED_VERSION_HASH_KEY, key)
        if raw:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return {str(k): _text(v) for k, v in parsed.items() if _text(k)}
    return {}


def _save_recorded_firmware_version(
    selector: Any,
    template_key: Any,
    version: Any,
    *,
    display_name: Any = "",
    source: str = "",
) -> None:
    key = _installed_version_key(selector, template_key)
    version_token = _text(version)
    if not key or not version_token:
        return
    payload = {
        "selector": _text(selector),
        "template_key": _text(template_key),
        "version": version_token,
        "display_name": _text(display_name),
        "source": _text(source),
        "updated_at": str(time.time()),
    }
    redis_client.hset(FIRMWARE_INSTALLED_VERSION_HASH_KEY, key, json.dumps(payload, ensure_ascii=False))


def _load_ota_migration(selector: Any, template_key: Any) -> Dict[str, Any]:
    key = _installed_version_key(selector, template_key)
    if not key:
        return {}
    with contextlib.suppress(Exception):
        raw = redis_client.hget(FIRMWARE_OTA_MIGRATION_HASH_KEY, key)
        if raw:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return dict(parsed)
    return {}


def _save_ota_migration(
    selector: Any,
    template_key: Any,
    migration: Dict[str, Any],
    version: Any,
    stage: str,
) -> None:
    key = _installed_version_key(selector, template_key)
    if not key:
        return
    payload = {
        "selector": _text(selector),
        "template_key": _text(template_key),
        "migration_id": _text(migration.get("id")),
        "version": _text(version),
        "stage": _lower(stage),
        "updated_at": time.time(),
    }
    redis_client.hset(FIRMWARE_OTA_MIGRATION_HASH_KEY, key, json.dumps(payload, ensure_ascii=False))


def _clear_ota_migration(selector: Any, template_key: Any) -> None:
    key = _installed_version_key(selector, template_key)
    if not key:
        return
    with contextlib.suppress(Exception):
        redis_client.hdel(FIRMWARE_OTA_MIGRATION_HASH_KEY, key)


def _firmware_version_snapshot(
    selector: str,
    template_key: str,
    device_info: Dict[str, Any],
    latest_version: str,
    *,
    update_if_missing_installed: bool = False,
) -> Dict[str, Any]:
    device_version = _known_firmware_version(device_info.get("project_version"))
    recorded = _load_recorded_firmware_version(selector, template_key)
    recorded_version = _known_firmware_version(recorded.get("version"))
    installed_version = device_version or recorded_version
    source = "device" if device_version else ("recorded" if recorded_version else "")
    versioned_update = bool(
        latest_version
        and installed_version
        and _semver_tuple(latest_version) > _semver_tuple(installed_version)
    )
    missing_installed_update = bool(latest_version and not installed_version and update_if_missing_installed)
    update_available = versioned_update
    return {
        "latest": latest_version,
        "installed": installed_version,
        "source": source,
        "recorded": recorded_version,
        "device": device_version,
        "update_available": update_available,
        "missing_installed_update": missing_installed_update,
    }


def _system_update_required(installed_version: Any, minimum_version: Any) -> bool:
    minimum = _known_firmware_version(minimum_version)
    if not minimum:
        return False
    installed = _known_firmware_version(installed_version)
    if not installed:
        return True
    return _semver_tuple(installed) < _semver_tuple(minimum)


def _remote_json(url: str, *, force_refresh: bool = False) -> Any:
    target = _text(url)
    if not target:
        raise RuntimeError("Remote JSON URL is missing.")

    now = time.time()
    if not force_refresh:
        with _REMOTE_JSON_LOCK:
            cached = _REMOTE_JSON_CACHE.get(target)
            cached_ts = float(cached.get("ts") or 0.0) if isinstance(cached, dict) else 0.0
            if isinstance(cached, dict) and (now - cached_ts) < _REMOTE_JSON_CACHE_TTL_SECONDS:
                if "data" in cached:
                    return copy.deepcopy(cached.get("data"))
                error_value = _text(cached.get("error"))
                if error_value:
                    raise RuntimeError(error_value)

    req = urllib_request.Request(
        target,
        headers={
            "User-Agent": "Tater/1.0",
            "Accept": "application/vnd.github+json, application/json, text/plain, */*",
        },
    )
    try:
        with urllib_request.urlopen(req, timeout=_REMOTE_TEMPLATE_FETCH_TIMEOUT_SECONDS) as response:
            charset = response.headers.get_content_charset() or "utf-8"
            payload = json.loads(response.read().decode(charset, errors="replace"))
    except urllib_request.HTTPError as exc:
        message = f"Failed to fetch remote JSON from {target}: HTTP {int(exc.code or 0)}."
        with _REMOTE_JSON_LOCK:
            _REMOTE_JSON_CACHE[target] = {"ts": now, "error": message}
        raise RuntimeError(message) from exc
    except Exception as exc:
        message = f"Failed to fetch remote JSON from {target}: {_text(exc) or exc.__class__.__name__}."
        with _REMOTE_JSON_LOCK:
            _REMOTE_JSON_CACHE[target] = {"ts": now, "error": message}
        raise RuntimeError(message) from exc

    with _REMOTE_JSON_LOCK:
        _REMOTE_JSON_CACHE[target] = {"ts": now, "data": copy.deepcopy(payload)}
    return payload


def _local_json(path: Path) -> Any:
    if not path.is_file():
        raise RuntimeError(f"Local JSON file was not found: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeError(f"Local JSON file did not parse: {path}") from exc


def _firmware_manifest_source(template_key: Any = "") -> Dict[str, Any]:
    key = _lower(template_key)
    if key in _ECHO_FIRMWARE_TARGETS:
        return {
            "latest_url": _ECHO_FIRMWARE_MANIFEST_URL,
            "manifest_url": _ECHO_FIRMWARE_MANIFEST_URL,
            "release_base_url": _ECHO_FIRMWARE_RELEASE_BASE_URL,
            "raw_base_url": _ECHO_FIRMWARE_RELEASE_BASE_URL,
            "local_manifest": _ECHO_FIRMWARE_LOCAL_MANIFEST,
            "local_roots": _ECHO_FIRMWARE_LOCAL_ROOTS,
            "format": "echo_targets",
        }
    if key in {"satellite1_rpi_standalone", "satellite1_rpi_satellite"}:
        return {
            "latest_url": _SAT1_RPI_FIRMWARE_LATEST_URL,
            "raw_base_url": _SAT1_RPI_FIRMWARE_RAW_BASE_URL,
            "local_latest": _SAT1_RPI_FIRMWARE_LOCAL_LATEST,
            "local_roots": _SAT1_RPI_FIRMWARE_LOCAL_ROOTS,
        }
    if key == "thirdreality_s420":
        return {
            "latest_url": _S420_FIRMWARE_LATEST_URL,
            "raw_base_url": _S420_FIRMWARE_RAW_BASE_URL,
            "local_latest": _S420_FIRMWARE_LOCAL_LATEST,
            "local_roots": _S420_FIRMWARE_LOCAL_ROOTS,
        }
    return {
        "latest_url": _NATIVE_FIRMWARE_LATEST_URL,
        "raw_base_url": _NATIVE_FIRMWARE_RAW_BASE_URL,
        "local_latest": _NATIVE_FIRMWARE_LOCAL_LATEST,
        "local_roots": _NATIVE_FIRMWARE_LOCAL_ROOTS,
    }


def _native_firmware_raw_url(path_or_url: Any, *, raw_base_url: str = _NATIVE_FIRMWARE_RAW_BASE_URL) -> str:
    token = _text(path_or_url).strip()
    if not token:
        return ""
    parsed = urllib_parse.urlparse(token)
    if parsed.scheme and parsed.netloc:
        return token
    clean = token.lstrip("/")
    quoted = "/".join(urllib_parse.quote(part) for part in clean.split("/") if part)
    return f"{raw_base_url.rstrip('/')}/{quoted}"


def _native_firmware_local_path(
    path_or_url: Any,
    *,
    local_roots: tuple[Path, ...] = _NATIVE_FIRMWARE_LOCAL_ROOTS,
    local_base: Optional[Path] = None,
) -> Optional[Path]:
    token = _text(path_or_url).strip()
    if not token:
        return None
    parsed = urllib_parse.urlparse(token)
    if parsed.scheme and parsed.netloc:
        return None
    clean = token.lstrip("/")
    if clean.startswith("firmware/native_satellite/"):
        clean = clean[len("firmware/native_satellite/") :]
    candidates: List[Path] = []
    if isinstance(local_base, Path):
        candidates.append(local_base / clean)
    for root in local_roots:
        candidates.extend(
            (
                root / clean,
                root / "release_assets" / clean,
                root / "prebuilt_firmware" / clean,
            )
        )
    for path in candidates:
        if path.is_file():
            return path
    return candidates[0] if candidates else _SOURCE_ROOT / clean


def _native_manifest_key_for_template(template_key: Any) -> str:
    token = _lower(template_key)
    return _NATIVE_FIRMWARE_TEMPLATE_TO_MANIFEST_KEY.get(token, token)


def _native_template_key_for_manifest(manifest_key: Any) -> str:
    token = _lower(manifest_key)
    return _NATIVE_FIRMWARE_MANIFEST_TO_TEMPLATE_KEY.get(token, token)


def _load_echo_firmware_manifest(
    source: Dict[str, Any],
    *,
    force_refresh: bool = False,
) -> Dict[str, Any]:
    manifest_url = _text(source.get("manifest_url"))
    local_manifest = source.get("local_manifest")
    try:
        manifest_payload = _remote_json(manifest_url, force_refresh=force_refresh)
        manifest_source = "remote"
    except Exception:
        manifest_payload = _local_json(local_manifest)
        manifest_source = "local"
        manifest_url = str(local_manifest)

    if not isinstance(manifest_payload, dict):
        raise RuntimeError("Tater Echo firmware manifest did not parse into an object.")
    targets = manifest_payload.get("targets")
    if not isinstance(targets, dict):
        raise RuntimeError("Tater Echo firmware manifest is missing its targets object.")
    version = _text(manifest_payload.get("version"))
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?", version):
        raise RuntimeError("Tater Echo firmware manifest has an invalid version.")

    release_base_url = _text(source.get("release_base_url")).rstrip("/")
    devices: List[Dict[str, Any]] = []
    for raw_target, raw_device in targets.items():
        target = _lower(raw_target)
        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", target) or not isinstance(raw_device, dict):
            continue
        raw_system_policy = raw_device.get("system_ota")
        if raw_system_policy is not None and not isinstance(raw_system_policy, dict):
            raise RuntimeError(f"Tater Echo {target} System OTA policy is invalid.")
        minimum_system_version = _text(
            raw_system_policy.get("minimum_system_version")
            if isinstance(raw_system_policy, dict)
            else ""
        ) or version
        if not re.fullmatch(
            r"v[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?",
            minimum_system_version,
        ):
            raise RuntimeError(f"Tater Echo {target} minimum system version is invalid.")
        raw_artifacts = raw_device.get("artifacts") if isinstance(raw_device.get("artifacts"), dict) else {}
        artifacts: Dict[str, Dict[str, Any]] = {}
        for kind in ("factory", "ota", "ota_bridge", "system"):
            if kind == "ota" and not _as_bool(raw_device.get("ota"), False):
                continue
            if kind == "ota_bridge" and not _as_bool(raw_device.get("ota"), False):
                continue
            if kind == "system" and not _as_bool(raw_device.get("ota"), False):
                continue
            if kind == "factory" and not _as_bool(raw_device.get("factory_install"), False):
                continue
            raw_artifact = raw_artifacts.get(kind) if isinstance(raw_artifacts.get(kind), dict) else None
            if not isinstance(raw_artifact, dict):
                continue
            raw_name = _text(raw_artifact.get("name"))
            name = Path(raw_name).name
            sha256 = _lower(raw_artifact.get("sha256"))
            size_bytes = _as_int(raw_artifact.get("size"), 0, minimum=0)
            if not name or name != raw_name or not re.fullmatch(r"[0-9a-f]{64}", sha256) or size_bytes < 1:
                raise RuntimeError(f"Tater Echo {target} {kind} artifact metadata is invalid.")
            artifact_path = (
                f"{release_base_url}/{urllib_parse.quote(name, safe='')}"
                if manifest_source == "remote"
                else name
            )
            artifacts[kind] = {
                "kind": kind,
                "path": artifact_path,
                "name": name,
                "sha256": sha256,
                "size_bytes": size_bytes,
                "flash_transport": (
                    "tater_native_system_ota"
                    if kind == "system"
                    else "tater_native_ota"
                    if kind in {"ota", "ota_bridge"}
                    else "external_factory_installer"
                ),
                "browser_flash_supported": False,
                "instructions_url": (
                    f"https://github.com/{_ECHO_FIRMWARE_GITHUB_OWNER}/{_ECHO_FIRMWARE_GITHUB_REPO}/blob/main/"
                    f"factory/{_ECHO_FACTORY_GUIDE_DIRECTORIES.get(target, target)}/README.md"
                    if kind == "factory"
                    else ""
                ),
            }
        if not artifacts:
            continue
        raw_migrations = raw_device.get("ota_migrations")
        migrations: List[Dict[str, Any]] = []
        if raw_migrations is not None and not isinstance(raw_migrations, list):
            raise RuntimeError(f"Tater Echo {target} OTA migrations are invalid.")
        for raw_migration in raw_migrations or []:
            if not isinstance(raw_migration, dict):
                raise RuntimeError(f"Tater Echo {target} OTA migration is invalid.")
            migration_id = _lower(raw_migration.get("id"))
            capability = _lower(raw_migration.get("required_capability"))
            minimum = _as_int(raw_migration.get("minimum_capability_version"), 0, minimum=0)
            bridge_kind = _lower(raw_migration.get("bridge_artifact"))
            final_kind = _lower(raw_migration.get("final_artifact")) or "ota"
            if (
                not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", migration_id)
                or not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", capability)
                or minimum < 1
                or bridge_kind == final_kind
                or bridge_kind not in artifacts
                or final_kind not in artifacts
                or artifacts[bridge_kind].get("flash_transport") != "tater_native_ota"
                or artifacts[final_kind].get("flash_transport") != "tater_native_ota"
            ):
                raise RuntimeError(f"Tater Echo {target} OTA migration is invalid.")
            migrations.append(
                {
                    "id": migration_id,
                    "required_capability": capability,
                    "minimum_capability_version": minimum,
                    "bridge_artifact": bridge_kind,
                    "final_artifact": final_kind,
                }
            )
        display_version = version[1:] if version.startswith("v") else version
        devices.append(
            {
                "key": target,
                "label": _text(raw_device.get("display_name")) or f"Tater Echo {target}",
                "board": _text(raw_device.get("amazon_codename")) or target,
                "firmware_target": target,
                "firmware_version": version,
                "display_version": display_version,
                "minimum_system_version": minimum_system_version,
                "project": "tater.echo",
                "flash_transport": "tater_native_ota",
                "artifacts": artifacts,
                "ota_migrations": migrations,
                "ota_policy": copy.deepcopy(raw_device.get("ota_policy")),
                "support": {
                    key: copy.deepcopy(value)
                    for key, value in raw_device.items()
                    if key != "artifacts"
                },
            }
        )

    if not devices:
        raise RuntimeError("Tater Echo firmware manifest has no usable targets.")
    payload = copy.deepcopy(manifest_payload)
    payload.update(
        {
            "kind": "tater_echo_firmware",
            "project": "tater.echo",
            "version": version,
            "display_version": version[1:] if version.startswith("v") else version,
            "latest_url": _text(source.get("latest_url")) or manifest_url,
            "manifest_url": manifest_url,
            "manifest_path": "firmware-manifest.json",
            "devices": devices,
            "devices_by_key": {_lower(row.get("key")): dict(row) for row in devices},
        }
    )
    return payload


def _load_native_firmware_manifest(*, force_refresh: bool = False, template_key: Any = "") -> Dict[str, Any]:
    latest_payload: Any
    source = _firmware_manifest_source(template_key)
    if _lower(source.get("format")) == "echo_targets":
        return _load_echo_firmware_manifest(source, force_refresh=force_refresh)
    latest_url = _text(source.get("latest_url"))
    local_latest = source.get("local_latest")
    local_roots = source.get("local_roots") if isinstance(source.get("local_roots"), tuple) else ()
    raw_base_url = _text(source.get("raw_base_url"))
    try:
        latest_payload = _remote_json(latest_url, force_refresh=force_refresh)
        latest_source = "remote"
    except Exception:
        latest_payload = _local_json(local_latest)
        latest_source = "local"
        latest_url = str(local_latest)

    if not isinstance(latest_payload, dict):
        raise RuntimeError("Native firmware latest.json did not parse into an object.")

    manifest_ref = _text(latest_payload.get("manifest"))
    if not manifest_ref:
        raise RuntimeError("Native firmware latest.json is missing a manifest path.")

    manifest_url = _native_firmware_raw_url(manifest_ref, raw_base_url=raw_base_url)
    try:
        manifest_payload = _remote_json(manifest_url, force_refresh=force_refresh) if latest_source == "remote" else None
    except Exception:
        manifest_payload = None
    if not isinstance(manifest_payload, dict):
        local_base = (
            Path(latest_url).parent
            if latest_source == "local" and not urllib_parse.urlparse(manifest_ref).scheme
            else None
        )
        local_manifest_path = _native_firmware_local_path(
            manifest_ref,
            local_roots=local_roots,
            local_base=local_base,
        )
        if not isinstance(local_manifest_path, Path):
            raise RuntimeError("Native firmware manifest is unavailable.")
        manifest_payload = _local_json(local_manifest_path)
        manifest_url = str(local_manifest_path)

    if not isinstance(manifest_payload, dict):
        raise RuntimeError("Native firmware manifest did not parse into an object.")
    devices = manifest_payload.get("devices")
    if not isinstance(devices, list):
        raise RuntimeError("Native firmware manifest is missing its devices list.")

    version = _text(manifest_payload.get("version")) or _text(latest_payload.get("version"))
    payload = copy.deepcopy(manifest_payload)
    payload["version"] = version
    payload["latest_url"] = latest_url
    payload["manifest_url"] = manifest_url
    payload["manifest_path"] = manifest_ref
    payload["devices_by_key"] = {
        _lower(row.get("key")): dict(row)
        for row in devices
        if isinstance(row, dict) and _text(row.get("key"))
    }
    return payload


def _native_firmware_info(template_key: Any, *, force_refresh: bool = False) -> Dict[str, Any]:
    key = _lower(template_key)
    manifest_key = _native_manifest_key_for_template(key)
    try:
        manifest = _load_native_firmware_manifest(force_refresh=force_refresh, template_key=key)
    except Exception as exc:
        return {
            "available": False,
            "template_key": key,
            "native_key": manifest_key,
            "reason": "manifest_unavailable",
            "error": _text(exc) or exc.__class__.__name__,
        }

    devices_by_key = manifest.get("devices_by_key") if isinstance(manifest.get("devices_by_key"), dict) else {}
    device = devices_by_key.get(manifest_key) if isinstance(devices_by_key.get(manifest_key), dict) else None
    if not isinstance(device, dict):
        return {
            "available": False,
            "template_key": key,
            "native_key": manifest_key,
            "reason": "missing_device",
            "version": _text(manifest.get("version")),
            "manifest_url": _text(manifest.get("manifest_url")),
        }

    artifacts = device.get("artifacts") if isinstance(device.get("artifacts"), dict) else {}
    return {
        "available": bool(artifacts.get("ota") or artifacts.get("factory")),
        "template_key": key,
        "native_key": manifest_key,
        "version": _text(device.get("firmware_version")) or _text(manifest.get("version")),
        "display_version": _text(device.get("display_version")) or _text(manifest.get("display_version")),
        "manifest_url": _text(manifest.get("manifest_url")),
        "latest_url": _text(manifest.get("latest_url")),
        "device": copy.deepcopy(device),
        "artifacts": copy.deepcopy(artifacts),
        "native": True,
    }


def _native_firmware_device_keys(*, force_refresh: bool = False) -> set[str]:
    keys: set[str] = set()
    for source_key in ("", "thirdreality_s420", "satellite1_rpi_standalone", "biscuit"):
        try:
            manifest = _load_native_firmware_manifest(force_refresh=force_refresh, template_key=source_key)
        except Exception:
            continue
        devices_by_key = manifest.get("devices_by_key") if isinstance(manifest.get("devices_by_key"), dict) else {}
        for raw_key, raw_device in devices_by_key.items():
            key = _lower(raw_key)
            template_key = _native_template_key_for_manifest(key)
            device = raw_device if isinstance(raw_device, dict) else {}
            artifacts = device.get("artifacts") if isinstance(device.get("artifacts"), dict) else {}
            has_artifact = any(
                isinstance(artifacts.get(kind), dict) and bool(_text(artifacts[kind].get("path")))
                for kind in ("ota", "factory")
            )
            if key and has_artifact:
                keys.add(key)
            if template_key and has_artifact:
                keys.add(template_key)
    return keys


def _prebuilt_firmware_info(template_key: Any, *, force_refresh: bool = False) -> Dict[str, Any]:
    key = _lower(template_key)
    native = _native_firmware_info(key, force_refresh=force_refresh)
    if bool(native.get("available")) or _text(native.get("error")) or key in _PREBUILT_FIRMWARE_TEMPLATE_KEYS:
        return native
    if key not in _PREBUILT_FIRMWARE_TEMPLATE_KEYS:
        return {"available": False, "template_key": key, "reason": "not_prebuilt"}
    return native


def _prebuilt_artifact_meta(context: Dict[str, Any], kind: str) -> Dict[str, Any]:
    prebuilt = context.get("prebuilt_firmware") if isinstance(context.get("prebuilt_firmware"), dict) else {}
    artifacts = prebuilt.get("artifacts") if isinstance(prebuilt.get("artifacts"), dict) else {}
    artifact = artifacts.get(_lower(kind)) if isinstance(artifacts.get(_lower(kind)), dict) else None
    if not isinstance(artifact, dict):
        label = _text(context.get("template_label")) or _text(context.get("template_key")) or "firmware"
        raise RuntimeError(f"No prebuilt {kind} firmware artifact is available for {label}.")
    path = _text(artifact.get("path"))
    if not path:
        raise RuntimeError(f"Prebuilt {kind} firmware artifact is missing its path.")
    return dict(artifact)


def _prebuilt_artifact_available(context: Dict[str, Any], kind: str) -> bool:
    if _lower(kind) == "ota" and context.get("ota_supported") is False:
        return False
    prebuilt = context.get("prebuilt_firmware") if isinstance(context.get("prebuilt_firmware"), dict) else {}
    artifacts = prebuilt.get("artifacts") if isinstance(prebuilt.get("artifacts"), dict) else {}
    artifact = artifacts.get(_lower(kind)) if isinstance(artifacts.get(_lower(kind)), dict) else None
    return isinstance(artifact, dict) and bool(_text(artifact.get("path")))


def _prebuilt_cache_path(context: Dict[str, Any], artifact: Dict[str, Any]) -> Path:
    version = _sanitize_token(
        _text((context.get("prebuilt_firmware") or {}).get("version") if isinstance(context.get("prebuilt_firmware"), dict) else "")
        or _text(context.get("firmware_version"))
        or "latest"
    )
    template_key = _sanitize_token(context.get("template_key"))
    name = Path(_text(artifact.get("path"))).name or f"{template_key}-{_text(artifact.get('kind')) or 'firmware'}.bin"
    return FIRMWARE_PREBUILT_ROOT / version / template_key / name


def _prebuilt_binary_is_valid(path: Path, artifact: Dict[str, Any]) -> bool:
    if not path.is_file():
        return False
    expected_size = _as_int(artifact.get("size_bytes"), 0, minimum=0)
    if expected_size and int(path.stat().st_size) != expected_size:
        return False
    expected_sha = _lower(artifact.get("sha256"))
    if expected_sha:
        actual_sha = _file_sha256(path)
        if actual_sha != expected_sha:
            return False
    return True


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest().lower()


def _stream_prebuilt_firmware_response(response: Any, target_path: Path, artifact: Dict[str, Any]) -> None:
    expected_size = _as_int(artifact.get("size_bytes"), 0, minimum=0)
    expected_sha = _lower(artifact.get("sha256"))
    digest = hashlib.sha256() if expected_sha else None
    received_size = 0

    with target_path.open("wb") as output:
        while True:
            chunk = response.read(_PREBUILT_FIRMWARE_DOWNLOAD_CHUNK_BYTES)
            if not chunk:
                break
            received_size += len(chunk)
            if expected_size and received_size > expected_size:
                raise RuntimeError(f"Downloaded prebuilt firmware exceeded its expected size: {target_path.name}.")
            output.write(chunk)
            if digest is not None:
                digest.update(chunk)

    if expected_size and received_size != expected_size:
        raise RuntimeError(f"Downloaded prebuilt firmware has the wrong size: {target_path.name}.")
    if digest is not None and digest.hexdigest().lower() != expected_sha:
        raise RuntimeError(f"Downloaded prebuilt firmware failed checksum verification: {target_path.name}.")


def _download_prebuilt_firmware_binary(
    context: Dict[str, Any],
    kind: str,
    *,
    force_refresh: bool = False,
) -> Dict[str, Any]:
    artifact = _prebuilt_artifact_meta(context, kind)
    target_path = _prebuilt_cache_path(context, artifact)
    prebuilt = context.get("prebuilt_firmware") if isinstance(context.get("prebuilt_firmware"), dict) else {}
    native_firmware = bool(prebuilt.get("native")) or bool(context.get("native_firmware"))
    if not native_firmware:
        raise RuntimeError("Only Tater Native firmware artifacts are supported.")
    source = _firmware_manifest_source(context.get("template_key"))
    url = _native_firmware_raw_url(artifact.get("path"), raw_base_url=_text(source.get("raw_base_url")))
    local_roots = source.get("local_roots") if isinstance(source.get("local_roots"), tuple) else ()
    manifest_url = _text(prebuilt.get("manifest_url"))
    manifest_parsed = urllib_parse.urlparse(manifest_url)
    local_base = Path(manifest_url).parent if manifest_url and not manifest_parsed.scheme else None
    local_path = _native_firmware_local_path(
        artifact.get("path"),
        local_roots=local_roots,
        local_base=local_base,
    )
    if not force_refresh and _prebuilt_binary_is_valid(target_path, artifact):
        return {
            "path": target_path,
            "artifact": artifact,
            "url": url,
            "cached": True,
        }

    target_path.parent.mkdir(parents=True, exist_ok=True)
    if not url:
        raise RuntimeError("Prebuilt firmware URL is missing.")
    tmp_path = target_path.with_name(f".{target_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        if isinstance(local_path, Path) and local_path.is_file():
            shutil.copy2(local_path, tmp_path)
        else:
            req = urllib_request.Request(
                url,
                headers={
                    "User-Agent": "Tater/1.0",
                    "Accept": "application/octet-stream, */*",
                    "Cache-Control": "no-cache",
                    "Pragma": "no-cache",
                },
            )
            with urllib_request.urlopen(req, timeout=_PREBUILT_FIRMWARE_DOWNLOAD_TIMEOUT_SECONDS) as response:
                _stream_prebuilt_firmware_response(response, tmp_path, artifact)
        if not _prebuilt_binary_is_valid(tmp_path, artifact):
            raise RuntimeError(f"Downloaded prebuilt firmware failed verification: {target_path.name}.")
        tmp_path.replace(target_path)
    except Exception:
        with contextlib.suppress(Exception):
            tmp_path.unlink()
        raise
    return {
        "path": target_path,
        "artifact": artifact,
        "url": url,
        "cached": False,
    }


def _prebuilt_artifact_ui_summary(prebuilt: Dict[str, Any]) -> Dict[str, Any]:
    artifacts = prebuilt.get("artifacts") if isinstance(prebuilt.get("artifacts"), dict) else {}
    return {
        "available": bool(prebuilt.get("available")),
        "version": _text(prebuilt.get("version")),
        "manifest_url": _text(prebuilt.get("manifest_url")),
        "error": _text(prebuilt.get("error")),
        "native": bool(prebuilt.get("native")),
        "artifacts": {
            kind: {
                "kind": _text(row.get("kind") or kind),
                "path": _text(row.get("path")),
                "size_bytes": _as_int(row.get("size_bytes"), 0, minimum=0),
                "sha256": _text(row.get("sha256")),
                "flash_size": _text(row.get("flash_size")),
                "flash_mode": _text(row.get("flash_mode")),
                "flash_freq": _text(row.get("flash_freq")),
                "flash_transport": _text(row.get("flash_transport")),
                "soc": _text(row.get("soc")),
                "requires_debug_board": _as_bool(row.get("requires_debug_board"), False),
                "browser_flash_supported": _as_bool(row.get("browser_flash_supported"), True),
                "instructions_url": _text(row.get("instructions_url")),
            }
            for kind, row in artifacts.items()
            if isinstance(row, dict)
        },
    }


def _prebuilt_firmware_panel_summary(*, force_refresh: bool = False) -> Dict[str, Any]:
    manifests: List[Dict[str, Any]] = []
    errors: List[str] = []
    for source_key in ("", "thirdreality_s420", "satellite1_rpi_standalone", "biscuit"):
        try:
            manifests.append(
                _load_native_firmware_manifest(
                    force_refresh=force_refresh,
                    template_key=source_key,
                )
            )
        except Exception as exc:
            errors.append(_text(exc) or exc.__class__.__name__)
    if not manifests:
        return {
            "available": False,
            "version": "",
            "device_count": 0,
            "manifest_url": "",
            "latest_url": _NATIVE_FIRMWARE_LATEST_URL,
            "error": "; ".join(errors),
            "native": True,
        }
    available_devices: List[Dict[str, Any]] = []
    versions: List[str] = []
    for manifest in manifests:
        version = _text(manifest.get("version"))
        if version and version not in versions:
            versions.append(version)
        devices = manifest.get("devices") if isinstance(manifest.get("devices"), list) else []
        for row in devices:
            if not isinstance(row, dict):
                continue
            artifacts = row.get("artifacts") if isinstance(row.get("artifacts"), dict) else {}
            if any(
                isinstance(artifacts.get(kind), dict) and bool(_text(artifacts[kind].get("path")))
                for kind in ("ota", "factory")
            ):
                available_devices.append(row)
    first_manifest = manifests[0]
    return {
        "available": bool(available_devices),
        "version": versions[0] if len(versions) == 1 else "Multiple versions",
        "device_count": len(available_devices),
        "manifest_url": _text(first_manifest.get("manifest_url")),
        "latest_url": _text(first_manifest.get("latest_url")),
        "error": "",
        "native": True,
    }


def _template_spec_by_key(template_key: str) -> Optional[Dict[str, Any]]:
    token = _lower(template_key)
    for spec in _TEMPLATE_SPECS:
        if _lower(spec.get("key")) == token:
            return dict(spec)
    return None


def _native_template_specs(*, force_refresh: bool = False) -> List[Dict[str, Any]]:
    native_keys = _native_firmware_device_keys(force_refresh=force_refresh)
    if not native_keys:
        return []
    return [dict(spec) for spec in _TEMPLATE_SPECS if _lower(spec.get("key")) in native_keys]


def _native_template_spec_by_key(template_key: Any, *, force_refresh: bool = False) -> Optional[Dict[str, Any]]:
    token = _lower(template_key)
    if not token:
        return None
    for spec in _native_template_specs(force_refresh=force_refresh):
        if _lower(spec.get("key")) == token:
            return dict(spec)
    return None


def _is_usb_recovery_selector(selector: Any) -> bool:
    return _text(selector) == _FIRMWARE_USB_RECOVERY_SELECTOR


def _usb_recovery_client_row(template_spec: Dict[str, Any]) -> Dict[str, Any]:
    template_label = _text(template_spec.get("label")) or _text(template_spec.get("key")) or "Firmware"
    return {
        "selector": _FIRMWARE_USB_RECOVERY_SELECTOR,
        "host": "",
        "port": 0,
        "connected": False,
        "selected": True,
        "firmware_usb_recovery": True,
        "source": "tater_native",
        "device_info": {
            "name": _lower(template_spec.get("key")) or "usb_recovery",
            "friendly_name": f"{template_label} Browser USB Recovery",
            "model": "USB Serial",
            "project_name": _text(template_spec.get("label")),
        },
    }


def _firmware_action_client_row(selector: str, template_spec: Dict[str, Any]) -> Dict[str, Any]:
    selector_token = _text(selector)
    if _is_usb_recovery_selector(selector_token):
        return _usb_recovery_client_row(template_spec)

    if selector_token.startswith("native:"):
        with contextlib.suppress(Exception):
            from . import native_satellite

            native_status = native_satellite.run_on_runtime_loop(native_satellite.status(), timeout=3.0)
            native_clients = native_status.get("clients") if isinstance(native_status, dict) and isinstance(native_status.get("clients"), dict) else {}
            native_row = native_clients.get(selector_token)
            if isinstance(native_row, dict):
                capabilities = native_row.get("capabilities") if isinstance(native_row.get("capabilities"), dict) else {}
                return {
                    "selector": selector_token,
                    "host": _text(native_row.get("host")),
                    "port": 0,
                    "connected": bool(native_row.get("connected")),
                    "selected": True,
                    "room": _text(native_row.get("room")),
                    "source": "tater_native",
                    "device_info": {
                        "name": _text(native_row.get("device_id")) or selector_token,
                        "friendly_name": _text(native_row.get("device_name")) or selector_token,
                        "manufacturer": "Tater",
                        "model": _text(native_row.get("board")) or "native",
                        "project_name": "tater.native_satellite",
                        "project_version": _text(native_row.get("firmware_version")),
                    },
                    "metadata": {
                        "native_selected": True,
                        "native_connected": bool(native_row.get("connected")),
                        "native_protocol": 1,
                        "native_transport": "websocket",
                        "board": _text(native_row.get("board")),
                        "capabilities": capabilities,
                    },
                }

    client_row = esphome_runtime.client_row_snapshot_sync(selector_token)
    if not isinstance(client_row, dict):
        client_row = {}
    else:
        client_row = dict(client_row)

    registry_row = esphome_runtime.satellite_lookup(selector_token)
    registry_meta = registry_row.get("metadata") if isinstance(registry_row.get("metadata"), dict) else {}
    registry_selected = bool(registry_meta.get("native_selected"))

    if not client_row and isinstance(registry_row, dict) and registry_row:
        client_row = {
            "selector": selector_token,
            "host": _text(registry_row.get("host")) or esphome_runtime.satellite_host_from_selector(selector_token),
            "port": _as_int(registry_meta.get("native_port") or registry_row.get("port"), 0),
            "connected": False,
            "selected": registry_selected,
            "source": _text(registry_row.get("source")) or "satellite_registry",
            "device_info": {},
        }

    if client_row:
        client_row.setdefault("selector", selector_token)
        if not _text(client_row.get("host")):
            client_row["host"] = _text(registry_row.get("host")) or esphome_runtime.satellite_host_from_selector(selector_token)
        client_row["selected"] = bool(client_row.get("selected")) or registry_selected
        device_info = client_row.get("device_info") if isinstance(client_row.get("device_info"), dict) else {}
        if not device_info and isinstance(registry_row, dict):
            display_name = _text(registry_row.get("name")) or selector_token
            client_row["device_info"] = {
                "name": display_name,
                "friendly_name": display_name,
            }
    return client_row


def _display_profile_save(selector: str, values: Dict[str, str]) -> None:
    raw_target = _text(values.get("display_target")) or _text(values.get("selector")) or _text(values.get("device_name"))
    target = _display_target_key(raw_target)
    if not target:
        return
    target_label = _text(values.get("display_target_label"))
    if not target_label and raw_target and raw_target != target:
        target_label = raw_target
    slots = {
        alias: _text(values.get(key))
        for alias, key in {**_S3BOX_DISPLAY_SLOT_KEYS, **_DISPLAY_ROOM_TEMPERATURE_SLOT_KEYS}.items()
        if _text(values.get(key))
    }
    payload = {
        "target": target,
        "target_label": target_label,
        "template": _text(values.get("display_profile_kind")) or "s3box_display",
        "screen_target": _lower(values.get("display_screen_target")),
        "selector": _text(selector),
        "thermostat": _text(values.get("display_thermostat")),
        "updated_at": time.time(),
        "slots": slots,
    }
    redis_client.hset(DISPLAY_PROFILE_HASH_KEY, target, json.dumps(payload, ensure_ascii=False))
    _cleanup_stale_display_profiles(target, _text(selector))


def _display_profile_rows_from_store() -> Dict[str, Dict[str, Any]]:
    rows: Dict[str, Dict[str, Any]] = {}
    try:
        raw_rows = redis_client.hgetall(DISPLAY_PROFILE_HASH_KEY)
    except Exception:
        return rows
    if not isinstance(raw_rows, dict):
        return rows
    for raw_key, raw_value in raw_rows.items():
        fallback_target = _text(raw_key)
        if not fallback_target:
            continue
        try:
            parsed = json.loads(_text(raw_value))
        except Exception:
            continue
        if not isinstance(parsed, dict):
            continue
        template = _lower(parsed.get("template"))
        if template and template not in {"s3box_display", "native_screen"}:
            continue
        raw_target = _text(parsed.get("target")) or fallback_target
        target = _display_target_key(raw_target)
        if not target:
            continue
        slots = parsed.get("slots") if isinstance(parsed.get("slots"), dict) else {}
        target_label = _text(parsed.get("target_label"))
        if not target_label and raw_target and raw_target != target:
            target_label = raw_target
        rows[target] = {
            **parsed,
            "target": target,
            "target_label": target_label,
            "slots": {str(key): _text(value) for key, value in slots.items() if _text(key)},
        }
    return rows


def _add_display_identity_token(tokens: Set[str], value: Any) -> None:
    token = _display_target_key(value)
    if token:
        tokens.add(token)


def _display_selector_identity_tokens(selector: Any, host: Any = "") -> Set[str]:
    tokens: Set[str] = set()
    selector_token = _text(selector)
    host_token = _host_from_url_or_host(host)
    if selector_token:
        _add_display_identity_token(tokens, selector_token)
        if selector_token.startswith("host:"):
            _add_display_identity_token(tokens, selector_token[5:])
    if not host_token and selector_token:
        with contextlib.suppress(Exception):
            host_token = _selector_host(selector_token)
    if host_token:
        _add_display_identity_token(tokens, host_token)
        _add_display_identity_token(tokens, f"host:{host_token}")
    return tokens


def _display_profile_identity_tokens(target: str, profile: Dict[str, Any]) -> Set[str]:
    tokens: Set[str] = set()
    _add_display_identity_token(tokens, target)
    for value in (
        profile.get("target"),
        profile.get("display_target"),
        profile.get("selector"),
        profile.get("id"),
        profile.get("host"),
        profile.get("device"),
        profile.get("device_name"),
    ):
        _add_display_identity_token(tokens, value)
    selector = _text(profile.get("selector"))
    if selector.startswith("host:"):
        _add_display_identity_token(tokens, selector[5:])
    host = _host_from_url_or_host(profile.get("host"))
    if host:
        _add_display_identity_token(tokens, f"host:{host}")
    return tokens


def _display_context_identity_tokens(selector: str, context: Dict[str, Any]) -> Set[str]:
    item = context.get("item") if isinstance(context.get("item"), dict) else {}
    host = _text(context.get("host")) or _text(item.get("host"))
    tokens = _display_selector_identity_tokens(selector, host)
    for value in (
        context.get("display_target"),
        context.get("display_name"),
        item.get("id"),
        item.get("selector"),
        item.get("host"),
    ):
        _add_display_identity_token(tokens, value)
    return tokens


def _saved_display_profile_for_context(
    target: str,
    selector: str,
    context: Dict[str, Any],
    saved_profiles: Dict[str, Dict[str, Any]],
) -> Tuple[Dict[str, Any], str]:
    direct = saved_profiles.get(target) if isinstance(saved_profiles.get(target), dict) else {}
    if direct:
        return direct, target

    context_tokens = _display_context_identity_tokens(selector, context)
    if not context_tokens:
        return {}, ""
    for saved_target, saved_profile in saved_profiles.items():
        if not isinstance(saved_profile, dict):
            continue
        if _display_profile_identity_tokens(saved_target, saved_profile).intersection(context_tokens):
            return saved_profile, saved_target
    return {}, ""


def _cleanup_stale_display_profiles(target: str, selector: str) -> None:
    target_token = _display_target_key(target)
    selector_tokens = _display_selector_identity_tokens(selector)
    if not target_token or not selector_tokens:
        return
    for saved_target, saved_profile in _display_profile_rows_from_store().items():
        saved_target_token = _display_target_key(saved_target)
        if not saved_target_token or saved_target_token == target_token:
            continue
        if not _display_profile_identity_tokens(saved_target, saved_profile).intersection(selector_tokens):
            continue
        with contextlib.suppress(Exception):
            redis_client.hdel(DISPLAY_PROFILE_HASH_KEY, saved_target)


def _display_slot_aliases(screen_target: Any = "") -> Tuple[str, ...]:
    if _lower(screen_target) == "rook":
        return _ROOK_DISPLAY_SLOT_ALIASES
    return tuple(_S3BOX_DISPLAY_SLOT_KEYS)


def _display_room_temperature_aliases(screen_target: Any = "") -> Tuple[str, ...]:
    maximum = 3 if _lower(screen_target) == "rook" else 6
    return tuple(f"room_temp_{index}" for index in range(1, maximum + 1))


def _display_sensor_field_rows(
    slots: Dict[str, str],
    sensor_select: Dict[str, Any],
    aliases: Optional[Tuple[str, ...]] = None,
) -> List[Dict[str, Any]]:
    ready = bool(sensor_select.get("ready"))
    message = _text(sensor_select.get("message"))
    options = copy.deepcopy(sensor_select.get("options")) if isinstance(sensor_select.get("options"), list) else []
    blank_option = next(
        (
            row
            for row in options
            if isinstance(row, dict)
            and _text(row.get("value")) == ""
            and not row.get("options")
        ),
        None,
    )
    if blank_option is None:
        options.insert(0, {"value": "", "label": "Do not show"})
    else:
        blank_option["label"] = "Do not show"
    fields: List[Dict[str, Any]] = []
    for alias in aliases or tuple(_S3BOX_DISPLAY_SLOT_KEYS):
        profile_key = _S3BOX_DISPLAY_SLOT_KEYS[alias]
        fields.append(
            {
                "key": alias,
                "label": _S3BOX_SENSOR_FIELD_LABELS.get(profile_key) or _firmware_field_label(profile_key),
                "type": "select",
                "value": _text(slots.get(alias)),
                "options": copy.deepcopy(options),
                "disabled": not ready,
                "description": (
                    "Choose the Tater sensor shown in this display slot, or select Do not show."
                    if ready
                    else message or "Install Environment Core to choose display sensors."
                ),
            }
        )
    return fields


def _display_room_temperature_field_rows(
    slots: Dict[str, str],
    sensor_select: Dict[str, Any],
    aliases: Tuple[str, ...],
) -> List[Dict[str, Any]]:
    ready = bool(sensor_select.get("ready"))
    message = _text(sensor_select.get("message"))
    options = copy.deepcopy(sensor_select.get("options")) if isinstance(sensor_select.get("options"), list) else []
    return [
        {
            "key": alias,
            "label": f"Room Temperature {index}",
            "type": "select",
            "value": _text(slots.get(alias)),
            "options": copy.deepcopy(options),
            "disabled": not ready,
            "description": (
                "Choose a temperature sensor. Tater uses the room assigned to that sensor as its label."
                if ready
                else message
            ),
        }
        for index, alias in enumerate(aliases, start=1)
    ]


def _display_thermostat_field(
    current_value: Any,
    thermostat_select: Dict[str, Any],
) -> Dict[str, Any]:
    current = _text(current_value)
    ready = bool(thermostat_select.get("ready"))
    message = _text(thermostat_select.get("message"))
    options = copy.deepcopy(thermostat_select.get("options")) if isinstance(thermostat_select.get("options"), list) else []
    known_values: Set[str] = set()
    for option in options:
        if not isinstance(option, dict):
            continue
        if isinstance(option.get("options"), list):
            known_values.update(
                _text(row.get("value"))
                for row in option["options"]
                if isinstance(row, dict)
            )
        elif "value" in option:
            known_values.add(_text(option.get("value")))
    if current and current not in known_values:
        options.insert(2, {"value": current, "label": f"{current} (unavailable)"})
    return {
        "key": "thermostat",
        "label": "Thermostat",
        "type": "select",
        "value": current,
        "options": options,
        "disabled": False,
        "description": (
            "Automatic prefers a thermostat assigned to this satellite's room, then uses the first available thermostat."
            if ready
            else message
        ),
    }


def _display_sensor_slots_from_context(
    context: Dict[str, Any],
    saved_profile: Dict[str, Any],
    aliases: Optional[Tuple[str, ...]] = None,
) -> Dict[str, str]:
    visible_aliases = aliases or tuple(_S3BOX_DISPLAY_SLOT_KEYS)
    saved_slots = saved_profile.get("slots") if isinstance(saved_profile.get("slots"), dict) else {}
    if saved_slots:
        return {alias: _text(saved_slots.get(alias)) for alias in visible_aliases}
    return {alias: "" for alias in visible_aliases}


def refresh_saved_display_sensor_profiles(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Read saved selections without rebuilding the cached sensor options."""
    profiles = payload.get("profiles")
    if not isinstance(profiles, list) or not profiles:
        return payload

    saved_profiles = _display_profile_rows_from_store()
    refreshed = []
    for profile in profiles:
        if not isinstance(profile, dict) or not isinstance(profile.get("fields"), list):
            refreshed.append(profile)
            continue

        target = _text(profile.get("target"))
        selector = _text(profile.get("selector"))
        saved, _ = _saved_display_profile_for_context(target, selector, {}, saved_profiles)
        if not saved:
            refreshed.append(profile)
            continue

        slots = saved.get("slots") if isinstance(saved.get("slots"), dict) else {}
        selections = {
            key: _text(slots.get(key))
            for key in (*_S3BOX_DISPLAY_SLOT_KEYS, *_DISPLAY_ROOM_TEMPERATURE_SLOT_KEYS)
        }
        selections["thermostat"] = _text(saved.get("thermostat"))
        fields = [
            {**field, "value": selections[field["key"]]}
            if isinstance(field, dict) and field.get("key") in selections else field
            for field in profile["fields"]
        ]
        refreshed.append({**profile, "fields": fields, "updated_at": saved.get("updated_at")})

    return {**payload, "profiles": refreshed}


def _display_sensor_profile_from_context(
    selector: str,
    context: Dict[str, Any],
    sensor_select: Dict[str, Any],
    room_temperature_select: Dict[str, Any],
    saved_profiles: Dict[str, Dict[str, Any]],
    thermostat_select: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    profile_kind = _lower(context.get("template_key"))
    if profile_kind not in {"s3box_display", "native_screen"}:
        return None
    raw_target = _text(context.get("display_target_label")) or _text(context.get("display_target")) or _text(selector)
    target = _display_target_key(context.get("display_target")) or _display_target_key(raw_target)
    if not target:
        return None
    saved_profile, saved_profile_target = _saved_display_profile_for_context(target, _text(selector), context, saved_profiles)
    item = context.get("item") if isinstance(context.get("item"), dict) else {}
    screen_target = _lower(context.get("screen_target") or saved_profile.get("screen_target"))
    aliases = _display_slot_aliases(screen_target)
    slots = _display_sensor_slots_from_context(context, saved_profile, aliases)
    saved_slots = saved_profile.get("slots") if isinstance(saved_profile.get("slots"), dict) else {}
    room_aliases = (
        _display_room_temperature_aliases(screen_target)
        if profile_kind == "native_screen" and screen_target in _NATIVE_SCREEN_TARGETS
        else ()
    )
    room_slots = {alias: _text(saved_slots.get(alias)) for alias in room_aliases}
    thermostat_state = thermostat_select or {
        "ready": False,
        "options": [
            {"value": "", "label": "Automatic (recommended)"},
            {"value": "__none__", "label": "None — disable Climate panel"},
        ],
        "message": "Connect a thermostat integration to choose a thermostat.",
    }
    target_label = _text(saved_profile.get("target_label"))
    if not target_label:
        target_label = _text(context.get("display_target_label"))
    if not target_label and raw_target and raw_target != target:
        target_label = raw_target
    return {
        "target": target,
        "target_label": target_label,
        "selector": _text(selector),
        "title": _text(item.get("title")) or target,
        "detail": _text(item.get("subtitle") or item.get("detail")),
        "connected": bool(item.get("connected")),
        "updated_at": saved_profile.get("updated_at"),
        "display_url": _text(context.get("display_base_url")),
        "profile_kind": profile_kind,
        "screen_target": screen_target,
        "_saved_target": saved_profile_target,
        "fields": [
            *(
                [{"key": "weather_slots_section", "type": "section", "label": "Weather sensors", "description": "Choose the readings shown on the home screen."}]
                if room_aliases
                else []
            ),
            *_display_sensor_field_rows(slots, sensor_select, aliases),
            *(
                [
                    {"key": "thermostat_section", "type": "section", "label": "Climate thermostat", "description": "Choose the thermostat controlled from this satellite's screen."},
                    _display_thermostat_field(saved_profile.get("thermostat"), thermostat_state),
                    {"key": "room_temperature_slots_section", "type": "section", "label": "Climate room temperatures", "description": "Choose up to three rooms on Rook or six rooms on other Echo screens."},
                ]
                if room_aliases
                else []
            ),
            *_display_room_temperature_field_rows(room_slots, room_temperature_select, room_aliases),
        ],
    }


def _display_sensor_profiles_payload(display_contexts: List[Dict[str, Any]]) -> Dict[str, Any]:
    sensor_select = _tater_sensor_select_state("")
    room_temperature_select = _room_temperature_sensor_select_state("")
    thermostat_select = _thermostat_select_state("")
    saved_profiles = _display_profile_rows_from_store()
    profiles_by_target: Dict[str, Dict[str, Any]] = {}
    attached_saved_targets: Set[str] = set()

    for row in display_contexts:
        selector = _text(row.get("selector"))
        context = row.get("context") if isinstance(row.get("context"), dict) else {}
        profile = _display_sensor_profile_from_context(
            selector,
            context,
            sensor_select,
            room_temperature_select,
            saved_profiles,
            thermostat_select,
        )
        if isinstance(profile, dict) and _text(profile.get("target")):
            saved_target = _text(profile.pop("_saved_target", ""))
            if saved_target and saved_target != _text(profile.get("target")):
                attached_saved_targets.add(saved_target)
            profiles_by_target[_text(profile.get("target"))] = profile

    for target, saved_profile in saved_profiles.items():
        if target in profiles_by_target or target in attached_saved_targets:
            continue
        slots = saved_profile.get("slots") if isinstance(saved_profile.get("slots"), dict) else {}
        target_label = _text(saved_profile.get("target_label"))
        screen_target = _lower(saved_profile.get("screen_target"))
        aliases = _display_slot_aliases(screen_target)
        saved_template = _text(saved_profile.get("template")) or "s3box_display"
        room_aliases = (
            _display_room_temperature_aliases(screen_target)
            if saved_template == "native_screen" and screen_target in _NATIVE_SCREEN_TARGETS
            else ()
        )
        profiles_by_target[target] = {
            "target": target,
            "target_label": target_label,
            "selector": _text(saved_profile.get("selector")),
            "title": target_label or target,
            "detail": f"Display target: {target}" if target_label and target_label != target else "Saved display sensor profile",
            "connected": False,
            "updated_at": saved_profile.get("updated_at"),
            "display_url": _tater_display_base_url_for_selector(saved_profile.get("selector") or target),
            "profile_kind": saved_template,
            "screen_target": screen_target,
            "fields": [
                *(
                    [{"key": "weather_slots_section", "type": "section", "label": "Weather sensors", "description": "Choose the readings shown on the home screen."}]
                    if room_aliases
                    else []
                ),
                *_display_sensor_field_rows(
                    {alias: _text(slots.get(alias)) for alias in aliases},
                    sensor_select,
                    aliases,
                ),
                *(
                    [
                        {"key": "thermostat_section", "type": "section", "label": "Climate thermostat", "description": "Choose the thermostat controlled from this satellite's screen."},
                        _display_thermostat_field(saved_profile.get("thermostat"), thermostat_select),
                        {"key": "room_temperature_slots_section", "type": "section", "label": "Climate room temperatures", "description": "Choose up to three rooms on Rook or six rooms on other Echo screens."},
                    ]
                    if room_aliases
                    else []
                ),
                *_display_room_temperature_field_rows(
                    {alias: _text(slots.get(alias)) for alias in room_aliases},
                    room_temperature_select,
                    room_aliases,
                ),
            ],
        }

    profiles = sorted(
        profiles_by_target.values(),
        key=lambda item: (
            not bool(item.get("connected")),
            _lower(item.get("title")),
            _lower(item.get("target")),
        ),
    )
    active = next((_text(row.get("target")) for row in profiles if bool(row.get("connected"))), "")
    if not active and profiles:
        active = _text(profiles[0].get("target"))
    return {
        "ready": bool(sensor_select.get("ready")) or bool(room_temperature_select.get("ready")) or bool(thermostat_select.get("ready")),
        "message": _text(sensor_select.get("message") or room_temperature_select.get("message") or thermostat_select.get("message")),
        "profiles": profiles,
        "active_target": active,
    }


def _display_url_entity_match(row: Dict[str, Any]) -> bool:
    kind = _lower(row.get("kind"))
    if "text" not in kind:
        return False
    haystack = " ".join(
        _lower(row.get(key))
        for key in ("key", "name", "label", "object_id")
        if _text(row.get(key))
    )
    return "tater display url" in haystack or "tater_display_url" in haystack


def _display_target_entity_match(row: Dict[str, Any]) -> bool:
    kind = _lower(row.get("kind"))
    if "text" not in kind:
        return False
    haystack = " ".join(
        _lower(row.get(key))
        for key in ("key", "name", "label", "object_id")
        if _text(row.get(key))
    )
    return "tater display target" in haystack or "tater_display_target" in haystack


def _display_entity_key(selector: str, matcher: Any) -> str:
    for refresh in (False, True):
        try:
            payload = (
                esphome_runtime.refresh_entity_catalog(selector, timeout=20.0)
                if refresh
                else esphome_runtime.entities_for_selector(selector)
            )
        except Exception:
            continue
        rows = payload.get("entities") if isinstance(payload.get("entities"), list) else []
        rows = list(rows)
        if not rows:
            rows = list(payload.get("entity_rows") or []) if isinstance(payload.get("entity_rows"), list) else []
        for row in rows:
            if isinstance(row, dict) and matcher(row):
                return _text(row.get("key"))
    return ""


def _display_url_entity_key(selector: str) -> str:
    return _display_entity_key(selector, _display_url_entity_match)


def _display_target_entity_key(selector: str) -> str:
    return _display_entity_key(selector, _display_target_entity_match)


def _display_target_key(value: Any) -> str:
    token = _lower(value)
    if not token:
        return ""
    clean = re.sub(r"[^a-z0-9]+", "_", token).strip("_")
    return clean or token


def _apply_s3box_display_url(selector: str, display_url: str) -> Dict[str, Any]:
    selector_token = _text(selector)
    clean_url = _normalize_http_base_url(display_url)
    if not selector_token or not clean_url:
        return {"applied": False, "reason": "missing_selector_or_url"}
    entity_key = _display_url_entity_key(selector_token)
    if not entity_key:
        return {"applied": False, "reason": "entity_missing"}
    try:
        esphome_runtime.command_entity(
            selector_token,
            entity_key=entity_key,
            command="text_set",
            value=clean_url,
            timeout=20.0,
        )
    except Exception as exc:
        return {
            "applied": False,
            "reason": "command_failed",
            "error": _text(exc) or exc.__class__.__name__,
            "entity_key": entity_key,
            "display_url": clean_url,
        }
    return {
        "applied": True,
        "entity_key": entity_key,
        "display_url": clean_url,
    }


def _apply_s3box_display_target(selector: str, target: str) -> Dict[str, Any]:
    selector_token = _text(selector)
    target_token = _text(target)
    if not selector_token or not target_token:
        return {"applied": False, "reason": "missing_selector_or_target"}
    entity_key = _display_target_entity_key(selector_token)
    if not entity_key:
        return {"applied": False, "reason": "entity_missing"}
    try:
        esphome_runtime.command_entity(
            selector_token,
            entity_key=entity_key,
            command="text_set",
            value=target_token,
            timeout=20.0,
        )
    except Exception as exc:
        return {
            "applied": False,
            "reason": "command_failed",
            "error": _text(exc) or exc.__class__.__name__,
            "entity_key": entity_key,
        }
    return {
        "applied": True,
        "entity_key": entity_key,
        "display_target": target_token,
    }


def _save_display_sensor_profile(payload: Dict[str, Any]) -> Dict[str, Any]:
    body = payload if isinstance(payload, dict) else {}
    raw_target = _text(body.get("target") or body.get("display_target"))
    target = _display_target_key(raw_target)
    selector = _text(body.get("selector") or body.get("id")) or target
    if not target:
        raise ValueError("target is required")
    if not selector:
        raise ValueError("selector is required")

    slot_source = body.get("slots") if isinstance(body.get("slots"), dict) else {}
    values: Dict[str, str] = {}
    values["display_target"] = target
    target_label = _text(body.get("target_label")) if "target_label" in body else ""
    if target_label and _display_target_key(target_label) == target and target_label != target:
        values["display_target_label"] = target_label
    elif "target_label" in body:
        values.pop("display_target_label", None)
    elif raw_target and raw_target != target:
        values["display_target_label"] = raw_target
    values["selector"] = selector
    profile_kind = _lower(body.get("profile_kind"))
    if profile_kind not in {"s3box_display", "native_screen"}:
        profile_kind = "native_screen" if selector.startswith("native:") else "s3box_display"
    values["display_profile_kind"] = profile_kind
    screen_target = _lower(body.get("screen_target"))
    if screen_target in _NATIVE_SCREEN_TARGETS:
        values["display_screen_target"] = screen_target
    if "thermostat" in slot_source:
        values["display_thermostat"] = _text(slot_source.get("thermostat"))
    elif "thermostat" in body:
        values["display_thermostat"] = _text(body.get("thermostat"))
    else:
        values["display_thermostat"] = ""
    for alias, profile_key in _S3BOX_DISPLAY_SLOT_KEYS.items():
        if alias in slot_source:
            values[profile_key] = _text(slot_source.get(alias))
        elif profile_key in slot_source:
            values[profile_key] = _text(slot_source.get(profile_key))
        elif alias in body:
            values[profile_key] = _text(body.get(alias))
        elif profile_key in body:
            values[profile_key] = _text(body.get(profile_key))
        else:
            values.setdefault(profile_key, "")
    for alias, profile_key in _DISPLAY_ROOM_TEMPERATURE_SLOT_KEYS.items():
        if alias in slot_source:
            values[profile_key] = _text(slot_source.get(alias))
        elif profile_key in slot_source:
            values[profile_key] = _text(slot_source.get(profile_key))
        elif alias in body:
            values[profile_key] = _text(body.get(alias))
        elif profile_key in body:
            values[profile_key] = _text(body.get(profile_key))
        else:
            values.setdefault(profile_key, "")
    _display_profile_save(selector, values)

    display_url = _normalize_http_base_url(body.get("display_url")) or _tater_display_base_url_for_selector(selector)
    if profile_kind == "s3box_display":
        display_url_result = _apply_s3box_display_url(selector, display_url) if display_url else {"applied": False, "reason": "missing_url"}
        display_target_result = _apply_s3box_display_target(selector, target)
    else:
        display_url_result = {"applied": False, "reason": "native_screen"}
        display_target_result = {"applied": False, "reason": "native_screen"}

    with contextlib.suppress(Exception):
        display_bus.request_display_refresh(target, reason="sensor_profile")
    if profile_kind == "native_screen":
        with contextlib.suppress(Exception):
            from . import display_climate, native_satellite

            weather = display_feed.build_weather_summary(selector=selector)
            native_satellite.run_on_runtime_loop(
                native_satellite.send_command(selector, "display.weather", weather),
                timeout=3.0,
            )
            climate = display_climate.build_climate_summary(selector=selector)
            native_satellite.run_on_runtime_loop(
                native_satellite.send_command(selector, "display.climate", climate),
                timeout=3.0,
            )

    display_name = target_label or (raw_target if raw_target and raw_target != target else target)
    message = f"Updated display sensors and climate controls for {display_name}."
    if display_name and display_name != target:
        message = f"{message} Device target set to {target}."
    if bool(display_url_result.get("applied")):
        message = f"{message} Display URL set to {_text(display_url_result.get('display_url'))}."
    elif _text(display_url_result.get("reason")) == "entity_missing":
        message = f"{message} Flash the latest S3Box firmware once to enable automatic Display URL updates."
    elif _text(display_url_result.get("reason")) == "command_failed":
        message = f"{message} Display URL update failed: {_text(display_url_result.get('error'))}."
    if _text(display_target_result.get("reason")) == "command_failed":
        message = f"{message} Display target update failed: {_text(display_target_result.get('error'))}."

    return {
        "ok": True,
        "action": "voice_display_sensors_save",
        "target": target,
        "target_label": target_label or (raw_target if raw_target and raw_target != target else ""),
        "selector": selector,
        "display_url": display_url,
        "profile_kind": profile_kind,
        "display_url_result": display_url_result,
        "display_target_result": display_target_result,
        "message": message,
    }

def _template_key_from_hardware_identity(value: Any) -> str:
    token = _lower(value).replace("_", "-")
    compact = re.sub(r"[^a-z0-9]+", "", token)
    if compact in {"atomecho", "m5stackatomecho"} or re.fullmatch(r"native-atom-echo-\d.*", token):
        return "atom_echo"
    if token in {"rook", "echo-spot", "echo-spot-2017", "echo-spot-1st-gen"} or compact in {
        "rook",
        "echospot2017",
        "echospot1stgen",
        "amazonechospot",
        "taterechospot",
    }:
        return "rook"
    if token in {"radar", "echo-2", "echo-2-2017", "echo-2nd-gen"} or compact in {
        "radar",
        "echo2",
        "echo22017",
        "echo2ndgen",
        "amazonecho2",
        "taterecho2",
    }:
        return "radar"
    if token in {"biscuit", "echo-dot-2", "echo-dot-gen-2"} or compact in {
        "biscuit",
        "echodot2",
        "echodotgen2",
        "amazonechodot2",
        "taterecho",
    }:
        return "biscuit"
    if token in {
        "cronos",
        "c76n8s",
        "echo-show-5-2nd-gen",
        "echo-show-5-2nd-generation",
        "echo-show-5-2021",
    } or compact in {
        "cronos",
        "c76n8s",
        "echoshow52ndgen",
        "echoshow52ndgeneration",
        "echoshow52021",
        "amazonechoshow52ndgeneration",
        "tatercronos",
        "taterechoshow52ndgen",
    }:
        return "cronos"
    if token in {"checkers", "echo-show-5", "echo-show-5-1st-gen"} or compact in {
        "checkers",
        "echoshow5",
        "echoshow51stgen",
        "amazonechoshow5",
        "taterechoshow",
    }:
        return "checkers"
    if token in {
        "athena",
        "a8h3n2",
        "echo-show-8-2nd-gen",
        "echo-show-8-2nd-generation",
        "echo-show-8-2021",
    } or compact in {
        "athena",
        "a8h3n2",
        "echoshow82ndgen",
        "echoshow82ndgeneration",
        "echoshow82021",
        "amazonechoshow82ndgeneration",
        "taterathena",
    }:
        return "athena"
    if token in {"crown", "echo-show-8", "echo-show-8-1st-gen"} or compact in {
        "crown",
        "echoshow8",
        "echoshow81stgen",
        "amazonechoshow8",
        "tatercrown",
        "taterechoshow8",
    }:
        return "crown"
    if token in {"satellite1-rpi-standalone", "sat1-rpi-standalone"} or compact in {
        "satellite1rpistandalone",
        "sat1rpistandalone",
        "tatersat1rpistandalone",
    }:
        return "satellite1_rpi_standalone"
    if token in {"satellite1-rpi-satellite", "sat1-rpi-satellite"} or compact in {
        "satellite1rpisatellite",
        "sat1rpisatellite",
        "tatersat1rpisatellite",
    }:
        return "satellite1_rpi_satellite"
    if token in {"s420", "tater-s420", "thirdreality-s420", "third-reality-s420"} or compact == "s420" or compact.startswith(
        ("taters420", "thirdrealitys420")
    ):
        return "thirdreality_s420"
    if token in {"s3-box", "s3-box-3", "esp32-s3-box", "esp32-s3-box-3"} or compact in {
        "s3box",
        "s3box3",
        "esp32s3box",
        "esp32s3box3",
    }:
        return "s3box_display"
    if token in {"voice-pe", "voicepe", "tater-vpe"} or compact in {"voicepe", "tatervpe", "vpe"}:
        return "voicepe"
    if token in {
        "satellite1-beta-rev41",
        "satellite1-beta",
        "sat1-beta-rev41",
        "sat1-beta",
    } or compact in {
        "satellite1betarev41",
        "satellite1beta",
        "sat1betarev41",
        "sat1beta",
    } or compact.startswith(
        ("sat1beta", "tatersat1beta", "nativesatellite1betarev41")
    ):
        return "satellite1_beta_rev41"
    if token in {"satellite1", "satellite-1", "sat1", "sat-1", "tater-sat1"} or compact in {
        "satellite1",
        "sat1",
        "tatersat1",
        "cores3",
        "coreboard",
    }:
        return "satellite1"
    if "xvf3800" in compact or compact in {"respeakerxvf3800", "taterrespeakerxvf3800"}:
        return "respeaker_xvf3800"
    return ""


def _match_template_spec(selector: str, client_row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    device_info = client_row.get("device_info") if isinstance(client_row.get("device_info"), dict) else {}
    metadata = client_row.get("metadata") if isinstance(client_row.get("metadata"), dict) else {}
    for value in (
        client_row.get("firmware_target"),
        client_row.get("board"),
        metadata.get("firmware_target"),
        metadata.get("board"),
        device_info.get("model"),
        device_info.get("project_version"),
        client_row.get("firmware_version"),
    ):
        template_key = _template_key_from_hardware_identity(value)
        if template_key:
            matched = _template_spec_by_key(template_key)
            if isinstance(matched, dict):
                return dict(matched)

    haystack = " ".join(
        part
        for part in [
            selector,
            client_row.get("selector"),
            client_row.get("host"),
            client_row.get("source"),
            client_row.get("board"),
            client_row.get("firmware_target"),
            metadata.get("board"),
            metadata.get("firmware_target"),
            client_row.get("device_id"),
            client_row.get("device_name"),
            client_row.get("firmware_version"),
            device_info.get("name"),
            device_info.get("friendly_name"),
            device_info.get("manufacturer"),
            device_info.get("model"),
            device_info.get("project_name"),
            device_info.get("project_version"),
        ]
        if _text(part)
    ).lower()
    normalized_haystack = re.sub(r"[^a-z0-9]+", " ", haystack).strip()
    compact_haystack = re.sub(r"[^a-z0-9]+", "", haystack)

    for spec in _TEMPLATE_SPECS:
        tokens = {_lower(token) for token in set(spec.get("match_tokens") or set()) if _text(token)}
        for token in tokens:
            if not token:
                continue
            normalized_token = re.sub(r"[^a-z0-9]+", " ", token).strip()
            compact_token = re.sub(r"[^a-z0-9]+", "", token)
            if token in haystack:
                return dict(spec)
            if normalized_token and normalized_token in normalized_haystack:
                return dict(spec)
            if len(compact_token) >= 4 and compact_token in compact_haystack:
                return dict(spec)
    return None


def _matched_template_key(selector: str, client_row: Dict[str, Any]) -> str:
    matched = _match_template_spec(selector, client_row)
    return _text(matched.get("key")) if isinstance(matched, dict) else ""


def _capability_version(capabilities: Dict[str, Any], name: Any) -> int:
    value = capabilities.get(_text(name))
    if isinstance(value, bool):
        return 1 if value else 0
    return _as_int(value, 0, minimum=0)


def _required_ota_migration(
    prebuilt_firmware: Dict[str, Any],
    capabilities: Dict[str, Any],
    pending: Dict[str, Any],
) -> Dict[str, Any]:
    device = prebuilt_firmware.get("device") if isinstance(prebuilt_firmware.get("device"), dict) else {}
    migrations = device.get("ota_migrations") if isinstance(device.get("ota_migrations"), list) else []
    release_version = _text(prebuilt_firmware.get("version"))
    for row in migrations:
        if not isinstance(row, dict):
            continue
        capability = _text(row.get("required_capability"))
        minimum = _as_int(row.get("minimum_capability_version"), 0, minimum=0)
        current = _capability_version(capabilities, capability)
        pending_matches = bool(
            _text(pending.get("migration_id")) == _text(row.get("id"))
            and _text(pending.get("version")) == release_version
        )
        if current < minimum:
            return {**row, "stage": "bridge", "current_capability_version": current}
        if pending_matches:
            return {**row, "stage": "final", "current_capability_version": current}
    return {}


def _echo_usb_upgrade_reason(device: Dict[str, Any], capabilities: Dict[str, Any]) -> str:
    policy = device.get("ota_policy")
    if policy is None:
        return ""
    if (not isinstance(policy, dict)
            or type(policy.get("package_schema")) is not int
            or policy["package_schema"] < 2
            or not _text(policy.get("platform"))):
        return "Echo OTA platform policy is invalid; update is blocked."
    if (_capability_version(capabilities, "ota_package_schema") < policy["package_schema"]
            or _text(capabilities.get("ota_platform")) != _text(policy["platform"])):
        return "One-time full USB upgrade required for this Echo hardware update. Wi-Fi, pairing and satellite settings are preserved by default; do not use rootfs-only repair."
    return ""


def _build_device_context(
    selector: str,
    client_row: Dict[str, Any],
    template_spec: Dict[str, Any],
    *,
    force_remote_refresh: bool = False,
) -> Optional[Dict[str, Any]]:
    if not isinstance(client_row, dict):
        return None

    if not isinstance(template_spec, dict):
        return None

    connected = bool(client_row.get("connected"))
    selected = bool(client_row.get("selected"))
    usb_recovery = bool(client_row.get("firmware_usb_recovery")) or _is_usb_recovery_selector(selector)
    if not (connected or selected or usb_recovery):
        return None

    template_key = _text(template_spec.get("key"))
    selector_token = _text(selector)
    native_firmware = selector_token.startswith("native:") or _text(client_row.get("source")) in {"tater_native", "native_satellite"}
    if not native_firmware and not usb_recovery:
        return None

    prebuilt_firmware = _prebuilt_firmware_info(template_key, force_refresh=force_remote_refresh)
    prebuilt_device = prebuilt_firmware.get("device") if isinstance(prebuilt_firmware.get("device"), dict) else {}

    host = _text(client_row.get("host")) or esphome_runtime.satellite_host_from_selector(selector_token)
    display_base_url = _tater_display_base_url_for_peer(host)
    device_info = client_row.get("device_info") if isinstance(client_row.get("device_info"), dict) else {}
    metadata = client_row.get("metadata") if isinstance(client_row.get("metadata"), dict) else {}
    capabilities = client_row.get("capabilities") if isinstance(client_row.get("capabilities"), dict) else {}
    if not capabilities and isinstance(metadata.get("capabilities"), dict):
        capabilities = metadata["capabilities"]
    usb_upgrade_reason = _echo_usb_upgrade_reason(prebuilt_device, capabilities)
    ota_supported = not (
        template_key in _ECHO_FIRMWARE_TARGETS
        and capabilities.get("ota") is False
    )
    ota_supported = ota_supported and not usb_upgrade_reason
    latest_firmware_version = (
        _text(prebuilt_firmware.get("version"))
        if bool(prebuilt_firmware.get("available")) and _text(prebuilt_firmware.get("version"))
        else _text(prebuilt_device.get("firmware_version"))
    )
    pending_migration = _load_ota_migration(selector_token, template_key)
    ota_migration = _required_ota_migration(prebuilt_firmware, capabilities, pending_migration)
    system_artifact = (
        (prebuilt_firmware.get("artifacts") or {}).get("system")
        if isinstance(prebuilt_firmware.get("artifacts"), dict)
        else None
    )
    system_ota_available = bool(
        isinstance(system_artifact, dict) and _text(system_artifact.get("path"))
    )
    system_ota_supported = _capability_version(capabilities, "system_ota_version") >= 1
    installed_system_version = _text(capabilities.get("system_version"))
    minimum_system_version = (
        _text(prebuilt_device.get("minimum_system_version"))
        or latest_firmware_version
    )
    system_update_available = bool(
        system_ota_available
        and _system_update_required(installed_system_version, minimum_system_version)
    )
    firmware_project = _text(prebuilt_device.get("project")) or "tater.native_satellite"
    matched_template_key = _matched_template_key(selector_token, client_row)
    update_if_missing_installed = bool(
        connected
        and not usb_recovery
        and matched_template_key
        and _lower(matched_template_key) == _lower(template_key)
    )
    version_snapshot = _firmware_version_snapshot(
        selector_token,
        template_key,
        device_info,
        latest_firmware_version,
        update_if_missing_installed=update_if_missing_installed,
    )
    if ota_migration:
        version_snapshot["update_available"] = True
    app_update_available = bool(version_snapshot.get("update_available"))
    if system_update_available:
        version_snapshot["update_available"] = True
    if usb_recovery:
        display_name = f"{_text(template_spec.get('label')) or 'Firmware'} Browser USB Recovery"
    else:
        display_name = (
            _text(device_info.get("friendly_name"))
            or _text(device_info.get("name"))
            or _text(client_row.get("selector"))
            or selector_token
        )

    links = [
        {"label": "Native Firmware Manifest", "href": _text(prebuilt_firmware.get("manifest_url"))},
        {"label": "Wake Word Requests", "href": _WAKE_WORD_REQUESTS_URL},
    ]

    model = _text(device_info.get("model"))
    project_name = _text(device_info.get("project_name"))
    detail_parts = [part for part in [host, model or project_name] if part]
    installed_firmware_version = _text(version_snapshot.get("installed"))
    firmware_badges: List[Dict[str, str]] = []
    if bool(version_snapshot.get("update_available")):
        firmware_badges.append({"label": "Firmware update available", "tone": "accent"})
    elif latest_firmware_version and installed_firmware_version:
        firmware_badges.append({"label": "Firmware current", "tone": "success"})
    elif latest_firmware_version:
        firmware_badges.append({"label": "Firmware version unknown", "tone": "muted"})

    room_name = _text(client_row.get("room")) or _text(metadata.get("room")) or _text(metadata.get("room_name")) or _text(metadata.get("area_name"))
    display_target_label = room_name if _lower(template_key) == "s3box_display" and room_name else display_name
    display_target = _display_target_key(display_target_label) or _sanitize_token(selector_token)
    item = {
        "id": selector_token,
        "selector": selector_token,
        "template_key": _text(template_spec.get("key")),
        "title": display_name,
        "subtitle": " • ".join(part for part in [host, _text(template_spec.get("label"))] if part),
        "detail": " • ".join(detail_parts),
        "template_label": _text(template_spec.get("label")),
        "template_url": "",
        "firmware_version": latest_firmware_version,
        "firmware_project": firmware_project,
        "installed_firmware_version": installed_firmware_version,
        "installed_firmware_version_source": _text(version_snapshot.get("source")),
        "installed_system_version": installed_system_version,
        "minimum_system_version": minimum_system_version,
        "system_ota_available": system_ota_available,
        "system_ota_supported": system_ota_supported,
        "system_update_available": system_update_available,
        "app_update_available": app_update_available,
        "firmware_update_available": bool(version_snapshot.get("update_available")),
        "firmware_update_status": (
            (
                f"App {installed_firmware_version or 'unknown'} • "
                f"Tater Linux {installed_system_version or 'unknown'} • "
                f"minimum {minimum_system_version or 'unknown'} • latest app {latest_firmware_version}"
            )
            if system_ota_available
            else f"Installed {installed_firmware_version} • latest {latest_firmware_version}"
            if installed_firmware_version and latest_firmware_version
            else (
                f"Latest {latest_firmware_version} • flash once to enable version checks"
                if latest_firmware_version
                else "Firmware version metadata unavailable"
            )
        ),
        "prebuilt_firmware_available": bool(prebuilt_firmware.get("available")),
        "prebuilt_firmware": _prebuilt_artifact_ui_summary(prebuilt_firmware),
        "ota_supported": ota_supported,
        "hero_badges": firmware_badges,
        "hero_image_src": esphome_ui_helpers.device_image_src(
            template_spec.get("key"),
            template_spec.get("label"),
            display_name,
            device_info.get("name"),
            device_info.get("friendly_name"),
            device_info.get("model"),
            device_info.get("project_name"),
        ),
        "hero_image_alt": f"{display_name} firmware target",
        "connected": connected,
        "sections": [],
        "links": [row for row in links if _text(row.get("href"))],
        "cli_available": False,
        "cli_reason": "Firmware flashing uses official Tater Native OTA and USB images; local builds are not required.",
        "host": host,
        "display_base_url": display_base_url,
        "display_target": display_target,
        "display_target_label": display_target_label if display_target_label != display_target else "",
        "native_firmware": True,
        "capabilities": copy.deepcopy(capabilities),
        "ota_migration": copy.deepcopy(ota_migration),
    }
    if not ota_supported:
        item["prebuilt_firmware"]["artifacts"].pop("ota", None)
        item["prebuilt_firmware"]["artifacts"].pop("ota_bridge", None)
        item["prebuilt_firmware"]["artifacts"].pop("system", None)
        item["firmware_update_status"] = usb_upgrade_reason or "This Echo build needs one USB/recovery update to enable OTA."
        item["usb_upgrade_required"] = bool(usb_upgrade_reason)

    return {
        "selector": selector_token,
        "host": host,
        "display_base_url": display_base_url,
        "display_name": display_name,
        "template_key": template_key,
        "template_label": _text(template_spec.get("label")),
        "firmware_version": latest_firmware_version,
        "firmware_project": firmware_project,
        "template_spec": template_spec,
        "template_ctx": {
            "template_doc": {"esp32": {"flash_size": _text(prebuilt_device.get("flash_size")) or "16MB"}},
            "source_kind": "native",
            "source_label": _text(prebuilt_firmware.get("manifest_url")),
        },
        "prebuilt_firmware": prebuilt_firmware,
        "ota_supported": ota_supported,
        "usb_upgrade_reason": usb_upgrade_reason,
        "native_firmware": True,
        "capabilities": copy.deepcopy(capabilities),
        "ota_migration": copy.deepcopy(ota_migration),
        "installed_system_version": installed_system_version,
        "minimum_system_version": minimum_system_version,
        "system_ota_available": system_ota_available,
        "system_ota_supported": system_ota_supported,
        "system_update_available": system_update_available,
        "app_update_available": app_update_available,
        "display_target": display_target,
        "display_target_label": display_target_label if display_target_label != display_target else "",
        "item": item,
    }


def _firmware_device_option(selector: str, client_row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if not isinstance(client_row, dict):
        return None

    selector_token = _text(selector)
    connected = bool(client_row.get("connected"))
    selected = bool(client_row.get("selected"))
    usb_recovery = bool(client_row.get("firmware_usb_recovery")) or _is_usb_recovery_selector(selector_token)
    if not (connected or selected or usb_recovery):
        return None

    if usb_recovery:
        return {
            "value": _FIRMWARE_USB_RECOVERY_SELECTOR,
            "label": "Browser USB Recovery",
            "title": "Browser USB Recovery",
            "host": "",
            "detail": "Choose a firmware family, then flash from this browser over Web Serial.",
            "connected": False,
        }

    device_info = client_row.get("device_info") if isinstance(client_row.get("device_info"), dict) else {}
    host = _text(client_row.get("host")) or esphome_runtime.satellite_host_from_selector(selector_token)
    title = (
        _text(device_info.get("friendly_name"))
        or _text(device_info.get("name"))
        or _text(client_row.get("selector"))
        or selector_token
    )
    model = _text(device_info.get("model")) or _text(device_info.get("project_name"))
    matched_template = _match_template_spec(selector_token, client_row)
    status_label = "" if connected else "offline"
    label_parts = [part for part in [title, host, status_label] if part]
    label = " • ".join(label_parts) or selector_token
    detail = " • ".join(part for part in [host, model, "" if connected else "USB flash/logs available"] if part)
    return {
        "value": selector_token,
        "label": label,
        "title": title,
        "host": host,
        "detail": detail,
        "connected": connected,
        "template_key": _text(matched_template.get("key")) if isinstance(matched_template, dict) else "",
        "hero_image_src": esphome_ui_helpers.device_image_src(
            matched_template.get("key") if isinstance(matched_template, dict) else "",
            matched_template.get("label") if isinstance(matched_template, dict) else "",
            client_row.get("firmware_target"),
            client_row.get("board"),
            (client_row.get("metadata") or {}).get("firmware_target") if isinstance(client_row.get("metadata"), dict) else "",
            (client_row.get("metadata") or {}).get("board") if isinstance(client_row.get("metadata"), dict) else "",
            device_info.get("model"),
            title,
        ),
        "hero_image_alt": f"{title} firmware target",
    }


def display_sensor_profiles_payload(status: Dict[str, Any]) -> Dict[str, Any]:
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    spec = _template_spec_by_key("s3box_display")
    display_contexts: List[Dict[str, Any]] = []

    for selector, client_row in sorted(clients.items(), key=lambda item: _lower(item[0])):
        selector_token = _text(selector)
        row = client_row if isinstance(client_row, dict) else {}
        if not selector_token:
            continue
        template_key = _matched_template_key(selector_token, row)
        context: Optional[Dict[str, Any]] = None
        if template_key == "s3box_display" and isinstance(spec, dict):
            try:
                context = _build_device_context(selector_token, row, dict(spec))
            except Exception:
                continue
        else:
            metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
            capabilities = row.get("capabilities") if isinstance(row.get("capabilities"), dict) else {}
            if not capabilities and isinstance(metadata.get("capabilities"), dict):
                capabilities = metadata.get("capabilities")
            device_info = row.get("device_info") if isinstance(row.get("device_info"), dict) else {}
            hardware_tokens = " ".join(
                _lower(value)
                for value in (
                    row.get("board"),
                    row.get("firmware_target"),
                    metadata.get("board"),
                    metadata.get("firmware_target"),
                    device_info.get("model"),
                )
                if _text(value)
            )
            native_screen = _as_bool(capabilities.get("screen_weather"), False) or any(
                target in hardware_tokens for target in _NATIVE_SCREEN_TARGETS
            )
            if not native_screen:
                continue
            screen_target = template_key if template_key in _NATIVE_SCREEN_TARGETS else ""
            if not screen_target:
                if "rook" in hardware_tokens:
                    screen_target = "rook"
                elif "athena" in hardware_tokens:
                    screen_target = "athena"
                elif "crown" in hardware_tokens:
                    screen_target = "crown"
                elif "cronos" in hardware_tokens:
                    screen_target = "cronos"
                elif "checkers" in hardware_tokens:
                    screen_target = "checkers"
            title = (
                _text(device_info.get("friendly_name"))
                or _text(row.get("name"))
                or _text(device_info.get("name"))
                or selector_token
            )
            host = _text(row.get("host"))
            model = _text(device_info.get("model")) or _text(metadata.get("board")) or "Tater screen"
            context = {
                "template_key": "native_screen",
                "screen_target": screen_target,
                "display_target": selector_token,
                "display_target_label": title,
                "display_base_url": "",
                "host": host,
                "item": {
                    "title": title,
                    "subtitle": " • ".join(part for part in (host, model) if part),
                    "detail": " • ".join(part for part in (host, model) if part),
                    "connected": bool(row.get("connected")),
                    "selector": selector_token,
                    "host": host,
                },
            }
        if isinstance(context, dict):
            display_contexts.append({"selector": selector_token, "context": context})
    return _display_sensor_profiles_payload(display_contexts)


def firmware_panel_payload(status: Dict[str, Any]) -> Dict[str, Any]:
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    cli_status = {
        "available": False,
        "label": "Prebuilt only",
        "detail": "Firmware flashing uses official Tater Native OTA and USB images; local builds are not required.",
    }

    native_template_specs = _native_template_specs()
    if not native_template_specs:
        native_template_specs = _native_template_specs(force_refresh=True)

    template_options = [
        {"value": _text(spec.get("key")), "label": _text(spec.get("label")) or _text(spec.get("key"))}
        for spec in native_template_specs
        if _text(spec.get("key"))
    ]
    devices: List[Dict[str, Any]] = []
    devices_by_template: Dict[str, List[Dict[str, Any]]] = {
        row["value"]: [] for row in template_options if _text(row.get("value"))
    }
    seen_devices: set[str] = set()
    seen_devices_by_template: Dict[str, set[str]] = {
        row["value"]: set() for row in template_options if _text(row.get("value"))
    }
    variants: Dict[str, Dict[str, Dict[str, Any]]] = {row["value"]: {} for row in template_options if _text(row.get("value"))}
    warnings: List[str] = []
    seen_warnings: set[str] = set()
    display_contexts: List[Dict[str, Any]] = []

    def append_device_option(device_option: Dict[str, Any], *, template_key: str = "") -> None:
        value = _text(device_option.get("value"))
        if not value:
            return
        if value not in seen_devices:
            seen_devices.add(value)
            devices.append(device_option)
        template_token = _text(template_key)
        if not template_token:
            return
        seen_for_template = seen_devices_by_template.setdefault(template_token, set())
        if value in seen_for_template:
            return
        seen_for_template.add(value)
        devices_by_template.setdefault(template_token, []).append(
            {
                **device_option,
                "template_key": template_token,
            }
        )

    for selector, client_row in sorted(clients.items(), key=lambda item: _lower(item[0])):
        selector_token = _text(selector)
        row = client_row if isinstance(client_row, dict) else {}
        matched_template_key = _matched_template_key(selector_token, row)
        device_option = _firmware_device_option(selector_token, row)
        if not isinstance(device_option, dict):
            continue
        candidate_specs: List[Dict[str, Any]] = []
        if matched_template_key:
            spec = _native_template_spec_by_key(matched_template_key)
            if isinstance(spec, dict):
                candidate_specs.append(spec)
        else:
            candidate_specs = [dict(spec) for spec in native_template_specs]

        for spec in candidate_specs:
            template_key = _text(spec.get("key"))
            if not template_key:
                continue
            try:
                context = _build_device_context(selector_token, row, dict(spec))
            except Exception as exc:
                message = f"{_text(spec.get('label')) or template_key}: {_text(exc) or 'Firmware template is unavailable.'}"
                if message not in seen_warnings:
                    seen_warnings.add(message)
                    warnings.append(message)
                continue
            if isinstance(context, dict):
                context_item = context["item"]
                if isinstance(context_item, dict):
                    context_item["unmatched_template"] = not bool(matched_template_key)
                append_device_option(
                    {
                        **device_option,
                        "template_key": template_key,
                        "unmatched_template": not bool(matched_template_key),
                    },
                    template_key=template_key,
                )
                variants.setdefault(template_key, {})[selector_token] = context["item"]
                if template_key == "s3box_display":
                    display_contexts.append({"selector": selector_token, "context": context})

    usb_recovery_option = _firmware_device_option(_FIRMWARE_USB_RECOVERY_SELECTOR, {"firmware_usb_recovery": True})
    if isinstance(usb_recovery_option, dict):
        for spec in native_template_specs:
            if not _as_bool(spec.get("usb_recovery"), True):
                continue
            template_key = _text(spec.get("key"))
            if not template_key:
                continue
            try:
                context = _build_device_context(
                    _FIRMWARE_USB_RECOVERY_SELECTOR,
                    _usb_recovery_client_row(dict(spec)),
                    dict(spec),
                )
            except Exception as exc:
                message = f"{_text(spec.get('label')) or template_key}: {_text(exc) or 'Firmware template is unavailable.'}"
                if message not in seen_warnings:
                    seen_warnings.add(message)
                    warnings.append(message)
                continue
            if isinstance(context, dict):
                append_device_option(usb_recovery_option, template_key=template_key)
                variants.setdefault(template_key, {})[_FIRMWARE_USB_RECOVERY_SELECTOR] = context["item"]

    active_template_key = ""
    active_selector = ""
    for template_option in template_options:
        candidate_key = _text(template_option.get("value"))
        candidate_devices = devices_by_template.get(candidate_key) if candidate_key else []
        first_real_device = next(
            (
                row
                for row in (candidate_devices or [])
                if isinstance(row, dict) and not _is_usb_recovery_selector(row.get("value"))
            ),
            None,
        )
        if candidate_key and isinstance(first_real_device, dict):
            active_template_key = candidate_key
            active_selector = _text(first_real_device.get("value"))
            break
    if not active_template_key:
        for template_option in template_options:
            candidate_key = _text(template_option.get("value"))
            if candidate_key and devices_by_template.get(candidate_key):
                active_template_key = candidate_key
                active_selector = _text((devices_by_template[candidate_key][0] or {}).get("value"))
                break
    if not active_template_key:
        active_template_key = _text((template_options[0] or {}).get("value")) if template_options else ""
    if not active_selector:
        active_selector = _text((devices[0] or {}).get("value")) if devices else ""

    empty_message = "No Tater Native firmware targets are available."
    if warnings and not any(bool(rows) for rows in variants.values()):
        empty_message = warnings[0]
    elif not devices:
        empty_message = "No Tater Native firmware targets are available."

    firmware_updates: List[Dict[str, Any]] = []
    firmware_flash_targets: List[Dict[str, Any]] = []
    for template_key, rows in variants.items():
        if not isinstance(rows, dict):
            continue
        for selector_token, item in rows.items():
            if not isinstance(item, dict):
                continue
            if _is_usb_recovery_selector(selector_token):
                continue
            row_payload = {
                "selector": selector_token,
                "template_key": template_key,
                "title": _text(item.get("title")) or selector_token,
                "template_label": _text(item.get("template_label")),
                "installed": _text(item.get("installed_firmware_version")) or "unknown",
                "installed_system": _text(item.get("installed_system_version")) or "unknown",
                "minimum_system": _text(item.get("minimum_system_version")) or "unknown",
                "latest": _text(item.get("firmware_version")),
                "connected": bool(item.get("connected")),
                "system_update_available": bool(item.get("system_update_available")),
                "prebuilt_firmware_available": bool(item.get("prebuilt_firmware_available")),
                "prebuilt_firmware": copy.deepcopy(item.get("prebuilt_firmware") if isinstance(item.get("prebuilt_firmware"), dict) else {}),
            }
            row_prebuilt = row_payload["prebuilt_firmware"] if isinstance(row_payload["prebuilt_firmware"], dict) else {}
            row_artifacts = row_prebuilt.get("artifacts") if isinstance(row_prebuilt.get("artifacts"), dict) else {}
            row_payload["prebuilt_firmware_ota_available"] = bool(
                isinstance(row_artifacts.get("ota"), dict) and _text(row_artifacts["ota"].get("path"))
            )
            row_payload["prebuilt_firmware_factory_available"] = bool(
                isinstance(row_artifacts.get("factory"), dict) and _text(row_artifacts["factory"].get("path"))
            )
            if row_payload["prebuilt_firmware_ota_available"] and bool(item.get("connected")) and not bool(item.get("unmatched_template")):
                firmware_flash_targets.append(dict(row_payload))
            if not row_payload["prebuilt_firmware_ota_available"]:
                continue
            if not bool(item.get("firmware_update_available")):
                continue
            if bool(item.get("unmatched_template")):
                continue
            if not _text(item.get("installed_firmware_version")):
                continue
            firmware_updates.append(
                row_payload
            )

    payload = {
        "cli": cli_status,
        "prebuilt_firmware": _prebuilt_firmware_panel_summary(),
        "devices": devices,
        "devices_by_template": devices_by_template,
        "templates": template_options,
        "variants": variants,
        "firmware_updates": firmware_updates,
        "firmware_update_count": len(firmware_updates),
        "firmware_flash_targets": firmware_flash_targets,
        "firmware_flash_target_count": len(firmware_flash_targets),
        "display_sensors": _display_sensor_profiles_payload(display_contexts),
        "active_selector": active_selector,
        "active_template_key": active_template_key,
        "empty_message": empty_message,
        "wifi_note": (
            "Official native firmware is selected from the matched satellite family; no local compile step is used."
        ),
        "browser_flash_note": (
            "ESP satellites can be written with Browser USB when the current browser session exposes Web Serial. For the ThirdReality S420, connect both debug-board USB cables and leave the board powered on; Tater verifies the factory image, reboots the verified S420 console into Amlogic burn mode, and writes it with the native AXG USB helper. "
            "After flashing, use the Tater setup Wi-Fi network to provision the satellite."
        ),
    }
    if warnings:
        payload["warnings"] = warnings[:6]
    return payload


def _browser_flash_artifact_id(context: Dict[str, Any]) -> str:
    base = "_".join(
        part
        for part in [
            _sanitize_token(context.get("selector")),
            _sanitize_token(context.get("template_key")),
            str(int(time.time())),
            uuid.uuid4().hex,
        ]
        if part
    )
    return base or f"artifact_{uuid.uuid4().hex[:12]}"


def _usb_flash_kind(value: Any) -> str:
    flash_kind = _lower(value) or "factory"
    if flash_kind not in {"factory", "ota"}:
        raise RuntimeError(f"Unsupported USB flash type: {_text(value) or 'unknown'}.")
    return flash_kind


def _create_browser_flash_artifact(
    context: Dict[str, Any], binary_path: Path, *, flash_kind: str = "factory"
) -> Dict[str, Any]:
    from . import esp_usb

    kind = _usb_flash_kind(flash_kind)
    prebuilt = context.get("prebuilt_firmware") if isinstance(context.get("prebuilt_firmware"), dict) else {}
    artifacts = prebuilt.get("artifacts") if isinstance(prebuilt.get("artifacts"), dict) else {}
    factory_artifact = artifacts.get("factory") if isinstance(artifacts.get("factory"), dict) else {}
    selected_artifact = artifacts.get(kind) if isinstance(artifacts.get(kind), dict) else {}
    flash_transport = _text(factory_artifact.get("flash_transport")) or "esp_serial"
    if kind == "ota" and flash_transport != "esp_serial":
        raise RuntimeError("USB keep-settings updates are only available for ESP serial firmware.")
    artifact_id = _browser_flash_artifact_id(context)
    artifact_dir = FIRMWARE_WEB_FLASH_ROOT / artifact_id
    artifact_dir.mkdir(parents=True, exist_ok=True)
    target_binary_name = Path(binary_path).name if flash_transport != "esp_serial" else "firmware.bin"
    target_binary_path = artifact_dir / target_binary_name
    shutil.copy2(binary_path, target_binary_path)
    target_binary_size = int(target_binary_path.stat().st_size)

    template_ctx = context.get("template_ctx") if isinstance(context.get("template_ctx"), dict) else {}
    template_doc = template_ctx.get("template_doc") if isinstance(template_ctx.get("template_doc"), dict) else {}
    esp32_block = template_doc.get("esp32") if isinstance(template_doc.get("esp32"), dict) else {}
    native_firmware = bool(prebuilt.get("native")) or bool(context.get("native_firmware"))
    flash_size = (
        _text(selected_artifact.get("flash_size"))
        or _text(factory_artifact.get("flash_size"))
        or _text(esp32_block.get("flash_size"))
        or ("16MB" if native_firmware else "4MB")
    )
    slot_size = esp_usb.app_partition_size(flash_size) if kind == "ota" else esp_usb.APP_PARTITION_SIZE
    if kind == "ota" and target_binary_size > slot_size:
        shutil.rmtree(artifact_dir, ignore_errors=True)
        raise RuntimeError(f"The OTA image is too large for the ESP app partition: {target_binary_size} > {slot_size}.")
    device = prebuilt.get("device") if isinstance(prebuilt.get("device"), dict) else {}
    chip_family = _text(device.get("chip_family")) or ("ESP32" if _lower(context.get("template_key")) == "atom_echo" else "ESP32-S3")
    flash_addresses = [0]
    if kind == "ota":
        flash_addresses = [int(offset, 16) for offset in esp_usb.app_partition_offsets(flash_size)]
    base_url = f"/api/settings/voice/firmware-web/{artifact_id}"
    return {
        "artifact_id": artifact_id,
        "binary_url": f"{base_url}/{target_binary_name}",
        "binary_name": target_binary_name,
        "selector": _text(context.get("selector")),
        "template_key": _text(context.get("template_key")),
        "firmware_version": _text(context.get("firmware_version")),
        "source_binary": str(binary_path),
        "binary_size": target_binary_size,
        "flash_kind": kind,
        "preserves_settings": kind == "ota",
        "erase_all": kind == "factory",
        "chip_family": chip_family,
        "flash_addresses": flash_addresses,
        "flash_size": flash_size,
        "flash_mode": _text(selected_artifact.get("flash_mode")) or _text(factory_artifact.get("flash_mode")) or "dio",
        "flash_freq": _text(selected_artifact.get("flash_freq")) or _text(factory_artifact.get("flash_freq")) or "40m",
        "native_firmware": native_firmware,
        "native_setup_ap": bool(native_firmware) and kind == "factory",
        "flash_transport": flash_transport,
        "browser_flash_supported": _as_bool(factory_artifact.get("browser_flash_supported"), flash_transport == "esp_serial"),
        "requires_debug_board": _as_bool(factory_artifact.get("requires_debug_board"), False),
        "instructions_url": _text(factory_artifact.get("instructions_url")),
    }


def _prepare_prebuilt_browser_flash_artifact(
    context: Dict[str, Any], *, flash_kind: str = "factory"
) -> Dict[str, Any]:
    kind = _usb_flash_kind(flash_kind)
    binary = _download_prebuilt_firmware_binary(context, kind, force_refresh=True)
    artifact = _create_browser_flash_artifact(context, binary["path"], flash_kind=kind)
    template_label = _text(context.get("template_label")) or "firmware"
    display_name = _text(context.get("display_name")) or _text(context.get("selector")) or "device"
    cached_text = "cached" if bool(binary.get("cached")) else "downloaded"
    return {
        "ok": True,
        "selector": context.get("selector"),
        "template_key": context.get("template_key"),
        "firmware_version": _text(context.get("firmware_version")),
        "message": f"Prepared prebuilt browser USB {kind} firmware for {display_name}.",
        "entries": [
            {
                "seq": 1,
                "time": _entry_time_text(),
                "level": "info",
                "message": f"Using prebuilt {template_label} {kind} firmware {context.get('firmware_version') or ''}.",
                "display": f"Using prebuilt {template_label} {kind} firmware {context.get('firmware_version') or ''}.",
                "source": "session",
            },
            {
                "seq": 2,
                "time": _entry_time_text(),
                "level": "info",
                "message": f"{kind.title()} image {cached_text}: {Path(binary['path']).name}.",
                "display": f"{kind.title()} image {cached_text}: {Path(binary['path']).name}.",
                "source": "session",
            },
        ],
        **artifact,
    }


class _NativeOTAError(RuntimeError):
    pass


def _native_ota_check(data: bytes, expected: Optional[set[int]] = None) -> None:
    error_messages = {
        0x80: "Invalid magic byte",
        0x81: "Device could not prepare flash memory for update.",
        0x82: "OTA authentication failed.",
        0x83: "Writing OTA data to flash failed.",
        0x84: "Finishing OTA update failed.",
        0x85: "Manual reset is required before this OTA update.",
        0x86: "Current flash configuration does not match this firmware.",
        0x87: "New firmware flash configuration does not match this device.",
        0x89: "The OTA partition is too small for this firmware.",
        0x8A: "The OTA partition could not be found. Recover with Browser USB.",
        0x8B: "OTA MD5 mismatch. Retry or use Browser USB.",
        0x8D: "Firmware signature verification failed.",
        0x8E: "This OTA type is not supported by the device.",
        0xFF: "Unknown OTA error from device.",
    }
    if not data:
        raise _NativeOTAError("Device closed the OTA connection without responding.")
    code = int(data[0])
    if code in error_messages:
        raise _NativeOTAError(error_messages[code])
    if expected is not None and code not in expected:
        expected_text = ", ".join(f"0x{item:02X}" for item in sorted(expected))
        raise _NativeOTAError(f"Unexpected OTA response 0x{code:02X}; expected {expected_text}.")


def _native_ota_receive(sock: socket.socket, amount: int, label: str, expected: Optional[set[int]] = None) -> bytes:
    data = b""
    while len(data) < amount:
        try:
            chunk = sock.recv(amount - len(data))
        except OSError as exc:
            raise _NativeOTAError(f"OTA receive failed while reading {label}: {exc}") from exc
        if not chunk:
            raise _NativeOTAError(f"OTA connection closed while reading {label}.")
        data += chunk
        if len(data) == 1:
            _native_ota_check(data, expected)
    if len(data) > 1 and expected is not None:
        _native_ota_check(data[:1], expected)
    return data


def _native_ota_send(sock: socket.socket, data: bytes | str | int | List[int], label: str) -> None:
    if isinstance(data, str):
        payload = data.encode("utf-8")
    elif isinstance(data, int):
        payload = bytes([data])
    elif isinstance(data, list):
        payload = bytes(data)
    else:
        payload = data
    try:
        sock.sendall(payload)
    except OSError as exc:
        raise _NativeOTAError(f"OTA send failed while writing {label}: {exc}") from exc


def _native_ota_upload(
    host: str,
    binary_path: Path,
    *,
    progress_callback: Optional[Any] = None,
    stop_requested: Optional[Any] = None,
) -> str:
    if not host:
        raise _NativeOTAError("OTA target host is missing.")
    if not binary_path.is_file():
        raise _NativeOTAError(f"OTA firmware file was not found: {binary_path}.")

    upload_contents = binary_path.read_bytes()
    sock: Optional[socket.socket] = None
    try:
        sock = socket.create_connection((host, _PREBUILT_OTA_PORT), timeout=20.0)
        sock.settimeout(20.0)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        _native_ota_send(sock, bytes([0x6C, 0x26, 0xF7, 0x5C, 0x45]), "magic bytes")
        version_response = _native_ota_receive(sock, 2, "OTA version", {0x00})
        version = int(version_response[1])
        if version not in {1, 2}:
            raise _NativeOTAError(f"Device uses unsupported OTA protocol version {version}.")

        client_features = 0x01 | 0x04
        _native_ota_send(sock, client_features, "client features")
        feature_response = _native_ota_receive(sock, 1, "server features")
        extended_proto = False
        server_features = 0
        first_feature = int(feature_response[0])
        if first_feature == 0x48:
            extended_proto = True
            server_features = int(_native_ota_receive(sock, 1, "server feature flags")[0])
        elif first_feature == 0x46:
            server_features = 0x01

        auth_response = int(_native_ota_receive(sock, 1, "OTA auth", {0x01, 0x02, 0x41})[0])
        if auth_response != 0x41:
            raise _NativeOTAError("Device requested OTA authentication, but Tater prebuilt OTA has no password configured.")

        sock.settimeout(90.0)
        if extended_proto:
            _native_ota_send(sock, 0x00, "OTA app update type")

        if server_features & 0x01:
            upload_contents = gzip.compress(upload_contents, compresslevel=9)

        upload_size = len(upload_contents)
        _native_ota_send(
            sock,
            [
                (upload_size >> 24) & 0xFF,
                (upload_size >> 16) & 0xFF,
                (upload_size >> 8) & 0xFF,
                upload_size & 0xFF,
            ],
            "binary size",
        )
        _native_ota_receive(sock, 1, "update prepare", {0x42})
        _native_ota_send(sock, hashlib.md5(upload_contents).hexdigest(), "binary md5")
        _native_ota_receive(sock, 1, "md5 check", {0x43})
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 0)

        sent = 0
        last_percent = -1
        while sent < upload_size:
            if callable(stop_requested) and stop_requested():
                raise _NativeOTAError("OTA update stopped.")
            chunk = upload_contents[sent : sent + _PREBUILT_OTA_BLOCK_SIZE]
            _native_ota_send(sock, chunk, "firmware chunk")
            sent += len(chunk)
            if version >= 2:
                _native_ota_receive(sock, 1, "chunk acknowledgement", {0x47})
            percent = int((sent / upload_size) * 100) if upload_size else 100
            if callable(progress_callback) and (percent >= last_percent + 5 or percent == 100):
                last_percent = percent
                progress_callback(percent, sent, upload_size)

        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        _native_ota_receive(sock, 1, "receive result", {0x44})
        _native_ota_receive(sock, 1, "update end", {0x45})
        _native_ota_send(sock, 0x00, "end acknowledgement")
        return host
    except OSError as exc:
        raise _NativeOTAError(f"OTA connection to {host}:{_PREBUILT_OTA_PORT} failed: {exc}") from exc
    finally:
        if sock is not None:
            with contextlib.suppress(Exception):
                sock.close()


def browser_flash_artifact_path(artifact_id: str, relative_path: str) -> Path:
    artifact = _sanitize_token(artifact_id)
    if not artifact:
        raise KeyError("Browser flash artifact is missing.")
    rel = Path(_text(relative_path))
    if rel.is_absolute() or any(part in {"", ".", ".."} for part in rel.parts):
        raise KeyError("Browser flash artifact path is invalid.")
    root = (FIRMWARE_WEB_FLASH_ROOT / artifact).resolve()
    target = (root / rel).resolve()
    if root not in target.parents and target != root:
        raise KeyError("Browser flash artifact path is invalid.")
    if not target.is_file():
        raise KeyError("Browser flash artifact file was not found.")
    return target


def native_ota_artifact_path(artifact_id: str, relative_path: str) -> Path:
    return browser_flash_artifact_path(artifact_id, relative_path)


def _create_native_ota_artifact(context: Dict[str, Any], binary_path: Path) -> Dict[str, Any]:
    artifact_id = _browser_flash_artifact_id(context)
    artifact_dir = FIRMWARE_WEB_FLASH_ROOT / artifact_id
    artifact_dir.mkdir(parents=True, exist_ok=True)

    target_binary_name = "firmware.bin"
    target_binary_path = artifact_dir / target_binary_name
    shutil.copy2(binary_path, target_binary_path)

    base_url = _text(context.get("display_base_url")) or _tater_display_base_url_for_peer(context.get("host"))
    if not base_url:
        raise RuntimeError("Tater could not determine a local URL for the satellite to download firmware.")
    return {
        "artifact_id": artifact_id,
        "ota_url": f"{base_url}/api/tater/satellite/v1/firmware/{artifact_id}/{target_binary_name}",
        "binary_name": target_binary_name,
        "selector": _text(context.get("selector")),
        "template_key": _text(context.get("template_key")),
        "firmware_version": _text(context.get("firmware_version")),
        "source_binary": str(binary_path),
        "binary_size": int(target_binary_path.stat().st_size),
        "sha256": _file_sha256(target_binary_path),
    }


def _entry_time_text(ts_value: Optional[float] = None) -> str:
    stamp = float(ts_value or time.time())
    return time.strftime("%H:%M:%S", time.localtime(stamp))


def _session_entries_after_locked(session: Dict[str, Any], after_seq: int = 0) -> List[Dict[str, Any]]:
    rows = session.get("entries") if isinstance(session.get("entries"), list) else []
    threshold = max(0, int(after_seq or 0))
    return [dict(row) for row in rows if int(row.get("seq") or 0) > threshold]


def _append_session_entry_locked(
    session: Dict[str, Any],
    *,
    level: str = "info",
    message: Any = "",
    ts_value: Optional[float] = None,
    time_text: str = "",
    source: str = "cli",
    display: str = "",
) -> Optional[Dict[str, Any]]:
    text_value = _clean_terminal_text(display) or _clean_terminal_text(message)
    if not text_value:
        return None
    entries = session.get("entries")
    if not isinstance(entries, list):
        entries = []
        session["entries"] = entries
    seq = int(session.get("cursor") or 0) + 1
    row = {
        "seq": seq,
        "time": _text(time_text) or _entry_time_text(ts_value),
        "level": _lower(level) or "info",
        "message": _clean_terminal_text(message) or text_value,
        "display": text_value,
        "source": _text(source) or "cli",
    }
    entries.append(row)
    overflow = len(entries) - _FIRMWARE_SESSION_MAX_ENTRIES
    if overflow > 0:
        del entries[:overflow]
    session["cursor"] = seq
    session["updated_ts"] = time.time()
    return dict(row)


def _append_session_passthrough_locked(session: Dict[str, Any], entry: Dict[str, Any], *, source: str) -> Optional[Dict[str, Any]]:
    return _append_session_entry_locked(
        session,
        level=_text(entry.get("level")) or "info",
        message=_text(entry.get("message") or entry.get("display")),
        time_text=_text(entry.get("time")),
        source=source,
        display=_text(entry.get("display") or entry.get("message")),
    )


def _sat1_rpi_self_ota_state_dir() -> Optional[Path]:
    raw = _text(os.getenv(_SAT1_RPI_SELF_OTA_STATE_ENV))
    if not raw:
        return None
    path = Path(raw).expanduser()
    return path if path.is_absolute() else None


def _is_loopback_host(value: Any) -> bool:
    host = _lower(value).strip("[]")
    if host == "localhost":
        return True
    host = host.split("%", 1)[0]
    with contextlib.suppress(ValueError):
        return ipaddress.ip_address(host).is_loopback
    return False


def _sat1_rpi_self_ota_enabled(template_key: Any, host: Any) -> bool:
    return (
        _lower(template_key) == "satellite1_rpi_standalone"
        and _is_loopback_host(host)
        and _sat1_rpi_self_ota_state_dir() is not None
    )


def _is_sat1_rpi_self_ota_session(session: Dict[str, Any]) -> bool:
    return (
        _lower(session.get("template_key")) == "satellite1_rpi_standalone"
        and _lower(session.get("operation")) == "native_tater_ota"
        and bool(session.get("self_ota_recovery"))
        and _sat1_rpi_self_ota_state_dir() is not None
    )


def _sat1_rpi_self_ota_json(path: Path) -> Dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    return dict(payload) if isinstance(payload, dict) else {}


def _persist_sat1_rpi_self_ota_handoff_locked(session: Dict[str, Any]) -> None:
    if not _is_sat1_rpi_self_ota_session(session):
        return
    state_dir = _sat1_rpi_self_ota_state_dir()
    if state_dir is None:
        return
    created_ts = float(session.get("created_ts") or time.time())
    verify_deadline_ts = float(
        session.get("ota_verify_deadline_ts")
        or (created_ts + _SAT1_RPI_NATIVE_OTA_VERIFY_TIMEOUT_SECONDS)
    )
    payload = {
        "schema": 1,
        "session_id": _text(session.get("id")),
        "selector": _text(session.get("selector")),
        "template_key": "satellite1_rpi_standalone",
        "firmware_version": _text(session.get("firmware_version")),
        "display_name": _text(session.get("display_name")) or "Tater Embedded SAT1",
        "operation": "native_tater_ota",
        "health_results_cleared": True,
        "created_ts": created_ts,
        "verify_deadline_ts": verify_deadline_ts,
        "binary_name": _text(session.get("binary_name")),
        "binary_size": int(session.get("binary_size") or 0),
    }
    if not payload["session_id"] or not payload["firmware_version"]:
        raise ValueError("SAT1 self-update recovery requires a session ID and expected version")
    state_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(state_dir, 0o700)
    destination = state_dir / _SAT1_RPI_SELF_OTA_HANDOFF_NAME
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.chmod(temporary, 0o600)
        os.replace(temporary, destination)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def _prepare_sat1_rpi_self_ota_handoff_locked(session: Dict[str, Any]) -> None:
    if not _is_sat1_rpi_self_ota_session(session):
        return
    state_dir = _sat1_rpi_self_ota_state_dir()
    if state_dir is None:
        return
    state_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(state_dir, 0o700)
    for filename in (_SAT1_RPI_SELF_OTA_SUCCESS_NAME, _SAT1_RPI_SELF_OTA_FAILURE_NAME):
        (state_dir / filename).unlink(missing_ok=True)
    _persist_sat1_rpi_self_ota_handoff_locked(session)


def _clear_sat1_rpi_self_ota_handoff_locked(session: Dict[str, Any]) -> None:
    if not _is_sat1_rpi_self_ota_session(session):
        return
    state_dir = _sat1_rpi_self_ota_state_dir()
    if state_dir is None:
        return
    with contextlib.suppress(OSError):
        (state_dir / _SAT1_RPI_SELF_OTA_HANDOFF_NAME).unlink(missing_ok=True)


def _is_native_selector(selector: Any) -> bool:
    return _text(selector).startswith("native:")


def _native_log_entries(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        seq = int(row.get("seq") or 0)
        ts_value = float(row.get("ts") or 0.0)
        level = _text(row.get("level")) or "info"
        message = _text(row.get("message"))
        if not message:
            continue
        timestamp = "-"
        with contextlib.suppress(Exception):
            if ts_value > 0:
                timestamp = time.strftime("%H:%M:%S", time.localtime(ts_value))
        entries.append(
            {
                "seq": seq,
                "ts": ts_value,
                "time": timestamp,
                "level": level,
                "message": message,
                "display": f"[{timestamp}] [{level}] {message}",
                "payload": row.get("payload") if isinstance(row.get("payload"), dict) else {},
                "type": _text(row.get("type")),
            }
        )
    return entries


def _native_logs_fetch(selector: str, *, after_seq: int = 0, start: bool = False) -> Dict[str, Any]:
    from . import native_satellite

    result = native_satellite.run_on_runtime_loop(
        native_satellite.logs(selector, after_seq=after_seq, limit=200),
        timeout=5.0,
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
                "message": "Native satellite firmware log feed opened.",
                "display": "Native satellite firmware log feed opened.",
            },
        )
    return {
        "ok": True,
        "selector": selector,
        "active": True,
        "connected": True,
        "cursor": cursor,
        "entries": entries,
    }


def _native_client_status(selector: str) -> Dict[str, Any]:
    from . import native_satellite

    result = native_satellite.run_on_runtime_loop(native_satellite.status(), timeout=5.0)
    if not isinstance(result, dict):
        return {"connected": False}
    clients = result.get("clients") if isinstance(result.get("clients"), dict) else {}
    client = clients.get(_text(selector)) if isinstance(clients, dict) else None
    return dict(client) if isinstance(client, dict) else {"connected": False}


def _native_ota_terminal_status(entries: List[Dict[str, Any]]) -> str:
    terminal_status = ""
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
        status = _lower(payload.get("status"))
        if status in {"rebooting", "complete", "completed"}:
            terminal_status = "rebooting"
        elif status == "error" or _lower(entry.get("level")) == "error":
            terminal_status = "failed"
    return terminal_status


def _native_ota_progress(entries: List[Dict[str, Any]]) -> Optional[float]:
    progress: Optional[float] = None
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
        raw_progress = payload.get("progress")
        if raw_progress is None:
            continue
        with contextlib.suppress(TypeError, ValueError):
            value = float(raw_progress)
            progress = max(0.0, min(100.0, value))
    return progress


def _native_ota_error_message(entries: List[Dict[str, Any]]) -> str:
    for entry in reversed(entries):
        if not isinstance(entry, dict):
            continue
        payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
        if _lower(payload.get("status")) != "error" and _lower(entry.get("level")) != "error":
            continue
        message = _text(payload.get("message") or entry.get("message"))
        if message:
            return message
    return "Native OTA failed."


def _phase_status_text(phase: str, display_name: str = "") -> str:
    name = _text(display_name) or "device"
    token = _lower(phase)
    if token == "starting":
        return f"Preparing firmware flash for {name}..."
    if token == "building":
        return f"Building firmware for {name}..."
    if token == "uploading":
        return f"Uploading firmware to {name}..."
    if token == "usb_detecting":
        return f"Verifying the S420 debug console and preparing USB burn mode for {name}..."
    if token == "usb_flashing":
        return f"Writing Tater firmware to {name}. Do not disconnect it..."
    if token == "awaiting_device_logs":
        return f"Upload finished. Waiting for {name} to reconnect for live logs..."
    if token == "live_logs":
        return f"Streaming live logs from {name}."
    if token == "failed":
        return f"Firmware flash failed for {name}."
    if token == "cancelled":
        return f"Firmware flash stopped for {name}."
    if token == "completed":
        return f"Firmware flash completed for {name}."
    return f"Firmware session active for {name}."


def _set_session_phase_locked(session: Dict[str, Any], phase: str) -> None:
    token = _text(phase)
    if token:
        session["phase"] = token
    session["status_text"] = _phase_status_text(_text(session.get("phase")), _text(session.get("display_name")))
    phase_progress = {
        "starting": 4.0,
        "building": 8.0,
        "uploading": 12.0,
        "usb_detecting": 6.0,
        "usb_flashing": 14.0,
        "awaiting_device_logs": 16.0,
        "live_logs": 18.0,
        "completed": 100.0,
    }.get(_lower(session.get("phase")))
    if phase_progress is not None:
        session["progress_percent"] = max(float(session.get("progress_percent") or 0.0), phase_progress)
    session["updated_ts"] = time.time()


def _set_session_progress_locked(
    session: Dict[str, Any],
    percent: Any,
    *,
    completed_bytes: Any = None,
    total_bytes: Any = None,
) -> None:
    with contextlib.suppress(TypeError, ValueError):
        value = max(0.0, min(100.0, float(percent)))
        session["progress_percent"] = max(float(session.get("progress_percent") or 0.0), value)
    with contextlib.suppress(TypeError, ValueError):
        if completed_bytes is not None:
            session["progress_bytes"] = max(0, int(completed_bytes))
    with contextlib.suppress(TypeError, ValueError):
        if total_bytes is not None:
            session["progress_total_bytes"] = max(0, int(total_bytes))
    session["updated_ts"] = time.time()


def _fail_native_ota_locked(session: Dict[str, Any], message: str) -> None:
    error = _text(message) or "Native OTA failed."
    session["active"] = False
    session["returncode"] = 1
    session["error"] = error
    session["message"] = error
    _set_session_phase_locked(session, "failed")
    _clear_sat1_rpi_self_ota_handoff_locked(session)


def _complete_native_ota_locked(session: Dict[str, Any], actual_version: str) -> None:
    version = _text(actual_version) or _text(session.get("firmware_version"))
    session["active"] = False
    session["returncode"] = 0
    session["error"] = ""
    session["message"] = (
        f"System OTA verified after reboot. The satellite is running Tater Linux {version}."
        if _lower(session.get("ota_stage")) == "system"
        else f"Native OTA verified after reboot. The satellite is running {version}."
    )
    _set_session_progress_locked(session, 100.0)
    _set_session_phase_locked(session, "completed")
    _save_recorded_firmware_version(
        session.get("selector"),
        session.get("template_key"),
        version,
        display_name=session.get("display_name"),
        source="native_tater_ota",
    )
    _clear_ota_migration(session.get("selector"), session.get("template_key"))
    _clear_sat1_rpi_self_ota_handoff_locked(session)


def _complete_native_ota_handoff_locked(session: Dict[str, Any]) -> None:
    version = _text(session.get("firmware_version"))
    display_name = _text(session.get("display_name")) or "The satellite"
    message = (
        f"{display_name} accepted the signed firmware update and will finish installing it in the background."
    )
    session["active"] = False
    session["returncode"] = 0
    session["error"] = ""
    session["message"] = message
    _set_session_progress_locked(session, 100.0)
    _set_session_phase_locked(session, "completed")
    session["status_text"] = message
    _save_recorded_firmware_version(
        session.get("selector"),
        session.get("template_key"),
        version,
        display_name=session.get("display_name"),
        source="native_tater_ota_handoff",
    )
    _clear_sat1_rpi_self_ota_handoff_locked(session)


def _native_ota_stage_progress(session: Dict[str, Any], progress: float) -> float:
    count = max(1, int(session.get("ota_stage_count") or 1))
    if count < 2:
        return progress
    index = max(1, min(count, int(session.get("ota_stage_index") or 1)))
    return ((index - 1) * 100.0 + progress) / count


def _client_capabilities(client_status: Dict[str, Any]) -> Dict[str, Any]:
    capabilities = client_status.get("capabilities")
    if isinstance(capabilities, dict):
        return capabilities
    metadata = client_status.get("metadata")
    if isinstance(metadata, dict) and isinstance(metadata.get("capabilities"), dict):
        return metadata["capabilities"]
    return {}


def _continue_native_ota_migration_locked(
    session: Dict[str, Any], client_status: Dict[str, Any]
) -> bool:
    if _lower(session.get("ota_stage")) != "bridge":
        return False
    migration = session.get("ota_migration") if isinstance(session.get("ota_migration"), dict) else {}
    final_artifact = (
        session.get("ota_final_artifact")
        if isinstance(session.get("ota_final_artifact"), dict)
        else {}
    )
    capability = _text(migration.get("required_capability"))
    minimum = _as_int(migration.get("minimum_capability_version"), 0, minimum=0)
    current = _capability_version(_client_capabilities(client_status), capability)
    if not migration or not final_artifact:
        _fail_native_ota_locked(session, "The staged OTA completion artifact is missing.")
        return True
    if current < minimum:
        _fail_native_ota_locked(
            session,
            f"The bridge restarted without {capability} version {minimum}; the final OTA was not sent.",
        )
        return True

    session.update(
        {
            "ota_stage": "final",
            "ota_stage_index": 2,
            "ota_command_type": "ota.url",
            "source_binary": _text(final_artifact.get("source_binary")),
            "ota_url": _text(final_artifact.get("ota_url")),
            "artifact_id": _text(final_artifact.get("artifact_id")),
            "binary_url": _text(final_artifact.get("ota_url")),
            "binary_name": _text(final_artifact.get("binary_name")),
            "binary_size": int(final_artifact.get("binary_size") or 0),
            "binary_sha256": _text(final_artifact.get("sha256")),
            "progress_percent": (
                (max(1, int(session.get("ota_stage_index") or 1)) * 100.0)
                / max(2, int(session.get("ota_stage_count") or 2))
            ),
            "progress_bytes": 0,
            "progress_total_bytes": int(final_artifact.get("binary_size") or 0),
            "ota_command_sent": False,
            "ota_reboot_requested": False,
            "ota_disconnect_seen": False,
            "ota_reconnect_seen": False,
            "message": "Bridge verified. Sending the completed firmware bundle now.",
        }
    )
    _set_session_phase_locked(session, "starting")
    _append_session_entry_locked(
        session,
        level="info",
        message="OTA bridge verified after reboot; continuing immediately with the final bundle.",
        source="session",
    )
    with contextlib.suppress(Exception):
        _save_ota_migration(
            session.get("selector"),
            session.get("template_key"),
            migration,
            session.get("firmware_version"),
            "final",
        )
    worker = threading.Thread(target=_native_tater_ota_session_worker, args=(_text(session.get("id")),), daemon=True)
    session["worker"] = worker
    worker.start()
    return True


def _continue_native_system_ota_locked(
    session: Dict[str, Any], client_status: Dict[str, Any]
) -> bool:
    if _lower(session.get("ota_stage")) == "system":
        return False
    system_artifact = (
        session.get("ota_system_artifact")
        if isinstance(session.get("ota_system_artifact"), dict)
        else {}
    )
    if not system_artifact:
        return False
    current = _capability_version(_client_capabilities(client_status), "system_ota_version")
    if current < 1:
        _fail_native_ota_locked(
            session,
            "The application update restarted without System OTA support; Tater Linux was not changed.",
        )
        return True
    stage_count = max(2, int(session.get("ota_stage_count") or 2))
    session.update(
        {
            "ota_stage": "system",
            "ota_stage_index": stage_count,
            "ota_command_type": "ota.system.url",
            "source_binary": _text(system_artifact.get("source_binary")),
            "ota_url": _text(system_artifact.get("ota_url")),
            "artifact_id": _text(system_artifact.get("artifact_id")),
            "binary_url": _text(system_artifact.get("ota_url")),
            "binary_name": _text(system_artifact.get("binary_name")),
            "binary_size": int(system_artifact.get("binary_size") or 0),
            "binary_sha256": _text(system_artifact.get("sha256")),
            "progress_percent": ((stage_count - 1) * 100.0) / stage_count,
            "progress_bytes": 0,
            "progress_total_bytes": int(system_artifact.get("binary_size") or 0),
            "ota_command_sent": False,
            "ota_reboot_requested": False,
            "ota_disconnect_seen": False,
            "ota_reconnect_seen": False,
            "message": "Application update verified. Installing the Tater Linux system now.",
        }
    )
    _set_session_phase_locked(session, "starting")
    _append_session_entry_locked(
        session,
        level="info",
        message="Application update verified after reboot; continuing with the inactive Linux root slot.",
        source="session",
    )
    worker = threading.Thread(
        target=_native_tater_ota_session_worker,
        args=(_text(session.get("id")),),
        daemon=True,
    )
    session["worker"] = worker
    worker.start()
    return True


def _apply_native_ota_update_locked(
    session: Dict[str, Any],
    entries: List[Dict[str, Any]],
    client_status: Optional[Dict[str, Any]],
    *,
    status_error: str = "",
) -> None:
    if _lower(session.get("operation")) != "native_tater_ota" or not bool(session.get("active")):
        return

    progress = _native_ota_progress(entries)
    if progress is not None:
        # Reserve 100% for the post-reboot version check. A device can finish
        # writing an image and still roll back to its previous partition.
        _set_session_progress_locked(
            session,
            min(_native_ota_stage_progress(session, progress), 99.0),
        )

    terminal_status = _native_ota_terminal_status(entries)
    if terminal_status == "failed":
        _fail_native_ota_locked(session, _native_ota_error_message(entries))
        return
    if terminal_status == "rebooting":
        session["ota_reboot_requested"] = True
        with contextlib.suppress(OSError, ValueError):
            _persist_sat1_rpi_self_ota_handoff_locked(session)

    if isinstance(client_status, dict):
        connected = bool(client_status.get("connected"))
        if not connected:
            session["ota_disconnect_seen"] = True
        else:
            initial_connected_ts = float(session.get("ota_initial_connected_ts") or 0.0)
            current_connected_ts = float(client_status.get("connected_ts") or 0.0)
            reconnected = bool(session.get("ota_disconnect_seen")) or (
                initial_connected_ts > 0.0 and current_connected_ts > initial_connected_ts
            )
            if reconnected:
                session["ota_reconnect_seen"] = True
                expected_version = _text(session.get("firmware_version"))
                system_stage = _lower(session.get("ota_stage")) == "system"
                actual_version = (
                    _text(_client_capabilities(client_status).get("system_version"))
                    if system_stage
                    else _text(client_status.get("firmware_version"))
                )
                if expected_version and actual_version == expected_version:
                    if _continue_native_ota_migration_locked(session, client_status):
                        return
                    if _continue_native_system_ota_locked(session, client_status):
                        return
                    _complete_native_ota_locked(session, actual_version)
                    return
                if actual_version:
                    version_kind = "Tater Linux system" if system_stage else "firmware"
                    _fail_native_ota_locked(
                        session,
                        f"The satellite reconnected on {version_kind} {actual_version}, but Tater expected {expected_version or 'the new version'}. The update may have rolled back or been interrupted.",
                    )
                    return

    deadline = float(session.get("ota_verify_deadline_ts") or 0.0)
    if deadline > 0.0 and time.time() >= deadline:
        detail = f" Last status check: {_text(status_error)}." if status_error else ""
        _fail_native_ota_locked(
            session,
            "Timed out waiting for the satellite to reboot and report the expected firmware version." + detail,
        )
        return

    if bool(session.get("ota_reboot_requested")) or bool(session.get("ota_disconnect_seen")):
        session["message"] = (
            "Tater Linux staged. Waiting for the satellite to pass its trial boot."
            if _lower(session.get("ota_stage")) == "system"
            else "Firmware downloaded. Waiting for the satellite to reconnect on the new version."
        )
        _set_session_phase_locked(session, "awaiting_device_logs")


def _sat1_rpi_self_ota_health_result(
    state_dir: Path,
    expected_version: str,
) -> Dict[str, Any]:
    matches: List[Tuple[float, str, Dict[str, Any]]] = []
    for outcome, filename in (
        ("success", _SAT1_RPI_SELF_OTA_SUCCESS_NAME),
        ("failure", _SAT1_RPI_SELF_OTA_FAILURE_NAME),
    ):
        payload = _sat1_rpi_self_ota_json(state_dir / filename)
        if _text(payload.get("version")) != expected_version:
            continue
        with contextlib.suppress(TypeError, ValueError):
            result_ts = float(payload.get("timestamp") or 0.0)
            matches.append((result_ts, outcome, payload))
    if not matches:
        return {}
    _result_ts, outcome, payload = max(matches, key=lambda row: row[0])
    return {**payload, "outcome": outcome}


def _refresh_recovered_sat1_rpi_self_ota_locked(session: Dict[str, Any]) -> None:
    if not bool(session.get("active")) or not bool(session.get("self_ota_recovered")):
        return
    state_dir = _sat1_rpi_self_ota_state_dir()
    if state_dir is None:
        _fail_native_ota_locked(session, "Tater Embedded OTA recovery storage is no longer configured.")
        return
    expected_version = _text(session.get("firmware_version"))
    result = _sat1_rpi_self_ota_health_result(state_dir, expected_version)
    outcome = _lower(result.get("outcome"))
    if outcome == "success":
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Tater Embedded passed its post-update health check on {expected_version}.",
            source="session",
        )
        _complete_native_ota_locked(session, expected_version)
        return
    if outcome == "failure":
        previous_version = _text(result.get("previous_version"))
        status = _lower(result.get("status"))
        rollback_detail = (
            f" and rolled back to {previous_version}"
            if status == "rolled_back" and previous_version
            else "; automatic rollback was unavailable"
            if status == "rollback_unavailable"
            else ""
        )
        message = f"Tater Embedded failed its post-update health check{rollback_detail}."
        _append_session_entry_locked(session, level="error", message=message, source="session")
        _fail_native_ota_locked(session, message)
        return
    deadline = float(session.get("ota_verify_deadline_ts") or 0.0)
    if deadline > 0.0 and time.time() >= deadline:
        _fail_native_ota_locked(
            session,
            "Timed out waiting for Tater Embedded to finish its post-update health check.",
        )
        return
    session["message"] = "Tater Embedded restarted. Waiting for its post-update health check to finish."
    _set_session_progress_locked(session, 99.0)
    _set_session_phase_locked(session, "awaiting_device_logs")
    session["status_text"] = session["message"]


def _recover_sat1_rpi_self_ota_session(session_id: str) -> bool:
    state_dir = _sat1_rpi_self_ota_state_dir()
    if state_dir is None:
        return False
    handoff = _sat1_rpi_self_ota_json(state_dir / _SAT1_RPI_SELF_OTA_HANDOFF_NAME)
    token = _text(session_id)
    if (
        int(handoff.get("schema") or 0) != 1
        or _text(handoff.get("session_id")) != token
        or _lower(handoff.get("template_key")) != "satellite1_rpi_standalone"
        or _lower(handoff.get("operation")) != "native_tater_ota"
    ):
        return False
    expected_version = _text(handoff.get("firmware_version"))
    if not expected_version:
        return False
    now = time.time()
    with _FIRMWARE_SESSION_LOCK:
        if isinstance(_FIRMWARE_SESSIONS.get(token), dict):
            return True
        session: Dict[str, Any] = {
            "id": token,
            "selector": _text(handoff.get("selector")),
            "template_key": "satellite1_rpi_standalone",
            "firmware_version": expected_version,
            "display_name": _text(handoff.get("display_name")) or "Tater Embedded SAT1",
            "host": "localhost",
            "operation": "native_tater_ota",
            "command": [],
            "source_binary": "",
            "binary_url": "",
            "binary_name": _text(handoff.get("binary_name")),
            "binary_size": int(handoff.get("binary_size") or 0),
            "created_ts": float(handoff.get("created_ts") or now),
            "updated_ts": now,
            "cursor": 0,
            "entries": [],
            "phase": "awaiting_device_logs",
            "status_text": "Tater Embedded restarted. Verifying the installed update...",
            "progress_percent": 99.0,
            "progress_bytes": 0,
            "progress_total_bytes": int(handoff.get("binary_size") or 0),
            "active": True,
            "error": "",
            "message": "Tater Embedded restarted. Verifying the installed update...",
            "returncode": None,
            "stop_requested": False,
            "follow_logs": False,
            "device_logs_started": False,
            "ota_verify_deadline_ts": float(
                handoff.get("verify_deadline_ts")
                or (now + _SAT1_RPI_NATIVE_OTA_VERIFY_TIMEOUT_SECONDS)
            ),
            "self_ota_recovery": True,
            "self_ota_recovered": True,
        }
        _FIRMWARE_SESSIONS[token] = session
        _append_session_entry_locked(
            session,
            level="info",
            message="Reconnected to Tater Embedded after its appliance restart.",
            source="session",
        )
        _refresh_recovered_sat1_rpi_self_ota_locked(session)
    return True


def _final_session_phase(session: Dict[str, Any]) -> str:
    phase = _lower(session.get("phase"))
    if phase in {"failed", "cancelled"}:
        return phase
    if phase == "completed":
        return "completed"
    if phase == "live_logs":
        return "live_logs" if bool(session.get("active")) else "completed"
    if bool(session.get("stop_requested")):
        return "cancelled"
    returncode = session.get("returncode")
    if returncode is not None and int(returncode) == 0:
        return "completed"
    return "failed"


def _session_payload_locked(session: Dict[str, Any], *, after_seq: int = 0) -> Dict[str, Any]:
    phase = _text(session.get("phase"))
    final_phase = _final_session_phase(session)
    active = bool(session.get("active"))
    return {
        "ok": True,
        "session_id": _text(session.get("id")),
        "selector": _text(session.get("selector")),
        "template_key": _text(session.get("template_key")),
        "firmware_version": _text(session.get("firmware_version")),
        "display_name": _text(session.get("display_name")),
        "host": _text(session.get("host")),
        "operation": _text(session.get("operation")),
        "ota_stage": _text(session.get("ota_stage")),
        "ota_stage_index": int(session.get("ota_stage_index") or 1),
        "ota_stage_count": int(session.get("ota_stage_count") or 1),
        "self_ota_recovery": bool(session.get("self_ota_recovery")),
        "phase": phase,
        "status_text": _text(session.get("status_text")) or _phase_status_text(phase, _text(session.get("display_name"))),
        "progress_percent": round(max(0.0, min(100.0, float(session.get("progress_percent") or 0.0))), 1),
        "progress_bytes": int(session.get("progress_bytes") or 0),
        "progress_total_bytes": int(session.get("progress_total_bytes") or 0),
        "active": active,
        "completed": not active and final_phase in {"completed", "failed", "cancelled"},
        "cursor": int(session.get("cursor") or 0),
        "entries": _session_entries_after_locked(session, after_seq),
        "error": _text(session.get("error")),
        "message": _text(session.get("message")),
        "command": list(session.get("command") or []),
        "config_path": _text(session.get("config_path")),
        "artifact_id": _text(session.get("artifact_id")),
        "manifest_url": _text(session.get("manifest_url")),
        "binary_url": _text(session.get("binary_url")),
        "binary_name": _text(session.get("binary_name")),
        "binary_size": int(session.get("binary_size") or 0),
        "source_binary": _text(session.get("source_binary")),
        "flash_kind": _text(session.get("flash_kind")),
        "preserves_settings": _as_bool(session.get("preserves_settings"), False),
        "erase_all": _as_bool(session.get("erase_all"), False),
        "flash_size": _text(session.get("flash_size")),
        "flash_mode": _text(session.get("flash_mode")),
        "flash_freq": _text(session.get("flash_freq")),
        "serial_port": _text(session.get("serial_port")),
        "serial_kind": _text(session.get("serial_kind")),
        "baudrate": int(session.get("baudrate") or 0),
    }


def _stop_device_logs_if_needed(session: Dict[str, Any]) -> None:
    if not bool(session.get("device_logs_started")):
        return
    selector = _text(session.get("selector"))
    if not selector:
        return
    with contextlib.suppress(Exception):
        esphome_runtime.logs_stop(selector, force=False, timeout=20.0)


def _prune_firmware_sessions() -> None:
    now = time.time()
    stale_sessions: List[Dict[str, Any]] = []
    with _FIRMWARE_SESSION_LOCK:
        for session_id, session in list(_FIRMWARE_SESSIONS.items()):
            if not isinstance(session, dict):
                _FIRMWARE_SESSIONS.pop(session_id, None)
                continue
            updated_ts = float(session.get("updated_ts") or session.get("created_ts") or 0.0)
            if bool(session.get("active")):
                continue
            if updated_ts <= 0 or (now - updated_ts) < _FIRMWARE_SESSION_TTL_SECONDS:
                continue
            stale_sessions.append(session)
            _FIRMWARE_SESSIONS.pop(session_id, None)
    for session in stale_sessions:
        _stop_device_logs_if_needed(session)


def _active_flash_for_selector(selector: str) -> Optional[Dict[str, Any]]:
    token = _text(selector)
    if not token:
        return None
    with _FIRMWARE_SESSION_LOCK:
        for session in _FIRMWARE_SESSIONS.values():
            if not isinstance(session, dict):
                continue
            if _text(session.get("selector")) != token:
                continue
            if bool(session.get("active")):
                return dict(session)
    return None


def _pump_session_device_logs(session_id: str) -> None:
    start_selector = ""
    start_after_seq = 0
    should_start = False
    should_poll = False
    retry_ts = 0.0
    native_ota = False
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        if not bool(session.get("active")):
            return
        if _lower(session.get("operation")) in {"esp_usb_serial_log", "s420_usb_serial_log"}:
            return
        phase = _lower(session.get("phase"))
        if phase not in {"awaiting_device_logs", "live_logs"}:
            return
        start_selector = _text(session.get("selector"))
        start_after_seq = int(session.get("device_log_cursor") or 0)
        retry_ts = float(session.get("device_log_next_retry_ts") or 0.0)
        should_poll = bool(session.get("device_logs_started"))
        should_start = not should_poll and time.time() >= retry_ts
        native_ota = _lower(session.get("operation")) == "native_tater_ota"

    if not start_selector:
        return

    native_client: Optional[Dict[str, Any]] = None
    native_status_error = ""
    if native_ota:
        try:
            native_client = _native_client_status(start_selector)
        except Exception as exc:  # pylint: disable=broad-except
            native_status_error = _text(exc) or exc.__class__.__name__

    if should_start:
        try:
            if _is_native_selector(start_selector):
                result = _native_logs_fetch(start_selector, after_seq=start_after_seq, start=True)
            else:
                result = esphome_runtime.logs_start(start_selector, timeout=20.0)
        except Exception as exc:
            with _FIRMWARE_SESSION_LOCK:
                session = _FIRMWARE_SESSIONS.get(session_id)
                if isinstance(session, dict):
                    attempts = int(session.get("device_log_retry_count") or 0) + 1
                    session["device_log_retry_count"] = attempts
                    session["device_log_next_retry_ts"] = time.time() + _FIRMWARE_DEVICE_LOG_RETRY_SECONDS
                    session["device_log_error"] = _text(exc) or exc.__class__.__name__
                    session["status_text"] = _phase_status_text("awaiting_device_logs", _text(session.get("display_name")))
                    if native_ota:
                        _apply_native_ota_update_locked(
                            session,
                            [],
                            native_client,
                            status_error=native_status_error or session["device_log_error"],
                        )
        else:
            with _FIRMWARE_SESSION_LOCK:
                session = _FIRMWARE_SESSIONS.get(session_id)
                if isinstance(session, dict):
                    entries = [entry for entry in list(result.get("entries") or []) if isinstance(entry, dict)]
                    session["device_logs_started"] = True
                    session["device_log_cursor"] = int(result.get("cursor") or 0)
                    session["device_log_error"] = ""
                    session["message"] = "Firmware uploaded successfully. Streaming live device logs."
                    _set_session_phase_locked(session, "live_logs")
                    _append_session_entry_locked(
                        session,
                        level="info",
                        message="Connected to device logs. Streaming live output below.",
                        source="session",
                    )
                    for entry in entries:
                        _append_session_passthrough_locked(session, entry, source="device")
                    if native_ota:
                        _apply_native_ota_update_locked(
                            session,
                            entries,
                            native_client,
                            status_error=native_status_error,
                        )
            return

    if not should_poll:
        return

    try:
        if _is_native_selector(start_selector):
            result = _native_logs_fetch(start_selector, after_seq=start_after_seq)
        else:
            result = esphome_runtime.logs_poll(start_selector, after_seq=start_after_seq, timeout=5.0)
    except Exception as exc:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["device_logs_started"] = False
                session["device_log_next_retry_ts"] = time.time() + _FIRMWARE_DEVICE_LOG_RETRY_SECONDS
                session["device_log_error"] = _text(exc) or exc.__class__.__name__
                _set_session_phase_locked(session, "awaiting_device_logs")
                if native_ota:
                    _apply_native_ota_update_locked(
                        session,
                        [],
                        native_client,
                        status_error=native_status_error or session["device_log_error"],
                    )
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        session["device_log_cursor"] = int(result.get("cursor") or session.get("device_log_cursor") or 0)
        error_text = _text(result.get("error"))
        if error_text:
            session["device_log_error"] = error_text
        if not bool(result.get("active")):
            session["device_logs_started"] = False
            session["device_log_next_retry_ts"] = time.time() + _FIRMWARE_DEVICE_LOG_RETRY_SECONDS
            _set_session_phase_locked(session, "awaiting_device_logs")
            return
        _set_session_phase_locked(session, "live_logs")
        session["device_log_error"] = ""
        entries = [entry for entry in list(result.get("entries") or []) if isinstance(entry, dict)]
        for entry in entries:
            _append_session_passthrough_locked(session, entry, source="device")
        if native_ota:
            _apply_native_ota_update_locked(
                session,
                entries,
                native_client,
                status_error=native_status_error,
            )


def _native_tater_ota_session_worker(session_id: str) -> None:
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        selector = _text(session.get("selector"))
        ota_url = _text(session.get("ota_url"))
        ota_sha256 = _text(session.get("binary_sha256"))
        ota_size = _as_int(session.get("binary_size"), 0, minimum=0)
        ota_command_type = _text(session.get("ota_command_type")) or "ota.url"
        display_name = _text(session.get("display_name")) or selector or "device"
        _set_session_phase_locked(session, "uploading")
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Sending native OTA command to {display_name}.",
            source="session",
        )

    if not selector or not ota_url:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                _fail_native_ota_locked(session, "Native OTA selector or URL is missing.")
        return

    try:
        from . import native_satellite

        initial_client = _native_client_status(selector)
        if not bool(initial_client.get("connected")):
            raise RuntimeError("The native satellite disconnected before Tater could start OTA.")
        baseline_logs = _native_logs_fetch(selector)
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if not isinstance(session, dict):
                return
            session["ota_initial_firmware_version"] = _text(initial_client.get("firmware_version"))
            session["ota_initial_connected_ts"] = float(initial_client.get("connected_ts") or 0.0)
            session["ota_command_sent"] = False
            session["ota_reboot_requested"] = False
            session["ota_disconnect_seen"] = False
            session["ota_reconnect_seen"] = False
            verify_timeout = (
                _SAT1_RPI_NATIVE_OTA_VERIFY_TIMEOUT_SECONDS
                if _lower(session.get("template_key"))
                in {"satellite1_rpi_standalone", "satellite1_rpi_satellite"}
                else _NATIVE_OTA_VERIFY_TIMEOUT_SECONDS
            )
            session["ota_verify_deadline_ts"] = time.time() + verify_timeout
            session["device_log_cursor"] = int(baseline_logs.get("cursor") or 0)
            with contextlib.suppress(OSError, ValueError):
                _persist_sat1_rpi_self_ota_handoff_locked(session)

        result = native_satellite.run_on_runtime_loop(
            native_satellite.send_command(
                selector,
                ota_command_type,
                {"url": ota_url, "sha256": ota_sha256, "size_bytes": ota_size},
            ),
            timeout=5.0,
        )
        if not isinstance(result, dict) or not bool(result.get("ok")):
            raise RuntimeError(_text((result or {}).get("error")) or "Native OTA command was not accepted.")
    except Exception as exc:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                _fail_native_ota_locked(session, _text(exc) or exc.__class__.__name__)
                _append_session_entry_locked(
                    session,
                    level="error",
                    message=f"Native OTA command failed: {_text(exc) or exc.__class__.__name__}.",
                    source="session",
                )
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        if bool(session.get("stop_requested")):
            session["active"] = False
            session["message"] = "Firmware flash stopped."
            _set_session_phase_locked(session, "cancelled")
            return
        _append_session_entry_locked(
            session,
            level="info",
            message=(
                "System OTA command sent. The satellite will verify and stage the inactive Linux root slot."
                if ota_command_type == "ota.system.url"
                else "Native OTA command sent. The satellite will download firmware from Tater and report progress."
            ),
            source="session",
        )
        session["returncode"] = None
        session["ota_command_sent"] = True
        if _lower(session.get("template_key")) in _NATIVE_OTA_BACKGROUND_HANDOFF_TEMPLATE_KEYS:
            _append_session_entry_locked(
                session,
                level="info",
                message=(
                    f"{_text(session.get('display_name')) or 'The satellite'} accepted the signed OTA command. "
                    "It will download, install, and restart in the background."
                ),
                source="session",
            )
            _complete_native_ota_handoff_locked(session)
            return
        session["message"] = "Native OTA command sent. Waiting for device OTA progress."
        session["device_log_next_retry_ts"] = time.time()
        session["device_log_retry_count"] = 0
        _set_session_phase_locked(session, "awaiting_device_logs")
        with contextlib.suppress(OSError, ValueError):
            _persist_sat1_rpi_self_ota_handoff_locked(session)


def _prebuilt_ota_session_worker(session_id: str) -> None:
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        host = _text(session.get("host"))
        binary_path = Path(_text(session.get("source_binary")))
        display_name = _text(session.get("display_name")) or _text(session.get("selector")) or "device"
        _set_session_phase_locked(session, "uploading")
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Connecting to {host}:{_PREBUILT_OTA_PORT} for prebuilt OTA upload.",
            source="session",
        )

    def stop_requested() -> bool:
        with _FIRMWARE_SESSION_LOCK:
            live = _FIRMWARE_SESSIONS.get(session_id)
            return not isinstance(live, dict) or bool(live.get("stop_requested"))

    def progress(percent: int, sent: int, total: int) -> None:
        with _FIRMWARE_SESSION_LOCK:
            live = _FIRMWARE_SESSIONS.get(session_id)
            if not isinstance(live, dict):
                return
            _set_session_phase_locked(live, "uploading")
            _set_session_progress_locked(live, percent, completed_bytes=sent, total_bytes=total)
            _append_session_entry_locked(
                live,
                level="info",
                message=f"OTA upload progress: {percent}% ({sent}/{total} bytes).",
                source="session",
            )

    try:
        uploaded_host = _native_ota_upload(
            host,
            binary_path,
            progress_callback=progress,
            stop_requested=stop_requested,
        )
    except Exception as exc:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["active"] = False
                if bool(session.get("stop_requested")):
                    session["error"] = ""
                    session["message"] = "Firmware flash stopped."
                    _set_session_phase_locked(session, "cancelled")
                    _append_session_entry_locked(
                        session,
                        level="warn",
                        message="Prebuilt OTA upload stopped.",
                        source="session",
                    )
                else:
                    session["error"] = _text(exc) or exc.__class__.__name__
                    session["message"] = "Firmware flash failed."
                    _set_session_phase_locked(session, "failed")
                    _append_session_entry_locked(
                        session,
                        level="error",
                        message=f"Prebuilt OTA upload failed: {_text(exc) or exc.__class__.__name__}.",
                        source="session",
                    )
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        if bool(session.get("stop_requested")):
            session["active"] = False
            session["message"] = "Firmware flash stopped."
            _set_session_phase_locked(session, "cancelled")
            _append_session_entry_locked(
                session,
                level="warn",
                message="Prebuilt OTA upload stopped.",
                source="session",
            )
            return
        _save_recorded_firmware_version(
            session.get("selector"),
            session.get("template_key"),
            session.get("firmware_version"),
            display_name=session.get("display_name"),
            source="prebuilt_ota_flash",
        )
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Prebuilt OTA upload successful{f' to {uploaded_host}' if uploaded_host else ''}.",
            source="session",
        )
        if not bool(session.get("follow_logs", True)):
            session["active"] = False
            session["returncode"] = 0
            session["message"] = "Firmware uploaded successfully."
            _set_session_phase_locked(session, "completed")
            return
        session["returncode"] = 0
        session["message"] = "Firmware uploaded successfully. Waiting for live device logs."
        session["device_log_next_retry_ts"] = time.time() + 1.0
        session["device_log_retry_count"] = 0
        _set_session_phase_locked(session, "awaiting_device_logs")
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Waiting for {display_name} to reconnect so live logs can continue here.",
            source="session",
        )


def _local_usb_log_session_worker(session_id: str) -> None:
    from . import usb_serial_logs

    handle: Any = None
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        serial_port = _text(session.get("serial_port"))
        baudrate = _as_int(session.get("baudrate"), 115200, minimum=1200)
        display_name = _text(session.get("display_name")) or "USB device"

    try:
        handle = usb_serial_logs.open_serial(serial_port, baudrate=baudrate)
    except Exception as exc:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                error = _text(exc) or exc.__class__.__name__
                session["active"] = False
                session["returncode"] = 1
                session["error"] = error
                session["message"] = f"Local USB logs could not open: {error}"
                _set_session_phase_locked(session, "failed")
                _append_session_entry_locked(session, level="error", message=session["message"], source="session")
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            with contextlib.suppress(Exception):
                handle.close()
            return
        session["serial_handle"] = handle
        session["message"] = f"Streaming Local USB logs from {display_name}."
        _set_session_phase_locked(session, "live_logs")
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Opened passive {baudrate}-baud Local USB logs on {serial_port}.",
            source="session",
        )

    failure = ""
    try:
        while True:
            with _FIRMWARE_SESSION_LOCK:
                session = _FIRMWARE_SESSIONS.get(session_id)
                should_stop = not isinstance(session, dict) or bool(session.get("stop_requested")) or not bool(session.get("active"))
            if should_stop:
                break
            line = usb_serial_logs.read_line(handle)
            cleaned = _clean_terminal_text(line)
            if not cleaned:
                continue
            with _FIRMWARE_SESSION_LOCK:
                session = _FIRMWARE_SESSIONS.get(session_id)
                if isinstance(session, dict) and bool(session.get("active")):
                    _append_session_entry_locked(
                        session,
                        level=usb_serial_logs.log_level(cleaned),
                        message=cleaned,
                        source="usb_serial",
                    )
    except Exception as exc:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            stopped = not isinstance(session, dict) or bool(session.get("stop_requested"))
        if not stopped:
            failure = _text(exc) or exc.__class__.__name__
    finally:
        with contextlib.suppress(Exception):
            handle.close()

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        session["serial_handle"] = None
        session["active"] = False
        if failure:
            session["returncode"] = 1
            session["error"] = failure
            session["message"] = f"Local USB log stream ended: {failure}"
            _set_session_phase_locked(session, "failed")
            _append_session_entry_locked(session, level="error", message=session["message"], source="session")
        else:
            session["returncode"] = 0
            session["error"] = ""
            session["message"] = "Local USB log viewer closed."
            _set_session_phase_locked(session, "completed")


def _esp_usb_session_worker(session_id: str) -> None:
    from . import amlogic_usb, esp_usb

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        command = [str(item) for item in list(session.get("command") or [])]
        display_name = _text(session.get("display_name")) or "ESP satellite"
        serial_port = _text(session.get("serial_port"))
        preserves_settings = _as_bool(session.get("preserves_settings"), False)
        _set_session_phase_locked(session, "usb_flashing")
        _append_session_entry_locked(
            session,
            level="warn",
            message=(
                f"Local USB will update {display_name} on {serial_port} without erasing Wi-Fi, pairing, or settings. "
                "Keep the USB cable connected until Tater reports completion."
                if preserves_settings
                else f"Local USB will erase {display_name} on {serial_port} and write the verified Tater factory image. "
                "Keep the USB cable connected until Tater reports completion."
            ),
            source="session",
        )

    if not command:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["active"] = False
                session["returncode"] = 1
                session["error"] = "The local ESP USB flash command is missing."
                session["message"] = "Local ESP USB flash failed."
                _set_session_phase_locked(session, "failed")
        return

    try:
        process = amlogic_usb.launch_flash_process(command)
    except Exception as exc:
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["active"] = False
                session["returncode"] = 1
                session["error"] = _text(exc) or exc.__class__.__name__
                session["message"] = "Local ESP USB flash failed to start."
                _set_session_phase_locked(session, "failed")
                _append_session_entry_locked(
                    session,
                    level="error",
                    message=f"Could not start Espressif esptool: {_text(exc) or exc.__class__.__name__}.",
                    source="session",
                )
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            with contextlib.suppress(Exception):
                process.terminate()
            return
        session["process"] = process
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Espressif esptool started for {display_name} on {serial_port}.",
            source="session",
        )

    output = process.stdout
    if output is not None:
        for line in iter(output.readline, ""):
            cleaned = _clean_terminal_text(line)
            if cleaned:
                lowered = cleaned.lower()
                level = (
                    "error"
                    if "fatal error" in lowered
                    or "traceback" in lowered
                    or lowered.startswith("error:")
                    or "failed to connect" in lowered
                    else "info"
                )
                if level == "error":
                    logger.error("[esp-usb] %s", cleaned)
                else:
                    logger.info("[esp-usb] %s", cleaned)
                with _FIRMWARE_SESSION_LOCK:
                    live = _FIRMWARE_SESSIONS.get(session_id)
                    if isinstance(live, dict):
                        live["last_esp_line"] = cleaned
                        progress = esp_usb.progress_percent(cleaned)
                        if progress is not None:
                            _set_session_progress_locked(live, progress)
                        _append_session_entry_locked(live, level=level, message=cleaned, source="esptool")
            with _FIRMWARE_SESSION_LOCK:
                live = _FIRMWARE_SESSIONS.get(session_id)
                should_stop = not isinstance(live, dict) or bool(live.get("stop_requested"))
            if should_stop and process.poll() is None:
                with contextlib.suppress(Exception):
                    process.terminate()
                break
        with contextlib.suppress(Exception):
            output.close()

    returncode = process.wait()
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        session["process"] = None
        session["active"] = False
        session["returncode"] = int(returncode)
        if bool(session.get("stop_requested")):
            session["error"] = ""
            session["message"] = "Local ESP USB flash stopped. The satellite may need to be flashed again before it can boot."
            _set_session_phase_locked(session, "cancelled")
            _append_session_entry_locked(session, level="warn", message=session["message"], source="session")
            return
        if returncode != 0:
            last_line = _text(session.get("last_esp_line"))
            session["error"] = "Espressif esptool did not complete successfully."
            if last_line:
                session["error"] += f" Last helper message: {last_line}"
            session["message"] = "Local ESP USB flash failed."
            _set_session_phase_locked(session, "failed")
            _append_session_entry_locked(session, level="error", message=session["error"], source="session")
            return
        version = _text(session.get("firmware_version"))
        session["message"] = (
            f"Local ESP USB flash completed. {display_name} rebooted into Tater firmware {version}."
            if version
            else f"Local ESP USB flash completed. {display_name} rebooted into Tater firmware."
        )
        _set_session_progress_locked(session, 100.0)
        _set_session_phase_locked(session, "completed")
        _append_session_entry_locked(session, level="info", message=session["message"], source="session")


def _amlogic_usb_session_worker(session_id: str) -> None:
    from . import amlogic_usb

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        command = [str(item) for item in list(session.get("command") or [])]
        working_dir = _text(session.get("working_dir"))
        staging_dir = _text(session.get("staging_dir"))
        display_name = _text(session.get("display_name")) or "ThirdReality S420"
        expected_version = _text(session.get("firmware_version"))
        tool_info = dict(session.get("amlogic_tool_info") or {})
        _append_session_entry_locked(
            session,
            level="warn",
            message="Factory flashing erases the S420. Keep both debug-board USB cables connected until Tater reports completion.",
            source="session",
        )

    if not command:
        if staging_dir:
            with contextlib.suppress(Exception):
                shutil.rmtree(staging_dir)
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["active"] = False
                session["returncode"] = 1
                session["error"] = "Amlogic flash command is missing."
                session["message"] = "S420 USB flash failed."
                _set_session_phase_locked(session, "failed")
        return

    preparation_attempt = 1
    burn_mode = amlogic_usb.prepare_device(tool_info, timeout=20.0)
    if not bool(burn_mode.get("connected")) and _text(burn_mode.get("reason")) == "burn_window_not_detected":
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                _append_session_entry_locked(
                    session,
                    level="warn",
                    message=(
                        "The first automatic S420 reboot returned without a detectable Amlogic interface. "
                        "Tater is retrying the verified serial handoff once."
                    ),
                    source="session",
                )
        preparation_attempt = 2
        burn_mode = amlogic_usb.prepare_device(tool_info, timeout=35.0)
        if not bool(burn_mode.get("connected")) and _text(burn_mode.get("reason")) == "burn_window_not_detected":
            burn_mode["error"] = (
                "Tater automatically rebooted the verified S420 twice, but the Amlogic WorldCup "
                "interface did not appear. Both attempts completed before any firmware was written."
            )
    if not bool(burn_mode.get("connected")):
        if staging_dir:
            with contextlib.suppress(Exception):
                shutil.rmtree(staging_dir)
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["active"] = False
                session["returncode"] = 1
                session["error"] = _text(burn_mode.get("error")) or "Could not enter S420 USB burn mode."
                session["message"] = "S420 USB flash failed before writing began."
                _set_session_phase_locked(session, "failed")
                _append_session_entry_locked(
                    session,
                    level="error",
                    message=session["error"],
                    source="session",
                )
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            if staging_dir:
                with contextlib.suppress(Exception):
                    shutil.rmtree(staging_dir)
            return
        if bool(session.get("stop_requested")):
            if staging_dir:
                with contextlib.suppress(Exception):
                    shutil.rmtree(staging_dir)
            session["active"] = False
            session["returncode"] = 0
            session["message"] = "S420 USB flash stopped before NAND writing began."
            _set_session_phase_locked(session, "cancelled")
            return
        debug_port = _text(burn_mode.get("debug_port"))
        if debug_port:
            command.extend(["--debug-port", debug_port])
        detection_seconds = burn_mode.get("detection_seconds")
        timing = (
            f" after {float(detection_seconds):.1f} seconds"
            if isinstance(detection_seconds, (int, float))
            else ""
        )
        attempt = f" on automatic attempt {preparation_attempt}" if preparation_attempt > 1 else ""
        detection_message = (
            f"Verified the S420 on {debug_port}, rebooted it through the debug console, "
            f"and caught Amlogic USB burn mode{timing}{attempt}."
            if bool(burn_mode.get("auto_rebooted")) and debug_port
            else "Detected the S420 in Amlogic USB burn mode."
        )
        _append_session_entry_locked(session, level="info", message=detection_message, source="session")
        _set_session_phase_locked(session, "usb_flashing")

    try:
        process = amlogic_usb.launch_flash_process(
            command,
            working_dir=working_dir or None,
        )
    except Exception as exc:
        if staging_dir:
            with contextlib.suppress(Exception):
                shutil.rmtree(staging_dir)
        with _FIRMWARE_SESSION_LOCK:
            session = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(session, dict):
                session["active"] = False
                session["returncode"] = 1
                session["error"] = _text(exc) or exc.__class__.__name__
                session["message"] = "S420 USB flash failed to start."
                _set_session_phase_locked(session, "failed")
                _append_session_entry_locked(
                    session,
                    level="error",
                    message=f"Could not start the Amlogic USB helper: {_text(exc) or exc.__class__.__name__}.",
                    source="session",
                )
        return

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            with contextlib.suppress(Exception):
                process.terminate()
            if staging_dir:
                with contextlib.suppress(Exception):
                    shutil.rmtree(staging_dir)
            return
        session["process"] = process
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Amlogic AXG factory flash started for {display_name}.",
            source="session",
        )

    output = process.stdout
    if output is not None:
        for line in iter(output.readline, ""):
            cleaned = _clean_terminal_text(line)
            if cleaned:
                lowered = cleaned.lower()
                level = "error" if "[ko]" in lowered or "error" in lowered or "not found" in lowered else "info"
                if level == "error":
                    logger.error("[s420-usb] %s", cleaned)
                else:
                    logger.info("[s420-usb] %s", cleaned)
                with _FIRMWARE_SESSION_LOCK:
                    live = _FIRMWARE_SESSIONS.get(session_id)
                    if isinstance(live, dict):
                        live["last_amlogic_line"] = cleaned
                        # Only the S420 runner's top-level milestones end in a
                        # parenthesized percentage. The Amlogic helper also
                        # prints transfer-local values such as ``[93%/12MB]``;
                        # treating those as overall progress makes an early
                        # boot-partition failure appear to happen at 93%.
                        percent_match = re.search(r"\((\d{1,3}(?:\.\d+)?)\s*%\)\.?$", cleaned)
                        if percent_match:
                            _set_session_progress_locked(live, percent_match.group(1))
                        _append_session_entry_locked(live, level=level, message=cleaned, source="amlogic")
            with _FIRMWARE_SESSION_LOCK:
                live = _FIRMWARE_SESSIONS.get(session_id)
                should_stop = not isinstance(live, dict) or bool(live.get("stop_requested"))
            if should_stop and process.poll() is None:
                with contextlib.suppress(Exception):
                    os.killpg(process.pid, signal.SIGTERM)
                break
        with contextlib.suppress(Exception):
            output.close()

    returncode = process.wait()
    boot_verification: Dict[str, Any] = {}
    boot_verification_error = ""
    if returncode == 0:
        with _FIRMWARE_SESSION_LOCK:
            live = _FIRMWARE_SESSIONS.get(session_id)
            if isinstance(live, dict):
                _set_session_progress_locked(live, 99.0)
                _append_session_entry_locked(
                    live,
                    level="info",
                    message=(
                        f"Factory write finished. Waiting for {display_name} to boot "
                        f"Tater firmware {expected_version or 'from the verified image'}..."
                    ),
                    source="session",
                )
        try:
            boot_verification = amlogic_usb.verify_tater_boot(
                debug_port,
                expected_version,
                timeout=90.0,
            )
        except Exception as exc:
            boot_verification_error = _text(exc) or exc.__class__.__name__
    if staging_dir:
        with contextlib.suppress(Exception):
            shutil.rmtree(staging_dir)
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(session, dict):
            return
        session["process"] = None
        session["active"] = False
        session["returncode"] = int(returncode)
        if bool(session.get("stop_requested")):
            session["error"] = ""
            session["message"] = "S420 USB flash stopped. The device may need to be flashed again before it can boot."
            _set_session_phase_locked(session, "cancelled")
            _append_session_entry_locked(
                session,
                level="warn",
                message=session["message"],
                source="session",
            )
            return
        if returncode != 0:
            last_line = _text(session.get("last_amlogic_line"))
            session["error"] = "The Amlogic USB helper did not complete successfully."
            if last_line:
                session["error"] += f" Last helper message: {last_line}"
            session["message"] = "S420 USB flash failed."
            _set_session_phase_locked(session, "failed")
            _append_session_entry_locked(
                session,
                level="error",
                message=session["error"],
                source="session",
            )
            return
        if boot_verification_error:
            session["returncode"] = 1
            session["error"] = boot_verification_error
            session["message"] = "S420 firmware was written, but its Tater boot could not be verified."
            _set_session_phase_locked(session, "failed")
            _append_session_entry_locked(
                session,
                level="error",
                message=boot_verification_error,
                source="session",
            )
            return
        _save_recorded_firmware_version(
            session.get("selector"),
            session.get("template_key"),
            session.get("firmware_version"),
            display_name=session.get("display_name"),
            source="amlogic_usb_factory_flash",
        )
        verified_version = _text(boot_verification.get("firmware_version")) or _text(
            session.get("firmware_version")
        )
        session["message"] = (
            f"S420 USB flash completed and Tater firmware {verified_version} booted successfully."
            if verified_version
            else "S420 USB flash completed and Tater firmware booted successfully."
        )
        _set_session_progress_locked(session, 100.0)
        _set_session_phase_locked(session, "completed")
        _append_session_entry_locked(
            session,
            level="info",
            message=session["message"],
            source="session",
        )


def _start_local_usb_log_session(context: Dict[str, Any], serial_port: str) -> Dict[str, Any]:
    from . import usb_serial_logs

    _prune_firmware_sessions()
    selector = _text(context.get("selector"))
    template_key = _text(context.get("template_key"))
    active_session = _active_flash_for_selector(selector)
    if isinstance(active_session, dict):
        raise RuntimeError("A Local USB flash or log session is already active. Close it before opening another USB connection.")

    port_info = usb_serial_logs.resolve_serial_port(template_key, serial_port)
    port_path = _text(port_info.get("path"))
    s420_console = usb_serial_logs.is_s420(template_key)
    target_label = _text(context.get("template_label")) or _text(context.get("display_name")) or "USB device"
    operation = "s420_usb_serial_log" if s420_console else "esp_usb_serial_log"
    session_id = f"fw_{uuid.uuid4().hex}"
    session = {
        "id": session_id,
        "selector": selector,
        "template_key": template_key,
        "firmware_version": _text(context.get("firmware_version")),
        "display_name": target_label,
        "host": "usb",
        "operation": operation,
        "context": context,
        "serial_port": port_path,
        "serial_kind": _text(port_info.get("kind")),
        "baudrate": _as_int(port_info.get("baudrate"), 115200, minimum=1200),
        "created_ts": time.time(),
        "updated_ts": time.time(),
        "cursor": 0,
        "entries": [],
        "phase": "starting",
        "status_text": f"Opening Local USB logs for {target_label}...",
        "progress_percent": 0.0,
        "progress_bytes": 0,
        "progress_total_bytes": 0,
        "active": True,
        "error": "",
        "message": f"Opening Local USB logs on {port_path}.",
        "returncode": None,
        "stop_requested": False,
        "follow_logs": False,
        "device_logs_started": False,
        "serial_handle": None,
    }
    with _FIRMWARE_SESSION_LOCK:
        _FIRMWARE_SESSIONS[session_id] = session
        _append_session_entry_locked(
            session,
            level="info",
            message=(
                f"Opening the S420 debug-board console on {port_path}. This viewer is passive and sends no commands."
                if s420_console
                else f"Opening the ESP USB serial console on {port_path}. Reset and boot-control lines remain released."
            ),
            source="session",
        )

    worker = threading.Thread(target=_local_usb_log_session_worker, args=(session_id,), daemon=True)
    with _FIRMWARE_SESSION_LOCK:
        session["worker"] = worker
    worker.start()
    with _FIRMWARE_SESSION_LOCK:
        live_session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(live_session, dict):
            raise RuntimeError("Local USB log session was not created.")
        return _session_payload_locked(live_session, after_seq=0)


def _start_esp_usb_flash_session(
    context: Dict[str, Any], serial_port: str, *, flash_kind: str = "factory"
) -> Dict[str, Any]:
    from . import esp_usb

    kind = _usb_flash_kind(flash_kind)
    _prune_firmware_sessions()
    selector = _text(context.get("selector"))
    if _lower(context.get("template_key")) == "thirdreality_s420":
        raise RuntimeError("The ThirdReality S420 uses Tater's Amlogic Local USB helper, not Espressif esptool.")
    active_session = _active_flash_for_selector(selector)
    if isinstance(active_session, dict):
        raise RuntimeError("A Local USB firmware flash session is already active.")

    tool_info = esp_usb.inspect_esptool()
    if not bool(tool_info.get("available")):
        raise RuntimeError(_text(tool_info.get("error")) or "Tater's local ESP USB helper is unavailable.")
    port_info = esp_usb.resolve_serial_port(serial_port)

    prebuilt = context.get("prebuilt_firmware") if isinstance(context.get("prebuilt_firmware"), dict) else {}
    artifacts = prebuilt.get("artifacts") if isinstance(prebuilt.get("artifacts"), dict) else {}
    factory = artifacts.get("factory") if isinstance(artifacts.get("factory"), dict) else {}
    selected_artifact = artifacts.get(kind) if isinstance(artifacts.get(kind), dict) else {}
    flash_transport = _lower(factory.get("flash_transport")) or "esp_serial"
    if flash_transport != "esp_serial":
        raise RuntimeError(f"{_text(context.get('template_label')) or 'This firmware'} is not an ESP serial image.")

    selected_binary = _download_prebuilt_firmware_binary(context, kind)
    image_path = Path(selected_binary["path"]).resolve()
    flash_size = _text(selected_artifact.get("flash_size")) or _text(factory.get("flash_size")) or "16MB"
    flash_mode = _text(selected_artifact.get("flash_mode")) or _text(factory.get("flash_mode")) or "dio"
    flash_freq = _text(selected_artifact.get("flash_freq")) or _text(factory.get("flash_freq")) or "40m"
    command = esp_usb.flash_command(
        _text(port_info.get("path")),
        image_path,
        flash_size=flash_size,
        flash_mode=flash_mode,
        flash_freq=flash_freq,
        chip_family=_text((prebuilt.get("device") or {}).get("chip_family")),
        python_executable=_text(tool_info.get("python")),
        flash_kind=kind,
    )
    session_id = f"fw_{uuid.uuid4().hex}"
    target_label = _text(context.get("display_name")) or _text(context.get("template_label")) or "ESP satellite"
    session = {
        "id": session_id,
        "selector": selector,
        "template_key": _text(context.get("template_key")),
        "firmware_version": _text(context.get("firmware_version")),
        "display_name": target_label,
        "host": "usb",
        "operation": f"esp_usb_{kind}_flash",
        "flash_kind": kind,
        "preserves_settings": kind == "ota",
        "context": context,
        "command": command,
        "serial_port": _text(port_info.get("path")),
        "source_binary": str(image_path),
        "binary_name": image_path.name,
        "binary_size": int(image_path.stat().st_size),
        "flash_size": flash_size,
        "flash_mode": flash_mode,
        "flash_freq": flash_freq,
        "erase_all": kind == "factory",
        "created_ts": time.time(),
        "updated_ts": time.time(),
        "cursor": 0,
        "entries": [],
        "phase": "starting",
        "status_text": _phase_status_text("starting", target_label),
        "progress_percent": 4.0,
        "progress_bytes": 0,
        "progress_total_bytes": int(image_path.stat().st_size),
        "active": True,
        "error": "",
        "message": f"Preparing Local USB flash for {target_label} on {_text(port_info.get('path'))}.",
        "returncode": None,
        "stop_requested": False,
        "follow_logs": False,
        "device_logs_started": False,
        "process": None,
    }
    with _FIRMWARE_SESSION_LOCK:
        _FIRMWARE_SESSIONS[session_id] = session
        cached_text = "cached" if bool(selected_binary.get("cached")) else "downloaded"
        _append_session_entry_locked(
            session,
            level="info",
            message=(
                f"Verified Tater {_text(context.get('template_label')) or 'ESP'} {kind} image "
                f"{image_path.name} ({image_path.stat().st_size} bytes, {cached_text})."
            ),
            source="session",
        )
        _append_session_entry_locked(
            session,
            level="info",
            message=f"Selected local serial port: {_text(port_info.get('label')) or _text(port_info.get('path'))}.",
            source="session",
        )
        _append_session_entry_locked(
            session,
            level="debug",
            message=f"Using Espressif esptool {_text(tool_info.get('version')) or 'installed'} from Tater's private runtime.",
            source="session",
        )

    worker = threading.Thread(target=_esp_usb_session_worker, args=(session_id,), daemon=True)
    with _FIRMWARE_SESSION_LOCK:
        session["worker"] = worker
    worker.start()
    with _FIRMWARE_SESSION_LOCK:
        live_session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(live_session, dict):
            raise RuntimeError("Local ESP USB flash session was not created.")
        return _session_payload_locked(live_session, after_seq=0)


def _start_amlogic_usb_flash_session(context: Dict[str, Any]) -> Dict[str, Any]:
    from . import amlogic_usb

    _prune_firmware_sessions()
    selector = _text(context.get("selector"))
    if _lower(context.get("template_key")) != "thirdreality_s420":
        raise RuntimeError("Amlogic USB flashing is only enabled for the ThirdReality S420 firmware family.")
    active_session = _active_flash_for_selector(selector)
    if isinstance(active_session, dict):
        raise RuntimeError("An S420 USB flash session is already active.")

    tool_info = amlogic_usb.ensure_flash_tool()
    if not bool(tool_info.get("available")):
        raise RuntimeError(_text(tool_info.get("error")) or "The Amlogic USB helper is unavailable.")

    factory_binary = _download_prebuilt_firmware_binary(context, "factory")
    image_path = Path(factory_binary["path"]).resolve()
    staging_dir = Path(tempfile.mkdtemp(prefix="tater-s420-usb-"))
    staged_image = staging_dir / "factory.img"
    try:
        staged_image.symlink_to(image_path)
        command = amlogic_usb.flash_command(tool_info, staged_image)
    except Exception:
        with contextlib.suppress(Exception):
            shutil.rmtree(staging_dir)
        raise
    session_id = f"fw_{uuid.uuid4().hex}"
    target_label = _text(context.get("display_name")) or "ThirdReality S420"
    session = {
        "id": session_id,
        "selector": selector,
        "template_key": _text(context.get("template_key")),
        "firmware_version": _text(context.get("firmware_version")),
        "display_name": target_label,
        "host": "usb",
        "operation": "amlogic_usb_factory_flash",
        "context": context,
        "command": command,
        "working_dir": _text(tool_info.get("root")),
        "amlogic_tool_info": dict(tool_info),
        "staging_dir": str(staging_dir),
        "source_binary": str(image_path),
        "binary_name": image_path.name,
        "binary_size": int(image_path.stat().st_size),
        "created_ts": time.time(),
        "updated_ts": time.time(),
        "cursor": 0,
        "entries": [],
        "phase": "usb_detecting",
        "status_text": _phase_status_text("usb_detecting", target_label),
        "progress_percent": 6.0,
        "progress_bytes": 0,
        "progress_total_bytes": int(image_path.stat().st_size),
        "active": True,
        "error": "",
        "message": f"Streaming S420 USB flash progress for {target_label}.",
        "returncode": None,
        "stop_requested": False,
        "follow_logs": False,
        "device_logs_started": False,
        "process": None,
    }
    with _FIRMWARE_SESSION_LOCK:
        _FIRMWARE_SESSIONS[session_id] = session
        _append_session_entry_locked(
            session,
            level="info",
            message=(
                f"Verified Tater S420 factory image {image_path.name} "
                f"({image_path.stat().st_size} bytes)."
            ),
            source="session",
        )
        _append_session_entry_locked(
            session,
            level="info",
            message="Looking for the S420 debug console and Amlogic USB-burn interface.",
            source="session",
        )
        _append_session_entry_locked(
            session,
            level="debug",
            message=(
                "Using the pinned, checksum-verified Khadas Amlogic USB helper"
                f" ({_text(tool_info.get('source_url')) or 'local installation'})."
            ),
            source="session",
        )

    worker = threading.Thread(target=_amlogic_usb_session_worker, args=(session_id,), daemon=True)
    with _FIRMWARE_SESSION_LOCK:
        session["worker"] = worker
    worker.start()
    with _FIRMWARE_SESSION_LOCK:
        live_session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(live_session, dict):
            raise RuntimeError("S420 USB flash session was not created.")
        return _session_payload_locked(live_session, after_seq=0)


def _start_flash_session(
    context: Dict[str, Any],
    *,
    follow_logs: bool = True,
) -> Dict[str, Any]:
    _prune_firmware_sessions()
    selector = _text(context.get("selector"))
    active_session = _active_flash_for_selector(selector)
    if isinstance(active_session, dict):
        raise RuntimeError(
            f"A firmware flash session is already active for {_text(context.get('display_name')) or selector}."
        )

    host = _text(context.get("host"))
    if context.get("ota_supported") is False:
        raise RuntimeError(
            _text(context.get("usb_upgrade_reason")) or "This Echo build cannot receive OTA yet. Install an OTA-capable build over USB/recovery once."
        )
    ota_migration = context.get("ota_migration") if isinstance(context.get("ota_migration"), dict) else {}
    ota_stage = _lower(ota_migration.get("stage")) if ota_migration else "final"
    native_firmware = bool(context.get("native_firmware")) or bool((context.get("prebuilt_firmware") or {}).get("native") if isinstance(context.get("prebuilt_firmware"), dict) else False)
    system_pending = bool(native_firmware and context.get("system_update_available"))
    start_with_system = bool(
        system_pending
        and context.get("system_ota_supported")
        and not context.get("app_update_available")
        and not ota_migration
    )
    if start_with_system:
        ota_stage = "system"
        initial_artifact_kind = "system"
    else:
        initial_artifact_kind = (
            _lower(ota_migration.get("bridge_artifact"))
            if ota_stage == "bridge"
            else _lower(ota_migration.get("final_artifact")) or "ota"
        )
    prebuilt_upload = _prebuilt_artifact_available(context, initial_artifact_kind)
    if not prebuilt_upload:
        raise RuntimeError(f"No prebuilt {initial_artifact_kind} image is available for this firmware target.")
    if not host and not native_firmware:
        raise RuntimeError("OTA target host is missing.")
    prebuilt_binary = _download_prebuilt_firmware_binary(context, initial_artifact_kind)
    ota_artifact = _create_native_ota_artifact(context, Path(prebuilt_binary["path"])) if native_firmware else {}
    final_ota_artifact: Dict[str, Any] = {}
    final_prebuilt_binary: Dict[str, Any] = {}
    if native_firmware and ota_stage == "bridge":
        final_kind = _lower(ota_migration.get("final_artifact")) or "ota"
        final_prebuilt_binary = _download_prebuilt_firmware_binary(context, final_kind)
        final_ota_artifact = _create_native_ota_artifact(
            context, Path(final_prebuilt_binary["path"])
        )
    system_ota_artifact: Dict[str, Any] = {}
    system_prebuilt_binary: Dict[str, Any] = {}
    if native_firmware and system_pending and not start_with_system:
        system_prebuilt_binary = _download_prebuilt_firmware_binary(context, "system")
        system_ota_artifact = _create_native_ota_artifact(
            context, Path(system_prebuilt_binary["path"])
        )
    ota_command_type = "ota.system.url" if start_with_system else "ota.url"
    command = (
        ["native_tater_ota", selector, _text(ota_artifact.get("ota_url"))]
        if native_firmware
        else ["native_ota", host, str(prebuilt_binary["path"])]
    )
    operation = "native_tater_ota" if native_firmware else "prebuilt_ota_upload"
    self_ota_recovery = bool(
        native_firmware
        and _sat1_rpi_self_ota_enabled(context.get("template_key"), host)
    )
    command_display = (
        f"Tater Native OTA --selector {selector} --url {_text(ota_artifact.get('ota_url'))}"
        if native_firmware
        else f"Prebuilt OTA upload --device {host} --file {Path(prebuilt_binary['path']).name}"
    )
    session_id = f"fw_{uuid.uuid4().hex}"
    target_label = _text(context.get("display_name")) or selector
    session = {
        "id": session_id,
        "selector": selector,
        "template_key": _text(context.get("template_key")),
        "firmware_version": _text(context.get("firmware_version")),
        "display_name": target_label,
        "host": host,
        "operation": operation,
        "self_ota_recovery": self_ota_recovery,
        "ota_migration": copy.deepcopy(ota_migration),
        "ota_stage": ota_stage,
        "ota_stage_index": 1 if ota_stage == "bridge" else (2 if ota_migration else 1),
        "ota_stage_count": (2 if ota_migration else 1) + (1 if system_ota_artifact else 0),
        "ota_command_type": ota_command_type,
        "ota_final_artifact": final_ota_artifact,
        "ota_system_artifact": system_ota_artifact,
        "context": context,
        "command": command,
        "source_binary": str(prebuilt_binary.get("path") or ""),
        "ota_url": _text(ota_artifact.get("ota_url")),
        "artifact_id": _text(ota_artifact.get("artifact_id")),
        "binary_url": _text(ota_artifact.get("ota_url")),
        "binary_name": _text(ota_artifact.get("binary_name")),
        "binary_size": int(ota_artifact.get("binary_size") or Path(prebuilt_binary["path"]).stat().st_size),
        "binary_sha256": _text(ota_artifact.get("sha256")),
        "created_ts": time.time(),
        "updated_ts": time.time(),
        "cursor": 0,
        "entries": [],
        "phase": "starting",
        "status_text": _phase_status_text("starting", target_label),
        "progress_percent": 4.0,
        "progress_bytes": 0,
        "progress_total_bytes": int(ota_artifact.get("binary_size") or Path(prebuilt_binary["path"]).stat().st_size),
        "active": True,
        "error": "",
        "message": (
            f"Streaming native OTA progress for {target_label}."
            if native_firmware
            else f"Streaming prebuilt upload and live device logs for {target_label}."
            if follow_logs
            else f"Streaming prebuilt upload logs for {target_label}."
        ),
        "returncode": None,
        "stop_requested": False,
        "follow_logs": bool(follow_logs),
        "device_logs_started": False,
        "device_log_cursor": 0,
        "device_log_next_retry_ts": 0.0,
        "device_log_retry_count": 0,
        "device_log_error": "",
    }
    with _FIRMWARE_SESSION_LOCK:
        _FIRMWARE_SESSIONS[session_id] = session
        _append_session_entry_locked(
            session,
            level="info",
            message=(
                f"Preparing prebuilt {_text(context.get('template_label')) or 'firmware'} "
                f"{_text(context.get('firmware_version')) or ''} for {target_label} via {'native Tater OTA' if native_firmware else 'OTA'}."
            ),
            source="session",
        )
        if prebuilt_upload:
            cached_text = "cached" if bool(prebuilt_binary.get("cached")) else "downloaded"
            _append_session_entry_locked(
                session,
                level="info",
                message=f"OTA image {cached_text}: {Path(prebuilt_binary['path']).name}.",
                source="session",
            )
            if native_firmware and _text(ota_artifact.get("ota_url")):
                _append_session_entry_locked(
                    session,
                    level="debug",
                    message=f"Device download URL: {_text(ota_artifact.get('ota_url'))}",
                    source="session",
                )
            if final_prebuilt_binary:
                final_cached_text = "cached" if bool(final_prebuilt_binary.get("cached")) else "downloaded"
                _append_session_entry_locked(
                    session,
                    level="info",
                    message=(
                        f"Final OTA image {final_cached_text}: "
                        f"{Path(final_prebuilt_binary['path']).name}."
                    ),
                    source="session",
                )
            if system_prebuilt_binary:
                system_cached_text = "cached" if bool(system_prebuilt_binary.get("cached")) else "downloaded"
                _append_session_entry_locked(
                    session,
                    level="info",
                    message=(
                        f"Linux system image {system_cached_text}: "
                        f"{Path(system_prebuilt_binary['path']).name}."
                    ),
                    source="session",
                )
        _append_session_entry_locked(
            session,
            level="debug",
            message="Command: " + command_display,
            source="session",
        )
        if self_ota_recovery:
            try:
                _prepare_sat1_rpi_self_ota_handoff_locked(session)
            except (OSError, ValueError) as exc:
                _FIRMWARE_SESSIONS.pop(session_id, None)
                raise RuntimeError(
                    f"Could not prepare Tater Embedded restart recovery: {_text(exc) or exc.__class__.__name__}."
                ) from exc
        if ota_stage == "bridge":
            with contextlib.suppress(Exception):
                _save_ota_migration(
                    selector,
                    context.get("template_key"),
                    ota_migration,
                    context.get("firmware_version"),
                    "bridge",
                )

    worker_target = _native_tater_ota_session_worker if native_firmware else _prebuilt_ota_session_worker
    worker = threading.Thread(target=worker_target, args=(session_id,), daemon=True)
    with _FIRMWARE_SESSION_LOCK:
        live_session = _FIRMWARE_SESSIONS.get(session_id)
        if isinstance(live_session, dict):
            live_session["worker"] = worker
    worker.start()

    with _FIRMWARE_SESSION_LOCK:
        live_session = _FIRMWARE_SESSIONS.get(session_id)
        if not isinstance(live_session, dict):
            raise RuntimeError("Firmware session was not created.")
        return _session_payload_locked(live_session, after_seq=0)


def _poll_flash_session(session_id: str, *, after_seq: int = 0) -> Dict[str, Any]:
    _prune_firmware_sessions()
    session_token = _text(session_id)
    with _FIRMWARE_SESSION_LOCK:
        existing = _FIRMWARE_SESSIONS.get(session_token)
    if not isinstance(existing, dict):
        _recover_sat1_rpi_self_ota_session(session_token)
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_token)
        recovered_self_ota = bool(
            isinstance(session, dict) and session.get("self_ota_recovered")
        )
        if recovered_self_ota and isinstance(session, dict):
            _refresh_recovered_sat1_rpi_self_ota_locked(session)
    if not recovered_self_ota:
        _pump_session_device_logs(session_token)
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_token)
        if not isinstance(session, dict):
            raise RuntimeError("Firmware log session is no longer available.")
        return _session_payload_locked(session, after_seq=after_seq)


def _stop_flash_session(session_id: str) -> Dict[str, Any]:
    _prune_firmware_sessions()
    session_token = _text(session_id)
    selector = ""
    operation = ""
    process: Any = None
    serial_handle: Any = None
    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_token)
        if not isinstance(session, dict):
            return {"ok": True, "session_id": session_token, "stopped": True}
        session["stop_requested"] = True
        session["active"] = False
        selector = _text(session.get("selector"))
        operation = _lower(session.get("operation"))
        process = session.get("process")
        serial_handle = session.get("serial_handle")
        if operation in {"esp_usb_serial_log", "s420_usb_serial_log"}:
            session["returncode"] = 0
            session["message"] = "Local USB log viewer closed."
            _set_session_phase_locked(session, "completed")
        else:
            _set_session_phase_locked(session, _final_session_phase(session))
        _append_session_entry_locked(
            session,
            level="info",
            message=(
                "Stopping the Amlogic USB flash. The S420 may need to be flashed again before it can boot."
                if operation == "amlogic_usb_factory_flash"
                else "Stopping the local ESP USB flash. The satellite may need to be flashed again before it can boot."
                if operation in {"esp_usb_factory_flash", "esp_usb_ota_flash"}
                else "Closing the Local USB log viewer."
                if operation in {"esp_usb_serial_log", "s420_usb_serial_log"}
                else "Firmware log viewer closed."
            ),
            source="session",
        )

    if operation == "amlogic_usb_factory_flash" and process is not None:
        with contextlib.suppress(Exception):
            os.killpg(int(process.pid), signal.SIGTERM)
    elif operation in {"esp_usb_factory_flash", "esp_usb_ota_flash"} and process is not None:
        with contextlib.suppress(Exception):
            process.terminate()
    elif operation in {"esp_usb_serial_log", "s420_usb_serial_log"} and serial_handle is not None:
        with contextlib.suppress(Exception):
            serial_handle.close()
    elif selector:
        with contextlib.suppress(Exception):
            esphome_runtime.logs_stop(selector, force=False, timeout=20.0)

    with _FIRMWARE_SESSION_LOCK:
        session = _FIRMWARE_SESSIONS.get(session_token)
        if not isinstance(session, dict):
            return {"ok": True, "session_id": session_token, "stopped": True}
        session["device_logs_started"] = False
        if operation in {"esp_usb_serial_log", "s420_usb_serial_log"}:
            session["returncode"] = 0
            session["message"] = "Local USB log viewer closed."
            _set_session_phase_locked(session, "completed")
        elif _lower(session.get("phase")) not in {"failed", "cancelled"}:
            _set_session_phase_locked(session, _final_session_phase(session))
        if _lower(session.get("phase")) == "completed":
            session["message"] = "Firmware flash completed."
        elif _lower(session.get("phase")) == "cancelled":
            session["message"] = "Firmware flash stopped."
        return {
            "ok": True,
            "session_id": session_token,
            "selector": selector,
            "stopped": True,
            "phase": _text(session.get("phase")),
            "message": _text(session.get("message")) or "Firmware log viewer closed.",
        }


def handle_runtime_action(action_name: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if action_name == "voice_firmware_flash_poll":
        body = payload if isinstance(payload, dict) else {}
        session_id = _text(body.get("session_id") or body.get("id"))
        after_seq = esphome_runtime.as_int(body.get("after_seq"), 0, minimum=0)
        if not session_id:
            raise ValueError("session_id is required")
        result = _poll_flash_session(session_id, after_seq=after_seq)
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_flash_stop":
        body = payload if isinstance(payload, dict) else {}
        session_id = _text(body.get("session_id") or body.get("id"))
        if not session_id:
            raise ValueError("session_id is required")
        result = _stop_flash_session(session_id)
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_clean":
        result = _clean_firmware_workspace()
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_esp_usb_ports":
        from . import esp_usb

        tool_info = esp_usb.inspect_esptool()
        return {
            "ok": True,
            "action": action_name,
            "available": bool(tool_info.get("available")),
            "tool": tool_info,
            "ports": esp_usb.serial_ports(),
            "message": (
                "Select the local serial port connected to the ESP satellite."
                if bool(tool_info.get("available"))
                else _text(tool_info.get("error")) or "Tater's local ESP USB helper is unavailable."
            ),
        }

    if action_name == "voice_firmware_local_usb_log_ports":
        from . import usb_serial_logs

        body = payload if isinstance(payload, dict) else {}
        template_key = _text(body.get("template_key"))
        if not template_key:
            raise ValueError("template_key is required")
        ports = usb_serial_logs.serial_ports(template_key)
        s420_console = usb_serial_logs.is_s420(template_key)
        return {
            "ok": True,
            "action": action_name,
            "available": bool(ports),
            "mode": "s420_debug_console" if s420_console else "esp_serial",
            "ports": ports,
            "message": (
                "Select the ThirdReality CH340 debug-board console."
                if s420_console and ports
                else "Connect the S420 debug board and try again."
                if s420_console
                else "Select the local USB serial port connected to the ESP satellite."
                if ports
                else "Connect the ESP satellite with a data USB cable and try again."
            ),
        }

    if action_name == "voice_display_sensors_save":
        return _save_display_sensor_profile(payload if isinstance(payload, dict) else {})

    if action_name == "voice_firmware_mark_installed":
        body = payload if isinstance(payload, dict) else {}
        selector = esphome_runtime.payload_selector(body)
        template_key = _text(body.get("template_key"))
        firmware_version = _text(body.get("firmware_version") or body.get("version"))
        if not selector:
            raise ValueError("selector is required")
        if not template_key:
            raise ValueError("template_key is required")
        if not firmware_version:
            raise ValueError("firmware_version is required")
        _save_recorded_firmware_version(
            selector,
            template_key,
            firmware_version,
            display_name=body.get("display_name"),
            source=_text(body.get("source")) or "browser_usb_flash",
        )
        return {
            "ok": True,
            "action": action_name,
            "selector": selector,
            "template_key": template_key,
            "firmware_version": firmware_version,
            "message": f"Recorded firmware {firmware_version} for {_text(body.get('display_name')) or selector}.",
        }

    if action_name not in {
        "voice_firmware_amlogic_flash_start",
        "voice_firmware_esp_usb_flash_start",
        "voice_firmware_local_usb_log_start",
        "voice_firmware_browser_build",
        "voice_firmware_flash",
        "voice_firmware_flash_start",
    }:
        return None

    body = payload if isinstance(payload, dict) else {}
    selector = esphome_runtime.payload_selector(body)
    template_key = _text(body.get("template_key"))
    if not selector:
        raise ValueError("selector is required")
    if not template_key:
        raise ValueError("template_key is required")

    template_spec = _native_template_spec_by_key(template_key, force_refresh=True)
    if not isinstance(template_spec, dict):
        raise RuntimeError(f"Firmware template {template_key} is not available in the Tater Native firmware manifest.")

    client_row = _firmware_action_client_row(selector, template_spec)
    if not isinstance(client_row, dict):
        raise RuntimeError(f"Tater Native satellite {selector} is not available for firmware actions.")
    if not _is_usb_recovery_selector(selector):
        matched_template_key = _matched_template_key(selector, client_row)
        if matched_template_key and _lower(matched_template_key) != _lower(template_key):
            matched_spec = _template_spec_by_key(matched_template_key) or {}
            matched_label = _text(matched_spec.get("label")) or matched_template_key
            selected_label = _text(template_spec.get("label")) or template_key
            raise RuntimeError(
                f"{selector} looks like a {matched_label} target, not {selected_label}. "
                f"Select the {matched_label} firmware template before flashing."
            )
    if (
        action_name in {"voice_firmware_flash", "voice_firmware_flash_start"}
        and not bool(client_row.get("connected"))
    ):
        if _as_bool(body.get("skip_offline"), False):
            return {
                "ok": True,
                "action": action_name,
                "selector": selector,
                "template_key": template_key,
                "phase": "skipped",
                "reason": "offline",
                "message": "Satellite is offline. Skipped; update it when it reconnects.",
            }
        raise RuntimeError(f"Tater Native satellite {selector} is offline. Use Browser USB Flash to recover it from this browser.")

    context = _build_device_context(
        selector,
        client_row,
        template_spec,
        force_remote_refresh=True,
    )
    if not isinstance(context, dict):
        raise RuntimeError(f"Connected Tater Native satellite {selector} is not available for firmware actions.")

    if action_name == "voice_firmware_flash_start":
        if not _prebuilt_artifact_available(context, "ota"):
            raise RuntimeError("No prebuilt OTA image is available for this firmware target.")
        result = _start_flash_session(
            context,
            follow_logs=_as_bool(body.get("follow_logs"), True),
        )
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_amlogic_flash_start":
        result = _start_amlogic_usb_flash_session(context)
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_esp_usb_flash_start":
        flash_kind = _usb_flash_kind(body.get("flash_kind"))
        if not _prebuilt_artifact_available(context, flash_kind):
            raise RuntimeError(f"No prebuilt USB {flash_kind} image is available for this firmware target.")
        result = _start_esp_usb_flash_session(
            context,
            _text(body.get("serial_port") or body.get("port")),
            flash_kind=flash_kind,
        )
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_local_usb_log_start":
        result = _start_local_usb_log_session(context, _text(body.get("serial_port") or body.get("port")))
        result["action"] = action_name
        return result

    if action_name == "voice_firmware_browser_build":
        flash_kind = _usb_flash_kind(body.get("flash_kind"))
        if not _prebuilt_artifact_available(context, flash_kind):
            raise RuntimeError(f"No prebuilt USB {flash_kind} image is available for this firmware target.")
        result = _prepare_prebuilt_browser_flash_artifact(context, flash_kind=flash_kind)
        result["action"] = action_name
        return result

    host = _text(context.get("host"))
    if not _prebuilt_artifact_available(context, "ota"):
        raise RuntimeError("No prebuilt OTA image is available for this firmware target.")
    native_firmware = bool(context.get("native_firmware")) or bool((context.get("prebuilt_firmware") or {}).get("native") if isinstance(context.get("prebuilt_firmware"), dict) else False)
    if not host and not native_firmware:
        raise RuntimeError("OTA target host is missing.")
    prebuilt_binary = _download_prebuilt_firmware_binary(context, "ota")
    if native_firmware:
        ota_artifact = _create_native_ota_artifact(context, Path(prebuilt_binary["path"]))
        command = ["native_tater_ota", selector, _text(ota_artifact.get("ota_url"))]
        try:
            from . import native_satellite

            native_satellite.run_on_runtime_loop(
                native_satellite.send_command(
                    selector,
                    "ota.url",
                    {
                        "url": _text(ota_artifact.get("ota_url")),
                        "sha256": _text(ota_artifact.get("sha256")),
                        "size_bytes": _as_int(ota_artifact.get("binary_size"), 0, minimum=0),
                    },
                ),
                timeout=5.0,
            )
        except Exception as exc:
            raise RuntimeError(
                f"Tater native OTA failed for {context.get('display_name') or selector}.\n\n"
                f"{_text(exc) or exc.__class__.__name__}"
            ) from exc
        prebuilt_upload_result = "native OTA command sent"
    else:
        command = ["native_ota", host, str(prebuilt_binary["path"])]
        try:
            prebuilt_upload_result = _native_ota_upload(host, Path(prebuilt_binary["path"]))
        except Exception as exc:
            raise RuntimeError(
                f"Prebuilt OTA failed for {context.get('display_name') or selector}.\n\n"
                f"{_text(exc) or exc.__class__.__name__}"
            ) from exc

    summary = f"Prebuilt OTA upload completed{f' to {prebuilt_upload_result}' if prebuilt_upload_result else ''}."
    _save_recorded_firmware_version(
        selector,
        context.get("template_key"),
        context.get("firmware_version"),
        display_name=context.get("display_name"),
        source="native_tater_ota" if native_firmware else "prebuilt_ota_flash",
    )
    return {
        "ok": True,
        "action": action_name,
        "selector": selector,
        "template_key": context.get("template_key"),
        "config_path": "",
        "command": command,
        "message": f"Updated {context.get('display_name') or selector} with prebuilt firmware.",
        "output_tail": summary,
    }
