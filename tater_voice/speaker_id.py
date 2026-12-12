from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import logging
import math
import os
import re
import threading
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from tater.llm.runtime import redis_client
from tater.runtime.paths import agent_lab_path
from tateros import integration_store as integration_store_module
from tater.spudlink.models import allow_local_fallback as spud_link_allow_local_fallback
from tater.spudlink.models import request_json as spud_link_request_json
from tater.spudlink.models import should_use_hub as spud_link_should_use_hub

from . import runtime as esphome_runtime
from . import identity_backends as identity_models
from . import speaker_focus


logger = logging.getLogger("voice_core")


def huggingface_environment(overrides: Optional[Dict[str, Any]] = None, client: Any = None) -> Dict[str, Any]:
    return integration_store_module.huggingface_environment(overrides, client)


def huggingface_token(client: Any = None) -> str:
    return integration_store_module.huggingface_token(client)


def _vp():
    from . import voice_pipeline as vp

    return vp


def _debug(message: str) -> None:
    with contextlib.suppress(Exception):
        _vp()._native_debug(f"speaker id {message}")


def _log_info(message: str, *args: Any) -> None:
    logger.info("[native-voice] speaker-id " + message, *args)


def _log_warning(message: str, *args: Any) -> None:
    logger.warning("[native-voice] speaker-id " + message, *args)


def _log_exception(message: str, *args: Any) -> None:
    logger.exception("[native-voice] speaker-id " + message, *args)


@contextlib.contextmanager
def _temporary_huggingface_env(cache_root: Optional[Path] = None):
    overrides = huggingface_environment()
    if cache_root is not None:
        hub_cache = cache_root / "hub"
        torch_cache = cache_root / "torch"
        overrides.setdefault("HF_HOME", str(cache_root))
        overrides.setdefault("HF_HUB_CACHE", str(hub_cache))
        overrides.setdefault("HUGGINGFACE_HUB_CACHE", str(hub_cache))
        overrides.setdefault("TORCH_HOME", str(torch_cache))
    previous: Dict[str, Optional[str]] = {}
    try:
        for key, value in overrides.items():
            previous[key] = os.environ.get(key)
            os.environ[key] = str(value or "").strip()
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


SPEAKER_ID_SETTINGS_HASH_KEY = "voice_speaker_id_settings"
SPEAKER_ID_LAST_HASH_KEY = "voice_speaker_id_last"
SPEAKER_ID_PENDING_TTL_S = 15 * 60
SPEAKER_ID_AGENT_LABS_ROOT = agent_lab_path("speaker_id")
SPEAKER_ID_MODEL_ROOT = agent_lab_path("models", "speaker_id")
SPEAKER_ID_PROFILES_PATH = SPEAKER_ID_AGENT_LABS_ROOT / "profiles-w2v-bert2.json"

DEFAULT_SPEAKER_ID_ENABLED = False
DEFAULT_SPEAKER_ID_BEST_MATCH = False
DEFAULT_SPEAKER_ID_MODEL_SOURCE = identity_models.SPEAKER_MODEL
DEFAULT_SPEAKER_ID_MATCH_THRESHOLD = 0.60
DEFAULT_SPEAKER_ID_MATCH_MARGIN = 0.05
DEFAULT_SPEAKER_ID_MIN_SPEECH_S = 1.15
DEFAULT_SPEAKER_ID_ENROLL_MIN_SPEECH_S = 2.25
_ENGINE_LOCK = threading.Lock()
_ENGINE: Any = None
_ENGINE_SOURCE = ""
_ENGINE_DEVICE = ""
_ENGINE_REQUESTED_DEVICE = ""
_ENGINE_AUTH_FINGERPRINT = ""
_ENGINE_ERROR = ""
_PENDING_LOCK = threading.Lock()
_PROFILES_LOCK = threading.RLock()
_PENDING_ENROLLMENT: Dict[str, Any] = {}


def _ensure_dirs() -> None:
    SPEAKER_ID_AGENT_LABS_ROOT.mkdir(parents=True, exist_ok=True)
    SPEAKER_ID_MODEL_ROOT.mkdir(parents=True, exist_ok=True)


def settings_hash_key() -> str:
    return SPEAKER_ID_SETTINGS_HASH_KEY


def _setting_specs() -> List[Dict[str, Any]]:
    return [
        {
            "key": "VOICE_SPEAKER_ID_ENABLED",
            "label": "Enable Speaker ID",
            "type": "checkbox",
            "default": DEFAULT_SPEAKER_ID_ENABLED,
            "description": "Try to identify which enrolled person is speaking before Hydra runs.",
        },
        {
            "key": speaker_focus.ENDPOINT_SETTING,
            "label": "End listening when the enrolled speaker stops",
            "type": "checkbox",
            "default": speaker_focus.DEFAULT_ENABLED,
            "description": "Use speaker focus to end the turn when a television or another voice keeps talking.",
        },
        {
            "key": speaker_focus.EXTRACT_SETTING,
            "label": "Extract the enrolled voice for transcription",
            "type": "checkbox",
            "default": speaker_focus.DEFAULT_ENABLED,
            "description": "Filter overlapping voices before transcription. May increase response time.",
        },
        {
            "key": speaker_focus.TARGET_SETTING,
            "label": "Focus voice",
            "type": "select",
            "default": "",
            "description": "Automatically match the person who woke the satellite, or set a fixed focus voice.",
        },
        {
            "key": "VOICE_SPEAKER_ID_BEST_MATCH",
            "label": "Best Match Mode",
            "type": "checkbox",
            "default": DEFAULT_SPEAKER_ID_BEST_MATCH,
            "description": (
                "Use the closest enrolled speaker for Voice ID. "
                "Speaker Focus uses a lower minimum score in this mode."
            ),
        },
        {
            "key": "VOICE_SPEAKER_ID_MATCH_THRESHOLD",
            "label": "Match Threshold",
            "type": "number",
            "default": DEFAULT_SPEAKER_ID_MATCH_THRESHOLD,
            "min": 0.0,
            "max": 1.0,
            "step": 0.01,
            "description": (
                "Higher values are stricter and reduce false matches. "
                "Ignored when Best Match Mode is enabled."
            ),
        },
        {
            "key": "VOICE_SPEAKER_ID_MATCH_MARGIN",
            "label": "Runner-up Margin",
            "type": "number",
            "default": DEFAULT_SPEAKER_ID_MATCH_MARGIN,
            "min": 0.0,
            "max": 1.0,
            "step": 0.01,
            "description": (
                "Require the best speaker score to beat the runner-up by at least this amount. "
                "Ignored when Best Match Mode is enabled."
            ),
        },
        {
            "key": "VOICE_SPEAKER_ID_MIN_SPEECH_S",
            "label": "Min Speech For Matching (sec)",
            "type": "number",
            "default": DEFAULT_SPEAKER_ID_MIN_SPEECH_S,
            "min": 0.4,
            "max": 15.0,
            "step": 0.05,
            "description": "Very short commands are often too brief for reliable speaker matching.",
        },
        {
            "key": "VOICE_SPEAKER_ID_ENROLL_MIN_SPEECH_S",
            "label": "Min Speech For Enrollment (sec)",
            "type": "number",
            "default": DEFAULT_SPEAKER_ID_ENROLL_MIN_SPEECH_S,
            "min": 1.0,
            "max": 20.0,
            "step": 0.05,
            "description": "Ask the user to speak one clear sentence that lasts at least this long.",
        },
        {
            "key": "VOICE_SPEAKER_ID_MODEL_SOURCE",
            "label": "Speaker Model",
            "read_only": True,
            "type": "text",
            "default": DEFAULT_SPEAKER_ID_MODEL_SOURCE,
            "description": "Trained w2v-BERT 2.0 speaker model used for enrollment and matching.",
        },
    ]


def _settings_map() -> Dict[str, Dict[str, Any]]:
    vp = _vp()
    out: Dict[str, Dict[str, Any]] = {}
    for spec in _setting_specs():
        key = vp._text(spec.get("key"))
        if key:
            out[key] = dict(spec)
    return out


def _settings() -> Dict[str, Any]:
    with contextlib.suppress(Exception):
        row = redis_client.hgetall(SPEAKER_ID_SETTINGS_HASH_KEY) or {}
        if isinstance(row, dict):
            row = dict(row)
            if row and _vp()._text(row.get("VOICE_SPEAKER_ID_MODEL_SOURCE")) != DEFAULT_SPEAKER_ID_MODEL_SOURCE:
                row.update({"VOICE_SPEAKER_ID_MODEL_SOURCE": DEFAULT_SPEAKER_ID_MODEL_SOURCE,
                            "VOICE_SPEAKER_ID_MATCH_THRESHOLD": str(DEFAULT_SPEAKER_ID_MATCH_THRESHOLD),
                            "VOICE_SPEAKER_ID_MATCH_MARGIN": str(DEFAULT_SPEAKER_ID_MATCH_MARGIN)})
                redis_client.hset(SPEAKER_ID_SETTINGS_HASH_KEY, mapping=row)
            return row
    return {}


def _speaker_focus_directory() -> Path:
    return SPEAKER_ID_MODEL_ROOT / speaker_focus.MODEL_DIRECTORY


def _focus_voiceprint(profile: Dict[str, Any]) -> Dict[str, Any]:
    for sample in reversed(profile.get("samples") or []):
        voiceprint = sample.get("focus_voiceprint")
        if voiceprint:
            return voiceprint
    return {}


def new_speaker_focus_turn(
    selector: str, audio_format: Dict[str, int], *, wake_preroll_boundary: bool = False,
    followup_speaker_id: str = "",
) -> Tuple[speaker_focus.SpeakerFocusTurn | None, str]:
    values = _settings()
    as_bool = _vp()._as_bool
    endpoint = as_bool(values.get(speaker_focus.ENDPOINT_SETTING), speaker_focus.DEFAULT_ENABLED)
    extract = as_bool(values.get(speaker_focus.EXTRACT_SETTING), speaker_focus.DEFAULT_ENABLED)
    if not (endpoint or extract) or not as_bool(values.get("VOICE_SPEAKER_ID_ENABLED"), False):
        return None, ""
    if (audio_format.get("rate"), audio_format.get("width"), audio_format.get("channels")) != (16000, 2, 1):
        return None, "audio_format"
    if spud_link_should_use_hub("speaker_id", redis_conn=redis_client):
        return None, "hub_speaker_id"
    pending = _pending_enrollment_state()
    if pending and _vp()._text(pending.get("selector")) in {"", selector}:
        return None, ""
    directory = _speaker_focus_directory()
    if not speaker_focus.model_installed(directory):
        return None, "model_missing"

    profiles = _all_speakers()
    signature = _embedding_model_signature(speaker_embedding_model_metadata(dimensions=256), dimensions=256)
    embeddings = {
        profile["id"]: _speaker_average_embedding(profile, model_signature=signature)
        for profile in profiles
    }
    ready = {
        profile["id"]: voiceprint
        for profile in profiles
        if len(embeddings[profile["id"]]) == 256 and (voiceprint := _focus_voiceprint(profile))
    }
    if not ready:
        return None, "needs_enrollment"
    selected = _vp()._text(values.get(speaker_focus.TARGET_SETTING))
    if selected and selected not in ready:
        return None, "choose_speaker"
    followup = bool(extract and followup_speaker_id in ready and selected in {"", followup_speaker_id})
    if followup:
        selected = followup_speaker_id
    elif not selected and len(ready) == 1:
        selected = next(iter(ready))

    best_match = as_bool(values.get("VOICE_SPEAKER_ID_BEST_MATCH"), DEFAULT_SPEAKER_ID_BEST_MATCH)
    if best_match:
        minimum = speaker_focus.BEST_MATCH_CONFIRMATION_THRESHOLD
        margin = 0.0
    else:
        minimum = max(speaker_focus.CONFIRMATION_THRESHOLD, _match_threshold())
        margin = max(0.05, _match_margin())
    selection_margin = max(0.05, margin)
    embeddings = {profile: vector for profile, vector in embeddings.items() if len(vector) == 256}
    names = {profile["id"]: _vp()._text(profile.get("name")) for profile in profiles}
    is_speech = None
    if endpoint:
        from .voice_pipeline import WebRtcVadBackend

        detector = WebRtcVadBackend({"webrtc_frame_ms": 20})
        if detector._available:
            def detect_speech(frame: bytes) -> bool:
                result = detector.process(frame, audio_format)
                if result.get("error"):
                    raise RuntimeError(result["error"])
                return bool(result.get("is_speech"))

            is_speech = detect_speech

    def scores_for(audio: bytes) -> Dict[str, float]:
        waveform = _pcm_to_waveform(audio, audio_format)
        # Leave the original turn available if an earlier Voice ID request
        # owns the engine. An unavailable check cannot pick a speaker.
        if not _ENGINE_LOCK.acquire(blocking=False):
            return {}
        try:
            if _ENGINE is None:
                return {}
            query = _ENGINE.embed(waveform).tolist()
        finally:
            _ENGINE_LOCK.release()
        scores = {profile: _cosine_similarity(query, vector) for profile, vector in embeddings.items()}
        return {profile: score for profile, score in scores.items() if math.isfinite(score)}

    def confirmation(profile: str):
        def confirm_voice(audio: bytes) -> Tuple[bool, float | None]:
            scores = scores_for(audio)
            score = scores.pop(profile, None)
            if score is None:
                return False, None
            runner_up = max(scores.values(), default=-1.0)
            matched = score >= minimum and score - runner_up >= margin
            _debug(
                f"speaker focus extracted voice confirmed={matched} score={score:.3f} "
                f"cutoff={minimum:.3f} best_match={best_match}"
            )
            return matched, score
        return confirm_voice

    candidates = {selected: ready[selected]} if selected else ready
    voices = {
        profile: speaker_focus.FocusVoice(names[profile], voiceprint, confirmation(profile), speaker_id=profile)
        for profile, voiceprint in candidates.items()
    }

    def match_wake(audio: bytes) -> Tuple[str, float | None]:
        scores = scores_for(audio)
        if not scores:
            return "", None
        winner = max(scores, key=scores.get)
        score = scores.pop(winner)
        runner_up = max(scores.values(), default=-1.0)
        if winner in voices and score >= minimum and score - runner_up >= selection_margin:
            return winner, score
        return "", score

    target = voices.get(selected)
    return speaker_focus.SpeakerFocusTurn(
        directory, target.voiceprint if target else None, target.confirm if target else None,
        endpoint=endpoint, extract=extract, speaker_name=target.name if target else "", voices=voices,
        wake_match=match_wake if wake_preroll_boundary else None, selection_margin=selection_margin,
        is_speech=is_speech, speaker_id=selected, followup=followup,
    ), ""


def _get_bool_setting(name: str, default: bool) -> bool:
    return _vp()._as_bool(_settings().get(name), default)


def _get_float_setting(name: str, default: float, *, minimum: Optional[float] = None, maximum: Optional[float] = None) -> float:
    return _vp()._as_float(_settings().get(name), default, minimum=minimum, maximum=maximum)


def speaker_id_enabled() -> bool:
    return _get_bool_setting("VOICE_SPEAKER_ID_ENABLED", DEFAULT_SPEAKER_ID_ENABLED)


def _best_match_enabled() -> bool:
    return _get_bool_setting("VOICE_SPEAKER_ID_BEST_MATCH", DEFAULT_SPEAKER_ID_BEST_MATCH)


def _match_threshold() -> float:
    return _get_float_setting("VOICE_SPEAKER_ID_MATCH_THRESHOLD", DEFAULT_SPEAKER_ID_MATCH_THRESHOLD, minimum=0.0, maximum=1.0)


def _match_margin() -> float:
    return _get_float_setting("VOICE_SPEAKER_ID_MATCH_MARGIN", DEFAULT_SPEAKER_ID_MATCH_MARGIN, minimum=0.0, maximum=1.0)


def _min_speech_seconds() -> float:
    return _get_float_setting("VOICE_SPEAKER_ID_MIN_SPEECH_S", DEFAULT_SPEAKER_ID_MIN_SPEECH_S, minimum=0.4, maximum=15.0)


def _save_last_result(result: Dict[str, Any]) -> None:
    with contextlib.suppress(Exception):
        redis_client.hset(SPEAKER_ID_LAST_HASH_KEY, "last_result", json.dumps(result, ensure_ascii=False))


def last_result() -> Dict[str, Any]:
    with contextlib.suppress(Exception):
        raw = redis_client.hget(SPEAKER_ID_LAST_HASH_KEY, "last_result")
        if raw:
            parsed = json.loads(_vp()._text(raw))
            if isinstance(parsed, dict) and parsed.get("model_source") == _model_source():
                return parsed
    return {}


def _enroll_min_speech_seconds() -> float:
    return _get_float_setting(
        "VOICE_SPEAKER_ID_ENROLL_MIN_SPEECH_S",
        DEFAULT_SPEAKER_ID_ENROLL_MIN_SPEECH_S,
        minimum=1.0,
        maximum=20.0,
    )


def _model_source() -> str:
    return DEFAULT_SPEAKER_ID_MODEL_SOURCE


def speaker_embedding_model_metadata(*, dimensions: int = 0) -> Dict[str, Any]:
    """Describe voice embeddings without exposing model cache paths."""
    return {
        "provider": identity_models.SPEAKER_PROVIDER,
        "model_revision": identity_models.SPEAKER_REVISION,
        "checkpoint": identity_models.SPEAKER_CHECKPOINT,
        "model_source": _model_source(),
        "distance_metric": "cosine_similarity",
        "embedding_dimensions": max(0, int(dimensions or 0)),
    }


def _normalize_embedding_model(raw: Any = None, *, dimensions: int = 0) -> Dict[str, Any]:
    source = raw if isinstance(raw, dict) else {}
    local = speaker_embedding_model_metadata(dimensions=dimensions)
    return {
        "provider": _vp()._text(source.get("provider")) or _vp()._text(local.get("provider")),
        "model_source": _vp()._text(source.get("model_source")) or _vp()._text(local.get("model_source")),
        "distance_metric": _vp()._text(source.get("distance_metric"))
        or _vp()._text(local.get("distance_metric")),
        "model_revision": _vp()._text(source.get("model_revision")),
        "checkpoint": _vp()._text(source.get("checkpoint")),
        "embedding_dimensions": max(
            0,
            int(dimensions or source.get("embedding_dimensions") or local.get("embedding_dimensions") or 0),
        ),
    }


def _embedding_model_signature(metadata: Any, *, dimensions: int = 0) -> str:
    normalized = _normalize_embedding_model(metadata, dimensions=dimensions)
    return "|".join(
        (
            _vp()._text(normalized.get("provider")).lower(),
            _vp()._text(normalized.get("model_source")).lower(),
            _vp()._text(normalized.get("distance_metric")).lower(),
            str(max(0, int(dimensions or normalized.get("embedding_dimensions") or 0))),
            _vp()._text(normalized.get("model_revision")),
            _vp()._text(normalized.get("checkpoint")),
        )
    )


def settings_fields(profiles: Optional[List[Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    vp = _vp()
    current = _settings()
    routed_via_hub = spud_link_should_use_hub("speaker_id", redis_conn=redis_client)
    rows: List[Dict[str, Any]] = []
    for spec in _setting_specs():
        row = dict(spec)
        key = vp._text(row.get("key"))
        field_type = vp._lower(row.get("type") or "text")
        raw_value = row.get("default") if row.get("read_only") else current.get(key, row.get("default"))
        if field_type == "checkbox":
            row["value"] = vp._as_bool(raw_value, vp._as_bool(row.get("default"), False))
        elif field_type == "number":
            row["value"] = vp._as_float(
                raw_value,
                float(row.get("default") or 0.0),
                minimum=row.get("min") if isinstance(row.get("min"), (int, float)) else None,
                maximum=row.get("max") if isinstance(row.get("max"), (int, float)) else None,
            )
        else:
            row["value"] = vp._text(raw_value if raw_value is not None else row.get("default"))
        if routed_via_hub and key in {"VOICE_SPEAKER_ID_ENABLED", "VOICE_SPEAKER_ID_MODEL_SOURCE"}:
            row["disabled"] = True
            if key == "VOICE_SPEAKER_ID_ENABLED":
                row["value"] = True
                row["description"] = "Enabled by the Speaker ID route in SpudLink settings."
            else:
                row["description"] = "The paired Spud Hub controls the embedding model."
        if key in {speaker_focus.ENDPOINT_SETTING, speaker_focus.EXTRACT_SETTING, speaker_focus.TARGET_SETTING}:
            row["disabled"] = routed_via_hub or not speaker_focus.model_installed(_speaker_focus_directory())
        if key == speaker_focus.TARGET_SETTING:
            speakers = _all_speakers() if profiles is None else profiles
            row["options"] = [{"value": "", "label": "Automatic for each wake"}] + [
                {"value": profile["id"], "label": profile["name"]}
                for profile in speakers if _focus_voiceprint(profile)
            ]
        rows.append(row)
    return rows


def save_settings_values(values: Dict[str, Any]) -> Dict[str, Any]:
    vp = _vp()
    incoming = values if isinstance(values, dict) else {}
    specs = _settings_map()
    current = _settings()
    mapping: Dict[str, str] = {}
    changed: List[str] = []

    for key, spec in specs.items():
        if key not in incoming or spec.get("read_only"):
            continue
        field_type = vp._lower(spec.get("type") or "text")
        raw_value = incoming.get(key)
        if field_type == "checkbox":
            normalized = "true" if vp._as_bool(raw_value, False) else "false"
        elif field_type == "number":
            number = vp._as_float(
                raw_value,
                float(spec.get("default") or 0.0),
                minimum=spec.get("min") if isinstance(spec.get("min"), (int, float)) else None,
                maximum=spec.get("max") if isinstance(spec.get("max"), (int, float)) else None,
            )
            normalized = str(number)
        else:
            normalized = vp._text(raw_value)
        if key == speaker_focus.TARGET_SETTING and normalized and not any(
            profile["id"] == normalized and _focus_voiceprint(profile) for profile in _all_speakers()
        ):
            raise ValueError("Choose a speaker with a saved Speaker Focus voiceprint.")
        if normalized != vp._text(current.get(key)):
            mapping[key] = normalized
            changed.append(key)

    if mapping:
        redis_client.hset(SPEAKER_ID_SETTINGS_HASH_KEY, mapping=mapping)
    return {"updated_count": len(changed), "changed_keys": changed, "restart_required": False}


def _slugify_token(text: Any) -> str:
    token = re.sub(r"[^a-z0-9]+", "-", str(text or "").strip().lower()).strip("-")
    return token or "speaker"


def _model_savedir(source: Optional[str] = None) -> Path:
    return SPEAKER_ID_MODEL_ROOT / _slugify_token(source or _model_source())


def _huggingface_auth_fingerprint() -> str:
    token = str(huggingface_token() or "").strip()
    if not token:
        return "none"
    return hashlib.sha256(token.encode("utf-8", errors="ignore")).hexdigest()[:12]


def _huggingface_auth_label() -> str:
    return "configured" if _huggingface_auth_fingerprint() != "none" else "missing"


def _load_profiles() -> Dict[str, Any]:
    _ensure_dirs()
    if not SPEAKER_ID_PROFILES_PATH.is_file():
        return {"version": 2, "speakers": []}
    with contextlib.suppress(Exception):
        payload = json.loads(SPEAKER_ID_PROFILES_PATH.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            payload.setdefault("version", 2)
            payload.setdefault("speakers", [])
            if isinstance(payload.get("speakers"), list):
                return payload
    return {"version": 2, "speakers": []}


def _save_profiles(data: Dict[str, Any]) -> None:
    _ensure_dirs()
    payload = dict(data or {})
    payload["version"] = 2
    payload["speakers"] = list(payload.get("speakers") or [])
    encoded = json.dumps(payload, ensure_ascii=False, indent=2)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=SPEAKER_ID_PROFILES_PATH.parent, delete=False,
    ) as output:
        temporary = Path(output.name)
        try:
            output.write(encoded)
            output.close()
            temporary.replace(SPEAKER_ID_PROFILES_PATH)
        finally:
            temporary.unlink(missing_ok=True)


def _normalize_speaker_row(row: Dict[str, Any]) -> Dict[str, Any]:
    speaker = dict(row or {})
    speaker["id"] = _vp()._text(speaker.get("id")) or uuid.uuid4().hex
    speaker["name"] = _vp()._text(speaker.get("name")) or "Speaker"
    speaker["preferred_selector"] = _vp()._text(speaker.get("preferred_selector"))
    speaker["created_ts"] = float(speaker.get("created_ts") or time.time())
    speaker["updated_ts"] = float(speaker.get("updated_ts") or speaker["created_ts"])
    samples = []
    for sample in list(speaker.get("samples") or []):
        if not isinstance(sample, dict):
            continue
        embedding = sample.get("embedding")
        if not isinstance(embedding, list) or not embedding:
            continue
        with contextlib.suppress(Exception):
            vector = [float(item) for item in embedding]
            if vector:
                model = _normalize_embedding_model(sample.get("embedding_model"), dimensions=len(vector))
                normalized = {
                    "embedding": vector,
                    "created_ts": float(sample.get("created_ts") or time.time()),
                    "speech_s": float(sample.get("speech_s") or 0.0),
                    "embedding_model": model,
                    "embedding_model_signature": _vp()._text(sample.get("embedding_model_signature"))
                    or _embedding_model_signature(model, dimensions=len(vector)),
                }
                voiceprint = speaker_focus.normalize_voiceprint(sample.get("focus_voiceprint"))
                if voiceprint:
                    normalized["focus_voiceprint"] = voiceprint
                samples.append(normalized)
    speaker["samples"] = samples
    return speaker


def _all_speakers() -> List[Dict[str, Any]]:
    payload = _load_profiles()
    rows = payload.get("speakers") if isinstance(payload.get("speakers"), list) else []
    return [_normalize_speaker_row(row) for row in rows if isinstance(row, dict)]


def speaker_identity_aliases() -> List[Dict[str, Any]]:
    return [
        {
            "platform": "voice_core",
            "external_id": _vp()._text(row.get("id")),
            "label": _vp()._text(row.get("name")) or _vp()._text(row.get("id")),
            "kind": "speaker_id",
        }
        for row in _all_speakers()
        if _vp()._text(row.get("id"))
    ]


def _save_speakers(rows: List[Dict[str, Any]]) -> None:
    payload = _load_profiles()
    payload["speakers"] = [_normalize_speaker_row(row) for row in rows if isinstance(row, dict)]
    _save_profiles(payload)


def _speaker_average_embedding(row: Dict[str, Any], *, model_signature: str = "") -> List[float]:
    samples = list(row.get("samples") or [])
    vectors = []
    for sample in samples:
        if not isinstance(sample, dict):
            continue
        sample_signature = _vp()._text(sample.get("embedding_model_signature"))
        if model_signature and sample_signature and sample_signature != model_signature:
            continue
        vector = sample.get("embedding")
        if isinstance(vector, list) and vector:
            with contextlib.suppress(Exception):
                values = [float(item) for item in vector]
                if values:
                    vectors.append(values)
    if not vectors:
        return []
    dim = len(vectors[0])
    if dim <= 0:
        return []
    totals = [0.0] * dim
    for vector in vectors:
        if len(vector) != dim:
            continue
        for index, value in enumerate(vector):
            totals[index] += float(value)
    count = max(1, len(vectors))
    avg = [value / float(count) for value in totals]
    norm = sum(value * value for value in avg) ** 0.5
    if norm <= 1e-9:
        return []
    return [value / norm for value in avg]


def _cosine_similarity(a: List[float], b: List[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    return float(sum(float(left) * float(right) for left, right in zip(a, b)))


def _pretty_timestamp(value: Any) -> str:
    with contextlib.suppress(Exception):
        ts = float(value or 0.0)
        if ts > 0.0:
            return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts))
    return "-"


def _selector_aliases(selector: Any) -> set[str]:
    token = _vp()._text(selector)
    if not token:
        return set()
    aliases = {token}
    if token.startswith("native:"):
        bare = token.split(":", 1)[1].strip()
        if bare:
            aliases.add(bare)
    else:
        aliases.add(f"native:{token}")
    return aliases


def _selector_matches(left: Any, right: Any) -> bool:
    left_aliases = _selector_aliases(left)
    right_aliases = _selector_aliases(right)
    return bool(left_aliases and right_aliases and left_aliases.intersection(right_aliases))


def _known_selectors(status: Dict[str, Any]) -> List[str]:
    vp = _vp()
    tokens: List[str] = []
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    for selector, row in clients.items():
        token = vp._text(selector)
        if not token and isinstance(row, dict):
            token = vp._text(row.get("selector"))
        if token:
            tokens.append(token)
    with contextlib.suppress(Exception):
        for row in list(vp.load_satellite_registry() or []):
            if not isinstance(row, dict):
                continue
            token = vp._text(row.get("selector"))
            if token:
                tokens.append(token)
    return tokens


def _canonical_selector(selector: Any, status: Dict[str, Any]) -> str:
    token = _vp()._text(selector)
    if not token:
        return ""
    for known in _known_selectors(status if isinstance(status, dict) else {}):
        if _selector_matches(token, known):
            return _vp()._text(known)
    return token


def _remember_selector_label(labels: Dict[str, str], selector: Any, label: str) -> None:
    token = _vp()._text(selector)
    if not token:
        return
    text = _vp()._text(label) or token
    for existing in list(labels.keys()):
        if existing and _selector_matches(existing, token):
            if token.startswith("native:") and existing != token:
                labels.pop(existing, None)
                labels[token] = text
            else:
                labels[existing] = text
            return
    labels[token] = text


def _selector_label_from_options(selector: Any, options: List[Dict[str, str]]) -> str:
    token = _vp()._text(selector)
    if not token:
        return "Any satellite"
    for option in options:
        if not isinstance(option, dict):
            continue
        value = _vp()._text(option.get("value"))
        if value and _selector_matches(token, value):
            return _vp()._text(option.get("label")) or value
    return token


def _pending_enrollment_state() -> Dict[str, Any]:
    with _PENDING_LOCK:
        pending = dict(_PENDING_ENROLLMENT or {})
    if not pending:
        return {}
    expires_ts = float(pending.get("expires_ts") or 0.0)
    if expires_ts > 0.0 and expires_ts < time.time():
        cancel_pending_enrollment()
        return {}
    return pending


def current_pending_enrollment() -> Dict[str, Any]:
    pending = _pending_enrollment_state()
    if not pending:
        return {}
    speaker_name = _vp()._text(pending.get("speaker_name"))
    selector = _vp()._text(pending.get("selector"))
    return {
        "speaker_id": _vp()._text(pending.get("speaker_id")),
        "speaker_name": speaker_name,
        "selector": selector,
        "selector_label": selector or "Any satellite",
        "armed_at": _pretty_timestamp(pending.get("armed_ts")),
        "expires_at": _pretty_timestamp(pending.get("expires_ts")),
    }


def arm_enrollment(*, speaker_id: str, speaker_name: str, selector: str = "") -> Dict[str, Any]:
    pending = {
        "speaker_id": _vp()._text(speaker_id),
        "speaker_name": _vp()._text(speaker_name) or "Speaker",
        "selector": _vp()._text(selector),
        "armed_ts": time.time(),
        "expires_ts": time.time() + SPEAKER_ID_PENDING_TTL_S,
    }
    with _PENDING_LOCK:
        _PENDING_ENROLLMENT.clear()
        _PENDING_ENROLLMENT.update(pending)
    _log_info(
        "enrollment armed speaker=%s selector=%s expires_in_s=%s",
        _vp()._text(pending.get("speaker_name")) or "Speaker",
        _vp()._text(pending.get("selector")) or "any",
        SPEAKER_ID_PENDING_TTL_S,
    )
    _debug(
        f"enrollment armed speaker={_vp()._text(pending.get('speaker_name'))!r} "
        f"selector={_vp()._text(pending.get('selector')) or 'any'} ttl_s={SPEAKER_ID_PENDING_TTL_S}"
    )
    return current_pending_enrollment()


def cancel_pending_enrollment() -> None:
    with _PENDING_LOCK:
        had_pending = bool(_PENDING_ENROLLMENT)
        _PENDING_ENROLLMENT.clear()
    if had_pending:
        _log_info("enrollment canceled")
        _debug("enrollment canceled")


def consume_pending_enrollment(selector: str = "") -> Dict[str, Any]:
    token = _vp()._text(selector)
    with _PENDING_LOCK:
        pending = dict(_PENDING_ENROLLMENT or {})
        if not pending:
            return {}
        expires_ts = float(pending.get("expires_ts") or 0.0)
        if expires_ts > 0.0 and expires_ts < time.time():
            _PENDING_ENROLLMENT.clear()
            _log_warning("enrollment expired selector=%s", token or "unknown")
            _debug(f"enrollment expired selector={token or 'unknown'}")
            return {}
        expected_selector = _vp()._text(pending.get("selector"))
        if expected_selector and not _selector_matches(expected_selector, token):
            return {}
        _PENDING_ENROLLMENT.clear()
    _log_info(
        "enrollment consumed selector=%s speaker=%s",
        token or "unknown",
        _vp()._text(pending.get("speaker_name")) or "Speaker",
    )
    _debug(
        f"enrollment consumed selector={token or 'unknown'} "
        f"speaker={_vp()._text(pending.get('speaker_name'))!r}"
    )
    return pending


def _model_import_state() -> Tuple[bool, str]:
    return identity_models.dependencies("speaker_id")


def _identity_run_device(device: str) -> str:
    return "cuda:0" if device == "cuda" else device


def _accelerated_device_label(device: str) -> str:
    if device == "cuda":
        with contextlib.suppress(Exception):
            if _vp()._identity_acceleration_setting() == "rocm" or _vp()._torch_rocm_available():
                return "AMD ROCm"
        return "CUDA"
    if device == "mps":
        return "MPS"
    return device.upper()


def _model_state() -> Tuple[bool, str]:
    global _ENGINE, _ENGINE_SOURCE, _ENGINE_DEVICE, _ENGINE_REQUESTED_DEVICE, _ENGINE_AUTH_FINGERPRINT, _ENGINE_ERROR
    source = _model_source()
    requested_device = _vp()._identity_device()
    auth_fingerprint = _huggingface_auth_fingerprint()
    source_key = f"{source}|{requested_device}|{auth_fingerprint}"
    with _ENGINE_LOCK:
        if (
            _ENGINE is not None
            and _ENGINE_SOURCE == source
            and _ENGINE_REQUESTED_DEVICE == requested_device
            and _ENGINE_AUTH_FINGERPRINT == auth_fingerprint
        ):
            return True, ""
        if _ENGINE_ERROR and _ENGINE_SOURCE == source_key:
            return False, _ENGINE_ERROR
        imports_ok, import_detail = _model_import_state()
        if not imports_ok:
            _ENGINE = None
            _ENGINE_SOURCE = source_key
            _ENGINE_DEVICE = requested_device
            _ENGINE_REQUESTED_DEVICE = requested_device
            _ENGINE_AUTH_FINGERPRINT = auth_fingerprint
            _ENGINE_ERROR = import_detail
            _log_warning("dependencies unavailable source=%s detail=%s", source, import_detail or "unknown")
            _debug(f"dependencies unavailable source={source!r} detail={import_detail!r}")
            return False, _ENGINE_ERROR
        load_errors: List[str] = []
        try:
            _ensure_dirs()
            savedir = _model_savedir(source)
            savedir.mkdir(parents=True, exist_ok=True)
            hf_cache_dir = savedir / "huggingface"
            devices = [requested_device]
            if requested_device in {"cuda", "mps"}:
                devices.append("cpu")
            for device in devices:
                run_device = _identity_run_device(device)
                try:
                    _log_info(
                        "loading model source=%s savedir=%s cache=%s device=%s hf_auth=%s",
                        source,
                        str(savedir),
                        str(hf_cache_dir),
                        run_device,
                        _huggingface_auth_label(),
                    )
                    _debug(f"loading model source={source!r} savedir={str(savedir)!r} device={run_device!r}")
                    with _temporary_huggingface_env(hf_cache_dir):
                        _ENGINE = identity_models.SpeakerBackend(savedir, run_device, huggingface_token())
                    _ENGINE_SOURCE = source
                    _ENGINE_DEVICE = _ENGINE.device
                    _ENGINE_REQUESTED_DEVICE = requested_device
                    _ENGINE_AUTH_FINGERPRINT = auth_fingerprint
                    _ENGINE_ERROR = ""
                    try:
                        identity_models.retire_legacy_cache(SPEAKER_ID_MODEL_ROOT, "speaker_id")
                    except OSError as exc:
                        _log_warning("old model cache cleanup failed: %s", exc)
                    with contextlib.suppress(Exception):
                        if hasattr(_ENGINE, "eval"):
                            _ENGINE.eval()
                    if device != requested_device:
                        _log_warning("model loaded with CPU fallback source=%s requested_device=%s", source, requested_device)
                    _log_info("model loaded source=%s savedir=%s device=%s", source, str(savedir), run_device)
                    _debug(f"model loaded source={source!r} device={run_device!r}")
                    return True, ""
                except Exception as exc:
                    load_errors.append(f"{run_device}: {exc.__class__.__name__}: {str(exc) or 'unknown error'}")
                    if device in {"cuda", "mps"}:
                        _log_warning(
                            "%s model load failed source=%s detail=%s; retrying on CPU",
                            _accelerated_device_label(device),
                            source,
                            load_errors[-1],
                        )
                        continue
                    raise
        except Exception as exc:
            _ENGINE = None
            _ENGINE_SOURCE = source_key
            _ENGINE_DEVICE = requested_device
            _ENGINE_REQUESTED_DEVICE = requested_device
            _ENGINE_AUTH_FINGERPRINT = auth_fingerprint
            detail = str(exc) or "unknown speaker model error"
            _ENGINE_ERROR = "; ".join(load_errors) or f"{exc.__class__.__name__}: {detail}"
            _log_exception("model load failed source=%s detail=%s", source, _ENGINE_ERROR)
            _debug(f"model load failed source={source!r} detail={_ENGINE_ERROR!r}")
            return False, _ENGINE_ERROR


def runtime_availability() -> Dict[str, Any]:
    if spud_link_should_use_hub("speaker_id", redis_conn=redis_client):
        return {
            "available": True,
            "label": "available",
            "detail": "Voice embeddings run on Spud Hub; speaker profiles and People links stay on this Tater.",
            "model_source": "Spud Hub",
            "model_dir": "",
            "huggingface_cache_dir": "",
            "huggingface_auth": "Hub managed",
            "device": "Spud Hub",
            "acceleration": "remote",
            "routed_via": "spud_link",
            "identity_owner": "This Tater",
        }
    available, detail = _model_import_state()
    source = _model_source()
    requested_device = _vp()._identity_device()
    auth_fingerprint = _huggingface_auth_fingerprint()
    actual_device = requested_device
    if available:
        with _ENGINE_LOCK:
            actual_device = _ENGINE_DEVICE or requested_device
            if _ENGINE is not None and _ENGINE_SOURCE == source and _ENGINE_AUTH_FINGERPRINT == auth_fingerprint:
                detail = ""
                if _ENGINE_REQUESTED_DEVICE in {"cuda", "mps"} and _ENGINE_DEVICE == "cpu":
                    detail = f"{_accelerated_device_label(_ENGINE_REQUESTED_DEVICE)} unavailable; running on CPU fallback."
                elif _ENGINE_REQUESTED_DEVICE and _ENGINE_REQUESTED_DEVICE != requested_device:
                    detail = "Loaded with the previous acceleration setting; it will reload on next use."
            elif _ENGINE_ERROR and _ENGINE_SOURCE == f"{source}|{requested_device}|{auth_fingerprint}":
                available = False
                detail = _ENGINE_ERROR
    return {
        "available": bool(available),
        "label": "available" if available else "unavailable",
        "detail": detail,
        "model_source": _model_source(),
        "model_dir": str(_model_savedir(source)),
        "huggingface_cache_dir": str(_model_savedir(source) / "huggingface"),
        "huggingface_auth": _huggingface_auth_label(),
        "device": actual_device,
        "acceleration": _vp()._identity_acceleration_setting(),
    }


def warmup_model(*, enabled_only: bool = True) -> str:
    if enabled_only and not speaker_id_enabled():
        return "skipped Speaker ID disabled"
    source = _model_source()
    available, detail = _model_state()
    if not available:
        raise RuntimeError(detail or "w2v-BERT speaker model is unavailable.")
    return f"loaded Speaker ID w2v-BERT model {source} on {_ENGINE_DEVICE or _vp()._identity_device()}"


def unload_model() -> Dict[str, Any]:
    global _ENGINE, _ENGINE_SOURCE, _ENGINE_DEVICE, _ENGINE_REQUESTED_DEVICE, _ENGINE_AUTH_FINGERPRINT, _ENGINE_ERROR
    with _ENGINE_LOCK:
        _ENGINE = None
        _ENGINE_SOURCE = ""
        _ENGINE_DEVICE = ""
        _ENGINE_REQUESTED_DEVICE = ""
        _ENGINE_AUTH_FINGERPRINT = ""
        _ENGINE_ERROR = ""
    return {"loaded": False, "model": _model_source()}


def _pcm_to_waveform(audio_bytes: bytes, audio_format: Dict[str, Any]) -> Any:
    return identity_models.pcm_waveform(audio_bytes, audio_format)


def _estimate_audio_duration_s(audio_bytes: bytes, audio_format: Dict[str, Any]) -> float:
    pcm = bytes(audio_bytes or b"")
    if not pcm:
        return 0.0
    rate = int(audio_format.get("rate") or _vp().DEFAULT_VOICE_SAMPLE_RATE_HZ)
    width = int(audio_format.get("width") or _vp().DEFAULT_VOICE_SAMPLE_WIDTH)
    channels = int(audio_format.get("channels") or _vp().DEFAULT_VOICE_CHANNELS)
    frame_bytes = max(1, width * max(1, channels))
    return float(len(pcm)) / float(max(1, rate * frame_bytes))


def _compute_embedding(audio_bytes: bytes, audio_format: Dict[str, Any]) -> List[float]:
    available, detail = _model_state()
    if not available:
        raise RuntimeError(detail or "w2v-BERT speaker model is unavailable")
    waveform = _pcm_to_waveform(audio_bytes, audio_format)
    with _ENGINE_LOCK:
        if _ENGINE is None:
            raise RuntimeError("Speaker ID model is not loaded.")
        vector = _ENGINE.embed(waveform)
    return [float(item) for item in vector.tolist()]


def speaker_embedding_for_audio(
    *,
    audio_bytes: bytes,
    audio_format: Dict[str, Any],
) -> Dict[str, Any]:
    """Create one local embedding without reading or changing speaker profiles."""
    embedding = _compute_embedding(audio_bytes, audio_format)
    return {
        "embedding": embedding,
        "model": speaker_embedding_model_metadata(dimensions=len(embedding)),
        "stored": False,
    }


def _routed_speaker_embedding(
    *,
    audio_bytes: bytes,
    audio_format: Dict[str, Any],
    allow_disabled_local: bool = False,
) -> Tuple[List[float], Dict[str, Any], Dict[str, Any]]:
    if spud_link_should_use_hub("speaker_id", redis_conn=redis_client):
        try:
            remote = spud_link_request_json(
                "models/speaker-id",
                payload={
                    "operation": "embed",
                    "data_base64": base64.b64encode(bytes(audio_bytes or b"")).decode("ascii"),
                    "audio_format": dict(audio_format or {}),
                },
                redis_conn=redis_client,
                timeout=120.0,
            )
            result = remote.get("result") if isinstance(remote.get("result"), dict) else {}
            embedding = result.get("embedding")
            if not isinstance(embedding, list) or not embedding or result.get("stored") is not False:
                raise RuntimeError(
                    "The Spud Hub needs the stateless Speaker ID embedding update before this Spudlet can use Hub Speaker ID."
                )
            vector = [float(item) for item in embedding]
            if len(vector) != 256 or not all(math.isfinite(value) for value in vector) or not any(vector):
                raise RuntimeError("The Spud Hub returned an invalid w2v-BERT speaker embedding.")
            model = _normalize_embedding_model(result.get("model"), dimensions=len(vector))
            if (model.get("provider") != identity_models.SPEAKER_PROVIDER
                    or model.get("model_source") != identity_models.SPEAKER_MODEL
                    or model.get("model_revision") != identity_models.SPEAKER_REVISION
                    or model.get("checkpoint") != identity_models.SPEAKER_CHECKPOINT):
                raise RuntimeError("Update the paired Spud Hub to the w2v-BERT speaker model and enroll voices again.")
            return vector, model, {
                "routed_via": "spud_link",
                "loaded_on": "Spud Hub",
                "identity_owner": "This Tater",
            }
        except Exception:
            if not spud_link_allow_local_fallback("speaker_id", redis_conn=redis_client):
                raise
            if not allow_disabled_local and not speaker_id_enabled():
                raise
    local = speaker_embedding_for_audio(audio_bytes=audio_bytes, audio_format=audio_format)
    vector = [float(item) for item in list(local.get("embedding") or [])]
    model = _normalize_embedding_model(local.get("model"), dimensions=len(vector))
    return vector, model, {"identity_owner": "This Tater"}


def match_speaker_for_audio(
    *,
    audio_bytes: bytes,
    audio_format: Dict[str, Any],
    speech_s: float = 0.0,
) -> Dict[str, Any]:
    uses_hub = spud_link_should_use_hub("speaker_id", redis_conn=redis_client)
    if not uses_hub and not speaker_id_enabled():
        _debug("match skipped reason=disabled")
        return {"matched": False, "reason": "disabled"}
    effective_speech_s = max(
        0.0,
        float(speech_s or 0.0),
        _estimate_audio_duration_s(audio_bytes, audio_format),
    )
    best_match = _best_match_enabled()
    if (not best_match) and effective_speech_s < _min_speech_seconds():
        _debug(
            f"match skipped reason=too_short speech_s={effective_speech_s:.2f} "
            f"minimum_s={_min_speech_seconds():.2f}"
        )
        return {"matched": False, "reason": "too_short"}
    speakers = _all_speakers()
    if not speakers:
        _debug("match skipped reason=no_speakers")
        return {
            "matched": False,
            "reason": "no_speakers",
            "identity_owner": "This Tater",
            **({"routed_via": "spud_link", "loaded_on": "Spud Hub"} if uses_hub else {}),
        }
    _log_info("match start speech_s=%.2f speakers=%s", effective_speech_s, len(speakers))
    _debug(f"match start speech_s={effective_speech_s:.2f} speakers={len(speakers)}")
    query, embedding_model, routing = _routed_speaker_embedding(
        audio_bytes=audio_bytes,
        audio_format=audio_format,
    )
    model_signature = _embedding_model_signature(embedding_model, dimensions=len(query))
    scored: List[Dict[str, Any]] = []
    for speaker in speakers:
        avg = _speaker_average_embedding(speaker, model_signature=model_signature)
        if not avg:
            continue
        compatible_samples = [
            sample
            for sample in list(speaker.get("samples") or [])
            if isinstance(sample, dict)
            and (
                not _vp()._text(sample.get("embedding_model_signature"))
                or _vp()._text(sample.get("embedding_model_signature")) == model_signature
            )
        ]
        score = _cosine_similarity(query, avg)
        scored.append(
            {
                "speaker_id": _vp()._text(speaker.get("id")),
                "speaker_name": _vp()._text(speaker.get("name")),
                "score": float(score),
                "sample_count": len(compatible_samples),
            }
        )
    if not scored:
        _debug("match skipped reason=no_embeddings")
        result = {
            "matched": False,
            "reason": "no_embeddings",
            "speech_s": effective_speech_s,
            "model_source": _vp()._text(embedding_model.get("model_source")),
            "embedding_model": embedding_model,
            "updated_ts": time.time(),
            **routing,
        }
        _save_last_result(result)
        return result
    scored.sort(key=lambda item: float(item.get("score") or 0.0), reverse=True)
    best = scored[0]
    second_score = float(scored[1].get("score") or 0.0) if len(scored) > 1 else -1.0
    margin = float(best.get("score") or 0.0) - second_score
    matched = bool(
        best_match
        or (float(best.get("score") or 0.0) >= _match_threshold() and margin >= _match_margin())
    )
    top_name = _vp()._text(best.get("speaker_name")) or "unknown"
    top_score = float(best.get("score") or 0.0)
    if matched:
        _log_info(
            "match success speaker=%s score=%.3f margin=%.3f best_match=%s",
            top_name,
            top_score,
            float(margin),
            bool(best_match),
        )
        _debug(
            f"match success speaker={top_name!r} score={top_score:.3f} "
            f"margin={float(margin):.3f} best_match={bool(best_match)}"
        )
    else:
        _log_info(
            "match no-hit top_speaker=%s score=%.3f margin=%.3f threshold=%.3f required_margin=%.3f",
            top_name,
            top_score,
            float(margin),
            _match_threshold(),
            _match_margin(),
        )
        _debug(
            f"match no-hit top_speaker={top_name!r} score={top_score:.3f} margin={float(margin):.3f} "
            f"threshold={_match_threshold():.3f} required_margin={_match_margin():.3f}"
        )
    result = {
        "matched": matched,
        "reason": "best_match" if matched and best_match else ("matched" if matched else "below_threshold"),
        "speaker_id": _vp()._text(best.get("speaker_id")),
        "speaker_name": _vp()._text(best.get("speaker_name")),
        "score": float(best.get("score") or 0.0),
        "margin": float(margin),
        "threshold": _match_threshold(),
        "match_margin": _match_margin(),
        "best_match": bool(best_match),
        "sample_count": int(best.get("sample_count") or 0),
        "candidates": scored[:3],
        "speech_s": effective_speech_s,
        "model_source": _vp()._text(embedding_model.get("model_source")),
        "embedding_model": embedding_model,
        "updated_ts": time.time(),
        **routing,
    }
    _save_last_result(result)
    return result


def add_enrollment_sample(
    *,
    speaker_id: str,
    audio_bytes: bytes,
    audio_format: Dict[str, Any],
    speech_s: float = 0.0,
) -> Dict[str, Any]:
    effective_speech_s = max(
        0.0,
        float(speech_s or 0.0),
        _estimate_audio_duration_s(audio_bytes, audio_format),
    )
    if effective_speech_s < _enroll_min_speech_seconds():
        raise RuntimeError(
            f"Enrollment sample was too short. Speak one clear sentence for at least {_enroll_min_speech_seconds():.2f} seconds."
        )
    _log_info("enrollment sample start speaker_id=%s speech_s=%.2f", _vp()._text(speaker_id), effective_speech_s)
    _debug(f"enrollment sample start speaker_id={_vp()._text(speaker_id)!r} speech_s={effective_speech_s:.2f}")
    if not any(profile["id"] == speaker_id for profile in _all_speakers()):
        raise KeyError("Speaker not found.")
    embedding, embedding_model, routing = _routed_speaker_embedding(
        audio_bytes=audio_bytes,
        audio_format=audio_format,
        allow_disabled_local=True,
    )
    sample = {
        "embedding": embedding,
        "created_ts": time.time(),
        "speech_s": effective_speech_s,
        "embedding_model": embedding_model,
        "embedding_model_signature": _embedding_model_signature(
            embedding_model,
            dimensions=len(embedding),
        ),
    }
    directory = _speaker_focus_directory()
    if routing.get("routed_via") != "spud_link" and speaker_focus.model_installed(directory):
        try:
            sample["focus_voiceprint"] = speaker_focus.capture_voiceprint(
                directory, _pcm_to_waveform(audio_bytes, audio_format),
            )
        except Exception:
            logger.warning("[speaker-focus] enrollment voiceprint unavailable", exc_info=True)
    with _PROFILES_LOCK:
        speakers = _all_speakers()
        target_index = next((index for index, row in enumerate(speakers) if row["id"] == speaker_id), -1)
        if target_index < 0:
            raise KeyError("Speaker not found.")
        speaker = dict(speakers[target_index])
        samples = list(speaker.get("samples") or [])
        samples.append(sample)
        speaker["samples"] = samples
        speaker["updated_ts"] = time.time()
        speakers[target_index] = speaker
        _save_speakers(speakers)
    _log_info(
        "enrollment sample saved speaker=%s sample_count=%s speech_s=%.2f",
        _vp()._text(speaker.get("name")) or "Speaker",
        len(samples),
        effective_speech_s,
    )
    _debug(
        f"enrollment sample saved speaker={_vp()._text(speaker.get('name'))!r} "
        f"sample_count={len(samples)} speech_s={effective_speech_s:.2f}"
    )
    return {
        "speaker_id": _vp()._text(speaker.get("id")),
        "speaker_name": _vp()._text(speaker.get("name")),
        "sample_count": len(samples),
        "focus_voiceprint_saved": bool(sample.get("focus_voiceprint")),
        **routing,
    }


def _selector_options(status: Dict[str, Any]) -> List[Dict[str, str]]:
    vp = _vp()
    clients = status.get("clients") if isinstance(status.get("clients"), dict) else {}
    satellites = []
    with contextlib.suppress(Exception):
        satellites = list(vp.load_satellite_registry() or [])
    labels: Dict[str, str] = {"": "Any satellite"}
    for row in satellites:
        if not isinstance(row, dict):
            continue
        selector = vp._text(row.get("selector"))
        if not selector:
            continue
        host = vp._text(row.get("host"))
        name = vp._text(row.get("name")) or selector
        _remember_selector_label(labels, selector, f"{name}{f' ({host})' if host else ''}")
    for selector, row in clients.items():
        if not isinstance(row, dict):
            continue
        token = vp._text(selector) or vp._text(row.get("selector"))
        if not token:
            continue
        device_info = row.get("device_info") if isinstance(row.get("device_info"), dict) else {}
        label = (
            vp._text(device_info.get("friendly_name"))
            or vp._text(device_info.get("name"))
            or vp._text(row.get("name"))
            or vp._text(token)
        )
        host = vp._text(row.get("host"))
        _remember_selector_label(labels, token, f"{label}{f' ({host})' if host else ''}")
    ordered = sorted(((key, value) for key, value in labels.items()), key=lambda item: (item[0] != "", item[1].lower()))
    return [{"value": key, "label": value} for key, value in ordered]


def _speaker_panel_row(row: Dict[str, Any], status: Dict[str, Any], selector_options: List[Dict[str, str]]) -> Dict[str, Any]:
    vp = _vp()
    preferred_selector = _canonical_selector(row.get("preferred_selector"), status)
    return {
        "speaker_id": vp._text(row.get("id")),
        "name": vp._text(row.get("name")),
        "sample_count": len(list(row.get("samples") or [])),
        "focus_voiceprint_ready": bool(_focus_voiceprint(row)),
        "preferred_selector": preferred_selector,
        "updated_at": _pretty_timestamp(row.get("updated_ts")),
        "fields": [
            {
                "key": "speaker_name",
                "label": "Speaker Name",
                "type": "text",
                "value": vp._text(row.get("name")),
            },
            {
                "key": "preferred_selector",
                "label": "Preferred Satellite",
                "type": "select",
                "options": selector_options,
                "value": preferred_selector,
                "description": "If set, the next capture must come from this satellite.",
            },
        ],
    }


def panel_payload(status: Dict[str, Any]) -> Dict[str, Any]:
    vp = _vp()
    speakers = _all_speakers()
    selector_options = _selector_options(status)
    pending = current_pending_enrollment()
    if pending:
        pending = dict(pending)
        pending["selector"] = _canonical_selector(pending.get("selector"), status)
        pending["selector_label"] = _selector_label_from_options(pending.get("selector"), selector_options)
    availability = runtime_availability()
    routed_via_hub = _vp()._text(availability.get("routed_via")) == "spud_link"
    last = last_result()
    last_focus = speaker_focus.last_turn()
    return {
        "availability": availability,
        "speaker_focus_model_installed": speaker_focus.model_installed(_speaker_focus_directory()),
        "speaker_focus_best_match_minimum": speaker_focus.BEST_MATCH_CONFIRMATION_THRESHOLD,
        "speaker_focus_last_turn": {
            **last_focus,
            "updated_at": _pretty_timestamp(last_focus.get("updated_ts")) if last_focus else "",
        },
        "speaker_focus_ready_profiles": sum(bool(_focus_voiceprint(profile)) for profile in speakers),
        "summary_metrics": [
            {
                "label": "Enabled",
                "value": "Yes (Spud Hub)" if routed_via_hub else ("Yes" if speaker_id_enabled() else "No"),
            },
            {"label": "Mode", "value": "Best match" if _best_match_enabled() else "Threshold"},
            {"label": "Enrolled Speakers", "value": len(speakers)},
            {"label": "Profile Storage", "value": "This Tater"},
            {"label": "Last Speaker", "value": vp._text(last.get("speaker_name")) or "-"},
            {"label": "Last Score", "value": f"{float(last.get('score') or 0.0):.2f}" if last else "-"},
            {"label": "Pending Capture", "value": pending.get("speaker_name") or "-"},
            {"label": "Model", "value": _vp()._text(availability.get("model_source")) or _model_source()},
        ],
        "settings_sections": [
            {
                "label": "Runtime",
                "fields": settings_fields(speakers),
            }
        ],
        "selector_options": selector_options,
        "pending": pending,
        "last_result": {
            **last,
            "updated_at": _pretty_timestamp(last.get("updated_ts")) if last else "-",
        },
        "create_fields": [
            {
                "key": "speaker_name",
                "label": "Speaker Name",
                "type": "text",
                "placeholder": "Tater",
                "description": "Create a speaker profile first, then capture one or more voice samples.",
            },
            {
                "key": "preferred_selector",
                "label": "Preferred Satellite",
                "type": "select",
                "options": selector_options,
                "value": "",
                "description": "Optional. Limit enrollment to one satellite, or leave it on Any satellite.",
            },
        ],
        "speakers": [
            _speaker_panel_row(row, status, selector_options)
            for row in sorted(speakers, key=lambda item: vp._text(item.get("name")).lower())
        ],
    }


def handle_runtime_action(action_name: str, payload: Dict[str, Any], status: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    vp = _vp()
    action = esphome_runtime.lower(action_name)
    body = payload if isinstance(payload, dict) else {}
    values = esphome_runtime.payload_values(body)

    if action == "speaker_id_settings_save":
        result = save_settings_values(values)
        updated = int(result.get("updated_count") or 0)
        message = f"Saved {updated} Speaker ID setting(s)." if updated > 0 else "No Speaker ID settings changed."
        _log_info("settings saved updated_count=%s changed_keys=%s", updated, ",".join(result.get("changed_keys") or []))
        _debug(
            f"settings saved updated_count={updated} changed_keys={','.join(result.get('changed_keys') or [])}"
        )
        return {"ok": True, "action": action, "message": message, "speaker_id": panel_payload(status), **result}

    if action == "speaker_id_pending_cancel":
        cancel_pending_enrollment()
        return {"ok": True, "action": action, "message": "Canceled pending speaker capture.", "speaker_id": panel_payload(status)}

    if action == "speaker_id_speaker_create":
        with _PROFILES_LOCK:
            speaker_name = esphome_runtime.text(values.get("speaker_name") or body.get("speaker_name"))
            if not speaker_name:
                raise ValueError("speaker_name is required")
            preferred_selector = _canonical_selector(
                values.get("preferred_selector") or body.get("preferred_selector"),
                status,
            )
            speakers = _all_speakers()
            if any(esphome_runtime.lower(row.get("name")) == esphome_runtime.lower(speaker_name) for row in speakers):
                raise ValueError(f"A speaker named {speaker_name} already exists.")
            row = {
                "id": uuid.uuid4().hex,
                "name": speaker_name,
                "preferred_selector": preferred_selector,
                "created_ts": time.time(),
                "updated_ts": time.time(),
                "samples": [],
            }
            speakers.append(row)
            _save_speakers(speakers)
            _log_info("speaker created name=%s preferred_selector=%s", speaker_name, preferred_selector or "any")
            _debug(f"speaker created name={speaker_name!r} preferred_selector={preferred_selector or 'any'}")
            return {
                "ok": True,
                "action": action,
                "message": f"Created speaker {speaker_name}. Capture a sample next.",
                "speaker_id": panel_payload(status),
            }

    if action == "speaker_id_speaker_save":
        with _PROFILES_LOCK:
            speaker_id = esphome_runtime.text(body.get("speaker_id") or values.get("speaker_id"))
            if not speaker_id:
                raise ValueError("speaker_id is required")
            speakers = _all_speakers()
            index = next((i for i, row in enumerate(speakers) if esphome_runtime.text(row.get("id")) == speaker_id), -1)
            if index < 0:
                raise KeyError("Speaker not found.")
            row = dict(speakers[index])
            new_name = esphome_runtime.text(values.get("speaker_name")) or esphome_runtime.text(row.get("name")) or "Speaker"
            if any(esphome_runtime.text(other.get("id")) != speaker_id and esphome_runtime.lower(other.get("name")) == esphome_runtime.lower(new_name) for other in speakers):
                raise ValueError(f"A speaker named {new_name} already exists.")
            row["name"] = new_name
            row["preferred_selector"] = _canonical_selector(values.get("preferred_selector"), status)
            row["updated_ts"] = time.time()
            speakers[index] = row
            _save_speakers(speakers)
            _log_info("speaker saved id=%s name=%s preferred_selector=%s", speaker_id, new_name, row["preferred_selector"] or "any")
            _debug(
                f"speaker saved id={speaker_id!r} name={new_name!r} preferred_selector={row['preferred_selector'] or 'any'}"
            )
            return {"ok": True, "action": action, "message": f"Saved speaker {new_name}.", "speaker_id": panel_payload(status)}

    if action == "speaker_id_speaker_delete":
        with _PROFILES_LOCK:
            speaker_id = esphome_runtime.text(body.get("speaker_id") or values.get("speaker_id"))
            if not speaker_id:
                raise ValueError("speaker_id is required")
            speakers = _all_speakers()
            target = next((row for row in speakers if esphome_runtime.text(row.get("id")) == speaker_id), None)
            if not isinstance(target, dict):
                raise KeyError("Speaker not found.")
            speakers = [row for row in speakers if esphome_runtime.text(row.get("id")) != speaker_id]
            _save_speakers(speakers)
            pending = _pending_enrollment_state()
            if esphome_runtime.text(pending.get("speaker_id")) == speaker_id:
                cancel_pending_enrollment()
            _log_info("speaker deleted id=%s name=%s", speaker_id, esphome_runtime.text(target.get("name")) or "speaker")
            _debug(f"speaker deleted id={speaker_id!r} name={esphome_runtime.text(target.get('name'))!r}")
            return {
                "ok": True,
                "action": action,
                "message": f"Deleted speaker {esphome_runtime.text(target.get('name')) or 'speaker'}.",
                "speaker_id": panel_payload(status),
            }

    if action == "speaker_id_enrollment_arm":
        speaker_id = esphome_runtime.text(body.get("speaker_id") or values.get("speaker_id"))
        if not speaker_id:
            raise ValueError("speaker_id is required")
        speakers = _all_speakers()
        target = next((row for row in speakers if esphome_runtime.text(row.get("id")) == speaker_id), None)
        if not isinstance(target, dict):
            raise KeyError("Speaker not found.")
        availability = runtime_availability()
        if not bool(availability.get("available")):
            raise RuntimeError(_vp()._text(availability.get("detail")) or "Speaker ID model is unavailable.")
        selector = _canonical_selector(
            esphome_runtime.text(values.get("preferred_selector")) or esphome_runtime.text(target.get("preferred_selector")),
            status,
        )
        pending = arm_enrollment(
            speaker_id=speaker_id,
            speaker_name=esphome_runtime.text(target.get("name")) or "Speaker",
            selector=selector,
        )
        return {
            "ok": True,
            "action": action,
            "message": f"Armed the next voice turn for {pending.get('speaker_name') or 'speaker'}. Speak one clear sentence from {pending.get('selector_label') or 'a satellite'}.",
            "speaker_id": panel_payload(status),
        }

    return None
