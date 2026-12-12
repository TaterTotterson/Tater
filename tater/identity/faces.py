"""Shared Face ID identity storage, matching, and management for Tater.

The Face ID model runtime lives in :mod:`face_id_runtime`.  This module owns the
persistent identities produced by that runtime so camera features do not need
Awareness Core to be installed.
"""

from __future__ import annotations

from tater._compat import expose_legacy as _expose_legacy
_expose_legacy(__name__)


import contextlib
import base64
import json
import hashlib
import math
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from tater.identity import runtime as face_id_runtime
from tater.identity.model import ANONYMOUS_MATCH_THRESHOLD, MATCH_MIN_MARGIN
from tater.spudlink.models import allow_local_fallback as spud_link_allow_local_fallback
from tater.spudlink.models import request_json as spud_link_request_json
from tater.spudlink.models import should_use_hub as spud_link_should_use_hub


SHARED_IDENTITIES_KEY = "tater:face_identities:v1"
IDENTITY_ALIASES_KEY = "tater:face_identity_aliases:v1"
EVENT_IDENTITIES_KEY = "tater:face_event_identities:v1"
FACE_ALIAS_PLATFORM = "face_id"
DELETED_IDENTITY = "__deleted__"
OBSERVATION_LIMIT = 500
REFERENCE_LIMIT = 24
MODEL_SWITCH_STATE_KEY = "tater:face_id:model_switch:v1"
FACENET_KNOWN_MATCH_THRESHOLD = 0.45
ADAFACE_KNOWN_MATCH_THRESHOLD = 0.65
KNOWN_MATCH_MIN_MARGIN = 0.10
KNOWN_MATCH_MIN_REFERENCES = 2
SINGLE_KNOWN_MATCH_MIN_REFERENCES = 3
BURST_MIN_DETECTIONS = 3
BURST_MATCH_FRAME_LIMIT = 4
BURST_SUPPORT_RATIO = 0.60
BURST_WIN_RATIO = 0.75
BURST_DISTANCE_EXTENSION = 0.20
BURST_CENTROID_EXTENSION = 0.15
BURST_MIN_MARGIN = 0.15
BURST_TRACK_STRICT_EXTENSION = 0.08
BURST_TRACK_DISTANCE_EXTENSION = 0.35
BURST_TRACK_MAX_SPATIAL_DISTANCE = 1.75
BURST_TRACK_MAX_AREA_RATIO = 3.0
REFERENCE_STATUS_TRUSTED = "trusted"
REFERENCE_STATUS_PROVISIONAL = "provisional"
REFERENCE_STATUS_UNREVIEWED = "unreviewed"
REFERENCE_STATUSES = {
    REFERENCE_STATUS_TRUSTED,
    REFERENCE_STATUS_PROVISIONAL,
    REFERENCE_STATUS_UNREVIEWED,
}

_identity_lock = threading.RLock()
_model_switch_lock = threading.RLock()
_model_switch_thread: Optional[threading.Thread] = None
_migration_attempted_sources: set[str] = set()


def _text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        with contextlib.suppress(Exception):
            return value.decode("utf-8", errors="replace").strip()
    return str(value or "").strip()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _float(value: Any, default: float = 0.0) -> float:
    with contextlib.suppress(TypeError, ValueError):
        return float(value)
    return float(default)


def _int(value: Any, default: int = 0, *, minimum: Optional[int] = None) -> int:
    with contextlib.suppress(TypeError, ValueError):
        parsed = int(value)
        return max(minimum, parsed) if minimum is not None else parsed
    return max(minimum, default) if minimum is not None else default


def _json_object(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    with contextlib.suppress(Exception):
        parsed = json.loads(_text(raw))
        if isinstance(parsed, dict):
            return parsed
    return {}


def _json_list(raw: Any) -> List[Any]:
    if isinstance(raw, list):
        return list(raw)
    with contextlib.suppress(Exception):
        parsed = json.loads(_text(raw))
        if isinstance(parsed, list):
            return parsed
    return []


def _client(redis_client: Any = None) -> Any:
    if redis_client is not None:
        return redis_client
    from tater.llm.runtime import redis_client as shared_redis

    return shared_redis


def _read_hash(client: Any, key: str) -> Dict[str, Dict[str, Any]]:
    rows: Dict[str, Dict[str, Any]] = {}
    with contextlib.suppress(Exception):
        for raw_id, raw_payload in (client.hgetall(key) or {}).items():
            identity_id = _text(raw_id)
            payload = _json_object(raw_payload)
            if identity_id and payload:
                payload["id"] = identity_id
                rows[identity_id] = payload
    return rows


def identity_rows(redis_client: Any = None) -> Dict[str, Dict[str, Any]]:
    """Return the identities owned by Tater's shared People service."""
    client = _client(redis_client)
    rows = _read_hash(client, SHARED_IDENTITIES_KEY)
    for identity_id, identity in list(rows.items()):
        current_observations = observations(identity)
        image_observations = stored_face_observations(identity)
        has_image_less_vectors = len(current_observations) != len(image_observations)
        has_profile_vectors_without_images = not image_observations and any(
            identity.get(key) for key in ("centroid", "reference_centroids")
        )
        if (
            "anchor_references" not in identity
            and not has_image_less_vectors
            and not has_profile_vectors_without_images
        ):
            continue
        cleaned = rebuild_identity(identity, image_observations, keep_name=True)
        cleaned.pop("anchor_references", None)
        client.hset(SHARED_IDENTITIES_KEY, identity_id, json.dumps(cleaned, separators=(",", ":")))
        rows[identity_id] = cleaned
    return rows


def save_identity(identity: Dict[str, Any], redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    identity_id = _text(identity.get("id"))
    if not identity_id:
        raise ValueError("Face identity cannot be stored without an ID.")
    payload = dict(identity)
    payload["id"] = identity_id
    payload.pop("anchor_references", None)
    encoded = json.dumps(payload, separators=(",", ":"))
    client.hset(SHARED_IDENTITIES_KEY, identity_id, encoded)
    return payload


def _set_identity_alias(client: Any, source_id: str, target_id: str) -> None:
    source = _text(source_id)
    if not source:
        return
    client.hset(IDENTITY_ALIASES_KEY, source, _text(target_id) or DELETED_IDENTITY)


def resolve_identity_id(identity_id: Any, redis_client: Any = None) -> str:
    client = _client(redis_client)
    current = _text(identity_id)
    seen: set[str] = set()
    while current and current not in seen:
        seen.add(current)
        raw = None
        with contextlib.suppress(Exception):
            raw = client.hget(IDENTITY_ALIASES_KEY, current)
        target = _text(raw)
        if not target:
            return current
        if target == DELETED_IDENTITY:
            return ""
        current = target
    return current if current not in seen else ""


def _event_identity_mapping(client: Any, event_id: Any) -> Tuple[bool, List[str]]:
    token = _text(event_id)
    if not token:
        return False, []
    raw = None
    with contextlib.suppress(Exception):
        raw = client.hget(EVENT_IDENTITIES_KEY, token)
    if raw is None:
        return False, []
    return True, list(dict.fromkeys(_text(value) for value in _json_list(raw) if _text(value)))


def _event_identity_ids(client: Any, event_id: Any) -> List[str]:
    return _event_identity_mapping(client, event_id)[1]


def _save_event_identity_ids(client: Any, event_id: Any, identity_ids: Iterable[Any]) -> None:
    token = _text(event_id)
    if not token:
        return
    resolved = list(
        dict.fromkeys(
            resolved_id
            for value in identity_ids
            if (resolved_id := resolve_identity_id(value, client))
        )
    )
    client.hset(EVENT_IDENTITIES_KEY, token, json.dumps(resolved, separators=(",", ":")))


def identity_ids_for_event(
    event_id: Any,
    fallback_identity_ids: Optional[Iterable[Any]] = None,
    redis_client: Any = None,
) -> List[str]:
    client = _client(redis_client)
    has_mapping, mapped = _event_identity_mapping(client, event_id)
    source = mapped if has_mapping else list(fallback_identity_ids or [])
    return list(
        dict.fromkeys(
            resolved_id
            for value in source
            if (resolved_id := resolve_identity_id(value, client))
        )
    )


def _delete_identity_row(identity_id: str, client: Any) -> bool:
    with contextlib.suppress(Exception):
        return bool(client.hdel(SHARED_IDENTITIES_KEY, identity_id))
    return False


def valid_embedding(raw: Any, dimensions: int = 0) -> List[float]:
    if not isinstance(raw, list) or not raw:
        return []
    try:
        embedding = [float(value) for value in raw]
    except (TypeError, ValueError):
        return []
    if dimensions and len(embedding) != dimensions:
        return []
    if not all(math.isfinite(value) for value in embedding):
        return []
    return embedding


def _embedding_model_metadata(
    raw: Any = None,
    *,
    dimensions: int = 0,
    redis_client: Any = None,
) -> Dict[str, Any]:
    source = raw if isinstance(raw, dict) else {}
    local = face_id_runtime.embedding_model_metadata(redis_client)
    metadata = {
        "model_id": _text(source.get("model_id")) or (
            "facenet512" if _text(source.get("model_name")).lower() == "facenet512"
            else _text(local.get("model_id"))
        ),
        "model_name": _text(source.get("model_name")) or _text(local.get("model_name")),
        "detector_backend": _text(source.get("detector_backend")) or _text(local.get("detector_backend")),
        "distance_metric": _text(source.get("distance_metric")) or _text(local.get("distance_metric")),
        "match_threshold": _float(source.get("match_threshold"), _float(local.get("match_threshold"), 0.30)),
        "embedding_dimensions": _int(
            dimensions or source.get("embedding_dimensions") or local.get("embedding_dimensions"),
            minimum=0,
        ),
        "model_pack_version": _text(source.get("model_pack_version")) or _text(local.get("model_pack_version")),
        "deepface_version": _text(source.get("deepface_version")) or _text(local.get("deepface_version")),
        "model_revision": _text(source.get("model_revision")) if source else _text(local.get("model_revision")),
    }
    return metadata


def _embedding_model_signature(metadata: Any, *, dimensions: int = 0) -> str:
    normalized = _embedding_model_metadata(metadata, dimensions=dimensions)
    parts = [
        _text(normalized.get("model_name")).lower(),
        _text(normalized.get("distance_metric")).lower(),
        str(_int(dimensions or normalized.get("embedding_dimensions"), minimum=0)),
    ]
    revision = _text(normalized.get("model_revision"))
    if revision and _text(normalized.get("model_id")) != "facenet512":
        parts.append(revision[:12].lower())
    return "|".join(parts)


def _annotate_detection(detection: Dict[str, Any], metadata: Any) -> Dict[str, Any]:
    payload = dict(detection)
    embedding = valid_embedding(payload.get("embedding"))
    normalized = _embedding_model_metadata(metadata, dimensions=len(embedding))
    payload["embedding_model"] = normalized
    payload["embedding_model_signature"] = _embedding_model_signature(normalized, dimensions=len(embedding))
    return payload


def cosine_distance(left: List[float], right: List[float]) -> float:
    if not left or not right or len(left) != len(right):
        return float("inf")
    dot = sum(float(a) * float(b) for a, b in zip(left, right))
    left_norm = math.sqrt(sum(float(value) * float(value) for value in left))
    right_norm = math.sqrt(sum(float(value) * float(value) for value in right))
    if left_norm <= 0.0 or right_norm <= 0.0:
        return float("inf")
    return 1.0 - (dot / (left_norm * right_norm))


def observations(identity: Dict[str, Any]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for raw in identity.get("observations") or []:
        if not isinstance(raw, dict):
            continue
        observation_id = _text(raw.get("id"))
        if not observation_id or observation_id in seen:
            continue
        seen.add(observation_id)
        rows.append({**raw, "id": observation_id})
    rows.sort(key=lambda row: (_text(row.get("seen_at")), _text(row.get("id"))), reverse=True)
    return rows[:OBSERVATION_LIMIT]


def image_backed_observations(identity: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [
        row
        for row in observations(identity)
        if _text(row.get("face_b64")) and (
            valid_embedding(row.get("embedding")) or isinstance(row.get("embeddings"), dict)
        )
    ]


def stored_face_observations(identity: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Return every stored capture image, including rows whose old vector is unusable."""
    return [row for row in observations(identity) if _text(row.get("face_b64"))]


def observation_reference_status(observation: Dict[str, Any]) -> str:
    explicit = _text(observation.get("reference_status")).lower()
    if explicit in REFERENCE_STATUSES:
        return explicit
    source = observation.get("source") if isinstance(observation.get("source"), dict) else {}
    if _text(source.get("kind")).lower() in {
        "manual_face_enrollment",
        "people_face_enrollment",
    }:
        return REFERENCE_STATUS_TRUSTED
    return REFERENCE_STATUS_UNREVIEWED


def observation_embedding(
    observation: Dict[str, Any],
    model_signature: str = "",
    *,
    fallback_signature: str = "",
) -> List[float]:
    wanted = _text(model_signature)
    primary_signature = _text(observation.get("embedding_model_signature")) or _text(fallback_signature)
    if not wanted or wanted == primary_signature:
        primary = valid_embedding(observation.get("embedding"))
        if primary:
            return primary
    cached = observation.get("embeddings") if isinstance(observation.get("embeddings"), dict) else {}
    entry = cached.get(wanted) if wanted else None
    if isinstance(entry, dict):
        return valid_embedding(entry.get("embedding"))
    if isinstance(entry, list):
        return valid_embedding(entry)
    return []


def _embedding_profiles(identity: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    raw = identity.get("embedding_profiles")
    if not isinstance(raw, dict):
        return {}
    return {str(key): dict(value) for key, value in raw.items() if isinstance(value, dict)}


def reference_embeddings(identity: Dict[str, Any], model_signature: str = "") -> List[List[float]]:
    image_rows = image_backed_observations(identity)
    if not image_rows:
        return []
    references: List[List[float]] = []

    def add(raw: Any) -> None:
        if len(references) >= REFERENCE_LIMIT:
            return
        embedding = valid_embedding(raw, len(references[0]) if references else 0)
        if not embedding:
            return
        if any(cosine_distance(embedding, existing) < 0.0001 for existing in references):
            return
        references.append(embedding)

    wanted = _text(model_signature)
    profile = _embedding_profiles(identity).get(wanted) if wanted else None
    stored = None
    if isinstance(profile, dict):
        stored = profile.get("reference_centroids")
    elif not wanted or _text(identity.get("embedding_model_signature")) == wanted:
        stored = identity.get("reference_centroids")
    if isinstance(stored, list):
        for raw in stored:
            add(raw)
    if references:
        return references
    if isinstance(profile, dict):
        add(profile.get("centroid"))
    elif not wanted or _text(identity.get("embedding_model_signature")) == wanted:
        add(identity.get("centroid"))
    fallback_signature = _text(identity.get("embedding_model_signature"))
    for row in image_rows:
        add(observation_embedding(row, wanted, fallback_signature=fallback_signature))
    return references


def trusted_reference_embeddings(
    identity: Dict[str, Any],
    model_signature: str = "",
) -> List[List[float]]:
    """Return only references explicitly confirmed for a linked person."""
    trusted_rows = [
        row
        for row in image_backed_observations(identity)
        if observation_reference_status(row) == REFERENCE_STATUS_TRUSTED
    ]
    if not trusted_rows:
        return []
    # Read the confirmed observations themselves. Stored centroids may include
    # older provisional or incorrectly assigned faces. Keep separate confirmed
    # views even when they are visually close; the guarded matcher relies on
    # more than one independently approved capture.
    references: List[List[float]] = []
    fallback_signature = _text(identity.get("embedding_model_signature"))
    for row in trusted_rows:
        embedding = observation_embedding(
            row,
            model_signature,
            fallback_signature=fallback_signature,
        )
        if not embedding:
            continue
        if any(cosine_distance(embedding, existing) < 0.0001 for existing in references):
            continue
        references.append(embedding)
        if len(references) >= REFERENCE_LIMIT:
            break
    return references


def matching_reference_embeddings(
    identity: Dict[str, Any],
    model_signature: str = "",
) -> List[List[float]]:
    if (
        _text(identity.get("person_id"))
        or _text(identity.get("person_name"))
        or _text(identity.get("name"))
    ):
        return trusted_reference_embeddings(identity, model_signature=model_signature)
    return reference_embeddings(identity, model_signature=model_signature)


def curate_reference_embeddings(
    identity: Dict[str, Any],
    *,
    limit: int = REFERENCE_LIMIT,
    model_signature: str = "",
) -> List[List[float]]:
    maximum = max(1, int(limit))
    best_quality = max(1.0, _float(identity.get("best_quality")))
    candidates: List[Dict[str, Any]] = []

    def add(raw: Any, *, quality: float, seen_at: Any = "") -> None:
        embedding = valid_embedding(raw, len(candidates[0]["embedding"]) if candidates else 0)
        if not embedding:
            return
        candidate = {
            "embedding": embedding,
            "quality": max(0.0, float(quality)),
            "seen_at": _text(seen_at),
        }
        for index, existing in enumerate(candidates):
            if cosine_distance(embedding, existing["embedding"]) >= 0.005:
                continue
            if (candidate["quality"], candidate["seen_at"]) >= (existing["quality"], existing["seen_at"]):
                candidates[index] = candidate
            return
        candidates.append(candidate)

    wanted = _text(model_signature)
    profile = _embedding_profiles(identity).get(wanted) if wanted else None
    if isinstance(profile, dict):
        add(profile.get("centroid"), quality=1.0)
    elif not wanted or _text(identity.get("embedding_model_signature")) == wanted:
        add(identity.get("centroid"), quality=1.0)
    fallback_signature = _text(identity.get("embedding_model_signature"))
    for row in image_backed_observations(identity):
        add(
            observation_embedding(row, wanted, fallback_signature=fallback_signature),
            quality=_float(row.get("quality")),
            seen_at=row.get("seen_at"),
        )
    if len(candidates) <= maximum:
        return [row["embedding"] for row in candidates]

    seed = max(candidates, key=lambda row: (row["quality"], row["seen_at"]))
    selected = [seed]
    remaining = [row for row in candidates if row is not seed]
    while remaining and len(selected) < maximum:
        def score(row: Dict[str, Any]) -> Tuple[float, float, str]:
            diversity = min(cosine_distance(row["embedding"], chosen["embedding"]) for chosen in selected)
            quality = min(1.0, max(0.0, row["quality"] / 3.0))
            return (0.70 * min(1.0, diversity) + 0.30 * quality, row["quality"], row["seen_at"])

        chosen = max(remaining, key=score)
        selected.append(chosen)
        remaining.remove(chosen)
    return [row["embedding"] for row in selected]


def match_identity(
    identities: Dict[str, Dict[str, Any]],
    embedding: List[float],
    *,
    threshold: Optional[float] = None,
    model_signature: str = "",
) -> Tuple[str, float]:
    maximum = _float(threshold, _float(getattr(face_id_runtime, "MATCH_THRESHOLD", 0.30), 0.30))
    candidates: List[Dict[str, Any]] = []
    for identity_id, identity in identities.items():
        references = matching_reference_embeddings(identity, model_signature=model_signature)
        distances = sorted(cosine_distance(embedding, reference) for reference in references)
        if not distances:
            continue
        candidates.append(
            {
                "id": identity_id,
                "identity": identity,
                "distance": distances[0],
                "distances": distances,
                "known": bool(
                    _text(identity.get("person_id"))
                    or _text(identity.get("person_name"))
                    or _text(identity.get("name"))
                ),
            }
        )

    if not candidates:
        return "", float("inf")

    candidates.sort(key=lambda row: (float(row["distance"]), _text(row["id"])))
    known = [row for row in candidates if bool(row["known"])]
    unknown = [row for row in candidates if not bool(row["known"])]

    # Once a profile is linked to a Person, a nearby anonymous cluster should
    # not steal future observations from it. Prefer a valid named match first;
    # anonymous clusters are still used when no named profile is convincing.
    signature = _text(model_signature).lower()
    if known and float(known[0]["distance"]) <= maximum:
        best = known[0]
        person = (
            _text(best["identity"].get("person_id"))
            or _text(best["identity"].get("person_name"))
            or _text(best["identity"].get("name"))
        )
        rivals = [
            row for row in known[1:]
            if (
                _text(row["identity"].get("person_id"))
                or _text(row["identity"].get("person_name"))
                or _text(row["identity"].get("name"))
            ) != person
        ]
        runner_distance = float(rivals[0]["distance"]) if rivals else float("inf")
        if not signature.startswith("sface|") or runner_distance - float(best["distance"]) >= MATCH_MIN_MARGIN:
            return _text(best["id"]), float(best["distance"])

    # General model cutoffs remain strict for anonymous clustering. A linked
    # person can accept wider pose and lighting variation only when multiple
    # user-confirmed references agree and the next person is clearly farther.
    if "facenet512" in signature:
        known_maximum = FACENET_KNOWN_MATCH_THRESHOLD
    elif "adaface" in signature:
        known_maximum = ADAFACE_KNOWN_MATCH_THRESHOLD
    else:
        known_maximum = maximum
    if known and known_maximum > maximum:
        best_known = known[0]
        second_distance = float(known[1]["distance"]) if len(known) > 1 else float("inf")
        required_references = (
            KNOWN_MATCH_MIN_REFERENCES
            if len(known) > 1
            else SINGLE_KNOWN_MATCH_MIN_REFERENCES
        )
        support = sum(
            1
            for distance in best_known["distances"]
            if float(distance) <= known_maximum
        )
        if (
            float(best_known["distance"]) <= known_maximum
            and support >= required_references
            and second_distance - float(best_known["distance"]) >= KNOWN_MATCH_MIN_MARGIN
        ):
            return _text(best_known["id"]), float(best_known["distance"])

    anonymous_maximum = min(maximum, ANONYMOUS_MATCH_THRESHOLD) if signature.startswith("sface|") else maximum
    if unknown and float(unknown[0]["distance"]) <= anonymous_maximum:
        return _text(unknown[0]["id"]), float(unknown[0]["distance"])

    return "", float(candidates[0]["distance"])


def _detection_quality(detection: Dict[str, Any]) -> float:
    area = detection.get("facial_area") if isinstance(detection.get("facial_area"), dict) else {}
    area_pixels = max(1, _int(area.get("w"), 1, minimum=1) * _int(area.get("h"), 1, minimum=1))
    return max(0.0, _float(detection.get("confidence"))) + min(2.0, area_pixels / 100_000.0)


def _selected_burst_detections(detections: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return sorted(
        [row for row in detections if isinstance(row, dict) and valid_embedding(row.get("embedding"))],
        key=_detection_quality,
        reverse=True,
    )[:BURST_MATCH_FRAME_LIMIT]


def _normalized_detection(detection: Dict[str, Any], client: Any) -> Dict[str, Any]:
    embedding = valid_embedding(detection.get("embedding"))
    if not embedding:
        return {}
    metadata = _embedding_model_metadata(
        detection.get("embedding_model"),
        dimensions=len(embedding),
        redis_client=client,
    )
    payload = _annotate_detection(detection, metadata)
    explicit_signature = _text(detection.get("embedding_model_signature"))
    if explicit_signature:
        payload["embedding_model_signature"] = explicit_signature
    return payload


def _detection_area(detection: Dict[str, Any]) -> Tuple[float, float, float]:
    area = detection.get("facial_area") if isinstance(detection.get("facial_area"), dict) else {}
    width = max(0.0, _float(area.get("w")))
    height = max(0.0, _float(area.get("h")))
    center_x = _float(area.get("x")) + (width / 2.0)
    center_y = _float(area.get("y")) + (height / 2.0)
    return center_x, center_y, max(width, height)


def _burst_detection_tracks(
    frame_detections: Iterable[Iterable[Dict[str, Any]]],
    *,
    redis_client: Any = None,
) -> List[List[Dict[str, Any]]]:
    """Associate faces across adjacent burst frames without merging same-frame faces."""
    client = _client(redis_client)
    tracks: List[Dict[str, Any]] = []
    for frame_index, raw_detections in enumerate(frame_detections):
        detections = [
            normalized
            for raw in raw_detections or []
            if isinstance(raw, dict)
            and (normalized := _normalized_detection(raw, client))
        ]
        candidates: List[Tuple[float, int, int]] = []
        for track_index, track in enumerate(tracks):
            frame_gap = frame_index - _int(track.get("last_frame"), frame_index)
            if frame_gap < 1 or frame_gap > 2:
                continue
            previous = track["detections"][-1]
            previous_signature = _text(previous.get("embedding_model_signature"))
            for detection_index, detection in enumerate(detections):
                if _text(detection.get("embedding_model_signature")) != previous_signature:
                    continue
                embedding = valid_embedding(detection.get("embedding"))
                previous_embedding = valid_embedding(previous.get("embedding"), len(embedding))
                distance = cosine_distance(embedding, previous_embedding)
                model = detection.get("embedding_model") if isinstance(detection.get("embedding_model"), dict) else {}
                threshold = _float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD)
                direct_limit = threshold + BURST_TRACK_STRICT_EXTENSION
                spatial_limit = min(0.95, threshold + BURST_TRACK_DISTANCE_EXTENSION)

                current_x, current_y, current_size = _detection_area(detection)
                previous_x, previous_y, previous_size = _detection_area(previous)
                scale = max(1.0, current_size, previous_size)
                spatial_distance = math.hypot(current_x - previous_x, current_y - previous_y) / scale
                smaller = max(1.0, min(current_size, previous_size))
                size_ratio = max(current_size, previous_size) / smaller
                spatial_match = (
                    current_size > 0
                    and previous_size > 0
                    and spatial_distance <= BURST_TRACK_MAX_SPATIAL_DISTANCE
                    and size_ratio <= BURST_TRACK_MAX_AREA_RATIO
                    and distance <= spatial_limit
                )
                if distance > direct_limit and not spatial_match:
                    continue
                score = distance + (0.12 * spatial_distance) + (0.04 * max(0.0, size_ratio - 1.0))
                candidates.append((score, track_index, detection_index))

        used_tracks: set[int] = set()
        used_detections: set[int] = set()
        for _score, track_index, detection_index in sorted(candidates):
            if track_index in used_tracks or detection_index in used_detections:
                continue
            tracks[track_index]["detections"].append(detections[detection_index])
            tracks[track_index]["last_frame"] = frame_index
            used_tracks.add(track_index)
            used_detections.add(detection_index)
        for detection_index, detection in enumerate(detections):
            if detection_index in used_detections:
                continue
            tracks.append({"last_frame": frame_index, "detections": [detection]})
    return [list(track["detections"]) for track in tracks if track.get("detections")]


def match_identity_burst(
    identities: Dict[str, Dict[str, Any]],
    detections: Iterable[Dict[str, Any]],
    *,
    threshold: Optional[float] = None,
    model_signature: str = "",
) -> Tuple[str, float]:
    """Conservatively recover a known identity from several weak burst frames."""
    rows = [row for row in detections if isinstance(row, dict) and valid_embedding(row.get("embedding"))]
    if len(rows) < BURST_MIN_DETECTIONS:
        return "", float("inf")
    wanted_signature = _text(model_signature) or _text(rows[0].get("embedding_model_signature"))
    compatible = [row for row in rows if _text(row.get("embedding_model_signature")) == wanted_signature]
    if len(compatible) < BURST_MIN_DETECTIONS:
        return "", float("inf")
    selected = _selected_burst_detections(compatible)
    embeddings = [valid_embedding(row.get("embedding")) for row in selected]
    dimensions = len(embeddings[0]) if embeddings else 0
    if not dimensions or any(len(embedding) != dimensions for embedding in embeddings):
        return "", float("inf")

    model = selected[0].get("embedding_model") if isinstance(selected[0].get("embedding_model"), dict) else {}
    maximum = _float(threshold, _float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD))
    if wanted_signature.lower().startswith("sface|"):
        extended_maximum = centroid_maximum = maximum
    else:
        extended_maximum = min(0.75, maximum + BURST_DISTANCE_EXTENSION)
        centroid_maximum = min(0.70, maximum + BURST_CENTROID_EXTENSION)
    centroid = [sum(values) / len(embeddings) for values in zip(*embeddings)]
    centroid_norm = math.sqrt(sum(value * value for value in centroid))
    if centroid_norm <= 0.0:
        return "", float("inf")
    centroid = [value / centroid_norm for value in centroid]

    candidates: List[Dict[str, Any]] = []
    for identity_id, identity in identities.items():
        if not (
            _text(identity.get("person_id"))
            or _text(identity.get("person_name"))
            or _text(identity.get("name"))
        ):
            continue
        references = trusted_reference_embeddings(identity, model_signature=wanted_signature)
        if not references:
            continue
        frame_distances = [
            min(cosine_distance(embedding, reference) for reference in references)
            for embedding in embeddings
        ]
        centroid_distances = sorted(cosine_distance(centroid, reference) for reference in references)
        ordered_frames = sorted(frame_distances)
        midpoint = len(ordered_frames) // 2
        median = (
            ordered_frames[midpoint]
            if len(ordered_frames) % 2
            else (ordered_frames[midpoint - 1] + ordered_frames[midpoint]) / 2.0
        )
        candidates.append(
            {
                "id": identity_id,
                "frame_distances": frame_distances,
                "centroid_distance": centroid_distances[0],
                "median_distance": median,
                "reference_support": sum(1 for distance in centroid_distances if distance <= extended_maximum),
                "reference_count": len(references),
            }
        )
    if not candidates:
        return "", float("inf")

    for frame_index in range(len(embeddings)):
        frame_order = sorted(candidates, key=lambda row: (row["frame_distances"][frame_index], _text(row["id"])))
        frame_order[0]["wins"] = _int(frame_order[0].get("wins"), 0) + 1
    candidates.sort(key=lambda row: (row["centroid_distance"], row["median_distance"], _text(row["id"])))
    best = candidates[0]
    runner_distance = float(candidates[1]["centroid_distance"]) if len(candidates) > 1 else float("inf")
    required_support = max(BURST_MIN_DETECTIONS, math.ceil(len(embeddings) * BURST_SUPPORT_RATIO))
    required_wins = max(BURST_MIN_DETECTIONS, math.ceil(len(embeddings) * BURST_WIN_RATIO))
    support = sum(1 for distance in best["frame_distances"] if distance <= extended_maximum)
    references_are_supported = (
        _int(best.get("reference_support"), 0) >= min(2, _int(best.get("reference_count"), 0))
    )
    if (
        support >= required_support
        and _int(best.get("wins"), 0) >= required_wins
        and float(best["centroid_distance"]) <= centroid_maximum
        and float(best["median_distance"]) <= extended_maximum
        and references_are_supported
        and runner_distance - float(best["centroid_distance"]) >= BURST_MIN_MARGIN
    ):
        return _text(best["id"]), float(best["centroid_distance"])
    return "", float(best["centroid_distance"])


def _detection_observation(
    detection: Dict[str, Any],
    *,
    embedding: List[float],
    event_id: str,
    seen_at: str,
    quality: float,
    reference_status: str = REFERENCE_STATUS_PROVISIONAL,
    source: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    area = detection.get("facial_area") if isinstance(detection.get("facial_area"), dict) else {}
    row = {
        "id": f"observation_{uuid.uuid4().hex[:20]}",
        "event_id": _text(event_id),
        "seen_at": _text(seen_at) or _now_iso(),
        "embedding": embedding,
        "confidence": round(_float(detection.get("confidence")), 6),
        "quality": round(max(0.0, quality), 6),
        "facial_area": {
            "x": _int(area.get("x"), minimum=0),
            "y": _int(area.get("y"), minimum=0),
            "w": _int(area.get("w"), minimum=0),
            "h": _int(area.get("h"), minimum=0),
        },
        "face_b64": _text(detection.get("crop_b64")),
        "face_content_type": _text(detection.get("crop_content_type")) or "image/jpeg",
        "reference_status": (
            _text(reference_status).lower()
            if _text(reference_status).lower() in REFERENCE_STATUSES
            else REFERENCE_STATUS_PROVISIONAL
        ),
    }
    embedding_model = detection.get("embedding_model") if isinstance(detection.get("embedding_model"), dict) else {}
    model_signature = _text(detection.get("embedding_model_signature"))
    if embedding_model:
        row["embedding_model"] = dict(embedding_model)
    if model_signature:
        row["embedding_model_signature"] = model_signature
    if isinstance(source, dict):
        row["source"] = {key: value for key, value in source.items() if _text(value)}
    return row


def _observation_signatures(observation: Dict[str, Any], fallback_signature: str = "") -> List[str]:
    signatures: List[str] = []
    primary = _text(observation.get("embedding_model_signature")) or _text(fallback_signature)
    if primary and valid_embedding(observation.get("embedding")):
        signatures.append(primary)
    cached = observation.get("embeddings") if isinstance(observation.get("embeddings"), dict) else {}
    for signature, entry in cached.items():
        raw = entry.get("embedding") if isinstance(entry, dict) else entry
        if _text(signature) and valid_embedding(raw) and _text(signature) not in signatures:
            signatures.append(_text(signature))
    return signatures


def _observation_model_metadata(
    observation: Dict[str, Any],
    model_signature: str,
    fallback_metadata: Any = None,
) -> Dict[str, Any]:
    if _text(observation.get("embedding_model_signature")) == _text(model_signature):
        raw = observation.get("embedding_model")
        if isinstance(raw, dict):
            return dict(raw)
    cached = observation.get("embeddings") if isinstance(observation.get("embeddings"), dict) else {}
    entry = cached.get(model_signature)
    if isinstance(entry, dict) and isinstance(entry.get("embedding_model"), dict):
        return dict(entry["embedding_model"])
    return dict(fallback_metadata) if isinstance(fallback_metadata, dict) else {}


def _rebuild_embedding_profiles(
    identity: Dict[str, Any],
    rows: List[Dict[str, Any]],
) -> Dict[str, Any]:
    payload = dict(identity)
    fallback_signature = _text(payload.get("embedding_model_signature"))
    fallback_metadata = payload.get("embedding_model") if isinstance(payload.get("embedding_model"), dict) else {}
    signatures: List[str] = []
    for row in rows:
        for signature in _observation_signatures(row, fallback_signature):
            if signature not in signatures:
                signatures.append(signature)

    profiles: Dict[str, Dict[str, Any]] = {}
    for signature in signatures:
        vectors = [
            observation_embedding(row, signature, fallback_signature=fallback_signature)
            for row in rows
        ]
        vectors = [vector for vector in vectors if vector]
        if not vectors:
            continue
        dimensions = len(vectors[0])
        vectors = [vector for vector in vectors if len(vector) == dimensions]
        if not vectors:
            continue
        metadata: Dict[str, Any] = {}
        for row in rows:
            metadata = _observation_model_metadata(row, signature, fallback_metadata)
            if metadata:
                break
        centroid = [sum(vector[index] for vector in vectors) / len(vectors) for index in range(dimensions)]
        profile = {
            "embedding_model": _embedding_model_metadata(metadata, dimensions=dimensions),
            "centroid": centroid,
            "centroid_count": len(vectors),
            "updated_at": _now_iso(),
        }
        temporary = {
            **payload,
            "observations": rows,
            "embedding_profiles": {signature: profile},
            "embedding_model_signature": fallback_signature,
        }
        profile["reference_centroids"] = curate_reference_embeddings(
            temporary,
            model_signature=signature,
        )
        profiles[signature] = profile

    if profiles:
        payload["embedding_profiles"] = profiles
        preferred = fallback_signature if fallback_signature in profiles else next(iter(profiles))
        active = profiles[preferred]
        payload["embedding_model_signature"] = preferred
        payload["embedding_model"] = dict(active.get("embedding_model") or {})
        payload["centroid"] = list(active.get("centroid") or [])
        payload["centroid_count"] = _int(active.get("centroid_count"), minimum=0)
        payload["reference_centroids"] = list(active.get("reference_centroids") or [])
    else:
        for key in (
            "embedding_profiles",
            "embedding_model",
            "embedding_model_signature",
            "centroid",
            "centroid_count",
            "reference_centroids",
        ):
            payload.pop(key, None)
    return payload


def rebuild_identity(
    identity: Dict[str, Any],
    rows: List[Dict[str, Any]],
    *,
    keep_name: bool = True,
) -> Dict[str, Any]:
    payload = dict(identity)
    payload.pop("anchor_references", None)
    normalized = stored_face_observations({"observations": rows})
    payload["observations"] = normalized
    payload["observation_count"] = len(normalized)
    payload = _rebuild_embedding_profiles(payload, normalized)
    event_ids = {_text(row.get("event_id")) for row in normalized if _text(row.get("event_id"))}
    payload["event_count"] = len(event_ids)
    if normalized:
        chronological = sorted(normalized, key=lambda row: (_text(row.get("seen_at")), _text(row.get("id"))))
        payload["first_seen"] = _text(chronological[0].get("seen_at"))
        payload["last_seen"] = _text(chronological[-1].get("seen_at"))
        payload["last_event_id"] = _text(chronological[-1].get("event_id"))
        trusted = [
            row
            for row in normalized
            if observation_reference_status(row) == REFERENCE_STATUS_TRUSTED
        ]
        hero_candidates = trusted if trusted and (
            _text(payload.get("person_id"))
            or _text(payload.get("person_name"))
            or _text(payload.get("name"))
        ) else normalized
        best = max(hero_candidates, key=lambda row: _float(row.get("quality")))
        if _text(best.get("face_b64")):
            payload["best_quality"] = _float(best.get("quality"))
            payload["face_b64"] = _text(best.get("face_b64"))
            payload["face_content_type"] = _text(best.get("face_content_type")) or "image/jpeg"
    else:
        for key in ("first_seen", "last_seen", "last_event_id", "best_quality", "face_b64", "face_content_type"):
            payload.pop(key, None)
    if not keep_name:
        payload["name"] = ""
        payload.pop("person_id", None)
        payload.pop("person_name", None)
    payload["updated_at"] = _now_iso()
    return payload


def record_detection(
    detection: Dict[str, Any],
    *,
    event_id: str,
    seen_at: str = "",
    source: Optional[Dict[str, Any]] = None,
    matched_identity_id: str = "",
    reference_status: str = REFERENCE_STATUS_PROVISIONAL,
    skip_matching: bool = False,
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    embedding = valid_embedding(detection.get("embedding"))
    if not embedding:
        raise ValueError("Face result did not include an embedding.")
    if not _text(detection.get("crop_b64")):
        raise ValueError("Face result did not include a saved face image.")
    timestamp = _text(seen_at) or _now_iso()
    quality = _detection_quality(detection)
    embedding_model = _embedding_model_metadata(
        detection.get("embedding_model"),
        dimensions=len(embedding),
        redis_client=client,
    )
    model_signature = _text(detection.get("embedding_model_signature")) or _embedding_model_signature(
        embedding_model,
        dimensions=len(embedding),
    )
    detection = dict(detection)
    detection["embedding_model"] = embedding_model
    detection["embedding_model_signature"] = model_signature

    with _identity_lock:
        identities = identity_rows(client)
        identity_id = resolve_identity_id(matched_identity_id, client)
        if identity_id and identity_id not in identities:
            identity_id = ""
        if identity_id:
            references = matching_reference_embeddings(identities[identity_id], model_signature=model_signature)
            distance = min(
                (cosine_distance(embedding, reference) for reference in references),
                default=0.0,
            )
        elif not skip_matching:
            identity_id, distance = match_identity(
                identities,
                embedding,
                threshold=_float(embedding_model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD),
                model_signature=model_signature,
            )
        identity = dict(identities.get(identity_id) or {})
        if not identity_id:
            identity_id = f"face_{uuid.uuid4().hex[:16]}"
            identity = {
                "id": identity_id,
                "name": "",
                "created_at": timestamp,
                "first_seen": timestamp,
                "observation_count": 0,
                "event_count": 0,
                "best_quality": 0.0,
                "embedding_model": embedding_model,
                "embedding_model_signature": model_signature,
            }
            distance = 0.0
        existing = observations(identity)
        event_token = _text(event_id)
        duplicate = next(
            (
                row
                for row in existing
                if event_token
                and _text(row.get("event_id")) == event_token
                and cosine_distance(
                    observation_embedding(
                        row,
                        model_signature,
                        fallback_signature=_text(identity.get("embedding_model_signature")),
                    ),
                    embedding,
                ) < 0.005
            ),
            None,
        )
        if duplicate is not None:
            if _text(reference_status).lower() == REFERENCE_STATUS_TRUSTED:
                for row in existing:
                    if _text(row.get("id")) == _text(duplicate.get("id")):
                        row["reference_status"] = REFERENCE_STATUS_TRUSTED
                        break
                identity = rebuild_identity(identity, existing, keep_name=True)
                identity["last_distance"] = round(max(0.0, float(distance)), 5)
                identity = save_identity(identity, client)
            _save_event_identity_ids(client, event_token, [*_event_identity_ids(client, event_token), identity_id])
            return identity

        existing.insert(
            0,
            _detection_observation(
                detection,
                embedding=embedding,
                event_id=event_token,
                seen_at=timestamp,
                quality=quality,
                reference_status=reference_status,
                source=source,
            ),
        )
        identity = rebuild_identity(identity, existing[:OBSERVATION_LIMIT], keep_name=True)
        identity["last_distance"] = round(max(0.0, float(distance)), 5)
        saved = save_identity(identity, client)
        _save_event_identity_ids(client, event_token, [*_event_identity_ids(client, event_token), identity_id])
        return saved


def record_detection_burst(
    frame_detections: Iterable[Iterable[Dict[str, Any]]],
    *,
    event_id: str,
    seen_at: str = "",
    source: Optional[Dict[str, Any]] = None,
    redis_client: Any = None,
) -> List[Dict[str, Any]]:
    """Record a burst after tracking faces and applying conservative known-person consensus."""
    client = _client(redis_client)
    identities_before = identity_rows(client)
    saved_ids: List[str] = []
    for detections in _burst_detection_tracks(frame_detections, redis_client=client):
        if not detections:
            continue
        first = detections[0]
        model = first.get("embedding_model") if isinstance(first.get("embedding_model"), dict) else {}
        signature = _text(first.get("embedding_model_signature"))
        consensus_id, _consensus_distance = match_identity_burst(
            identities_before,
            detections,
            threshold=_float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD),
            model_signature=signature,
        )
        track_identity_id = consensus_id
        ambiguous_known_track = False
        if not track_identity_id:
            direct_known_ids: List[str] = []
            for detection in detections:
                candidate_id, _distance = match_identity(
                    identities_before,
                    valid_embedding(detection.get("embedding")),
                    threshold=_float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD),
                    model_signature=signature,
                )
                candidate = identities_before.get(candidate_id) or {}
                if candidate_id and (
                    _text(candidate.get("person_id"))
                    or _text(candidate.get("person_name"))
                    or _text(candidate.get("name"))
                ):
                    direct_known_ids.append(candidate_id)
            unique_known_ids = list(dict.fromkeys(direct_known_ids))
            if len(unique_known_ids) == 1:
                track_identity_id = unique_known_ids[0]
            elif len(unique_known_ids) > 1:
                ambiguous_known_track = True
        recorded_detections = _selected_burst_detections(detections) if track_identity_id else detections
        for detection in recorded_detections:
            try:
                identity = record_detection(
                    detection,
                    event_id=event_id,
                    seen_at=seen_at,
                    source=source,
                    matched_identity_id=track_identity_id,
                    skip_matching=ambiguous_known_track and not track_identity_id,
                    redis_client=client,
                )
            except ValueError:
                continue
            identity_id = _text(identity.get("id"))
            if not track_identity_id:
                track_identity_id = identity_id
            if identity_id and identity_id not in saved_ids:
                saved_ids.append(identity_id)
    current = identity_rows(client)
    return [current[identity_id] for identity_id in saved_ids if identity_id in current]


def runtime_status(redis_client: Any = None) -> Dict[str, Any]:
    try:
        return dict(face_id_runtime.status(_client(redis_client)) or {})
    except Exception as exc:
        return {"enabled": False, "loaded": False, "state": "error", "error": _text(exc)}


def _save_model_switch_state(client: Any, state: Dict[str, Any]) -> Dict[str, Any]:
    payload = dict(state)
    total = _int(payload.get("total"))
    payload["progress"] = min(100, round(100 * _int(payload.get("processed")) / total)) if total else 0
    payload["updated_at"] = _now_iso()
    with contextlib.suppress(Exception):
        client.set(MODEL_SWITCH_STATE_KEY, json.dumps(payload, separators=(",", ":")))
    return payload


def model_switch_status(redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    raw = None
    with contextlib.suppress(Exception):
        raw = client.get(MODEL_SWITCH_STATE_KEY)
    state = _json_object(raw)
    active = face_id_runtime.selected_model(client)
    if not state:
        return {
            "state": "idle",
            "active_model_id": active["id"],
            "active_model": active["label"],
        }
    state.setdefault("active_model_id", active["id"])
    state.setdefault("active_model", active["label"])
    return state


def _choose_reembedded_detection(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    candidates = [row for row in rows if isinstance(row, dict) and valid_embedding(row.get("embedding"))]
    if not candidates:
        return {}

    def score(row: Dict[str, Any]) -> Tuple[float, int]:
        area = row.get("facial_area") if isinstance(row.get("facial_area"), dict) else {}
        pixels = _int(area.get("w"), 0, minimum=0) * _int(area.get("h"), 0, minimum=0)
        return (_float(row.get("confidence")), pixels)

    return max(candidates, key=score)


def _cache_model_embeddings(
    client: Any,
    target_model_id: str,
    *,
    linked_only: bool = False,
) -> Dict[str, Any]:
    model = face_id_runtime.selected_model(client, model_id=target_model_id)
    metadata = face_id_runtime.embedding_model_metadata(client, model_id=target_model_id)
    signature = _embedding_model_signature(metadata, dimensions=_int(metadata.get("embedding_dimensions")))
    snapshot = identity_rows(client)
    if linked_only:
        snapshot = {
            identity_id: identity
            for identity_id, identity in snapshot.items()
            if _text(identity.get("person_id"))
        }
    total = sum(len(stored_face_observations(identity)) for identity in snapshot.values())
    processed = 0
    generated = 0
    failed = 0
    _save_model_switch_state(
        client,
        {
            "state": "embedding",
            "target_model_id": model["id"],
            "target_model": model["label"],
            "active_model_id": face_id_runtime.selected_model_id(client),
            "total": total,
            "processed": 0,
            "generated": 0,
            "failed": 0,
            "message": f"Preparing saved faces for {model['label']}.",
        },
    )

    for identity_id, identity in snapshot.items():
        cached_by_observation: Dict[str, Dict[str, Any]] = {}
        fallback_signature = _text(identity.get("embedding_model_signature"))
        for observation in stored_face_observations(identity):
            observation_id = _text(observation.get("id"))
            if observation_embedding(observation, signature, fallback_signature=fallback_signature):
                processed += 1
                continue
            try:
                raw_image = base64.b64decode(_text(observation.get("face_b64")), validate=True)
                if spud_link_should_use_hub("face_id", redis_conn=client):
                    remote = spud_link_request_json(
                        "models/face-id",
                        payload={
                            "operation": "embed",
                            "model_id": model["id"],
                            "data_base64": base64.b64encode(raw_image).decode("ascii"),
                            "filename": "saved-face.jpg",
                            "mimetype": _text(observation.get("face_content_type")) or "image/jpeg",
                        },
                        redis_conn=client,
                        timeout=180.0,
                    )
                    result = remote.get("result") if isinstance(remote.get("result"), dict) else {}
                    _require_sface_metadata(result.get("model"))
                    detections = result.get("detections") if isinstance(result.get("detections"), list) else []
                else:
                    detections = list(
                        face_id_runtime.analyze_image(
                            raw_image,
                            client,
                            model_id=model["id"],
                        )
                        or []
                    )
                detection = _choose_reembedded_detection(detections)
                embedding = valid_embedding(detection.get("embedding"), _int(metadata.get("embedding_dimensions")))
                if not embedding:
                    raise ValueError("No usable face embedding was returned.")
                cached_by_observation[observation_id] = {
                    "embedding": embedding,
                    "embedding_model": metadata,
                    "embedded_at": _now_iso(),
                }
                generated += 1
            except Exception:
                failed += 1
            processed += 1
            _save_model_switch_state(
                client,
                {
                    "state": "embedding",
                    "target_model_id": model["id"],
                    "target_model": model["label"],
                    "active_model_id": face_id_runtime.selected_model_id(client),
                    "total": total,
                    "processed": processed,
                    "generated": generated,
                    "failed": failed,
                    "message": f"Prepared {processed} of {total} saved faces for {model['label']}.",
                },
            )
        if not cached_by_observation:
            continue
        with _identity_lock:
            current = dict(identity_rows(client).get(identity_id) or {})
            if not current:
                continue
            current_rows = observations(current)
            for row in current_rows:
                # Freeze legacy provenance before changing the profile's
                # preferred signature. Old captures may rely on its fallback.
                if not _text(row.get("embedding_model_signature")) and valid_embedding(row.get("embedding")):
                    row["embedding_model_signature"] = _text(current.get("embedding_model_signature"))
                entry = cached_by_observation.get(_text(row.get("id")))
                if not entry:
                    continue
                cached = dict(row.get("embeddings")) if isinstance(row.get("embeddings"), dict) else {}
                cached[signature] = entry
                row["embeddings"] = cached
            rebuilt = rebuild_identity(current, current_rows, keep_name=True)
            if signature in _embedding_profiles(rebuilt):
                rebuilt["embedding_model_signature"] = signature
                rebuilt = rebuild_identity(rebuilt, current_rows, keep_name=True)
            save_identity(rebuilt, client)

    missing_linked = []
    for identity in identity_rows(client).values():
        if _text(identity.get("person_id")) and not reference_embeddings(identity, signature):
            missing_linked.append(display_name(identity, client) or _text(identity.get("id")))
    return {
        "target_model_id": model["id"],
        "target_model": model["label"],
        "model_signature": signature,
        "total": total,
        "processed": processed,
        "generated": generated,
        "failed": failed,
        "missing_profiles": missing_linked,
    }


def _require_sface_metadata(raw: Any) -> Dict[str, Any]:
    metadata = raw if isinstance(raw, dict) else {}
    face_id_runtime.normalize_model_id(metadata.get("model_id") or metadata.get("model_name"))
    if (
        _text(metadata.get("model_revision")) != face_id_runtime.MODEL_REVISION
        or _int(metadata.get("embedding_dimensions")) != face_id_runtime.EMBEDDING_DIMENSIONS
        or _text(metadata.get("detector_backend")) != face_id_runtime.DETECTOR_BACKEND
        or _text(metadata.get("distance_metric")) != face_id_runtime.DISTANCE_METRIC
    ):
        raise RuntimeError("Update the Spud Hub to this Tater version before using Face ID.")
    return metadata


def _reference_migration_main(client: Any, source: str) -> None:
    global _model_switch_thread
    try:
        result = _cache_model_embeddings(client, face_id_runtime.DEFAULT_MODEL_ID)
        _save_model_switch_state(client, {
            **result, "migration_source": source,
            "state": "partial" if result["failed"] or result["missing_profiles"] else "complete",
            "message": (
                "Saved face references updated. Some photos could not be converted; add clear photos for affected people."
                if result["failed"] or result["missing_profiles"]
                else "Saved face references are ready for YuNet + SFace."
            ),
        })
    except Exception as exc:
        _save_model_switch_state(client, {
            "state": "error", "migration_source": source,
            "target_model_id": face_id_runtime.DEFAULT_MODEL_ID,
            "error": _text(exc) or exc.__class__.__name__,
            "message": "Saved face references could not be updated. " + _text(exc),
        })
    finally:
        with _model_switch_lock:
            if _model_switch_thread is threading.current_thread():
                _model_switch_thread = None


def start_reference_migration(redis_client: Any) -> Dict[str, Any]:
    """Automatically upgrade saved images once; never reinterpret old vectors."""
    global _model_switch_thread
    client = _client(redis_client)
    metadata = face_id_runtime.embedding_model_metadata(client)
    signature = _embedding_model_signature(metadata)
    rows = identity_rows(client)
    source_rows = []
    needs_migration = False
    for identity_id, identity in rows.items():
        fallback = _text(identity.get("embedding_model_signature"))
        for observation in stored_face_observations(identity):
            if not observation_embedding(observation, signature, fallback_signature=fallback):
                source_rows.append((identity_id, _text(observation.get("id"))))
                needs_migration = True
    if not needs_migration:
        return {"state": "complete", "target_model_id": face_id_runtime.DEFAULT_MODEL_ID}
    source = hashlib.sha256(json.dumps([signature, sorted(source_rows)]).encode()).hexdigest()
    with _model_switch_lock:
        state = model_switch_status(client)
        if _model_switch_thread is not None and _model_switch_thread.is_alive():
            return state
        if source in _migration_attempted_sources:
            return state
        _migration_attempted_sources.add(source)
        _save_model_switch_state(client, {
            "state": "queued", "migration_source": source,
            "target_model_id": face_id_runtime.DEFAULT_MODEL_ID,
            "message": "Updating saved face references to YuNet + SFace.",
        })
        _model_switch_thread = threading.Thread(
            target=_reference_migration_main, args=(client, source),
            name="tater-face-reference-migration", daemon=True,
        )
        _model_switch_thread.start()
    return model_switch_status(client)


def _analyze_face_image(
    image_bytes: bytes,
    *,
    redis_client: Any,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any], Optional[Dict[str, Any]]]:
    """Return embeddings while keeping identity ownership on the calling Tater."""
    client = _client(redis_client)
    status = runtime_status(client)
    if not bool(status.get("enabled")):
        return [], {}, {
            "status": "disabled",
            "warning": "Face ID is disabled in Settings › Models.",
            "people": [],
            "identity_ids": [],
        }

    force_local = False
    if spud_link_should_use_hub("face_id", redis_conn=client):
        try:
            remote = spud_link_request_json(
                "models/face-id",
                payload={
                    "operation": "embed",
                    "data_base64": base64.b64encode(bytes(image_bytes or b"")).decode("ascii"),
                    "filename": "face.jpg",
                    "mimetype": "image/jpeg",
                },
                redis_conn=client,
                timeout=180.0,
            )
            result = remote.get("result") if isinstance(remote.get("result"), dict) else {}
            if not isinstance(result.get("detections"), list):
                raise RuntimeError(
                    "The Spud Hub needs the stateless Face ID embedding update before this Spudlet can use Hub Face ID."
                )
            _require_sface_metadata(result.get("model"))
            if any(
                not valid_embedding(row.get("embedding"), face_id_runtime.EMBEDDING_DIMENSIONS)
                for row in result["detections"] if isinstance(row, dict)
            ):
                raise RuntimeError("The Spud Hub returned an invalid SFace embedding.")
            model = _embedding_model_metadata(result.get("model"), redis_client=client)
            detections = [
                _annotate_detection(row, model)
                for row in result.get("detections") or []
                if isinstance(row, dict)
            ]
            migration = start_reference_migration(client)
            if migration.get("state") in {"queued", "embedding", "rebuilding"}:
                return [], {}, {"status": "not_ready", "warning": "Updating saved face references to SFace."}
            return detections, {
                "routed_via": "spud_link",
                "loaded_on": "Spud Hub",
                "identity_owner": "This Tater",
                "embedding_model": model,
            }, None
        except Exception:
            if not spud_link_allow_local_fallback("face_id", redis_conn=client):
                raise
            force_local = True
            status = face_id_runtime.status(client, force_local=True)

    if not bool(status.get("enabled")):
        return [], {}, {
            "status": "disabled",
            "warning": "Face ID is unavailable on the Spud Hub and the local fallback is disabled.",
            "people": [],
            "identity_ids": [],
        }
    if not bool(status.get("loaded")):
        return [], {}, {
            "status": "not_ready",
            "warning": "Face ID is enabled but its model is not ready yet.",
            "people": [],
            "identity_ids": [],
        }
    try:
        migration = start_reference_migration(client)
        if migration.get("state") in {"queued", "embedding", "rebuilding"}:
            return [], {}, {"status": "not_ready", "warning": "Updating saved face references to SFace."}
        model = _embedding_model_metadata(redis_client=client)
        detections = [
            _annotate_detection(row, model)
            for row in list(face_id_runtime.analyze_image(image_bytes, client, force_local=force_local) or [])
            if isinstance(row, dict)
        ]
        return detections, {"identity_owner": "This Tater", "embedding_model": model}, None
    except Exception as exc:
        return [], {}, {
            "status": "error",
            "warning": _text(exc) or "Face ID analysis failed.",
            "people": [],
            "identity_ids": [],
        }


def recognize_images(
    image_frames: Iterable[bytes],
    *,
    event_id: str = "",
    seen_at: str = "",
    source: Optional[Dict[str, Any]] = None,
    record: bool = True,
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    frames = [bytes(frame or b"") for frame in image_frames if bytes(frame or b"")]
    frame_detections: List[List[Dict[str, Any]]] = []
    routing: Dict[str, Any] = {}
    failures: List[Dict[str, Any]] = []
    for image_bytes in frames:
        detections, frame_routing, failure = _analyze_face_image(image_bytes, redis_client=client)
        frame_detections.append([row for row in detections if isinstance(row, dict)])
        if frame_routing:
            routing.update(frame_routing)
        if failure is not None:
            failures.append(dict(failure))
    identities_before = identity_rows(client)
    identity_ids: List[str] = []
    if record:
        identities = record_detection_burst(
            frame_detections,
            event_id=_text(event_id) or f"face_event_{uuid.uuid4().hex[:16]}",
            seen_at=seen_at,
            source=source,
            redis_client=client,
        )
        identity_ids = list(
            dict.fromkeys(_text(identity.get("id")) for identity in identities if _text(identity.get("id")))
        )
    else:
        for detections in _burst_detection_tracks(frame_detections, redis_client=client):
            if not detections:
                continue
            model = detections[0].get("embedding_model") if isinstance(detections[0].get("embedding_model"), dict) else {}
            signature = _text(detections[0].get("embedding_model_signature"))
            identity_id, _distance = match_identity_burst(
                identities_before,
                detections,
                threshold=_float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD),
                model_signature=signature,
            )
            if identity_id:
                identity_ids.append(identity_id)
                continue
            for detection in detections:
                embedding = valid_embedding(detection.get("embedding"))
                identity_id, _distance = match_identity(
                    identities_before,
                    embedding,
                    threshold=_float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD),
                    model_signature=signature,
                )
                if identity_id:
                    identity_ids.append(identity_id)
        identity_ids = list(dict.fromkeys(identity_ids))

    recognized = recognized_people(identity_ids, client)
    names = [row["person_name"] for row in recognized]
    faces_detected = sum(len(detections) for detections in frame_detections)
    warning = "; ".join(
        dict.fromkeys(_text(failure.get("warning")) for failure in failures if _text(failure.get("warning")))
    )
    failed_status = _text(failures[0].get("status")) if failures and len(failures) == len(frames) else ""
    return {
        "status": "recognized" if names else ("unrecognized" if faces_detected else (failed_status or "no_faces")),
        "warning": warning,
        "people": names,
        "person_ids": [row["person_id"] for row in recognized],
        "identity_ids": identity_ids,
        "faces_detected": faces_detected,
        "frames_checked": len(frames),
        **routing,
    }


def recognize_image(
    image_bytes: bytes,
    *,
    event_id: str = "",
    seen_at: str = "",
    source: Optional[Dict[str, Any]] = None,
    record: bool = True,
    redis_client: Any = None,
) -> Dict[str, Any]:
    return recognize_images(
        [image_bytes],
        event_id=event_id,
        seen_at=seen_at,
        source=source,
        record=record,
        redis_client=redis_client,
    )


def enroll_person_image(
    image_bytes: bytes,
    *,
    person_id: str,
    source: Optional[Dict[str, Any]] = None,
    redis_client: Any = None,
) -> Dict[str, Any]:
    """Explicitly save one clear face image and link it to an existing Person."""
    client = _client(redis_client)
    wanted_person_id = _text(person_id)
    wanted_person_name = person_name(wanted_person_id, client)
    if not wanted_person_id or not wanted_person_name:
        raise ValueError("Choose an existing Tater Person.")
    if not bytes(image_bytes or b""):
        raise ValueError("Choose a face photo or take one with the camera first.")

    source_payload = dict(source or {})
    source_payload.setdefault("kind", "manual_face_enrollment")
    detections, routing, failure = _analyze_face_image(image_bytes, redis_client=client)
    if failure is not None:
        raise ValueError(_text(failure.get("warning")) or "Tater Face ID did not return a usable result.")
    faces_detected = len(detections)
    if faces_detected < 1:
        raise ValueError("No clear face was found. Try a closer, front-facing photo.")
    if faces_detected > 1:
        raise ValueError("More than one face was found. Use a photo containing only the selected person.")

    detection = detections[0]
    embedding = valid_embedding(detection.get("embedding"))
    model = detection.get("embedding_model") if isinstance(detection.get("embedding_model"), dict) else {}
    identities = identity_rows(client)
    existing_id, _distance = match_identity(
        identities,
        embedding,
        threshold=_float(model.get("match_threshold"), face_id_runtime.MATCH_THRESHOLD),
        model_signature=_text(detection.get("embedding_model_signature")),
    )
    existing_ids = [existing_id] if existing_id else []
    if len(existing_ids) > 1:
        raise ValueError("The photo matched more than one Face ID profile. Use a clearer photo.")
    if existing_ids:
        existing_id = resolve_identity_id(existing_ids[0], client)
        existing = identity_rows(client).get(existing_id) or {}
        existing_person_id = _text(existing.get("person_id"))
        if existing_person_id and existing_person_id != wanted_person_id:
            existing_person_name = person_name(existing_person_id, client) or "another Person"
            raise ValueError(
                f"This face is already linked to {existing_person_name}. "
                "Choose that Person or review the existing face profile first."
            )

    target_identity_id = existing_id
    if not target_identity_id:
        linked_profiles = [
            identity
            for identity in identities.values()
            if _text(identity.get("person_id")) == wanted_person_id
        ]
        if linked_profiles:
            linked_profiles.sort(
                key=lambda identity: (
                    len(trusted_reference_embeddings(identity)),
                    len(observations(identity)),
                    _text(identity.get("last_seen")),
                ),
                reverse=True,
            )
            target_identity_id = _text(linked_profiles[0].get("id"))

    identity = record_detection(
        detection,
        event_id=f"manual_face_enrollment_{uuid.uuid4().hex[:16]}",
        seen_at=_now_iso(),
        source=source_payload,
        matched_identity_id=target_identity_id,
        reference_status=REFERENCE_STATUS_TRUSTED,
        redis_client=client,
    )
    identity = save_profile(
        _text(identity.get("id")),
        person_id=wanted_person_id,
        person_link_supplied=True,
        redis_client=client,
    )
    return {
        "identity": identity,
        "identity_id": _text(identity.get("id")),
        "person_id": wanted_person_id,
        "person_name": wanted_person_name,
        "matched_existing": bool(target_identity_id),
        **routing,
    }


def _people_module() -> Any:
    from tater.identity import people as people

    return people


def person_name(person_id: Any, redis_client: Any = None) -> str:
    wanted = _text(person_id)
    if not wanted:
        return ""
    with contextlib.suppress(Exception):
        store = _people_module().load_store(_client(redis_client))
        for person in store.get("people") or []:
            if _text(person.get("id")) == wanted:
                return _text(person.get("display_name"))
    return ""


def display_name(identity: Dict[str, Any], redis_client: Any = None) -> str:
    return person_name(identity.get("person_id"), redis_client) or _text(identity.get("name") or identity.get("person_name"))


def recognized_people(identity_ids: Iterable[Any], redis_client: Any = None) -> List[Dict[str, Any]]:
    client = _client(redis_client)
    identities = identity_rows(client)
    grouped: Dict[str, Dict[str, Any]] = {}
    for raw_id in identity_ids:
        identity_id = resolve_identity_id(raw_id, client)
        identity = identities.get(identity_id) or {}
        person_id = _text(identity.get("person_id"))
        name = person_name(person_id, client) if person_id else ""
        if not person_id or not name:
            continue
        row = grouped.setdefault(person_id, {"person_id": person_id, "person_name": name, "face_identity_ids": []})
        if identity_id and identity_id not in row["face_identity_ids"]:
            row["face_identity_ids"].append(identity_id)
    return list(grouped.values())


def save_profile(
    identity_id: str,
    *,
    name: str = "",
    person_id: str = "",
    person_link_supplied: bool = True,
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    token = resolve_identity_id(identity_id, client)
    with _identity_lock:
        identity = dict(identity_rows(client).get(token) or {})
        if not identity:
            raise KeyError("Face identity not found.")
        old_person_id = _text(identity.get("person_id"))
        requested_person_id = _text(person_id)
        clean_name = " ".join(_text(name).split())
        if len(clean_name) > 80:
            raise ValueError("Person name must be 80 characters or fewer.")
        people = _people_module()
        if person_link_supplied and requested_person_id:
            linked_name = person_name(requested_person_id, client)
            if not linked_name:
                raise ValueError("Choose an existing Tater Person.")
            people.attach_alias(
                person_id=requested_person_id,
                platform=FACE_ALIAS_PLATFORM,
                external_id=token,
                label=linked_name,
                kind="face_identity",
                redis_client=client,
            )
            if old_person_id and old_person_id != requested_person_id:
                with contextlib.suppress(KeyError):
                    people.detach_alias(
                        person_id=old_person_id,
                        platform=FACE_ALIAS_PLATFORM,
                        external_id=token,
                        redis_client=client,
                    )
            identity.update({"person_id": requested_person_id, "person_name": linked_name, "name": linked_name})
        elif person_link_supplied:
            if old_person_id:
                with contextlib.suppress(KeyError):
                    people.detach_alias(
                        person_id=old_person_id,
                        platform=FACE_ALIAS_PLATFORM,
                        external_id=token,
                        redis_client=client,
                    )
            identity.pop("person_id", None)
            identity.pop("person_name", None)
            identity["name"] = clean_name
        else:
            identity["name"] = clean_name
        identity["updated_at"] = _now_iso()
        return save_identity(identity, client)


def detach_person(person_id: str, redis_client: Any = None) -> int:
    client = _client(redis_client)
    wanted = _text(person_id)
    changed = 0
    for identity in identity_rows(client).values():
        if _text(identity.get("person_id")) != wanted:
            continue
        payload = dict(identity)
        payload.pop("person_id", None)
        payload.pop("person_name", None)
        if _text(payload.get("name")) == person_name(wanted, client):
            payload["name"] = ""
        payload["updated_at"] = _now_iso()
        save_identity(payload, client)
        changed += 1
    return changed


def merge_identities(source_id: str, target_id: str, redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    source_token = resolve_identity_id(source_id, client)
    target_token = resolve_identity_id(target_id, client)
    if not source_token or not target_token or source_token == target_token:
        identity = identity_rows(client).get(target_token or source_token)
        if not identity:
            raise KeyError("Face identity not found.")
        return identity
    with _identity_lock:
        identities = identity_rows(client)
        source = dict(identities.get(source_token) or {})
        target = dict(identities.get(target_token) or {})
        if not source or not target:
            raise KeyError("Face identity not found.")
        source_person_id = _text(source.get("person_id"))
        if not _text(target.get("person_id")) and source_person_id:
            target["person_id"] = source_person_id
            target["person_name"] = person_name(source_person_id, client)
            target["name"] = target["person_name"]
        target_observations = observations(target)
        source_observations = observations(source)
        target = rebuild_identity(target, [*target_observations, *source_observations], keep_name=True)
        target["observation_count"] = _int(target.get("observation_count"), 0, minimum=0)
        target["merged_identity_ids"] = list(
            dict.fromkeys(
                value
                for value in [*(target.get("merged_identity_ids") or []), source_token, *(source.get("merged_identity_ids") or [])]
                if _text(value)
            )
        )
        if not display_name(target, client) and display_name(source, client):
            target["name"] = display_name(source, client)
        saved = save_identity(target, client)
        _set_identity_alias(client, source_token, target_token)
        _delete_identity_row(source_token, client)
        event_ids = {_text(row.get("event_id")) for row in [*target_observations, *source_observations] if _text(row.get("event_id"))}
        for event_id in event_ids:
            current = _event_identity_ids(client, event_id)
            _save_event_identity_ids(client, event_id, [target_token if value == source_token else value for value in current] or [target_token])
    people = _people_module()
    source_person_id = _text(source.get("person_id"))
    if source_person_id:
        with contextlib.suppress(KeyError):
            people.detach_alias(person_id=source_person_id, platform=FACE_ALIAS_PLATFORM, external_id=source_token, redis_client=client)
    if _text(saved.get("person_id")):
        people.attach_alias(
            person_id=_text(saved.get("person_id")),
            platform=FACE_ALIAS_PLATFORM,
            external_id=target_token,
            label=display_name(saved, client),
            kind="face_identity",
            redis_client=client,
        )
    return saved


def move_observations(
    source_id: str,
    observation_ids: Iterable[Any],
    *,
    target_id: str = "",
    create_unknown: bool = False,
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    source_token = resolve_identity_id(source_id, client)
    selected_ids = {_text(value) for value in observation_ids if _text(value)}
    if not selected_ids:
        raise ValueError("Select at least one face image to move.")
    with _identity_lock:
        identities = identity_rows(client)
        source = dict(identities.get(source_token) or {})
        if not source:
            raise KeyError("Face identity not found.")
        source_rows = observations(source)
        selected = [row for row in source_rows if _text(row.get("id")) in selected_ids]
        remaining = [row for row in source_rows if _text(row.get("id")) not in selected_ids]
        if len(selected) != len(selected_ids):
            raise ValueError("One or more selected face images are no longer available.")
        target_token = resolve_identity_id(target_id, client)
        if create_unknown or not target_token:
            target_token = f"face_{uuid.uuid4().hex[:16]}"
            target = {"id": target_token, "name": "", "created_at": _now_iso()}
        else:
            if target_token == source_token:
                raise ValueError("Choose a different person for the selected images.")
            target = dict(identities.get(target_token) or {})
            if not target:
                raise KeyError("Destination person not found.")
        destination_is_linked = bool(
            _text(target.get("person_id"))
            or _text(target.get("person_name"))
            or _text(target.get("name"))
        )
        selected_status = REFERENCE_STATUS_TRUSTED if destination_is_linked else REFERENCE_STATUS_PROVISIONAL
        selected = [
            {**row, "reference_status": selected_status}
            for row in selected
        ]
        target = rebuild_identity(target, [*observations(target), *selected], keep_name=True)
        target = save_identity(target, client)
        source_removed = not remaining
        if source_removed:
            _set_identity_alias(client, source_token, DELETED_IDENTITY)
            _delete_identity_row(source_token, client)
        else:
            source = save_identity(rebuild_identity(source, remaining, keep_name=True), client)
        selected_events = {_text(row.get("event_id")) for row in selected if _text(row.get("event_id"))}
        remaining_events = {_text(row.get("event_id")) for row in remaining if _text(row.get("event_id"))}
        for event_id in selected_events:
            current = [value for value in _event_identity_ids(client, event_id) if value != source_token]
            if event_id in remaining_events:
                current.append(source_token)
            current.append(target_token)
            _save_event_identity_ids(client, event_id, current)
    if source_removed and _text(source.get("person_id")):
        with contextlib.suppress(KeyError):
            _people_module().detach_alias(
                person_id=_text(source.get("person_id")),
                platform=FACE_ALIAS_PLATFORM,
                external_id=source_token,
                redis_client=client,
            )
    return {"source": {} if source_removed else source, "target": target, "source_removed": source_removed, "moved": len(selected)}


def set_observation_trust(
    identity_id: str,
    observation_ids: Iterable[Any],
    *,
    trusted: bool,
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    token = resolve_identity_id(identity_id, client)
    selected_ids = {_text(value) for value in observation_ids if _text(value)}
    if not selected_ids:
        raise ValueError("Select at least one face image to update.")
    with _identity_lock:
        identity = dict(identity_rows(client).get(token) or {})
        if not identity:
            raise KeyError("Face identity not found.")
        current = observations(identity)
        available_ids = {_text(row.get("id")) for row in current}
        if not selected_ids.issubset(available_ids):
            raise ValueError("One or more selected face images are no longer available.")
        status = REFERENCE_STATUS_TRUSTED if trusted else REFERENCE_STATUS_PROVISIONAL
        updated = [
            {**row, "reference_status": status}
            if _text(row.get("id")) in selected_ids
            else row
            for row in current
        ]
        identity = save_identity(rebuild_identity(identity, updated, keep_name=True), client)
    return {"identity": identity, "updated": len(selected_ids), "reference_status": status}


def remove_observations(identity_id: str, observation_ids: Iterable[Any], redis_client: Any = None) -> Dict[str, Any]:
    client = _client(redis_client)
    token = resolve_identity_id(identity_id, client)
    selected_ids = {_text(value) for value in observation_ids if _text(value)}
    if not selected_ids:
        raise ValueError("Select at least one face image to remove.")
    with _identity_lock:
        identity = dict(identity_rows(client).get(token) or {})
        if not identity:
            raise KeyError("Face identity not found.")
        current = observations(identity)
        selected = [row for row in current if _text(row.get("id")) in selected_ids]
        remaining = [row for row in current if _text(row.get("id")) not in selected_ids]
        if len(selected) != len(selected_ids):
            raise ValueError("One or more selected face images are no longer available.")
        identity = save_identity(rebuild_identity(identity, remaining, keep_name=True), client)
        selected_events = {_text(row.get("event_id")) for row in selected if _text(row.get("event_id"))}
        remaining_events = {_text(row.get("event_id")) for row in remaining if _text(row.get("event_id"))}
        for event_id in selected_events - remaining_events:
            _save_event_identity_ids(client, event_id, [value for value in _event_identity_ids(client, event_id) if value != token])
    return {"identity": identity, "removed": len(selected)}


def delete_identity(identity_id: str, redis_client: Any = None) -> bool:
    client = _client(redis_client)
    token = resolve_identity_id(identity_id, client)
    identity = identity_rows(client).get(token) or {}
    if not token or not identity:
        return False
    if _text(identity.get("person_id")):
        with contextlib.suppress(KeyError):
            _people_module().detach_alias(
                person_id=_text(identity.get("person_id")),
                platform=FACE_ALIAS_PLATFORM,
                external_id=token,
                redis_client=client,
            )
    for event_id in {_text(row.get("event_id")) for row in observations(identity) if _text(row.get("event_id"))}:
        _save_event_identity_ids(client, event_id, [value for value in _event_identity_ids(client, event_id) if value != token])
    _set_identity_alias(client, token, DELETED_IDENTITY)
    return _delete_identity_row(token, client)


def _ui_observation_row(observation: Dict[str, Any]) -> Dict[str, Any]:
    face_b64 = _text(observation.get("face_b64"))
    content_type = _text(observation.get("face_content_type")) or "image/jpeg"
    status = observation_reference_status(observation)
    return {
        "id": _text(observation.get("id")),
        "image_src": f"data:{content_type};base64,{face_b64}" if face_b64 else "",
        "seen_at": _text(observation.get("seen_at")),
        "event_id": _text(observation.get("event_id")),
        "source": observation.get("source") if isinstance(observation.get("source"), dict) else {},
        "reference_status": status,
        "trusted": status == REFERENCE_STATUS_TRUSTED,
    }


def ui_gallery(
    identity_id: str,
    *,
    offset: int = 0,
    limit: int = 48,
    status: str = "all",
    redis_client: Any = None,
) -> Dict[str, Any]:
    client = _client(redis_client)
    token = resolve_identity_id(identity_id, client)
    identity = identity_rows(client).get(token) or {}
    if not identity:
        raise KeyError("Face identity not found.")
    rows = [
        row
        for row in observations(identity)
        if _text(row.get("id")) and _text(row.get("face_b64"))
    ]
    status_counts = {
        reference_status: sum(
            1 for row in rows if observation_reference_status(row) == reference_status
        )
        for reference_status in sorted(REFERENCE_STATUSES)
    }
    wanted_status = _text(status).lower() or "all"
    if wanted_status != "all" and wanted_status not in REFERENCE_STATUSES:
        raise ValueError("Face image status must be all, trusted, provisional, or unreviewed.")
    filtered = (
        rows
        if wanted_status == "all"
        else [row for row in rows if observation_reference_status(row) == wanted_status]
    )
    start = _int(offset, 0, minimum=0)
    page_size = min(100, max(1, _int(limit, 48, minimum=1)))
    page = filtered[start:start + page_size]
    return {
        "identity_id": token,
        "status": wanted_status,
        "offset": start,
        "limit": page_size,
        "total": len(filtered),
        "all_total": len(rows),
        "has_more": start + len(page) < len(filtered),
        "status_counts": status_counts,
        "observations": [_ui_observation_row(row) for row in page],
    }


def ui_rows(redis_client: Any = None, *, include_gallery: bool = True) -> List[Dict[str, Any]]:
    client = _client(redis_client)
    rows: List[Dict[str, Any]] = []
    for identity in identity_rows(client).values():
        identity_id = _text(identity.get("id"))
        name = display_name(identity, client)
        gallery_rows = [
            observation
            for observation in observations(identity)
            if _text(observation.get("id")) and _text(observation.get("face_b64"))
        ]
        gallery = [_ui_observation_row(observation) for observation in gallery_rows] if include_gallery else []
        status_counts = {
            status: sum(1 for observation in gallery_rows if observation_reference_status(observation) == status)
            for status in sorted(REFERENCE_STATUSES)
        }
        hero_b64 = _text(identity.get("face_b64"))
        hero_type = _text(identity.get("face_content_type")) or "image/jpeg"
        fallback_image = _text(_ui_observation_row(gallery_rows[0]).get("image_src")) if gallery_rows else ""
        rows.append(
            {
                "id": identity_id,
                "name": name,
                "local_name": _text(identity.get("name")),
                "person_id": _text(identity.get("person_id")),
                "person_name": person_name(identity.get("person_id"), client),
                "linked": bool(_text(identity.get("person_id"))),
                "image_src": f"data:{hero_type};base64,{hero_b64}" if hero_b64 else fallback_image,
                "last_seen": _text(identity.get("last_seen")),
                "first_seen": _text(identity.get("first_seen")),
                "event_count": _int(identity.get("event_count"), 0, minimum=0),
                "capture_count": len(gallery_rows),
                "trusted_count": status_counts[REFERENCE_STATUS_TRUSTED],
                "provisional_count": status_counts[REFERENCE_STATUS_PROVISIONAL],
                "unreviewed_count": status_counts[REFERENCE_STATUS_UNREVIEWED],
                "review_required": bool(_text(identity.get("person_id"))) and (
                    status_counts[REFERENCE_STATUS_PROVISIONAL] > 0
                    or status_counts[REFERENCE_STATUS_UNREVIEWED] > 0
                ),
                **({"gallery": gallery} if include_gallery else {}),
            }
        )
    rows.sort(key=lambda row: (0 if row["linked"] else 1, _text(row.get("name")).casefold(), _text(row.get("last_seen"))), reverse=False)
    return rows


def service_status(redis_client: Any = None) -> Dict[str, Any]:
    runtime = runtime_status(redis_client)
    migration = model_switch_status(redis_client)
    if runtime.get("enabled") and runtime.get("loaded"):
        migration = start_reference_migration(_client(redis_client))
    rows = identity_rows(redis_client)
    return {
        **runtime,
        "model_switch": migration,
        "identity_count": len(rows),
        "known_identity_count": len([row for row in rows.values() if display_name(row, redis_client)]),
        "storage_key": SHARED_IDENTITIES_KEY,
    }
