"""Bounded PCM capture transport for native satellites.

TWA1 carries Atom Echo clips in one message. TWA2 sends the verification tail
first, then idle-only trainer chunks. TWA3 also carries explicit verification
and trainer ranges, preserving detector-anchored clips inside longer recordings.
"""
from __future__ import annotations

import json
import math
import struct
import time
from urllib.parse import urlsplit, urlunsplit

MAGIC = b"TWA1"
HEADER = struct.Struct("<4sBBHIIII")
VERIFY, ENFORCE, CAPTURE_WAKE, CAPTURE_CLOSE = 2, 1, 4, 8
MAX_SAMPLES = 24000
CHUNK_HEADER = struct.Struct("<4sBBHIIIIII")
BEGIN, DATA, END, CANCEL = 1, 2, 3, 4
MAX_NATIVE_SAMPLES = 48000
MAX_RANGE_SAMPLES = 128000  # eight seconds; Echo agreement can extend a recording
MAX_CHUNK_BYTES = 1024
MAX_ASSEMBLY_AGE = 90.0


def _validate_metadata(meta: dict, samples: int, *, minimum_window: int = 1) -> None:
    if not isinstance(meta, dict):
        raise ValueError("Wake audio metadata must be an object")
    for key, limit in (("source_device", 128), ("wake_word", 128), ("detection_profile", 64), ("probability_history", 256)):
        if not isinstance(meta.get(key, ""), str) or len(meta.get(key, "")) > limit:
            raise ValueError(f"Invalid wake audio {key}")
    for key in ("max_probability", "average_probability", "probability_cutoff", "peak_probability_cutoff", "rise_score"):
        value = meta.get(key, 0.0)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not -1 <= value <= 1:
            raise ValueError(f"Invalid wake audio {key}")
    for key in ("active_windows", "min_active_windows"):
        if type(meta.get(key, 0)) is not int or not 0 <= meta.get(key, 0) <= 255:
            raise ValueError(f"Invalid wake audio {key}")
    window = meta.get("verification_samples", samples)
    if type(window) is not int or not minimum_window <= window <= samples:
        raise ValueError("Invalid verification window")


def _packet(request_id: int, flags: int, samples: int, window: int, meta: dict, pcm: bytes, version: int) -> dict:
    return {"request_id": request_id, "flags": flags, "sample_count": samples,
            "verification_samples": window, "metadata": meta, "pcm": pcm,
            "streaming_version": version, "verify": bool(flags & VERIFY), "enforce": bool(flags & ENFORCE),
            "capture_event": "wake_detected" if flags & CAPTURE_WAKE else "close_miss" if flags & CAPTURE_CLOSE else ""}


def parse_packet(data: bytes) -> dict:
    if len(data) < HEADER.size:
        raise ValueError("Wake audio header is truncated")
    magic, version, codec, flags, request_id, rate, samples, meta_size = HEADER.unpack_from(data)
    if magic != MAGIC or version != 1 or codec != 1 or rate != 16000:
        raise ValueError("Unsupported wake audio format")
    if not request_id or flags & ~15 or not flags & (VERIFY | CAPTURE_WAKE | CAPTURE_CLOSE):
        raise ValueError("Invalid wake audio flags or ID")
    if (flags & CAPTURE_WAKE and flags & CAPTURE_CLOSE) or (flags & ENFORCE and not flags & VERIFY):
        raise ValueError("Conflicting wake audio flags")
    if not 1 <= samples <= MAX_SAMPLES or not 2 <= meta_size <= 1024:
        raise ValueError("Wake audio exceeds its bounds")
    offset = HEADER.size + meta_size
    if len(data) != offset + samples * 2:
        raise ValueError("Wake audio size mismatch")
    try:
        meta = json.loads(data[HEADER.size:offset].decode("utf-8"))
    except (UnicodeError, ValueError) as exc:
        raise ValueError("Invalid wake audio metadata") from exc
    _validate_metadata(meta, samples)
    window = meta.get("verification_samples", samples)
    return _packet(request_id, flags, samples, window, meta, data[offset:], 1)


class ChunkError(ValueError):
    def __init__(self, message: str, *, verification_failed: bool):
        super().__init__(message)
        self.verification_failed = verification_failed


class ChunkAssembler:
    """Two bounded recordings per connection; verification tail arrives first.

    Every TWA2 chunk is a complete WebSocket message, so live microphone audio
    can run between chunks. END is separate from DATA: even when the STT window
    covers the whole recording, trainer forwarding waits for the idle-only END.
    """

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.jobs: dict[int, dict] = {}
        self.recent: dict[int, tuple[float, bool]] = {}

    def _finish(self, request_id: int) -> None:
        previous = self.jobs.pop(request_id, None)
        needs_verification = bool(previous["flags"] & VERIFY and not previous["verified"]) if previous else self.recent.get(request_id, (0.0, True))[1]
        self.recent[request_id] = (self.clock(), needs_verification)
        while len(self.recent) > 32:
            self.recent.pop(next(iter(self.recent)))

    def expire(self) -> list[int]:
        now = self.clock()
        expired = [key for key, job in self.jobs.items() if now - job["created"] >= MAX_ASSEMBLY_AGE]
        for key in expired:
            self._finish(key)
        self.recent = {key: record for key, record in self.recent.items() if now - record[0] < MAX_ASSEMBLY_AGE}
        return expired

    def feed(self, data: bytes) -> dict:
        self.expire()
        request_id = int.from_bytes(data[8:12], "little") if len(data) >= 12 else 0
        previous = self.jobs.get(request_id)
        try:
            return self._feed(data)
        except ValueError as exc:
            # Once the STT slice has been dispatched, a bad optional trainer
            # chunk must not inject a fail-open result into that STT check.
            verification_failed = (bool(previous["flags"] & VERIFY and not previous["verified"])
                if previous is not None else self.recent.get(request_id, (0.0, True))[1])
            if request_id in self.jobs:
                self._finish(request_id)
            raise ChunkError(str(exc), verification_failed=verification_failed) from exc

    def _feed(self, data: bytes) -> dict:
        if len(data) < CHUNK_HEADER.size:
            raise ValueError("Wake audio chunk header is truncated")
        if len(data) > CHUNK_HEADER.size + MAX_CHUNK_BYTES:
            raise ValueError("Wake audio chunk exceeds its bound")
        magic, version, kind, flags, request_id, rate, samples, window, offset, meta_size = CHUNK_HEADER.unpack_from(data)
        if (magic, version) not in {(b"TWA2", 2), (b"TWA3", 3)} or kind not in {BEGIN, DATA, END, CANCEL} or not request_id or rate != 16000:
            raise ValueError("Unsupported wake audio chunk")
        if flags & ~15 or not flags & (VERIFY | CAPTURE_WAKE | CAPTURE_CLOSE) or (flags & CAPTURE_WAKE and flags & CAPTURE_CLOSE) or (flags & ENFORCE and not flags & VERIFY):
            raise ValueError("Invalid wake audio chunk flags")
        if not 1 <= samples <= (MAX_RANGE_SAMPLES if version == 3 else MAX_NATIVE_SAMPLES) or not 0 <= window <= min(samples, 32000) or bool(window) != bool(flags & VERIFY):
            raise ValueError("Invalid wake audio chunk window")
        body = data[CHUNK_HEADER.size:]
        if kind == CANCEL:
            if body or offset or meta_size:
                raise ValueError("Invalid wake audio cancellation")
            self._finish(request_id)
            return {}
        if kind == BEGIN:
            if request_id in self.jobs or request_id in self.recent or len(self.jobs) >= 2:
                raise ValueError("Wake audio recording is duplicated or busy")
            if offset or not 2 <= meta_size <= 1024 or len(body) != meta_size:
                raise ValueError("Invalid wake audio chunk metadata size")
            try:
                meta = json.loads(body.decode("utf-8"))
            except (ValueError, UnicodeError) as exc:
                raise ValueError("Invalid wake audio chunk metadata") from exc
            _validate_metadata(meta, samples, minimum_window=0)
            if meta.get("verification_samples") != window:
                raise ValueError("Wake audio metadata window mismatch")
            start = meta.get("verification_offset", samples - window) if version == 3 else samples - window
            capture_start = meta.get("capture_offset", 0) if version == 3 else 0
            capture_count = meta.get("capture_samples", samples) if version == 3 else samples
            if type(start) is not int or not 0 <= start <= samples - window:
                raise ValueError("Invalid verification offset")
            if type(capture_start) is not int or type(capture_count) is not int or not 0 <= capture_start < samples or not 1 <= capture_count <= samples - capture_start:
                raise ValueError("Invalid trainer range")
            self.jobs[request_id] = {"version": version, "start": start, "capture_start": capture_start, "capture_count": capture_count, "suffix": 0, "flags": flags, "samples": samples, "window": window,
                "meta": meta, "pcm": bytearray(samples * 2), "created": self.clock(),
                "tail": 0, "prefix": 0, "verified": False}
            return {}
        job = self.jobs.get(request_id)
        if not job or (version, flags, samples, window) != (job["version"], job["flags"], job["samples"], job["window"]):
            raise ValueError("Wake audio chunk has no matching recording")
        if meta_size:
            raise ValueError("Unexpected wake audio chunk metadata")
        if kind == END:
            if body or offset or job["tail"] + job["prefix"] + job["suffix"] != samples or not flags & (CAPTURE_WAKE | CAPTURE_CLOSE):
                raise ValueError("Wake audio recording is incomplete")
            capture_start = job["capture_start"] * 2
            capture_end = capture_start + job["capture_count"] * 2
            result = _packet(request_id, flags & ~VERIFY & ~ENFORCE, job["capture_count"], window, job["meta"], bytes(job["pcm"][capture_start:capture_end]), version)
            self._finish(request_id)
            return {"capture": result}
        if not body or len(body) > MAX_CHUNK_BYTES or len(body) % 2:
            raise ValueError("Invalid wake audio PCM chunk size")
        count = len(body) // 2
        tail = bool(window and job["tail"] < window)
        phase = "tail" if tail else "prefix" if job["prefix"] < job["start"] else "suffix"
        expected = job["start"] + job["tail"] if tail else job["prefix"] if phase == "prefix" else job["start"] + window + job["suffix"]
        remaining = window - job["tail"] if tail else job["start"] - job["prefix"] if phase == "prefix" else samples - job["start"] - window - job["suffix"]
        if offset != expected or count > remaining:
            raise ValueError("Wake audio chunk is out of order")
        job["pcm"][offset * 2:(offset + count) * 2] = body
        job[phase] += count
        if tail and job["tail"] == window and not job["verified"]:
            job["verified"] = True
            # Only the STT slice is materialized; the full trainer recording
            # stays in this one bounded assembly until its idle-only END.
            packet = _packet(request_id, flags & (VERIFY | ENFORCE), window, window,
                             job["meta"], bytes(job["pcm"][job["start"] * 2:(job["start"] + window) * 2]), version)
            if not flags & (CAPTURE_WAKE | CAPTURE_CLOSE):
                self._finish(request_id)
            return {"verify": verifier_packet(packet)}
        return {}


def verifier_packet(packet: dict) -> bytes:
    samples = packet["verification_samples"]
    return struct.pack("<4sBBHIII", b"TWV1", 1, 1, int(packet["enforce"]),
                       packet["request_id"], 16000, samples) + packet["pcm"][-samples * 2:]


def capture_request(packet: dict, trainer_url: str, *, source_device: str = "", fallback_host: str = "127.0.0.1") -> tuple[str, dict, bytes]:
    url = urlsplit(str(trainer_url or "").strip())
    if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError("Trainer URL must be a plain HTTP or HTTPS address")
    if url.hostname.lower() == "trainer.local":
        host = f"[{fallback_host}]" if ":" in fallback_host else fallback_host
        url = url._replace(netloc=f"{host}:{url.port or 8789}")
    path = url.path.rstrip("/")
    if not path.endswith("/api/upload_captured_audio_raw"):
        path += "/api/upload_captured_audio_raw"
    target = urlunsplit(url._replace(path=path))
    meta = packet["metadata"]
    def header(value: object) -> str:
        return str(value).replace("\r", " ").replace("\n", " ").encode("ascii", "backslashreplace").decode("ascii")
    def cutoff(key: str) -> str:
        return str(max(0, min(255, int(float(meta.get(key, 0)) * 255))))
    headers = {"Content-Type": "application/octet-stream", "X-Audio-Format": "pcm_s16le",
               "X-Sample-Rate": "16000", "X-Original-Name": "native_wake_capture.raw",
               "X-Source-Device": header(source_device or meta.get("source_device", "")),
               "X-Wake-Word": header(meta.get("wake_word", "")), "X-Event-Type": packet["capture_event"],
               "X-Blocked-By-Vad": "false", "X-Probability-Cutoff": cutoff("probability_cutoff"),
               "X-Peak-Probability-Cutoff": cutoff("peak_probability_cutoff"),
               "X-Notes": "Tater Atom Echo streamed capture" if packet.get("streaming_version", 1) == 1 else "Tater native streamed capture"}
    for key in ("max_probability", "average_probability", "rise_score", "active_windows", "min_active_windows", "detection_profile", "probability_history"):
        headers["X-" + key.replace("_", "-").title()] = header(meta.get(key, ""))
    return target, headers, packet["pcm"]
