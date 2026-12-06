"""Opt-in speaker-conditioned endpointing and STT for mono satellite audio."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import threading
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from types import ModuleType
from typing import Any, Callable

from runtime_executors import run_speech

logger = logging.getLogger("voice_core")

ENDPOINT_SETTING = "VOICE_SPEAKER_FOCUS_ENDPOINTING"
EXTRACT_SETTING = "VOICE_SPEAKER_FOCUS_EXTRACTION"
TARGET_SETTING = "VOICE_SPEAKER_FOCUS_TARGET"
DEFAULT_ENABLED = True
MODEL_DIRECTORY = "speaker-focus-research"
MODEL_REVISION = "b5d2c532a322c4a3a851b9fbe1db4854cf201d3d"
_MODEL_SHA256 = {
    "config.json": "e3510077fd3898a3974b29daa0abd037e7b10749400360297ccbf8762e5f803f",
    "enroll.onnx": "221dfa6d435d7ec996013a5f3110c6c8e9f59e02bbb7d6831331b36c4ded6029",
    "step.onnx": "c5c820d8ae51474adca5bbee32e0a6a3f567987af5e0d2f7a4a88125e534d02c",
    "onnx_stream.py": "7006fc06cf3a0a376d59fcfd2ab6ebba8aeae3539541982184c2f15896dce481",
}
PCM_BYTES_PER_SECOND = 32000
VOICEPRINT_DIMENSIONS = 256
CONFIRMATION_THRESHOLD = 0.65
BEST_MATCH_CONFIRMATION_THRESHOLD = 0.55
CONFIRMATION_BYTES = int(1.8 * PCM_BYTES_PER_SECOND)
CONFIRMATION_STEP_BYTES = PCM_BYTES_PER_SECOND // 2
MIN_CONFIRMATION_BYTES = int(1.15 * PCM_BYTES_PER_SECOND)
MIN_ACTIVE_FRAMES = 20
MAX_CONFIRMATIONS = 3
MAX_TURN_BYTES = 20 * PCM_BYTES_PER_SECOND
MIN_BATCH_BYTES = int(0.16 * PCM_BYTES_PER_SECOND)
MAX_ENDPOINT_LAG_BYTES = int(0.25 * PCM_BYTES_PER_SECOND)
FRAME_BYTES = int(0.02 * PCM_BYTES_PER_SECOND)
MIN_WAKE_REFERENCE_BYTES = int(0.70 * PCM_BYTES_PER_SECOND)
MAX_WAKE_REFERENCE_BYTES = int(2.4 * PCM_BYTES_PER_SECOND)
COMMAND_PROBE_BYTES = int(2.8 * PCM_BYTES_PER_SECOND)
COMMAND_SELECTION_LIMIT_S = 2.5


def model_installed(directory: Path) -> bool:
    return all((directory / name).is_file() for name in _MODEL_SHA256)


@lru_cache(maxsize=1)
def _isolator_runtime(directory: Path) -> Any:
    """Load exactly the locally provisioned research runtime and weights."""
    for name, digest in _MODEL_SHA256.items():
        with (directory / name).open("rb") as file:
            if hashlib.file_digest(file, "sha256").hexdigest() != digest:
                raise RuntimeError(f"Unexpected speaker focus file: {name}")
    runtime_path = directory / "onnx_stream.py"
    source = runtime_path.read_bytes()
    if hashlib.sha256(source).hexdigest() != _MODEL_SHA256[runtime_path.name]:
        raise RuntimeError("Speaker focus runtime changed while loading.")
    module = ModuleType("_tater_speaker_focus_isolator")
    module.__file__ = str(runtime_path)
    exec(compile(source, str(runtime_path), "exec"), vars(module))
    return module


_LAST_TURN: dict[str, Any] = {}
_LAST_TURN_LOCK = threading.Lock()


def last_turn() -> dict[str, Any]:
    with _LAST_TURN_LOCK:
        return dict(_LAST_TURN)


def record_turn(
    *, satellite: str, reason: str, ended: bool, extracted: bool, score: float | None,
    speaker_name: str = "", selection_source: str = "", wake_score: float | None = None,
) -> None:
    result = {
        "satellite": satellite, "reason": reason, "ended": ended, "extracted": extracted,
        "score": score, "speaker_name": speaker_name, "selection_source": selection_source,
        "wake_score": wake_score, "updated_ts": time.time(),
    }
    with _LAST_TURN_LOCK:
        _LAST_TURN.update(result)


def normalize_voiceprint(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("revision") != MODEL_REVISION:
        return {}
    embedding = value.get("embedding")
    if not isinstance(embedding, list) or len(embedding) != VOICEPRINT_DIMENSIONS:
        return {}
    try:
        vector = [float(item) for item in embedding]
        floor = float(value.get("floor"))
    except (ValueError, TypeError, OverflowError):
        return {}
    if not all(math.isfinite(item) for item in vector) or not any(vector) or not 32.0 <= floor <= 96.0:
        return {}
    return {"revision": MODEL_REVISION, "embedding": vector, "floor": floor}


def _new_stream(directory: Path) -> Any:
    return _isolator_runtime(directory).OnnxStream(directory, live_enroll=False, max_frames=16)


def capture_voiceprint(directory: Path, waveform: Any) -> dict[str, Any]:
    import numpy as np

    samples = np.asarray(waveform, dtype=np.float32).reshape(-1)
    # Ignore quiet padding and bound work on a long enrollment turn.
    activity = np.flatnonzero(np.abs(samples) >= 0.008)
    if not len(activity):
        raise ValueError("The enrollment sample had no clear speech.")
    clip = samples[max(0, activity[0] - 160):activity[-1] + 161][:8 * 16000]
    if len(clip) < 16000 or not np.isfinite(clip).all():
        raise ValueError("The enrollment sample needs at least a second of clear speech.")
    floor = min(96.0, max(32.0, float(np.sqrt(np.mean(clip ** 2))) * 32768.0 * 0.09))
    embedding = _new_stream(directory).embed(clip).reshape(-1).tolist()
    result = normalize_voiceprint({"revision": MODEL_REVISION, "embedding": embedding, "floor": floor})
    if not result:
        raise RuntimeError("The extractor returned an invalid enrollment voiceprint.")
    return result


class _IsolationStream:
    def __init__(self, directory: Path, voiceprint: dict[str, Any]) -> None:
        import numpy as np

        self.stream = _new_stream(directory)
        # A fixed, precomputed embedding selects the target before streaming.
        # live_enroll=False keeps the extractor from adopting the loudest voice.
        self.stream.emb = np.asarray(voiceprint["embedding"], dtype=np.float32)[None, :]
        self.left_pad = self.stream.delay
        self.floor = voiceprint["floor"]

    def push(self, pcm: bytes, *, finish: bool = False) -> bytes:
        import numpy as np

        samples = np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768.0
        if finish:
            samples = np.pad(samples, (0, self.stream.delay + self.stream.hop))
        output = self.stream.push(samples)
        skip = min(self.left_pad, len(output))
        self.left_pad -= skip
        audio = output[skip:]
        if not np.isfinite(audio).all():
            raise RuntimeError("Speaker extraction returned invalid samples.")
        return np.rint(np.clip(audio * 32768.0, -32768, 32767)).astype("<i2").tobytes()


def _open_stream(directory: Path, voiceprint: dict[str, Any], audio: bytes) -> tuple[_IsolationStream, bytes]:
    stream = _IsolationStream(directory, voiceprint)
    return stream, stream.push(audio)


def _active_frames(pcm: bytes | bytearray, floor: float) -> Any:
    import numpy as np

    size = len(pcm) - len(pcm) % FRAME_BYTES
    samples = np.frombuffer(pcm, dtype="<i2", count=size // 2).astype(np.float32)
    frames = samples.reshape(-1, FRAME_BYTES // 2)
    return np.mean(frames * frames, axis=1) >= floor * floor


@dataclass(frozen=True)
class FocusVoice:
    name: str
    voiceprint: dict[str, Any]
    confirm: Callable[[bytes], tuple[bool, float | None]]


@dataclass(frozen=True)
class _FocusSelection:
    voice: FocusVoice | None = None
    score: float | None = None
    stream: _IsolationStream | None = None
    output: bytes = b""
    first_voice: int | None = None
    reason: str = ""


def _pick_from_wake(
    voices: dict[str, FocusVoice],
    match: Callable[[bytes], tuple[str, float | None]],
    audio: bytes,
) -> _FocusSelection:
    active = _active_frames(audio, 64.0).nonzero()[0]
    if len(active) < MIN_ACTIVE_FRAMES:
        return _FocusSelection()
    start = max(0, (int(active[0]) - 2) * FRAME_BYTES)
    end = (int(active[-1]) + 3) * FRAME_BYTES
    clip = audio[start:end]
    if len(clip) < MIN_WAKE_REFERENCE_BYTES:
        return _FocusSelection()
    profile, score = match(clip)
    return _FocusSelection(voices.get(profile), score=score)


def _pick_from_command(
    directory: Path, voices: dict[str, FocusVoice], audio: bytes, margin: float,
) -> _FocusSelection:
    """Compare short, separately extracted candidate voices before locking a turn."""
    deadline = time.monotonic() + COMMAND_SELECTION_LIMIT_S
    choices: list[_FocusSelection] = []
    for voice in voices.values():
        if time.monotonic() >= deadline:
            return _FocusSelection(reason="selection_timeout")
        stream, output = _open_stream(directory, voice.voiceprint, audio)
        active = _active_frames(output, voice.voiceprint["floor"]).nonzero()[0]
        if len(active) < MIN_ACTIVE_FRAMES:
            continue
        first_voice = int(active[0]) * FRAME_BYTES
        # Give a short extra window when the first filtered frames still contain
        # background speech, as at the beginning of a turn with the TV on.
        for offset in (0, CONFIRMATION_STEP_BYTES):
            start = first_voice + offset
            probe = output[start:start + CONFIRMATION_BYTES]
            if len(probe) < MIN_CONFIRMATION_BYTES or _active_frames(probe, voice.voiceprint["floor"]).sum() < MIN_ACTIVE_FRAMES:
                continue
            if time.monotonic() >= deadline:
                return _FocusSelection(reason="selection_timeout")
            accepted, score = voice.confirm(probe)
            if score is None:
                # A busy identity engine leaves this candidate unevaluated.
                return _FocusSelection(reason="selection_timeout")
            if accepted:
                choices.append(_FocusSelection(voice, score, stream, output, first_voice))
                break

    if not choices:
        return _FocusSelection(reason="voice_unconfirmed")
    choices.sort(key=lambda candidate: candidate.score, reverse=True)
    best = choices[0]
    if len(choices) > 1 and best.score - choices[1].score < margin:
        return _FocusSelection(score=best.score, reason="ambiguous_voice")
    return best


class SpeakerFocusTurn:
    """Isolate an enrolled voice and verify isolated speech before using it."""

    def __init__(
        self, directory: Path, voiceprint: dict[str, Any] | None,
        confirm_voice: Callable[[bytes], tuple[bool, float | None]] | None,
        *, endpoint: bool, extract: bool, speaker_name: str = "",
        voices: dict[str, FocusVoice] | None = None,
        wake_match: Callable[[bytes], tuple[str, float | None]] | None = None,
        selection_margin: float = 0.05,
    ) -> None:
        self.directory = directory
        self.voiceprint = voiceprint
        self.confirm_voice = confirm_voice
        self.speaker_name = speaker_name
        self.voices = voices or {}
        self.selection_margin = selection_margin
        self.selection_task: asyncio.Task | None = None
        self.selection_source = ""
        self.wake_match = wake_match
        self.wake_pending = wake_match is not None
        self.wake_audio = bytearray()
        self.wake_score: float | None = None
        self.endpoint = endpoint
        self.extract = extract
        self.scheduled = 0
        self.stream: _IsolationStream | None = None
        self.task: asyncio.Task | None = None
        self.confirmation_task: asyncio.Task | None = None
        self.output = bytearray()
        self.first_voice: int | None = None
        self.checks = 0
        self.confirmed = False
        self.score: float | None = None
        self.reason = ""

    def close(self) -> None:
        for task in (self.task, self.confirmation_task, self.selection_task):
            if task is None:
                continue
            if task.done() and not task.cancelled():
                task.exception()
            else:
                task.cancel()
        self.task = None
        self.confirmation_task = None
        self.selection_task = None
        self.wake_audio.clear()

    def add_wake_audio(self, audio: bytes) -> None:
        if self.wake_match is None or not self.wake_pending or self.voiceprint:
            return
        self.wake_audio.extend(audio[-MAX_WAKE_REFERENCE_BYTES:])
        del self.wake_audio[:-MAX_WAKE_REFERENCE_BYTES]

    def finish_wake_audio(self, *, complete: bool = True) -> None:
        if not self.wake_pending:
            return
        self.wake_pending = False
        audio = bytes(self.wake_audio)
        self.wake_audio.clear()
        if complete and self.wake_match is not None and len(audio) >= MIN_WAKE_REFERENCE_BYTES:
            self.selection_source = "wake"
            self.selection_task = asyncio.create_task(run_speech(_pick_from_wake, self.voices, self.wake_match, audio))

    def _schedule_command_selection(self, audio: bytes | bytearray, *, final: bool = False) -> None:
        if self.voiceprint or self.reason or self.selection_task is not None or not self.voices:
            return
        minimum = CONFIRMATION_BYTES if final else COMMAND_PROBE_BYTES
        if len(audio) < minimum:
            return
        self.selection_source = "command"
        chunk = bytes(audio[:COMMAND_PROBE_BYTES])
        self.scheduled = len(chunk)
        self.selection_task = asyncio.create_task(
            run_speech(_pick_from_command, self.directory, self.voices, chunk, self.selection_margin)
        )

    def _collect_selection(self) -> None:
        if self.selection_task is None or not self.selection_task.done():
            return
        task, self.selection_task = self.selection_task, None
        try:
            result = task.result()
        except (asyncio.CancelledError, Exception):
            if self.selection_source == "command":
                self.reason = "extractor_error"
            if not task.cancelled():
                logger.debug("[speaker-focus] automatic speaker selection unavailable", exc_info=True)
            return
        if result.voice is None:
            if self.selection_source == "command":
                self.reason = result.reason
                self.score = result.score
            return
        self.voiceprint = result.voice.voiceprint
        self.confirm_voice = result.voice.confirm
        self.speaker_name = result.voice.name
        if self.selection_source == "wake":
            self.wake_score = result.score
            return
        self.stream = result.stream
        self.output.extend(result.output)
        self.first_voice = result.first_voice
        self.score = result.score
        self.confirmed = True

    def _collect_audio(self) -> None:
        if self.task is None or not self.task.done():
            return
        task, self.task = self.task, None
        try:
            result = task.result()
            if isinstance(result, tuple):
                self.stream, result = result
            self.output.extend(result)
        except (asyncio.CancelledError, Exception):
            self.reason = "extractor_error"
            if not task.cancelled():
                logger.debug("[speaker-focus] extractor unavailable", exc_info=True)

    def _collect_confirmation(self) -> None:
        if self.confirmation_task is None or not self.confirmation_task.done():
            return
        task, self.confirmation_task = self.confirmation_task, None
        try:
            accepted, score = task.result()
        except (asyncio.CancelledError, Exception):
            if not task.cancelled():
                logger.debug("[speaker-focus] speaker confirmation failed", exc_info=True)
            return
        if score is not None:
            self.score = score if self.score is None else max(self.score, score)
        self.confirmed = accepted

    def _schedule_confirmation(self, *, final: bool = False) -> None:
        self._collect_confirmation()
        if (
            self.reason or self.confirmed or self.confirmation_task is not None
            or self.checks >= MAX_CONFIRMATIONS or not self.voiceprint or self.confirm_voice is None
        ):
            return
        if self.first_voice is None:
            active = _active_frames(self.output, self.voiceprint["floor"]).nonzero()[0]
            if len(active) < MIN_ACTIVE_FRAMES:
                return
            self.first_voice = int(active[0]) * FRAME_BYTES
        start = self.first_voice + self.checks * CONFIRMATION_STEP_BYTES
        ready = len(self.output) - start
        minimum = MIN_CONFIRMATION_BYTES if final and not self.checks else CONFIRMATION_BYTES
        if ready < minimum:
            return
        audio = bytes(self.output[start:start + CONFIRMATION_BYTES])
        if _active_frames(audio, self.voiceprint["floor"]).sum() < MIN_ACTIVE_FRAMES:
            return
        self.checks += 1
        self.confirmation_task = asyncio.create_task(run_speech(self.confirm_voice, audio))

    def observe(self, audio: bytearray) -> None:
        if self.reason:
            return
        size = len(audio)
        if size > MAX_TURN_BYTES:
            self.reason = "turn_too_long"
            self.close()
            return
        self._collect_selection()
        if not self.voiceprint:
            if not self.wake_pending:
                self._schedule_command_selection(audio)
            return
        self._collect_audio()
        self._schedule_confirmation()
        if self.reason or self.task is not None or size - self.scheduled < MIN_BATCH_BYTES:
            return
        chunk = bytes(audio[self.scheduled:])
        self.scheduled = size
        if self.stream is None:
            self.task = asyncio.create_task(run_speech(_open_stream, self.directory, self.voiceprint, chunk))
        else:
            self.task = asyncio.create_task(run_speech(self.stream.push, chunk))

    def endpoint_silence(self, size: int, silence_s: float) -> float:
        """Report fresh target silence only after the target has been confirmed."""
        self._collect_confirmation()
        if not self.endpoint or self.reason or not self.confirmed:
            return 0.0
        if size - len(self.output) > MAX_ENDPOINT_LAG_BYTES:
            return 0.0
        hold = int(max(1.12, silence_s + 0.20) * PCM_BYTES_PER_SECOND)
        hold -= hold % FRAME_BYTES
        if len(self.output) - hold < (self.first_voice or 0) + MIN_CONFIRMATION_BYTES:
            return 0.0
        if _active_frames(self.output[-hold:], self.voiceprint["floor"]).any():
            return 0.0
        return hold / PCM_BYTES_PER_SECOND

    async def extracted_audio(self, audio: bytes) -> bytes:
        if not self.extract or self.reason or len(audio) < MIN_CONFIRMATION_BYTES:
            return b""
        try:
            async with asyncio.timeout(1.0):
                # A turn can end while recognition of the wake clip or the
                # early command is pending. Bound the extra wait for raw STT.
                for _ in range(2):
                    if self.voiceprint or self.reason:
                        break
                    self._schedule_command_selection(audio, final=True)
                    if self.selection_task is None:
                        break
                    await asyncio.shield(self.selection_task)
                    self._collect_selection()
                if not self.voiceprint or self.reason:
                    return b""
                if self.task is not None:
                    await asyncio.shield(self.task)
                    self._collect_audio()
                if self.stream is None:
                    self.stream = await run_speech(_IsolationStream, self.directory, self.voiceprint)
                remaining = await run_speech(self.stream.push, audio[self.scheduled:], finish=True)
                self.output.extend(remaining)
                if self.confirmation_task is not None:
                    await asyncio.shield(self.confirmation_task)
                self._schedule_confirmation(final=True)
                if self.confirmation_task is not None:
                    await asyncio.shield(self.confirmation_task)
                    self._collect_confirmation()
        except TimeoutError:
            self.reason = "diagnostic_timeout"
            return b""
        except Exception:
            self.reason = "extractor_error"
            logger.debug("[speaker-focus] buffered extraction unavailable", exc_info=True)
            return b""
        if not self.confirmed or len(self.output) < len(audio):
            return b""
        return bytes(self.output[:len(audio)])
