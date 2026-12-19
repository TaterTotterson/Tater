"""Local, cancellable short video jobs. One worker owns the GPU until export finishes."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import selectors
import subprocess
import tempfile
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from uuid import uuid4

from tater.audio.external import _find_stream_encoder
from tater.images import engine
from tater.images.generation import prepare_reference
from tater.llm.runtime import redis_client
from tater.video import fastwan, library
from tater.video.catalog import MODELS, VideoModel

logger = logging.getLogger(__name__)
SETTINGS_KEY = "tater:video_generation"
MAX_VIDEO_BYTES = 24 * 1024 * 1024
# The CLI writes a carriage-return progress bar. Ignore byte counters during model loading.
_PROGRESS = re.compile(rb"\b(\d+)/(\d+)\s*-\s*(?:first step|[\d.]+(?:it/s|s/it))")


class VideoGenerationUnavailable(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class GeneratedVideo:
    video_bytes: bytes
    item: library.GalleryVideo


@lru_cache(maxsize=1)
def _encoder() -> str:
    return _find_stream_encoder()


def selected_model(client) -> str:
    raw = client.hget(SETTINGS_KEY, "generate")
    value = raw.decode() if isinstance(raw, bytes) else str(raw or "")
    return value if value in MODELS else ""


class VideoRuntime(engine.ModelInstaller):
    def __init__(self):
        super().__init__(MODELS)
        self.job: dict = {}
        self.worker: threading.Thread | None = None
        self.cancelled = threading.Event()

    def update(self, **values):
        with self.lock:
            if self.cancelled.is_set():
                raise VideoGenerationUnavailable("video_cancelled", "Video generation was cancelled.")
            self.job.update(values)

    def cancel(self, job_id: str) -> bool:
        with self.lock:
            if not self.worker or self.job.get("id") != job_id or self.job["phase"] == "saving":
                return False
            self.cancelled.set()
            self.job["phase"] = "cancelling"
            return True

    def stop(self):
        self.shutdown()
        with self.lock:
            worker = self.worker
            if worker:
                self.cancel(self.job["id"])
        if worker:
            worker.join(timeout=4)

    def start(self, prompt: str, source: bytes | None, duration: int) -> Future[GeneratedVideo]:
        with self.lock:
            model = require_model()
            if self.worker or not engine.render_lock.acquire(blocking=False):
                raise VideoGenerationUnavailable("video_busy", "An image or video is already rendering. Try again when it finishes.")
            try:
                self.cancelled.clear()
                self.job = {"id": uuid4().hex, "model": model.name, "phase": "loading",
                            "step": 0, "steps": model.steps, "error": ""}
                result = Future()
                # A disconnected chat can stop waiting without discarding a finished gallery entry.
                result.set_running_or_notify_cancel()
                self.worker = threading.Thread(target=self._work, name="tater-video", daemon=True,
                                               args=(result, model, prompt, source, duration))
                self.worker.start()
                return result
            except Exception:
                self.worker = None
                self.job = {}
                engine.render_lock.release()
                raise

    def _work(self, result, model, prompt, source, duration):
        failure = None
        try:
            while not engine.compute_lock.acquire(timeout=0.2):
                self.update()
            try:
                self.update()
                video = _render(model, prompt, source, duration, self)
            finally:
                engine.compute_lock.release()
        except (VideoGenerationUnavailable, ValueError) as exc:
            failure = exc
        except Exception as exc:
            logger.warning("Local video generation failed for %s (%s)", model.id, type(exc).__name__)
            failure = VideoGenerationUnavailable("video_failed", "Tater couldn’t finish the video. Check free memory and disk space, then try again.")
        finally:
            with self.lock:
                if self.cancelled.is_set():
                    self.job.update(phase="cancelled")
                    failure = VideoGenerationUnavailable("video_cancelled", "Video generation was cancelled.")
                elif failure:
                    self.job.update(phase="error", error=str(failure))
                else:
                    self.job.update(phase="complete", step=model.steps)
                self.worker = None
                engine.render_lock.release()
        if failure:
            result.set_exception(failure)
        else:
            result.set_result(video)


runtime = VideoRuntime()


def video_settings(client=None) -> dict:
    store = redis_client if client is None else client
    with runtime.lock:
        return {
            "supported": bool(engine.backend() and _encoder()),
            "backend": engine.backend_label(),
            "selected": {"generate": selected_model(store)},
            "defaults": {},
            "models": [
                {"id": model.id, "name": model.name, "description": model.description, "license_url": model.license_url,
                 "modes": model.modes, "total_bytes": model.size, "audio": model.audio, "width": model.width,
                 "height": model.height, "fps": model.fps, **runtime.status(model)}
                for model in MODELS.values()
            ],
            "job": dict(runtime.job) or None,
        }


def warm_video_generation(client=None):
    store = redis_client if client is None else client
    with runtime.lock:
        selected = selected_model(store)
        runtime.configure(store, SETTINGS_KEY, {selected} if selected and engine.backend() and _encoder() else set())


def configure_video(model_id: str | None, *, client=None, keep_loaded: bool | None = None) -> dict:
    if model_id is not None:
        if model_id not in MODELS:
            raise ValueError("Select an available video model.")
        if not engine.backend() or not _encoder():
            raise ValueError("Video generation requires a supported computer and FFmpeg.")
    store = redis_client if client is None else client
    with runtime.lock:
        if runtime.worker:
            raise ValueError("Cancel the current video or let it finish before changing models.")
        if keep_loaded is not None:
            if type(keep_loaded) is not bool or not model_id or selected_model(store) != model_id:
                raise ValueError("Select the video model before changing how it loads.")
            store.hset(SETTINGS_KEY, f"keep_loaded:{model_id}", "1" if keep_loaded else "0")
        else:
            store.hset(SETTINGS_KEY, "generate", model_id or "")
            runtime.job = {}
        warm_video_generation(store)
        return video_settings(store)


def require_model() -> VideoModel:
    model = MODELS.get(selected_model(redis_client))
    if not model or not engine.backend() or not _encoder():
        raise VideoGenerationUnavailable("video_disabled", "Enable a model in Tater’s Video generation settings first.")
    phase = runtime.status(model)["phase"]
    if phase == "error":
        raise VideoGenerationUnavailable("video_setup_failed", "Open Video generation settings and select Retry to finish setup.")
    if phase != "ready":
        raise VideoGenerationUnavailable("video_preparing", "The video model is still preparing. Check the download in Video generation settings.")
    return model


def _run(args: list[str], work: Path, job: VideoRuntime, *, timeout: int, steps: int = 0):
    """Drain output without retaining prompts, polling for cancellation even during silent stretches."""
    job.update()
    deadline = time.monotonic() + timeout
    with subprocess.Popen(args, cwd=work, env=engine.environment(), stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                tail = b""
                while process.poll() is None:
                    job.update()
                    if time.monotonic() >= deadline:
                        raise VideoGenerationUnavailable("video_timeout", "The video took too long to finish. Try a shorter clip.")
                    if not selector.select(timeout=0.25):
                        continue
                    chunk = os.read(process.stdout.fileno(), 16384)
                    if not chunk:
                        selector.unregister(process.stdout)
                        continue
                    if steps:
                        data = tail + chunk
                        for match in _PROGRESS.finditer(data):
                            step, total = map(int, match.groups())
                            if total == steps and job.job["step"] <= step <= steps:
                                job.update(phase="decoding" if step == steps else "rendering", step=step)
                        tail = data[-80:]
            job.update()
            if process.returncode:
                message = ("The video model could not render this clip. Check available memory and try again."
                           if steps else "Tater couldn’t export the finished video with FFmpeg.")
                raise VideoGenerationUnavailable("video_failed", message)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def _export(work: Path, job: VideoRuntime, *, audio: bool, duration: int,
            raw_video: tuple[int, int, int] | None = None) -> tuple[bytes, bytes]:
    job.update(phase="exporting")
    output = work / "clip.mp4"
    cover = work / "cover.jpg"
    inputs = ["-i", str(work / "render.webm")]
    if raw_video:
        width, height, fps = raw_video
        inputs = ["-f", "rawvideo", "-pixel_format", "rgb24", "-video_size", f"{width}x{height}",
                  "-framerate", str(fps), "-i", str(work / "frames.rgb")]
    command = [_encoder(), "-nostdin", "-hide_banner", "-loglevel", "error", *inputs,
               "-map", "0:v:0", "-map_metadata", "-1", "-c:v", "libx264", "-threads", "2", "-pix_fmt", "yuv420p",
               "-preset", "veryfast", "-crf", "20", "-maxrate", "8M", "-bufsize", "8M", "-movflags", "+faststart"]
    # Require LTX's sound track so a missing audio decoder cannot silently strip it.
    if audio:
        command.extend(["-map", "0:a:0", "-c:a", "aac", "-b:a", "128k"])
    else:
        command.append("-an")
    command.extend(["-t", str(duration), str(output), "-map", "0:v:0", "-map_metadata", "-1",
                    "-frames:v", "1", "-vf", "scale=480:-2", "-q:v", "3", str(cover)])
    _run(command, work, job, timeout=120)
    if not 0 < output.stat().st_size <= MAX_VIDEO_BYTES or not cover.stat().st_size:
        raise VideoGenerationUnavailable("video_export_failed", "The video export was empty or too large to attach.")
    return output.read_bytes(), cover.read_bytes()


def _try_apple_decode(work: Path, job: VideoRuntime, model: VideoModel, prompt: str,
                      width: int, height: int, frames: int, reference: Path | None, *, sampled=False) -> bool:
    if not sampled and fastwan.decoder_mode(model) == "standard":
        return False
    try:
        if not sampled:
            sample = fastwan.sample_command(work, model, prompt, width, height, frames, reference)
            _run(sample, work, job, timeout=3600, steps=model.steps)
        job.update(phase="decoding", step=model.steps)
        # Check available memory again before starting MLX.
        mode = fastwan.decoder_mode(model)
        if mode != "standard":
            _run(fastwan.decode_command(model, mode), work, job, timeout=600)
            if (work / "frames.rgb").stat().st_size == width * height * frames * 3:
                return True
    except VideoGenerationUnavailable as exc:
        if exc.code != "video_failed":
            raise
    except FileNotFoundError:
        pass
    # The stock path owns its own WebM. Never export a partial MLX result.
    job.update(phase="loading", step=0)
    logger.warning("FastWan full-frame decoding unavailable. Retrying with the tiled video renderer.")
    return False


def _render(model: VideoModel, prompt: str, source: bytes | None, duration: int, job: VideoRuntime) -> GeneratedVideo:
    with tempfile.TemporaryDirectory(prefix=".video-", dir=engine.root()) as temporary:
        work = Path(temporary)
        (work / "prompt.txt").write_text(prompt, encoding="utf-8")
        width, height = model.width, model.height
        frames = model.fps * duration + 1
        reference = None
        if source is not None:
            reference = work / "reference.png"
            w, h = prepare_reference(source, reference)
            if h > w:
                width, height = height, width
            elif w == h:
                width = height
        worker = job.renderer(model)
        rendered = False
        if worker:
            try:
                rendered = worker.render(work, prompt, width, height, reference, job.cancelled, frames=frames,
                                         progress=lambda step: job.update(phase="rendering", step=step))
            except TimeoutError as exc:
                raise VideoGenerationUnavailable("video_timeout", "The video took too long to finish. Try a shorter clip.") from exc
            job.update()
        raw = False
        if not rendered or worker.mlx:
            raw = _try_apple_decode(work, job, model, prompt, width, height, frames, reference, sampled=rendered)
            if rendered and not raw:
                worker.stop()
            rendered = raw
        if not rendered:
            command = [str(engine.executable()), "-M", "vid_gen", "--prompt-file", str(work / "prompt.txt"),
                       "--output", str(work / "render.webm"), "--disable-image-metadata",
                       *engine.model_args(model), *engine.render_options(model), "--steps", str(model.steps), "--cfg-scale", "1",
                       "--fps", str(model.fps), "--video-frames", str(frames)]
            if reference:
                command.extend(["--init-img", str(reference)])
            command.extend(["--width", str(width), "--height", str(height)])
            _run(command, work, job, timeout=3600, steps=model.steps)
        binary, thumbnail = _export(work, job, audio=model.audio, duration=duration,
                                    raw_video=(width, height, model.fps) if raw else None)
        job.update(phase="saving")
        item = library.save_video(binary, thumbnail, title=prompt, model=model.name, mode="animate" if source else "generate",
                                  width=width, height=height, duration_seconds=duration, audio=model.audio)
        return GeneratedVideo(binary, item)


def start_video(prompt: str, *, source: bytes | None = None, duration_seconds: int = 3) -> Future[GeneratedVideo]:
    prompt = str(prompt or "").strip()
    if not prompt or len(prompt) > 6000 or "\0" in prompt:
        raise ValueError("Describe the video in 6,000 characters or fewer.")
    if type(duration_seconds) is not int or not 2 <= duration_seconds <= 5:
        raise ValueError("Choose a clip length of 2 to 5 seconds.")
    return runtime.start(prompt, source, duration_seconds)


async def render_video(prompt: str, *, source: bytes | None = None, duration_seconds: int = 3) -> GeneratedVideo:
    """Render an MP4 from any Verba, saving it in the gallery even if chat disconnects."""
    return await asyncio.wrap_future(start_video(prompt, source=source, duration_seconds=duration_seconds))
