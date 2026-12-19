"""Managed built-in text-to-image and reference-image editing."""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
import os
import signal
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path

from PIL import Image, ImageOps, UnidentifiedImageError

from tater.images import engine, library
from tater.images.catalog import DEFAULT_MODELS, MODELS, DiffusionModel
from tater.llm.runtime import redis_client

logger = logging.getLogger(__name__)
SETTINGS_KEY = "tater:image_generation"
MAX_IMAGE_BYTES = 24 * 1024 * 1024
_SETTINGS_LOCK = threading.RLock()


class ImageGenerationUnavailable(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class GeneratedImage:
    image_bytes: bytes
    item: library.GalleryImage


def selected_models(client) -> dict[str, str]:
    result = {}
    for mode in DEFAULT_MODELS:
        raw = client.hget(SETTINGS_KEY, mode)
        model_id = raw.decode() if isinstance(raw, bytes) else str(raw or "")
        if model_id in MODELS and mode in MODELS[model_id].modes:
            result[mode] = model_id
        else:
            result[mode] = ""
    return result


class _ImageRuntime(engine.ModelInstaller):
    def __init__(self) -> None:
        super().__init__(MODELS)
        self.process: asyncio.subprocess.Process | None = None

    def stop(self) -> None:
        self.shutdown()
        with self.lock:
            if self.process is not None and self.process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(self.process.pid, signal.SIGTERM)


runtime = _ImageRuntime()


def image_settings(client=None) -> dict:
    store = redis_client if client is None else client
    backend = engine.backend()
    return {
        "supported": bool(backend),
        "backend": engine.backend_label(),
        "selected": selected_models(store),
        "defaults": DEFAULT_MODELS,
        "models": [
            {"id": model.id, "name": model.name, "description": model.description, "license_url": model.license_url,
             "modes": model.modes, "total_bytes": model.size, **runtime.status(model)}
            for model in MODELS.values()
        ],
    }


def configure_images(mode: str, model_id: str | None, *, client=None, keep_loaded: bool | None = None) -> dict:
    if mode not in DEFAULT_MODELS:
        raise ValueError("Choose Generate or Edit.")
    if model_id is not None:
        model = MODELS.get(model_id)
        if model is None or mode not in model.modes:
            raise ValueError("Choose a model that supports this mode.")
        if not engine.backend():
            raise ValueError("The built-in image engine is unavailable on this computer.")
    store = redis_client if client is None else client
    with _SETTINGS_LOCK:
        if keep_loaded is not None:
            if type(keep_loaded) is not bool or not model_id or selected_models(store)[mode] != model_id:
                raise ValueError("Select the image model before changing how it loads.")
            store.hset(SETTINGS_KEY, f"keep_loaded:{model_id}", "1" if keep_loaded else "0")
        else:
            store.hset(SETTINGS_KEY, mode, model_id or "")
        warm_image_generation(store)
    return image_settings(store)


def warm_image_generation(client=None) -> None:
    store = redis_client if client is None else client
    with _SETTINGS_LOCK:
        runtime.configure(store, SETTINGS_KEY, set(selected_models(store).values()) - {""})


def require_model(mode: str) -> DiffusionModel:
    model = MODELS.get(selected_models(redis_client).get(mode, ""))
    if model is None or not engine.backend():
        raise ImageGenerationUnavailable("image_disabled", "Enable a model for this task in Tater’s Images settings first.")
    phase = runtime.status(model)["phase"]
    if phase == "error":
        raise ImageGenerationUnavailable("image_setup_failed", "The image model could not finish setup. Open Images settings and select Retry.")
    if phase != "ready":
        raise ImageGenerationUnavailable("image_preparing", "The image model is still preparing. Check its download progress in Tater’s Images settings.")
    if engine.render_lock.locked():
        raise ImageGenerationUnavailable("image_busy", "Tater is already working on an image or video. Try again when it finishes.")
    return model


def prepare_reference(binary: bytes, path: Path) -> tuple[int, int]:
    if not binary or len(binary) > MAX_IMAGE_BYTES:
        raise ValueError("Use a PNG, JPEG, or WebP image smaller than 24 MB.")
    try:
        with Image.open(io.BytesIO(binary), formats=["PNG", "JPEG", "WEBP"]) as source:
            if source.width * source.height > 32_000_000:
                raise ValueError("The reference image is too large. Resize it and try again.")
            image = ImageOps.exif_transpose(source).convert("RGB")
            image.thumbnail((1024, 1024), Image.Resampling.LANCZOS)
            image.save(path, format="PNG")
            return tuple(max(256, round(side / 64) * 64) for side in image.size)
    except (UnidentifiedImageError, Image.DecompressionBombError, OSError) as exc:
        raise ValueError("Use a readable PNG, JPEG, or WebP image.") from exc


async def _run_engine(args: list[str], directory: Path) -> None:
    with tempfile.TemporaryFile(dir=directory) as output:
        process = await asyncio.create_subprocess_exec(
            *args, cwd=directory, env=engine.environment(), stdin=asyncio.subprocess.DEVNULL, stdout=output, stderr=asyncio.subprocess.STDOUT,
        )
        with runtime.lock:
            runtime.process = process
        try:
            try:
                async with asyncio.timeout(900):
                    await process.wait()
            except (asyncio.CancelledError, TimeoutError):
                with contextlib.suppress(ProcessLookupError):
                    process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=5)
                except TimeoutError:
                    with contextlib.suppress(ProcessLookupError):
                        process.kill()
                    await process.wait()
                raise
            if process.returncode != 0:
                logger.warning("Local image engine exited with status %s", process.returncode)
                raise RuntimeError("The image engine could not complete the request.")
        finally:
            with runtime.lock:
                runtime.process = None


def _save_result(path: Path, *, prompt: str, model: str, mode: str) -> GeneratedImage:
    if not path.is_file() or path.stat().st_size > MAX_IMAGE_BYTES:
        raise RuntimeError("The image engine returned no usable image.")
    with Image.open(path, formats=["PNG"]) as source, io.BytesIO() as output:
        image = source.convert("RGBA" if "A" in source.getbands() else "RGB")
        image.info.clear()
        image.save(output, format="PNG")
        binary = output.getvalue()
    return GeneratedImage(binary, library.save_image(binary, title=prompt, model=model, mode=mode))


async def render_image(prompt: str, *, source: bytes | None = None, mode: str = "generate") -> GeneratedImage:
    """Create or edit a PNG and save it to the same gallery from any Verba."""
    prompt = str(prompt or "").strip()
    if not prompt or len(prompt) > 6000 or "\0" in prompt:
        raise ValueError("Provide an image request under 6,000 characters.")
    if mode not in DEFAULT_MODELS or (mode == "edit") != (source is not None):
        raise ValueError("Image editing requires a source image.")
    model = require_model(mode)
    if not engine.render_lock.acquire(blocking=False):
        raise ImageGenerationUnavailable("image_busy", "Tater is already working on an image or video. Try again when it finishes.")
    acquired = False
    try:
        while not engine.compute_lock.acquire(blocking=False):
            await asyncio.sleep(0.1)
        acquired = True
        with tempfile.TemporaryDirectory(prefix=".render-", dir=engine.root()) as temporary:
            work = Path(temporary)
            prompt_file, output = work / "prompt.txt", work / "image.png"
            prompt_file.write_text(prompt, encoding="utf-8")
            command = [str(engine.executable()), "--prompt-file", str(prompt_file), "--output", str(output)]
            command.extend(engine.model_args(model))
            reference = None
            if source is None:
                width = height = 1024
            else:
                reference = work / "reference.png"
                width, height = await asyncio.to_thread(prepare_reference, source, reference)
                command.extend(("--ref-image", str(reference)))
            worker = runtime.renderer(model)
            rendered = False
            if worker:
                cancel = threading.Event()
                task = asyncio.create_task(asyncio.to_thread(worker.render, work, prompt, width, height, reference, cancel))
                try:
                    rendered = await asyncio.shield(task)
                except asyncio.CancelledError:
                    cancel.set()
                    await asyncio.gather(task, return_exceptions=True)
                    raise
            if not rendered:
                options = await asyncio.to_thread(engine.render_options, model)
                command.extend(("--width", str(width), "--height", str(height), *options))
                await _run_engine(command, work)
            return await asyncio.to_thread(_save_result, output, prompt=prompt, model=model.name, mode=mode)
    finally:
        if acquired:
            engine.compute_lock.release()
        engine.render_lock.release()
