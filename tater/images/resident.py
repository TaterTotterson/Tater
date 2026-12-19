"""Opt-in reuse of the pinned sd.cpp renderer. No TCP listener or public API."""

from __future__ import annotations

import atexit
import base64
import http.client
import io
import json
import logging
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from PIL import Image

from tater.images import downloads
from tater.images.catalog import RUNTIMES, DiffusionModel
from tater.runtime.hardware import _system_ram_snapshot

logger = logging.getLogger(__name__)
_FALLBACK = "Couldn’t keep this model loaded. Tater will load it on demand. Turn this option off and on to retry."


class _LocalConnection(http.client.HTTPConnection):
    def __init__(self, path: Path):
        super().__init__("localhost", timeout=5)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.path))


class Renderer:
    """One private process per selected model. All inference uses engine.compute_lock."""

    def __init__(self, model: DiffusionModel):
        self.model = model
        self.video = hasattr(model, "fps")
        self.mlx = False
        self.process = None
        self.directory = None
        self.key = secrets.token_urlsafe(32)
        self.state = "loading"
        self.error = ""
        self.retired = threading.Event()
        self.abort = threading.Event()
        self.gate = threading.Lock()

    def status(self):
        if self.state == "loaded" and (not self.process or self.process.poll() is not None):
            return "error", _FALLBACK
        return self.state, self.error

    def start(self):
        threading.Thread(target=self._warm, name=f"tater-preload-{self.model.id}", daemon=True).start()

    def stop(self, *, force=False):
        # Changing the selection may retire a model during a render. Let it finish.
        self.retired.set()
        if force:
            self.abort.set()
            process = self.process
            if process:
                process.kill()
        if self.gate.acquire(blocking=False):
            try:
                self._close()
            finally:
                self.gate.release()

    def _close(self):
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process = None
            atexit.unregister(self.stop)
        if self.directory:
            self.directory.cleanup()
            self.directory = None

    def _warm(self):
        from tater.images import engine

        with engine.compute_lock, self.gate:
            if self.retired.is_set() or self.state != "loading":
                return
            try:
                self._launch()
                if self.mlx:
                    from tater.video import fastwan
                    self._job("dgl/jobs", {"source": fastwan.preload_script(self.model)}, self.retired)
                else:
                    # A listening socket alone means no weights have been read.
                    # A minimal private pass loads the configured components.
                    body = dict(prompt="blue sphere", width=128, height=128)
                    if self.video:
                        body.update(video_frames=9, fps=self.model.fps, output_format="webm")
                    else:
                        body.update(sample_params={"sample_steps": 1}, output_format="png")
                        if self.model.modes == ("edit",):
                            with io.BytesIO() as png:
                                Image.new("RGB", (128, 128), "gray").save(png, format="PNG")
                                body["ref_images"] = [base64.b64encode(png.getvalue()).decode()]
                    self._job("vid_gen" if self.video else "img_gen", body, self.retired)
                self.state = "loaded"
            except Exception as exc:
                if not self.retired.is_set():
                    logger.warning("Preloading %s failed (%s)", self.model.id, type(exc).__name__)
                self.error = self.error or _FALLBACK
                self.state = "error"
            finally:
                if self.retired.is_set() or self.state != "loaded":
                    self._close()

    def _launch(self):
        from tater.images import engine
        from tater.video import fastwan

        options = engine.render_options(self.model)
        available = _system_ram_snapshot()["available_bytes"]
        required = 6 * 1024**3 + (self.model.size if "--offload-to-cpu" in options else 0)
        if available and available < required:
            self.error = "Not enough free memory to preload this model. Tater will load it on demand."
            raise MemoryError()
        if engine.backend() == "cuda":
            binary = engine.executable().with_name("sd-server")
            if not binary.is_file():
                self.error = "Update the CUDA renderer with Tater setup. This model is available on demand."
                raise FileNotFoundError()
        else:
            binary = downloads.install_server(RUNTIMES[engine.backend()], engine.root() / "engine", self.retired)
        # MLX must still have room to decode *after* retaining the sampler.
        self.mlx = (self.video and available >= self.model.size + 14 * 1024**3
                    and fastwan.decoder_mode(self.model) != "standard")
        # Keep AF_UNIX paths short even when the data directory is on another volume.
        self.directory = tempfile.TemporaryDirectory(prefix="tater-sd-", dir="/tmp")
        self.work = Path(self.directory.name)
        (self.work / "output").mkdir(mode=0o700)
        keyfile = self.work / "key"
        keyfile.write_text(self.key, encoding="ascii")
        keyfile.chmod(0o600)
        self.path = self.work / "renderer.sock"
        args = [str(binary), "--listen-ip", str(self.path), "--api-key-file", str(keyfile),
                "--no-media-view", "--autodl", "off", "--weight-residency-ttl", "-1", "--eager-load",
                "--completed-ttl-seconds", "15", "--max-pending-jobs", "1", "--disable-image-metadata",
                "--log-level", "error", "--model-dir", str(engine.root() / "weights"),
                *engine.model_args(self.model), *options]
        if self.video:
            args.extend(("--steps", str(self.model.steps), "--cfg-scale", "1", "--fps", str(self.model.fps)))
        if self.retired.is_set():
            raise InterruptedError()
        self.process = subprocess.Popen(args, cwd=self.work, env=engine.environment(), stdin=subprocess.DEVNULL,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        atexit.register(self.stop, force=True)
        deadline = time.monotonic() + 120
        while not self.retired.wait(0.1):
            if self.process.poll() is not None or time.monotonic() >= deadline:
                raise RuntimeError("Renderer did not start")
            try:
                if self._request("capabilities").get("current_mode") == ("vid_gen" if self.video else "img_gen"):
                    keyfile.unlink()
                    return
            except (FileNotFoundError, ConnectionRefusedError):
                continue
        raise InterruptedError()

    def _request(self, route, payload=None):
        conn = _LocalConnection(self.path)
        try:
            conn.request("GET" if payload is None else "POST", "/sdcpp/v1/" + route,
                         body=None if payload is None else json.dumps(payload).encode(),
                         headers={"Content-Type": "application/json", "Authorization": "Bearer " + self.key})
            response = conn.getresponse()
            if response.status not in (200, 202):
                raise RuntimeError("Renderer rejected the request")
            limit = 128 * 1024**2
            data = response.read(limit + 1)
            if len(data) > limit:
                raise ValueError("Oversized render")
            return json.loads(data)
        finally:
            conn.close()

    def _job(self, route, body, cancel, progress=None):
        deadline = time.monotonic() + (3600 if self.video else 900)
        job_id = self._request(route, body)["id"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", job_id):
            raise ValueError("Invalid job")
        while not cancel.wait(0.2) and not self.abort.is_set():
            if time.monotonic() >= deadline:
                raise TimeoutError()
            job = self._request("jobs/" + job_id)
            if job["status"] == "completed":
                return job["result"]
            if job["status"] in ("failed", "cancelled"):
                raise RuntimeError("Render failed")
            item = job.get("progress") or {}
            if progress and item.get("unit") == "steps" and item.get("total") == self.model.steps:
                progress(item.get("completed") or 0)
        raise InterruptedError()

    def render(self, work: Path, prompt: str, width: int, height: int, reference: Path | None,
               cancel: threading.Event, *, frames=0, progress=None) -> bool:
        """Return False to use the ordinary CLI if the persistent process is unavailable."""
        with self.gate:
            if self.retired.is_set() or self.state != "loaded":
                return False
            try:
                if self.mlx:
                    from tater.video import fastwan
                    if fastwan.decoder_mode(self.model) == "standard":
                        raise MemoryError()
                    body = fastwan.sample_request(self.model, prompt, width, height, frames, reference)
                    self._job("dgl/jobs", body, cancel, progress)
                    shutil.move(self.work / "output" / "latents.npy", work / "latents.npy")
                else:
                    body = dict(prompt=prompt, width=width, height=height, output_format="webm" if frames else "png")
                    if frames:
                        body.update(video_frames=frames, fps=self.model.fps)
                    if reference:
                        encoded = base64.b64encode(reference.read_bytes()).decode()
                        if frames:
                            body["init_image"] = encoded
                        else:
                            body["ref_images"] = [encoded]
                    result = self._job("vid_gen" if frames else "img_gen", body, cancel, progress)
                    media = result if frames else result["images"][0]
                    binary = base64.b64decode(media["b64_json"], validate=True)
                    if not binary or result["output_format"] != body["output_format"]:
                        raise ValueError("Invalid output")
                    (work / ("render.webm" if frames else "image.png")).write_bytes(binary)
                return True
            except Exception as exc:
                self._close()
                self.state, self.error = "error", _FALLBACK
                if cancel.is_set() and not self.retired.is_set():
                    # Cancelling an in-flight job discards its process. Restore
                    # the user's preference after the GPU slot is released.
                    self.state, self.error = "loading", ""
                    self.start()
                if self.abort.is_set() or cancel.is_set() or isinstance(exc, TimeoutError):
                    raise
                logger.warning("Using on-demand renderer for %s (%s)", self.model.id, type(exc).__name__)
                return False
            finally:
                if self.retired.is_set():
                    self._close()
