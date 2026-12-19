"""One shared sd-cli installation and GPU slot for local image and video jobs."""

from __future__ import annotations

import ctypes.util
import logging
import os
import platform
import shutil
import threading
from functools import lru_cache
from pathlib import Path

from tater.images import linux, resident
from tater.images.catalog import RUNTIMES, DiffusionModel
from tater.images.downloads import DownloadCancelled, install_engine, verified_download
from tater.runtime.paths import agent_lab_path

logger = logging.getLogger(__name__)
render_lock = threading.Lock()
# Keep the ordinary single-request limit, but let the first request wait for
# a preload without reporting that another user is rendering.
compute_lock = threading.Lock()
_install_lock = threading.Lock()
_ENGINE_ENV = {
    "HOME", "LANG", "LC_ALL", "PATH", "TMPDIR", "XDG_RUNTIME_DIR", "LD_LIBRARY_PATH",
    "VK_ICD_FILENAMES", "VK_DRIVER_FILES", "GGML_VK_VISIBLE_DEVICES", "CUDA_VISIBLE_DEVICES",
    "CUDA_DEVICE_ORDER", "NVIDIA_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES",
}
_device: linux.Device | None = None


@lru_cache(maxsize=1)
def _preferred_backend() -> str:
    system, machine = platform.system(), platform.machine()
    if system == "Darwin" and machine == "arm64":
        return "metal" if int(platform.mac_ver()[0].split(".")[0] or 0) >= 26 else ""
    if system == "Linux" and machine == "x86_64":
        try:
            libc = os.confstr("CS_GNU_LIBC_VERSION") or ""
            version = tuple(int(part) for part in libc.split()[-1].split("."))
        except (AttributeError, IndexError, OSError, ValueError):
            return ""
        if version >= (2, 38):
            preference = os.getenv("TATER_MEDIA_BACKEND", "auto").strip().lower()
            if preference in ("auto", "cuda") and linux.cuda_binary():
                return "cuda"
            if preference == "cpu":
                return "cpu"
            return "vulkan" if preference == "vulkan" or ctypes.util.find_library("vulkan") else "cpu"
    return ""


def backend() -> str:
    return _device.backend if _device else _preferred_backend()


def root() -> Path:
    return agent_lab_path("models", "image-generation")


def executable() -> Path:
    if _device:
        return _device.binary
    if backend() == "cuda":
        binary = linux.cuda_binary()
        if binary is None:
            raise RuntimeError("The CUDA renderer is missing. Run setup again.")
        return binary
    return root() / "engine" / RUNTIMES[backend()].sha256[:12] / "sd-cli"


def environment() -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if key in _ENGINE_ENV}


def backend_label() -> str:
    if backend() in ("cuda", "vulkan") and not _device:
        return "Automatic GPU detection"
    return {"metal": "Apple Metal", "cuda": "NVIDIA CUDA", "vulkan": "Vulkan", "cpu": "CPU"}.get(backend(), "")


def _prepare_engine(cancel: threading.Event) -> None:
    """Resolve one renderer for both installers, under _install_lock on a worker."""
    global _device
    if _device and _device.binary.is_file():
        return
    _device = None
    preferred = backend()
    binary = executable() if preferred == "cuda" else install_engine(RUNTIMES[preferred], root() / "engine", cancel)
    if preferred not in ("cuda", "vulkan"):
        return
    selected = linux.probe(binary, preferred, environment())
    if cancel.is_set():
        raise DownloadCancelled()
    if not selected:
        logger.warning("No usable %s device for image/video generation. Using CPU.", preferred)
        cpu = install_engine(RUNTIMES["cpu"], root() / "engine", cancel)
        selected = linux.Device("cpu", cpu, "", "CPU")
    _device = selected


def render_options(model: DiffusionModel) -> list[str]:
    return linux.render_options(model, _device if _device and _device.backend != "cpu" else None)


def model_args(model: DiffusionModel) -> list[str]:
    args = []
    for flag, asset in model.files:
        args.extend((flag, str(root() / "weights" / asset.filename)))
    return args


class ModelInstaller:
    def __init__(self, models: dict[str, DiffusionModel]) -> None:
        self.models = models
        self.lock = threading.RLock()
        self.desired: set[str] = set()
        self.jobs: dict[str, threading.Event] = {}
        self.states: dict[str, dict] = {}
        self.pinned: set[str] = set()
        self.workers: dict[str, resident.Renderer] = {}

    def status(self, model: DiffusionModel) -> dict:
        with self.lock:
            current = self.states.get(model.id, {"phase": "idle", "downloaded_bytes": 0, "error": ""})
            worker = self.workers.get(model.id)
            state, error = worker.status() if worker else ("on_demand", "")
            return {**current, "keep_loaded": model.id in self.pinned, "residency": state, "residency_error": error}

    def configure(self, store, key: str, models: set[str]) -> None:
        with self.lock:
            self.pinned = {mid for mid in models if store.hget(key, f"keep_loaded:{mid}") in ("1", b"1")}
            self.select(models)

    def renderer(self, model: DiffusionModel) -> resident.Renderer | None:
        with self.lock:
            return self.workers.get(model.id)

    def _sync_workers(self) -> None:
        for mid in self.workers.keys() - self.pinned:
            self.workers.pop(mid).stop()
        for mid in self.pinned - self.workers.keys():
            if self.states.get(mid, {}).get("phase") == "ready":
                worker = self.workers[mid] = resident.Renderer(self.models[mid])
                worker.start()

    def shutdown(self) -> None:
        with self.lock:
            for worker in self.workers.values():
                worker.stop(force=True)
            self.workers.clear()
            self.select(set())

    def select(self, models: set[str]) -> None:
        with self.lock:
            self.desired = models if backend() else set()
            self.pinned.intersection_update(self.desired)
            self._sync_workers()
            for model_id, cancel in self.jobs.items():
                if model_id not in self.desired:
                    cancel.set()
            for model_id in self.desired:
                if model_id not in self.jobs and self.status(self.models[model_id])["phase"] != "ready":
                    self._start(model_id)

    def _start(self, model_id: str) -> None:
        cancel = threading.Event()
        self.jobs[model_id] = cancel
        self.states[model_id] = {"phase": "queued", "downloaded_bytes": 0, "error": ""}
        threading.Thread(target=self._install, args=(self.models[model_id], cancel), daemon=True, name=f"tater-install-{model_id}").start()

    def _update(self, model_id: str, **values) -> None:
        with self.lock:
            self.states[model_id].update(values)

    def _install(self, model: DiffusionModel, cancel: threading.Event) -> None:
        try:
            with _install_lock:
                if cancel.is_set():
                    raise DownloadCancelled()
                self._update(model.id, phase="preparing")
                _prepare_engine(cancel)
                weights = root() / "weights"
                weights.mkdir(mode=0o700, parents=True, exist_ok=True)
                needed = 0
                for _, asset in model.files:
                    target = weights / asset.filename
                    if target.is_file() and target.stat().st_size == asset.size:
                        continue
                    partial = weights / (asset.filename + ".part")
                    received = partial.stat().st_size if partial.is_file() else 0
                    needed += asset.size - received if received <= asset.size else asset.size
                if needed > shutil.disk_usage(weights).free:
                    raise RuntimeError(f"This model still needs {needed / 1e9:.1f} GB. Free some disk space and retry.")
                complete = 0
                for _, asset in model.files:
                    if cancel.is_set():
                        raise DownloadCancelled()
                    self._update(model.id, phase="downloading")
                    verified_download(
                        asset, weights, cancel,
                        lambda received: self._update(model.id, downloaded_bytes=complete + received,
                                                      phase="verifying" if received == asset.size else "downloading"),
                    )
                    complete += asset.size
                with self.lock:
                    self._update(model.id, phase="ready", downloaded_bytes=complete)
                    self._sync_workers()
        except DownloadCancelled:
            self._update(model.id, phase="idle")
        except Exception as exc:
            if cancel.is_set():
                self._update(model.id, phase="idle")
            else:
                logger.warning("Could not prepare local diffusion model %s", model.id, exc_info=True)
                error = str(exc) if isinstance(exc, RuntimeError) else "The model could not finish downloading. Try again to resume the download."
                self._update(model.id, phase="error", error=error)
        finally:
            with self.lock:
                self.jobs.pop(model.id, None)
                if cancel.is_set() and model.id in self.desired and self.states[model.id]["phase"] != "ready":
                    self._start(model.id)
