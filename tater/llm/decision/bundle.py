"""Built-in Tater Dual router. Only startup and explicit enablement may install assets."""
from __future__ import annotations

import asyncio
from concurrent.futures import CancelledError
import hashlib
import logging
from pathlib import Path
import platform
import threading
import time

from tater.runtime.paths import agent_lab_path
from .checksums import FILES
from .download import ARCHIVE_BYTES, MODEL_ID, REPO, REVISION, install

LABEL = "Tater Dual"
CONFIDENCE = 0.70
ENABLED_KEY = "tater:hydra:decision_router:tater_dual_enabled"
_log = logging.getLogger(__name__)
_lock = threading.Lock()
_state_lock = threading.RLock()
_settings_lock = threading.Lock()
_cancel = threading.Event()
_loaded = None
_loaded_key = None
_backend = ""
_worker = None
_state = dict(phase="pending", backend="", progress=0, error="", message="Waiting to load")


def directory() -> Path:
    return agent_lab_path("models", "decision", MODEL_ID)


def status():
    with _state_lock:
        return dict(_state, enabled=not _cancel.is_set(), id=MODEL_ID, name=LABEL,
                    version=MODEL_ID.removeprefix("tater-dual-"), repo=REPO,
                    size_bytes=sum(size for size, _ in FILES.values()), download_bytes=ARCHIVE_BYTES)


def uses_examples():
    """Only preloaded models with a shared capability matcher can use examples."""
    with _state_lock:
        return getattr(getattr(_loaded, "primary", None), "matcher", None) is not None


def enabled(store):
    """Use a separate preference so legacy GGUF settings do not opt users out."""
    value = store.get(ENABLED_KEY)
    if isinstance(value, bytes):
        value = value.decode("ascii", errors="ignore")
    return str(value).strip().lower() not in {"0", "false", "off", "no", "disabled"}


def configure(store, value=None):
    """Apply the saved preference at startup or persist and apply a UI change."""
    with _settings_lock:
        if value is None:
            try:
                value = enabled(store)
            except Exception as exc:
                # Don't start a download when we can't tell whether the user opted out.
                _log.warning("Could not read the Tater Dual preference (%s). Using full planning.", type(exc).__name__)
                unload(disabled=True)
                message = "Could not read your Tater Dual setting. Using full planning."
                _update("error", message, error=message)
                return status()
        else:
            if store.set(ENABLED_KEY, "1" if value else "0") is False:
                raise RuntimeError("Could not save the Tater Dual setting.")
        if value:
            start()
        else:
            unload(disabled=True)
        return status()


def _update(phase, message, progress=None, *, backend="", error="", cancel=None):
    with _state_lock:
        if cancel is not None and cancel.is_set():
            raise CancelledError()
        _state.update(phase=phase, message=message, progress=progress, backend=backend, error=error)


def _fingerprint(root):
    key = [root]
    for name, (size, _) in FILES.items():
        path = root / name
        stat = path.stat()
        if stat.st_size != size or not path.is_file() or path.is_symlink():
            raise ValueError(f"Invalid Tater Dual asset {name}")
        key.append((stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns))
    return tuple(key)


def installed():
    try:
        _fingerprint(directory())
    except (OSError, ValueError):
        return False
    return True


def verify(root):
    before = _fingerprint(root)
    for name, (_, digest) in FILES.items():
        with (root / name).open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"Unexpected checksum for {name}")
    if before != _fingerprint(root):
        raise ValueError("Tater Dual files changed during validation")


def unload(*, disabled=False):
    global _loaded, _loaded_key, _backend, _cancel, _worker
    # A slow provider initialization must not block switching to full planning.
    with _state_lock:
        _cancel.set()
        _worker = None
        _loaded = _loaded_key = None
        _backend = ""
        if disabled:
            _update("disabled", "Hydra uses full planning for every request.")
        else:
            _cancel = threading.Event()
            _update("pending", "Waiting to load", 0)


def _probe(router):
    """Use synthetic input only. Include dynamic shapes as well as steady-state latency."""
    times = []
    for batch in (["Test", "Testing the router"], ["Set a short timer"], ["Play some music"]):
        started = time.perf_counter()
        for model in (router.primary, router.reviewer):
            model.encoder.encode(batch)
        times.append(time.perf_counter() - started)
    return min(times[1:])


def _choose_router(root, *, cancel=None):
    from .encoder import available_accelerator, ort
    from .router import TaterRouter

    provider = available_accelerator()
    if not provider:
        return TaterRouter(root), "CPU"
    # Quantized graphs can spend more time moving between providers than
    # computing. Remember a successful comparison per device/runtime version.
    key = repr((REVISION, provider, ort.__version__, platform.system(), platform.machine(), platform.release()))
    cache = root.parent / (".dual-" + hashlib.sha256(key.encode()).hexdigest()[:16])
    try:
        preference = cache.read_text().strip()
    except (OSError, UnicodeError):
        preference = ""
    if preference == "CPU":
        return TaterRouter(root), "CPU"
    _update("loading", "Checking hardware acceleration", 96, cancel=cancel)
    try:
        accelerated = TaterRouter(root, accelerator=provider)
        if any(provider not in m.encoder.session.get_providers()
               for m in (accelerated.primary, accelerated.reviewer)):
            raise RuntimeError("Accelerator unavailable")
        gpu_time = _probe(accelerated)
        if preference == provider:
            return accelerated, provider.removesuffix("ExecutionProvider") + " + CPU"
    except Exception as exc:
        _log.warning("Tater Dual accelerator unavailable (%s). Using CPU.", type(exc).__name__)
        return TaterRouter(root), "CPU"
    cpu = TaterRouter(root)
    cpu_time = _probe(cpu)
    use_gpu = gpu_time < cpu_time
    try:
        cache.write_text(provider if use_gpu else "CPU")
    except OSError:
        pass
    if use_gpu:
        return accelerated, provider.removesuffix("ExecutionProvider") + " + CPU"
    return cpu, "CPU"


def load(*, cpu_only=False, cancel=None):
    global _loaded, _loaded_key, _backend
    cancel = cancel or _cancel
    root = directory()
    with _lock:
        if cancel.is_set():
            raise CancelledError()
        key = _fingerprint(root)
        with _state_lock:
            if cancel.is_set():
                raise CancelledError()
            if _loaded is not None and _loaded_key == key and (not cpu_only or _backend == "CPU"):
                if _state["phase"] != "loaded":
                    _update("loaded", f"Ready on {_backend}", 100, backend=_backend)
                return _loaded
        verify(root)
        if cpu_only:
            from .router import TaterRouter
            model, backend = TaterRouter(root), "CPU"
        else:
            model, backend = _choose_router(root, cancel=cancel)
        if key != _fingerprint(root):
            raise ValueError("Tater Dual files changed during startup")
        with _state_lock:
            if cancel.is_set():
                raise CancelledError()
            _loaded, _loaded_key, _backend = model, key, backend
            _update("loaded", f"Ready on {backend}", 100, backend=backend)
        return model


def prepare(cancel=None):
    """Check locally first. A missing or corrupt package never blocks the base planner."""
    cancel = cancel or _cancel

    def progress(received, total):
        _update("downloading", f"Downloading {received / 1e6:.1f} of {total / 1e6:.1f} MB",
                min(90, round(received / total * 90)), cancel=cancel)

    try:
        root = directory()
        _update("verifying", "Checking installed files", 0, cancel=cancel)
        try:
            verify(root)
        except (FileNotFoundError, ValueError):
            progress(0, ARCHIVE_BYTES)
            install(root, verify, progress, cancel)
        _update("loading", "Loading both encoders", 94, cancel=cancel)
        load(cancel=cancel)
    except CancelledError:
        pass
    except Exception as exc:
        with _state_lock:
            if not cancel.is_set():
                _log.warning("Tater Dual unavailable (%s). Hydra will use full planning.", type(exc).__name__)
                message = "Tater Dual is unavailable. Using full planning. Tater will retry at next startup."
                _update("error", message, error=message)
    return status()


def start():
    global _worker, _cancel
    with _state_lock:
        if _cancel.is_set():
            _cancel = threading.Event()
        if _worker and _worker.is_alive():
            return
        if _state["phase"] == "loaded" and _loaded is not None:
            return
        _state.update(phase="verifying", message="Checking installed files", progress=0, error="")
        _worker = threading.Thread(target=prepare, args=(_cancel,), name="tater-dual-startup", daemon=True)
        _worker.start()


async def route(**turn):
    started = time.perf_counter()
    cancel = _cancel
    state = status()
    if state["phase"] not in ("pending", "loaded"):
        raise RuntimeError("Tater Dual is unavailable. Using full planning.")
    try:
        router = await asyncio.to_thread(load, cancel=cancel)
        try:
            result = await router.route(**turn)
        except Exception as exc:
            if cancel.is_set() or isinstance(exc, ValueError) or status()["backend"] == "CPU":
                raise
            # Some GPU providers reject new input shapes after successful startup.
            router = await asyncio.to_thread(load, cpu_only=True, cancel=cancel)
            result = await router.route(**turn)
        if cancel.is_set():
            raise CancelledError()
    except Exception as exc:
        raise RuntimeError("Tater Dual could not route this turn. Using full planning.") from exc
    result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 3)
    return result
