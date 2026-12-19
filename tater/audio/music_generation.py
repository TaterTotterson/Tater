"""Shared local song generation for Verba."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import io
import logging
import math
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import tarfile
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import aiohttp
import requests

from tater.audio import music_library
from tater.llm.runtime import redis_client
from tater.runtime.paths import agent_lab_path

logger = logging.getLogger(__name__)
SETTINGS_KEY = "tater:music_generation"
LICENSE_URL = "https://huggingface.co/ACE-Music/ACE-Music-V1-Flash/blob/main/LICENSE"
ACE_MUSIC_URL = "https://acemusic.ai"
CLI_VERSION = "0.1.2"
RELEASE_URL = f"https://github.com/ACE-Music/ACE-Music-V1-Flash/releases/download/v{CLI_VERSION}"
RELEASES = {
    ("Darwin", "arm64"): ("acemusic-darwin-arm64.tar.gz", "821e170a869251355893ea8e16714a94ddb7a6b1cabb2538b4546a5d846d3888"),
    ("Linux", "x86_64"): ("acemusic-linux-x86_64.tar.gz", "6e7826040cf6b85bb810f7f261d9a38a6b4dfa59ba76ff07538d1d09a931f714"),
}
MAX_SONG_BYTES = 32 * 1024 * 1024
END_STATES = {"failed", "paused", "stopped"}
DOWNLOAD_PROGRESS = re.compile(
    r"\s*(?P<percent>\d+(?:\.\d+)?)%\s+"
    r"(?P<downloaded>\d+(?:\.\d+)?)\s*/\s*(?P<total>\d+(?:\.\d+)?\s+[KMGT]?i?B)"
    r"(?:\s+(?P<rate>\d+(?:\.\d+)?\s+[KMGT]?i?B/s))?(?:\s+\S.*)?\s*"
)
RUNTIME_ENV_KEYS = {
    "HOME", "USER", "LOGNAME", "PATH", "TMPDIR", "LANG", "LC_ALL", "TZ",
    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE", "LD_LIBRARY_PATH",
}


@dataclass(frozen=True)
class GeneratedMusic:
    audio_bytes: bytes
    title: str
    duration_seconds: float
    filename: str = "ace-song.mp3"
    content_type: str = "audio/mpeg"
    attribution_name: str = "ACE Music"
    attribution_url: str = ACE_MUSIC_URL
    track_id: str = ""


class MusicGenerationUnavailable(RuntimeError):
    """The configured generator cannot accept a request right now."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _setting(client, field: str) -> str:
    value = client.hget(SETTINGS_KEY, field)
    return value.decode() if isinstance(value, bytes) else str(value or "")


def ace_music_enabled(client=None) -> bool:
    store = redis_client if client is None else client
    return _setting(store, "enabled") == "1"


def _keep_loaded(store) -> bool:
    # Existing enabled installations used startup loading before this preference.
    value = _setting(store, "keep_loaded")
    return value == "1" if value else ace_music_enabled(store)


def _release():
    return RELEASES.get((platform.system(), platform.machine()))


def _read_download_progress(log_path: Path, start: int) -> dict | None:
    # ACE Music writes carriage-return updates followed by the active file name.
    try:
        with log_path.open("rb") as log:
            end = log.seek(0, os.SEEK_END)
            if end <= start:
                return None
            log.seek(max(start, end - 8192))
            lines = log.read(end - log.tell()).decode("utf-8", "replace").splitlines()
    except OSError:
        return None
    for line in reversed(lines):
        match = DOWNLOAD_PROGRESS.fullmatch(line.removeprefix("\x1b[K"))
        if match:
            percent = float(match["percent"])
            if 0 <= percent <= 100:
                return {
                    "percent": percent,
                    "transferred": f"{match['downloaded']} / {match['total']}",
                    "rate": match["rate"] or "",
                }
    return None


def _install_cli(root: Path) -> Path:
    archive_name, expected = _release()
    directory = root / f"runtime-{CLI_VERSION}"
    directory.mkdir(parents=True, exist_ok=True)
    executable = directory / "acemusic"
    if executable.is_file():
        return executable
    with requests.get(f"{RELEASE_URL}/{archive_name}", stream=True, timeout=(10, 30)) as response:
        response.raise_for_status()
        archive_bytes = bytearray()
        for chunk in response.iter_content(128 * 1024):
            archive_bytes.extend(chunk)
            if len(archive_bytes) > 24 * 1024 * 1024:
                raise RuntimeError("ACE Music runtime archive exceeds the expected size.")
    if hashlib.sha256(archive_bytes).hexdigest() != expected:
        raise RuntimeError("ACE Music runtime download failed its checksum.")
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        members = [member for member in archive.getmembers() if member.isfile() and Path(member.name).name == "acemusic"]
        if len(members) != 1:
            raise RuntimeError("ACE Music runtime archive is missing the executable.")
        with archive.extractfile(members[0]) as binary, tempfile.NamedTemporaryFile(dir=directory, delete=False) as output:
            temporary = Path(output.name)
            try:
                shutil.copyfileobj(binary, output)
                output.flush()
                temporary.chmod(0o700)
                temporary.replace(executable)
            finally:
                temporary.unlink(missing_ok=True)
    return executable


class _AceMusicRuntime:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.worker = None
        self.process = None
        self.cancel = threading.Event()
        self.restart_requested = False
        self.phase = "idle"
        self.error = ""
        self.url = ""
        self.download_log: tuple[Path, int] | None = None
        self.keep_loaded = True
        self.users = 0
        self.idle_timer = None

    def _cancel_idle(self):
        if self.idle_timer:
            self.idle_timer.cancel()
            self.idle_timer = None

    def _schedule_idle(self, delay=15 * 60):
        self._cancel_idle()
        if self.keep_loaded or self.users or self.phase != "ready" or self.cancel.is_set():
            return

        def unload():
            with self.lock:
                if self.idle_timer is not timer or self.keep_loaded or self.users or self.phase != "ready":
                    return
                self.idle_timer = None
                process, self.process = self.process, None
                self.url, self.phase = "", "downloaded"
            self._terminate(process)

        timer = self.idle_timer = threading.Timer(delay, unload)
        timer.daemon = True
        timer.start()

    @contextlib.asynccontextmanager
    async def session(self, on_progress):
        """Reserve the server from first load through the final library write."""
        with self.lock:
            self.users += 1
            self._cancel_idle()
        try:
            with self.lock:
                if self.phase == "downloaded":
                    self.start()
                waiting = self.phase in {"preparing", "warming", "downloaded"}
            if waiting:
                if on_progress:
                    on_progress("loading")
                async with asyncio.timeout(360):
                    while self.status()["phase"] in {"preparing", "warming", "downloaded"}:
                        await asyncio.sleep(0.25)
            yield self.ready_url()
        finally:
            with self.lock:
                self.users -= 1
                self._schedule_idle()

    def _check_process(self) -> None:
        if self.phase == "ready" and (self.process is None or self.process.poll() is not None):
            self.phase, self.error = "error", "The ACE Music runtime stopped. Select Retry to load it again."

    def status(self) -> dict:
        with self.lock:
            self._check_process()
            result = {"phase": self.phase, "error": self.error}
            download_log = self.download_log if self.phase == "downloading" else None
        if download_log:
            result["download_progress"] = _read_download_progress(*download_log)
        return result

    def start(self, *, keep_loaded: bool | None = None) -> None:
        with self.lock:
            if keep_loaded is not None and keep_loaded != self.keep_loaded:
                self.keep_loaded = keep_loaded
                self._schedule_idle(delay=0)
            if self.worker and self.worker.is_alive():
                self.restart_requested = self.cancel.is_set() or self.phase == "downloaded"
                return
            self._check_process()
            if self.phase == "ready" or (self.phase == "downloaded" and not self.keep_loaded and not self.users):
                return
            self.cancel = threading.Event()
            self.phase, self.error, self.url = "preparing", "", ""
            self.download_log = None
            self.worker = threading.Thread(target=self._prepare, daemon=True, name="tater-ace-music")
            self.worker.start()

    def _launch(self, args, env, log):
        with self.lock:
            if self.cancel.is_set():
                raise RuntimeError("ACE Music startup was canceled.")
            self.process = subprocess.Popen(
                args, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            return self.process

    def _prepare(self) -> None:
        root = agent_lab_path("models", "ace-music-flash")
        try:
            if _release() is None:
                raise RuntimeError("The managed ACE Music runtime supports Apple silicon and x86-64 Linux.")
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            executable = _install_cli(root)
            models, songs = root / "weights", root / "songs"
            env = {
                key: value for key, value in os.environ.items()
                if key in RUNTIME_ENV_KEYS or key.startswith(("CUDA_", "NVIDIA_", "HIP_", "ROCR_", "HSA_"))
            }
            env.update({
                "XDG_CONFIG_HOME": str(root / "config"),
                "XDG_DATA_HOME": str(root / "data"),
                "XDG_CACHE_HOME": str(root / "cache"),
                "HF_HUB_DISABLE_TELEMETRY": "1",
            })
            log_path = root / "runtime.log"
            with log_path.open("ab") as log:
                marker = root / f"setup-{CLI_VERSION}"
                if not marker.is_file():
                    for stage, command in (("Installing dependencies", "setup"), ("Downloading model weights", "download")):
                        with self.lock:
                            self.phase = "installing" if command == "setup" else "downloading"
                            if command == "download":
                                self.download_log = (log_path, log.tell())
                        process = self._launch([executable, command, "--models", str(models), "--source", "huggingface"], env, log)
                        if process.wait() != 0:
                            raise RuntimeError(f"{stage} failed. See ACE Music runtime.log and retry.")
                    marker.touch()
                with self.lock:
                    if self.cancel.is_set():
                        return
                    if not self.keep_loaded and not self.users:
                        self.phase, self.process = "downloaded", None
                        return
                with socket.socket() as listener:
                    listener.bind(("127.0.0.1", 0))
                    port = listener.getsockname()[1]
                local_url = f"http://127.0.0.1:{port}"
                with self.lock:
                    self.phase = "warming"
                process = self._launch([executable, "serve", "--port", str(port), "--models", str(models), "--out", str(songs)], env, log)
            with requests.Session() as session:
                session.trust_env = False
                for _ in range(300):
                    if self.cancel.is_set():
                        return
                    if process.poll() is not None:
                        raise RuntimeError("ACE Music exited before it finished loading. See ACE Music runtime.log.")
                    try:
                        identity = session.get(f"{local_url}/api/identity", timeout=2, allow_redirects=False)
                        if identity.ok and identity.json().get("service") != "acemusic":
                            raise RuntimeError("The ACE Music port is occupied.")
                        if identity.ok:
                            info = session.get(f"{local_url}/api/info", timeout=2, allow_redirects=False).json()
                            if info.get("readiness") == "ready":
                                with self.lock:
                                    if not self.cancel.is_set():
                                        self.url, self.phase = local_url, "ready"
                                        self._schedule_idle()
                                return
                            if info.get("readiness") == "failed":
                                raise RuntimeError("ACE Music could not load its models. See ACE Music runtime.log.")
                    except (requests.RequestException, ValueError):
                        pass
                    self.cancel.wait(1)
            raise RuntimeError("ACE Music model warmup timed out. See ACE Music runtime.log.")
        except Exception as exc:
            if not self.cancel.is_set():
                logger.warning("[ace-music] startup failed", exc_info=True)
                with self.lock:
                    self.phase, self.error = "error", str(exc)
                self._stop_process()
        finally:
            with self.lock:
                self.worker = None
                if self.restart_requested:
                    self.restart_requested = False
                    self.start()

    def _stop_process(self) -> None:
        with self.lock:
            process = self.process
        self._terminate(process)

    @staticmethod
    def _terminate(process):
        if process and process.poll() is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGINT)
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=3)

    def stop(self) -> None:
        with self.lock:
            self._cancel_idle()
            self.cancel.set()
            self.restart_requested = False
            self.url = ""
            worker = self.worker
        self._stop_process()
        if worker and worker.is_alive():
            worker.join(timeout=4)
        with self.lock:
            self.phase, self.error = "idle", ""

    def ready_url(self) -> str:
        with self.lock:
            self._check_process()
            if self.phase == "ready" and self.url:
                return self.url
            if self.phase == "error":
                raise MusicGenerationUnavailable(
                    "music_setup_failed", "ACE Music couldn’t load. Open Music generation in Tater settings and select Retry.",
                )
            message = "ACE Music is still downloading its models." if self.phase == "downloading" else "ACE Music is still preparing."
            raise MusicGenerationUnavailable(
                "music_preparing", f"{message} Check Music generation in Tater settings and try again when it’s ready.",
            )


runtime = _AceMusicRuntime()
_settings_lock = threading.Lock()


def require_music_ready(*, allow_loading=False) -> str:
    """Preflight may accept installed models that can load during the request."""
    if not ace_music_enabled():
        raise MusicGenerationUnavailable("music_disabled", "Enable ACE Music in Tater’s Music generation settings first.")
    with runtime.lock:
        if allow_loading and runtime.phase in {"downloaded", "preparing", "warming"}:
            return ""
        return runtime.ready_url()


def music_generation_status(client=None) -> dict:
    store = redis_client if client is None else client
    enabled = ace_music_enabled(store)
    return {
        "enabled": enabled,
        "keep_loaded": _keep_loaded(store),
        "license_url": LICENSE_URL,
        "supported": _release() is not None,
        **(runtime.status() if enabled else {"phase": "idle", "error": ""}),
    }


def warm_music_generation(client=None) -> None:
    store = redis_client if client is None else client
    with _settings_lock:
        if ace_music_enabled(store):
            runtime.start(keep_loaded=_keep_loaded(store))


def configure_music_generation(enabled: bool, *, client=None, keep_loaded: bool | None = None) -> dict:
    store = redis_client if client is None else client
    if not isinstance(enabled, bool):
        raise ValueError("Choose whether to enable ACE Music.")
    with _settings_lock:
        if keep_loaded is not None and (type(keep_loaded) is not bool or not enabled or not ace_music_enabled(store)):
            raise ValueError("Enable ACE Music before changing how it loads.")
        if enabled:
            if _release() is None:
                raise ValueError("The managed ACE Music runtime supports Apple silicon and x86-64 Linux.")
            pinned = _keep_loaded(store) if keep_loaded is None else keep_loaded
            store.hset(SETTINGS_KEY, "keep_loaded", "1" if pinned else "0")
            store.hset(SETTINGS_KEY, "enabled", "1")
            runtime.start(keep_loaded=pinned)
        else:
            store.hset(SETTINGS_KEY, "enabled", "0")
            runtime.stop()
    return music_generation_status(store)


async def generate_music(
    prompt: str, *, lyrics: str = "", duration_seconds: float | None = None,
    on_progress: Callable[[str], None] | None = None,
) -> GeneratedMusic:
    """Render a song and save the finished MP3 in Tater's shared music library."""
    caption = str(prompt or "").strip()
    if not caption:
        raise ValueError("Provide a description for the song.")
    require_music_ready(allow_loading=True)
    payload: dict = {"caption": caption, "lyrics": str(lyrics or "")}
    if duration_seconds is not None:
        duration = float(duration_seconds)
        if not math.isfinite(duration):
            raise ValueError("Song duration must be a finite number of seconds.")
        payload["duration"] = max(0.08, min(600, duration))
    async with runtime.session(on_progress) as url:
        return await _render_song(url, caption, payload, on_progress)


async def _render_song(url, caption, payload, on_progress) -> GeneratedMusic:
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout, trust_env=False) as session:
        async with session.post(f"{url}/api/sessions", json=payload, allow_redirects=False) as response:
            response.raise_for_status()
            song = await response.json()
        song_id = str(song.get("id") or "")
        if not music_library.SONG_ID.fullmatch(song_id):
            raise RuntimeError("ACE Music returned an invalid song ID.")
        song_url = f"{url}/api/sessions/{song_id}"
        last_state = ""
        try:
            async with asyncio.timeout(1800):
                while True:
                    state = str(song.get("status") or "")
                    if state != last_state and on_progress:
                        on_progress(state)
                    last_state = state
                    if state == "complete":
                        break
                    if state in END_STATES:
                        raise RuntimeError(f"ACE Music generation {state}.")
                    await asyncio.sleep(1)
                    async with session.get(song_url, allow_redirects=False) as response:
                        response.raise_for_status()
                        song = await response.json()
            audio = bytearray()
            async with session.get(f"{song_url}/mp3", allow_redirects=False) as response:
                response.raise_for_status()
                async for chunk in response.content.iter_chunked(128 * 1024):
                    audio.extend(chunk)
                    if len(audio) > MAX_SONG_BYTES:
                        raise RuntimeError("ACE Music returned more audio than expected.")
            if not audio:
                raise RuntimeError("ACE Music returned an empty song.")
        except (asyncio.CancelledError, TimeoutError):
            with contextlib.suppress(aiohttp.ClientError, TimeoutError):
                async with session.post(f"{song_url}/stop", json={}, allow_redirects=False, timeout=aiohttp.ClientTimeout(total=5)):
                    pass
            raise
        metadata = song.get("song") or {}
        audio_bytes = bytes(audio)
        track = await asyncio.to_thread(
            music_library.save_track, song_id, str(metadata.get("title") or caption),
            float(metadata.get("seconds") or (song.get("options") or {}).get("duration") or payload.get("duration") or 0),
            audio_bytes,
        )
        # ACE keeps rendering intermediates in its managed library. Discard them
        # once the final MP3 is safely in Tater's library.
        try:
            async with session.post(
                f"{url}/api/library", json={"action": "delete_song", "id": song_id},
                timeout=aiohttp.ClientTimeout(total=5), allow_redirects=False,
            ) as response:
                response.raise_for_status()
        except (aiohttp.ClientError, TimeoutError):
            logger.warning("Could not remove ACE Music rendering files for %s", song_id)
        return GeneratedMusic(audio_bytes, track.title, track.duration_seconds, filename=track.filename, track_id=track.id)
