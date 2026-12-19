"""Install pinned image runtime and weight files, with resumable transfers."""

import hashlib
import os
import re
import shutil
import tempfile
import threading
from pathlib import Path
from typing import Callable
from zipfile import ZipFile

import requests

from tater.images.catalog import Download


class DownloadCancelled(Exception):
    pass


def verified_download(
    asset: Download, directory: Path, cancel: threading.Event, progress: Callable[[int], None],
) -> Path:
    if cancel.is_set():
        raise DownloadCancelled()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = directory / asset.filename
    if target.is_file() and target.stat().st_size == asset.size:
        progress(asset.size)
        return target

    part = target.with_suffix(target.suffix + ".part")
    received = part.stat().st_size if part.is_file() else 0
    if received > asset.size:
        part.unlink()
        received = 0
    progress(received)

    if received < asset.size:
        headers = {"Accept-Encoding": "identity"}
        if received:
            headers["Range"] = f"bytes={received}-"
        with requests.get(asset.url, headers=headers, stream=True, timeout=(10, 20)) as response:
            response.raise_for_status()
            if response.status_code == 206:
                expected = f"bytes {received}-{asset.size - 1}/{asset.size}"
                if response.headers.get("Content-Range") != expected:
                    raise RuntimeError("The download server returned a mismatched file range.")
            elif response.status_code == 200:
                received = 0
            else:
                raise RuntimeError("The download server returned an unexpected response.")
            with part.open("ab" if received else "wb") as output:
                for chunk in response.iter_content(1024 * 1024):
                    if cancel.is_set():
                        raise DownloadCancelled()
                    received += len(chunk)
                    if received > asset.size:
                        raise RuntimeError("The download exceeded the expected file size.")
                    output.write(chunk)
                    progress(received)

    if received != asset.size:
        raise RuntimeError("The download ended early. Retry to resume downloading the file.")
    digest = hashlib.sha256()
    with part.open("rb") as file:
        while chunk := file.read(4 * 1024 * 1024):
            if cancel.is_set():
                raise DownloadCancelled()
            digest.update(chunk)
    if digest.hexdigest() != asset.sha256:
        part.unlink()
        raise RuntimeError("A downloaded file failed its checksum. Retry to download it again.")
    os.replace(part, target)
    return target


def install_engine(asset: Download, directory: Path, cancel: threading.Event) -> Path:
    destination = directory / asset.sha256[:12]
    executable = destination / "sd-cli"
    if executable.is_file():
        return executable
    archive_path = verified_download(asset, directory, cancel, lambda _: None)
    with tempfile.TemporaryDirectory(prefix=".install-", dir=directory) as temporary:
        staging = Path(temporary) / "engine"
        staging.mkdir(mode=0o700)
        with ZipFile(archive_path) as archive:
            for entry in archive.infolist():
                filename = Path(entry.filename).name
                if entry.is_dir() or not re.fullmatch(r"sd-cli|sd-server|lib[\w.-]+\.(?:dylib|so(?:\.\d+)*)", filename):
                    continue
                with archive.open(entry) as source, (staging / filename).open("xb") as output:
                    shutil.copyfileobj(source, output)
                (staging / filename).chmod(0o700)
        if not (staging / "sd-cli").is_file():
            raise RuntimeError("The image engine archive is missing its executable.")
        if cancel.is_set():
            raise DownloadCancelled()
        staging.rename(destination)
    return executable


def install_server(asset: Download, directory: Path, cancel: threading.Event) -> Path:
    """Upgrade an existing CLI-only install without replacing its shared libraries."""
    target = directory / asset.sha256[:12] / "sd-server"
    if target.is_file():
        return target
    archive_path = verified_download(asset, directory, cancel, lambda _: None)
    with archive_path.open("rb") as file:
        if hashlib.file_digest(file, "sha256").hexdigest() != asset.sha256:
            raise RuntimeError("The cached renderer failed verification.")
        with ZipFile(file) as archive, tempfile.TemporaryDirectory(dir=target.parent) as staging:
            entry = next(item for item in archive.infolist() if Path(item.filename).name == "sd-server")
            staged = Path(staging) / "sd-server"
            with archive.open(entry) as source, staged.open("xb") as output:
                shutil.copyfileobj(source, output)
            staged.chmod(0o700)
            if cancel.is_set():
                raise DownloadCancelled()
            os.replace(staged, target)
    return target
