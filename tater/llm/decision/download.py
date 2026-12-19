"""Fetch the public Tater Dual package without sending account or device identifiers."""
from __future__ import annotations

import hashlib
from concurrent.futures import CancelledError
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
import zipfile

import requests

from .checksums import FILES

REPO = "TaterTotterson/Tater-Dual-v1"
REVISION = "b0bd506300744776600fd6a39d715fade629df11"
CONFIG_SHA256 = "e2cd64a4696b8b960ddcfa9ca3b9cd3736a92e0d1ecfde17ec14bb508c8f22d3"
ARCHIVE_BYTES = 108398327
MODEL_ID = "tater-dual-v1"
_URL = f"https://huggingface.co/{REPO}/resolve/{REVISION}/"


def _check_cancelled(cancel):
    if cancel is not None and cancel.is_set():
        raise CancelledError()


def _fetch(name, dest, limit, digest, progress=None, cancel=None):
    for attempt in range(2):
        _check_cancelled(cancel)
        dest.seek(0)
        dest.truncate()
        checksum = hashlib.sha256()
        try:
            with requests.get(_URL + name, stream=True, timeout=(6, 25),
                              headers={"User-Agent": "Tater-Dual", "Accept-Encoding": "identity"}) as response:
                response.raise_for_status()
                for chunk in response.iter_content(256 * 1024):
                    _check_cancelled(cancel)
                    if dest.tell() + len(chunk) > limit:
                        raise ValueError("Unexpected Tater Dual download size")
                    checksum.update(chunk)
                    dest.write(chunk)
                    if progress:
                        progress(dest.tell(), limit)
            if checksum.hexdigest() != digest:
                raise ValueError("Unexpected Tater Dual download hash")
            dest.seek(0)
            return
        except requests.RequestException as exc:
            if attempt or (exc.response is not None and 400 <= exc.response.status_code < 500):
                raise
            time.sleep(1)


def install(root: Path, verify, progress, cancel=None):
    """Stage and verify before publishing. A repair replaces only managed files."""
    root.parent.mkdir(parents=True, exist_ok=True)
    if root.is_symlink():
        raise ValueError("Invalid model destination")
    with tempfile.TemporaryDirectory(prefix=".dual-", dir=root.parent) as temp:
        stage = Path(temp) / "verified"
        stage.mkdir()
        buf = io.BytesIO()
        _fetch("config.json", buf, 32768, CONFIG_SHA256, cancel=cancel)
        config = json.loads(buf.getvalue())
        if (config["model_id"] != MODEL_ID or config["bytes"] != ARCHIVE_BYTES
                or config["archive"] != f"{MODEL_ID}.zip"):
            raise ValueError("Invalid Tater Dual configuration")
        with (Path(temp) / "package.zip").open("w+b") as archive:
            _fetch(config["archive"], archive, ARCHIVE_BYTES, config["sha256"], progress, cancel)
            with zipfile.ZipFile(archive) as package:
                for name, (size, _) in FILES.items():
                    _check_cancelled(cancel)
                    if package.getinfo(name).file_size != size:
                        raise ValueError("Invalid model file size")
                    target = stage / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with package.open(name) as source, target.open("xb") as output:
                        shutil.copyfileobj(source, output)
                for name, digest in config["notices"].items():
                    content = package.read(name)
                    if Path(name).name != name or hashlib.sha256(content).hexdigest() != digest:
                        raise ValueError("Invalid package notice")
                    (stage / name).write_bytes(content)
        (stage / "config.json").write_bytes(buf.getvalue())
        verify(stage)
        _check_cancelled(cancel)
        if not root.exists():
            stage.rename(root)
        else:
            for path in stage.rglob("*"):
                if not path.is_file():
                    continue
                target = root / path.relative_to(stage)
                if target.parent.resolve() != root.resolve() / path.relative_to(stage).parent:
                    raise ValueError("Unexpected directory link in model installation")
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(path, target)
