#!/usr/bin/env python3
"""Build or copy Tater's checksum-pinned Redis, without a Python Redis wrapper."""
from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tater.runtime.redis_private import REDIS_VERSION, REDIS_SOURCE_SHA256, executable_version


def install(destination: Path, *, build=False):
    target = destination / "bin" / "redis-server"
    if target.is_file() and executable_version(str(target)) == REDIS_VERSION:
        print(f"Patched Redis {REDIS_VERSION} is ready")
        return
    resources = os.environ.get("TATER_APP_RESOURCES_DIR", "")
    bundled = Path(resources) / "Native/redis" if resources else None
    if not build and bundled and executable_version(str(bundled / "bin/redis-server")) == REDIS_VERSION:
        shutil.copytree(bundled, destination, dirs_exist_ok=True)
        print(f"Installed bundled Redis {REDIS_VERSION}")
        return
    if not shutil.which("make") or not (shutil.which("cc") or shutil.which("gcc")):
        raise RuntimeError("Building private Redis needs make and a C compiler. Install the platform build tools, then rerun setup.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="tater-redis-build-", dir=destination.parent) as temporary:
        root = Path(temporary)
        archive = root / "redis.tar.gz"
        url = f"https://download.redis.io/releases/redis-{REDIS_VERSION}.tar.gz"
        digest = hashlib.sha256()
        size = 0
        request = urllib.request.Request(url, headers={"User-Agent": "Tater-runtime-build"})
        with urllib.request.urlopen(request, timeout=45) as response, archive.open("wb") as stream:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > 32 * 1024 * 1024:
                    raise RuntimeError("Redis source archive exceeded the expected size.")
                digest.update(chunk)
                stream.write(chunk)
        if digest.hexdigest() != REDIS_SOURCE_SHA256:
            raise RuntimeError("Redis source checksum did not match; refusing to build.")
        with tarfile.open(archive) as package:
            for member in package.getmembers():
                relative = Path(member.name)
                if relative.is_absolute() or ".." in relative.parts or not (member.isfile() or member.isdir()):
                    raise RuntimeError("Unexpected entry in Redis source archive.")
            package.extractall(root)
        source = root / f"redis-{REDIS_VERSION}"
        env = dict(os.environ)
        if sys.platform == "darwin":
            env["MACOSX_DEPLOYMENT_TARGET"] = "15.0"
        subprocess.run(["make", "-C", str(source), "-j", os.environ.get("TATER_REDIS_BUILD_JOBS", "4"),
                        "redis-server", "MALLOC=libc", "BUILD_TLS=no"], check=True, env=env)
        built = source / "src/redis-server"
        if executable_version(str(built)) != REDIS_VERSION:
            raise RuntimeError("Built Redis version did not match the pinned release.")
        target.parent.mkdir(parents=True, exist_ok=True)
        staged = target.with_suffix(".new")
        shutil.copy2(built, staged)
        staged.chmod(0o755)
        if sys.platform == "darwin":
            subprocess.run(["codesign", "--force", "--sign", "-", str(staged)], check=True)
        staged.replace(target)
        shutil.copy2(source / "COPYING", destination / "COPYING")
        (destination / "VERSION").write_text(REDIS_VERSION + "\n")
        print(f"Built and verified Redis {REDIS_VERSION}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--build", action="store_true")
    args = parser.parse_args()
    install(args.destination, build=args.build)
