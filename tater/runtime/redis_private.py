"""Private transport and installation credentials for Tater's managed Redis."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import subprocess
import tempfile

REDIS_VERSION = "6.2.24"
REDIS_SOURCE_SHA256 = "c3f112749c7cb108597713469cc9beed305e91f036fba313ce8dcbad829f5821"
# Explicit security floors, not a comparison across unrelated release branches.
_SECURITY_FLOORS = {(6, 2): 24, (7, 2): 17, (7, 4): 12, (8, 2): 12, (8, 4): 9,
                    (8, 6): 9, (8, 8): 5, (8, 10): 4, (8, 12): 1}


def private_directory(path: Path) -> Path:
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
        raise PermissionError("Internal Redis needs a private directory owned by the current OS user.")
    path.chmod(0o700)
    if path.stat().st_mode & 0o077:
        raise PermissionError("Internal Redis needs filesystem permission enforcement for its private directory.")
    return path


def security_paths(data_path: Path, runtime_root: Path) -> dict[str, Path]:
    identity = hashlib.sha256(str(data_path.resolve()).encode()).hexdigest()[:20]
    private = runtime_root / "redis-private" / identity
    # AF_UNIX paths have a short platform limit (104 bytes on macOS). Keep the
    # socket off external data volumes, whose ownership enforcement may be off.
    socket_dir = Path(tempfile.gettempdir()) / f"tater-r-{os.getuid()}-{identity[:16]}"
    return {"auth_path": private / "credentials.json", "socket_path": socket_dir / "s.sock"}


def credentials(path: Path) -> dict[str, str]:
    private_directory(path.parent.parent)
    private_directory(path.parent)
    if not path.exists() and not path.is_symlink():
        record = {"username": "tater_" + secrets.token_hex(8), "password": secrets.token_urlsafe(48)}
        fd, temporary = tempfile.mkstemp(prefix=".credentials-", dir=path.parent)
        try:
            with os.fdopen(fd, "w") as stream:
                os.fchmod(stream.fileno(), 0o600)
                json.dump(record, stream)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, path)  # Publish a complete file only; never overwrite another creator.
            except FileExistsError:
                pass
        finally:
            os.unlink(temporary)
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(fd) as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise PermissionError("Internal Redis credential ownership is invalid.")
        os.fchmod(stream.fileno(), 0o600)
        if os.fstat(stream.fileno()).st_mode & 0o077:
            raise PermissionError("Internal Redis credentials need owner-only permissions.")
        try:
            value = json.load(stream)
        except (ValueError, UnicodeError):
            raise ValueError("Internal Redis credentials are damaged; restore the private credential backup.") from None
    if not isinstance(value, dict):
        raise ValueError("Internal Redis credentials are invalid.")
    username, password = value.get("username", ""), value.get("password", "")
    if not isinstance(username, str) or not re.fullmatch(r"tater_[0-9a-f]{16}", username):
        raise ValueError("Internal Redis credentials are invalid.")
    if not isinstance(password, str) or not re.fullmatch(r"[A-Za-z0-9_-]{64}", password):
        raise ValueError("Internal Redis credentials are invalid.")
    return {"username": username, "password": password}


def supported_version(version: str) -> bool:
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)", version)
    if not match:
        return False
    major, minor, patch = map(int, match.groups())
    floor = _SECURITY_FLOORS.get((major, minor))
    return floor is not None and patch >= floor


def executable_version(path: str) -> str:
    try:
        result = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=5, check=True)
        match = re.search(r"Redis server v=(\d+\.\d+\.\d+)\b", result.stdout)
        return match.group(1) if match else ""
    except (OSError, subprocess.SubprocessError):
        return ""
