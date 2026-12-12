import asyncio
from collections import deque
from functools import wraps
import threading
import difflib
import json
import os
import platform as host_platform
import re
import shlex
import shutil
import signal
import stat as stat_module
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List

from tater.extensions.tools import AGENT_LAB_DIR

from .policy import display_agent_path, explain_policy_block, normalize_argv, resolve_spudex_cwd, resolve_spudex_directory, resolve_spudex_file_path, validate_spudex_command
from .settings import get_spudex_settings
from . import ssh_credentials


SPUDEX_DIR = AGENT_LAB_DIR / "spudex"
SESSIONS_DIR = SPUDEX_DIR / "sessions"

_ACTIVE_PROCESSES: dict[str, Any] = {}
_ACTIVE_TASKS: dict[str, asyncio.Task[Any]] = {}
_SESSION_LOCK = asyncio.Lock()
_META_LOCK = threading.RLock()
_SSH_PASSWORDS: dict[str, set[str]] = {}
_SSH_LOGINS: dict[str, dict[ssh_credentials.SSHAddress, str]] = {}
_VERIFIED_SSH_LOGINS: dict[str, dict[ssh_credentials.SSHAddress, str]] = {}
_DEFAULT_SUBPROCESS_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
_TERMINAL_BUILTINS = {"dir", "ls", "pwd"}


def _metadata_update(function):
    @wraps(function)
    def update(*args, **kwargs):
        with _META_LOCK:
            return function(*args, **kwargs)
    return update


def _now() -> float:
    return time.time()


def _ensure_dirs() -> None:
    SESSIONS_DIR.mkdir(parents=True, exist_ok=True)


def _full_access_enabled(settings: Dict[str, Any]) -> bool:
    if "full_access" in settings:
        return bool(settings.get("full_access"))
    return not bool(settings.get("policy_enabled", True))


def _subprocess_env(*, full_access: bool = False) -> dict[str, str]:
    source = os.environ
    env: dict[str, str] = dict(source) if full_access else {}
    current_path = str(source.get("PATH") or "").strip()
    if current_path:
        parts = [part for part in current_path.split(os.pathsep) if part]
        for part in _DEFAULT_SUBPROCESS_PATH.split(":"):
            if part and part not in parts:
                parts.append(part)
        env["PATH"] = os.pathsep.join(parts)
    else:
        env["PATH"] = _DEFAULT_SUBPROCESS_PATH
    temp_dir = SPUDEX_DIR / "tmp"
    temp_dir.mkdir(parents=True, exist_ok=True)
    env["SPUDEX_AGENT_LAB"] = str(AGENT_LAB_DIR)
    if not full_access:
        env["HOME"] = str(AGENT_LAB_DIR)
        env["TMPDIR"] = str(temp_dir)
        env["TEMP"] = str(temp_dir)
        env["TMP"] = str(temp_dir)
    for key in (
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "TZ",
        "USER",
        "LOGNAME",
        "SystemRoot",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
    ):
        value = str(source.get(key) or "").strip()
        if value:
            env[key] = value
    return env


def _host_shell_argv(command: str) -> List[str]:
    text = str(command or "").strip()
    if os.name == "nt":
        shell = str(os.environ.get("COMSPEC") or "cmd.exe").strip() or "cmd.exe"
        return [shell, "/d", "/s", "/c", text]

    preferred = str(os.environ.get("SHELL") or "").strip()
    if not preferred or not Path(preferred).is_absolute() or not Path(preferred).exists():
        preferred = "/bin/zsh" if host_platform.system().strip().lower() == "darwin" else "/bin/sh"
    return [preferred, "-lc", text]


def _is_standalone_cd(command: Any, argv: List[str]) -> bool:
    if not argv or Path(str(argv[0] or "")).name.lower() != "cd":
        return False
    raw = str(command or "").strip()
    if not raw:
        return len(argv) <= 2
    try:
        lexer = shlex.shlex(raw, posix=os.name != "nt", punctuation_chars=";&|<>")
        lexer.whitespace_split = True
        tokens = list(lexer)
    except ValueError:
        return False
    return len(tokens) <= 2 and bool(tokens) and str(tokens[0]).lower() == "cd"


def _isolated_exec_argv(
    argv: List[str],
    *,
    cwd: Path,
    settings: Dict[str, Any],
) -> tuple[List[str], str]:
    if _full_access_enabled(settings):
        return list(argv), "full_access"
    if str(settings.get("sandbox_mode") or "agent_lab").strip().lower() != "agent_lab":
        return list(argv), "policy_only"

    system = host_platform.system().strip().lower()
    allow_network = bool(settings.get("allow_network"))
    if system == "darwin" and shutil.which("sandbox-exec"):
        network_rule = "(allow network*)" if allow_network else ""
        profile = " ".join(
            part
            for part in (
                "(version 1)",
                "(deny default)",
                "(allow process*)",
                "(allow sysctl-read)",
                "(allow file-read*)",
                "(allow file-write*)",
                network_rule,
            )
            if part
        )
        return ["/usr/bin/sandbox-exec", "-p", profile, *argv], "macos_sandbox"

    bubblewrap = shutil.which("bwrap") if system == "linux" else None
    if bubblewrap:
        wrapped = [
            bubblewrap,
            "--die-with-parent",
            "--new-session",
            "--bind",
            "/",
            "/",
            "--chdir",
            str(cwd),
        ]
        if not allow_network:
            wrapped.append("--unshare-net")
        wrapped.extend(["--", *argv])
        return wrapped, "bubblewrap"

    return list(argv), "policy_only"


class _PosixSpawnProcess:
    """Small asyncio-compatible process handle for fork-safe macOS launches."""

    def __init__(
        self,
        pid: int,
        *,
        stdout: asyncio.StreamReader,
        stderr: asyncio.StreamReader,
        transports: List[asyncio.Transport],
    ) -> None:
        self.pid = int(pid)
        self.stdout = stdout
        self.stderr = stderr
        self.returncode: int | None = None
        self._transports = transports
        self._wait_task = asyncio.create_task(asyncio.to_thread(os.waitpid, self.pid, 0))

    async def wait(self) -> int:
        if self.returncode is None:
            _pid, status = await asyncio.shield(self._wait_task)
            self.returncode = int(os.waitstatus_to_exitcode(status))
        return self.returncode

    def terminate(self) -> None:
        os.killpg(self.pid, signal.SIGTERM)

    def kill(self) -> None:
        os.killpg(self.pid, signal.SIGKILL)


async def _stream_reader_for_fd(fd: int) -> tuple[asyncio.StreamReader, asyncio.Transport]:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    pipe = os.fdopen(fd, "rb", buffering=0)
    try:
        transport, _ = await loop.connect_read_pipe(lambda: protocol, pipe)
    except BaseException:
        pipe.close()
        raise
    return reader, transport


async def _spawn_macos_process(
    argv: List[str],
    *,
    cwd: Path,
    env: Dict[str, str],
) -> _PosixSpawnProcess:
    """Launch without fork so native macOS at-fork handlers cannot crash the child."""

    shell_argv = [
        "/bin/sh",
        "-c",
        f"cd -- {shlex.quote(str(cwd))} && exec {shlex.join(str(item) for item in argv)}",
    ]
    stdout_read, stdout_write = os.pipe()
    stderr_read, stderr_write = os.pipe()
    file_actions = [
        (os.POSIX_SPAWN_DUP2, stdout_write, 1),
        (os.POSIX_SPAWN_DUP2, stderr_write, 2),
        (os.POSIX_SPAWN_CLOSE, stdout_read),
        (os.POSIX_SPAWN_CLOSE, stderr_read),
        (os.POSIX_SPAWN_CLOSE, stdout_write),
        (os.POSIX_SPAWN_CLOSE, stderr_write),
    ]
    try:
        restore_signals = tuple(
            int(value)
            for value in (
                getattr(signal, "SIGPIPE", None),
                getattr(signal, "SIGXFZ", None),
                getattr(signal, "SIGXFSZ", None),
            )
            if value is not None
        )
        pid = os.posix_spawn(
            shell_argv[0],
            shell_argv,
            env,
            file_actions=file_actions,
            setsid=True,
            setsigdef=restore_signals,
        )
    except Exception:
        os.close(stdout_read)
        os.close(stderr_read)
        raise
    finally:
        os.close(stdout_write)
        os.close(stderr_write)

    transports: List[asyncio.Transport] = []
    stdout_connected = False
    try:
        stdout, stdout_transport = await _stream_reader_for_fd(stdout_read)
        transports.append(stdout_transport)
        stdout_connected = True
        stderr, stderr_transport = await _stream_reader_for_fd(stderr_read)
        transports.append(stderr_transport)
    except BaseException:
        try:
            os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        if not stdout_connected:
            os.close(stderr_read)
        for transport in transports:
            transport.close()
        await asyncio.to_thread(os.waitpid, pid, 0)
        raise
    return _PosixSpawnProcess(
        pid,
        stdout=stdout,
        stderr=stderr,
        transports=transports,
    )


async def _spawn_command_process(
    argv: List[str],
    *,
    cwd: Path,
    env: Dict[str, str],
) -> tuple[Any, str]:
    if host_platform.system().strip().lower() == "darwin" and hasattr(os, "posix_spawn"):
        return await _spawn_macos_process(argv, cwd=cwd, env=env), "posix_spawn"

    process_kwargs: Dict[str, Any] = {
        "cwd": str(cwd),
        "env": env,
        "stdout": asyncio.subprocess.PIPE,
        "stderr": asyncio.subprocess.PIPE,
    }
    if os.name != "nt":
        process_kwargs["start_new_session"] = True
    elif hasattr(subprocess, "CREATE_NEW_PROCESS_GROUP"):
        process_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    process = await asyncio.create_subprocess_exec(*argv, **process_kwargs)
    return process, "asyncio_subprocess"


async def _terminate_process(process: Any, *, force: bool = False) -> None:
    if process.returncode is not None:
        # A command can exit while its descendants keep stdout/stderr open.
        # The still-owned process group must not survive Stop in that case.
        if os.name != "nt" and any(owned is process for owned in _ACTIVE_PROCESSES.values()):
            try:
                if hasattr(process, "master"):
                    process.kill()
                else:
                    os.killpg(int(process.pid), signal.SIGKILL)
            except (OSError, ProcessLookupError):
                pass
        return
    try:
        if hasattr(process, "master"):
            process.kill() if force else process.terminate()
        elif os.name != "nt" and getattr(process, "pid", None):
            os.killpg(int(process.pid), signal.SIGKILL if force else signal.SIGTERM)
        elif force:
            process.kill()
        else:
            process.terminate()
    except (ProcessLookupError, PermissionError):
        pass
    except Exception:
        try:
            process.kill() if force else process.terminate()
        except Exception:
            pass
    try:
        await asyncio.wait_for(process.wait(), timeout=2.0 if not force else 1.0)
    except asyncio.TimeoutError:
        if not force:
            await _terminate_process(process, force=True)


def _command_start_error(exc: Exception, argv: List[str]) -> Dict[str, Any]:
    executable = Path(str(argv[0] or "")).name if argv else ""
    if isinstance(exc, FileNotFoundError):
        return {
            "code": "executable_not_found",
            "message": f"Executable not found: {executable or 'unknown'}",
            "executable": executable,
            "argv": list(argv),
            "retriable_without_change": False,
            "recovery": "Install the missing executable if installs are allowed and the task needs it, otherwise choose an installed tool or Python/stdlib fallback.",
        }
    return {
        "code": "start_failed",
        "message": str(exc) or "Failed to start command.",
        "exception_type": type(exc).__name__,
        "argv": list(argv),
    }


def _human_file_size(value: int) -> str:
    amount = float(max(0, int(value or 0)))
    units = ("B", "K", "M", "G", "T")
    unit = units[0]
    for candidate in units:
        unit = candidate
        if amount < 1024.0 or candidate == units[-1]:
            break
        amount /= 1024.0
    if unit == "B":
        return str(int(amount))
    return f"{amount:.1f}{unit}" if amount < 10 else f"{amount:.0f}{unit}"


def _terminal_listing(argv: List[str], *, cwd: Path) -> Dict[str, Any]:
    command = Path(str(argv[0] or "")).name.lower()
    show_all = False
    long_format = False
    human_sizes = False
    targets: List[str] = []
    parse_flags = True
    for raw_arg in argv[1:]:
        arg = str(raw_arg or "").strip()
        if not arg:
            continue
        lowered = arg.lower()
        if parse_flags and arg == "--":
            parse_flags = False
            continue
        if parse_flags and command == "dir" and lowered in {"/a", "/b", "/w"}:
            show_all = show_all or lowered == "/a"
            continue
        if parse_flags and arg.startswith("--"):
            if lowered == "--all":
                show_all = True
            elif lowered == "--long":
                long_format = True
            elif lowered == "--human-readable":
                human_sizes = True
            else:
                return {
                    "ok": False,
                    "error": {
                        "code": "terminal_builtin_option",
                        "message": f"Unsupported {command} option: {arg}",
                    },
                }
            continue
        if parse_flags and arg.startswith("-") and arg != "-":
            flags = set(arg[1:])
            unsupported = flags - {"1", "a", "h", "l"}
            if unsupported:
                return {
                    "ok": False,
                    "error": {
                        "code": "terminal_builtin_option",
                        "message": f"Unsupported {command} option: {arg}",
                    },
                }
            show_all = show_all or "a" in flags
            long_format = long_format or "l" in flags
            human_sizes = human_sizes or "h" in flags
            continue
        targets.append(arg)

    if len(targets) > 1:
        return {
            "ok": False,
            "error": {
                "code": "terminal_builtin_usage",
                "message": f"{command} accepts one directory at a time in Terminal.",
            },
        }
    try:
        target = targets[0] if targets else "."
        try:
            resolved_target = resolve_spudex_directory(target, cwd=cwd)
        except ValueError:
            resolved_target = resolve_spudex_file_path(target, cwd=cwd)
            if not resolved_target.exists():
                raise ValueError(f"Path does not exist: {display_agent_path(resolved_target)}")
        entries = (
            sorted(resolved_target.iterdir(), key=lambda path: path.name.casefold())
            if resolved_target.is_dir()
            else [resolved_target]
        )
    except (OSError, ValueError) as exc:
        return {
            "ok": False,
            "error": {
                "code": "terminal_builtin_path",
                "message": str(exc),
            },
        }

    if not show_all:
        entries = [path for path in entries if not path.name.startswith(".")]
    rows: List[str] = []
    for path in entries:
        name = path.name + ("/" if path.is_dir() and not path.is_symlink() else "")
        if not long_format:
            rows.append(name)
            continue
        try:
            info = path.lstat()
            size = _human_file_size(info.st_size) if human_sizes else str(info.st_size)
            modified = time.strftime("%b %d %H:%M", time.localtime(info.st_mtime))
            rows.append(f"{stat_module.filemode(info.st_mode)} {size:>8} {modified} {name}")
        except OSError:
            rows.append(f"?????????? {'?':>8} {'?':>12} {name}")
    return {
        "ok": True,
        "stdout": "\n".join(rows) + ("\n" if rows else ""),
        "cwd": str(cwd),
        "cwd_display": display_agent_path(cwd),
    }


def _run_terminal_builtin_in_session(
    session_id: str,
    *,
    argv: List[str],
    cwd: Path,
    settings: Dict[str, Any],
    capture_output: bool,
) -> Dict[str, Any] | None:
    command = Path(str(argv[0] or "")).name.lower() if argv else ""
    if command not in _TERMINAL_BUILTINS:
        return None

    started_at = _now()
    append_session_log(session_id, stream="command", text=f"$ {' '.join(argv)}", level="info")
    append_session_log(
        session_id,
        stream="policy",
        text="Execution: terminal builtin (no subprocess launched).",
        level="info",
    )
    update_spudex_session(
        session_id,
        status="running",
        argv=list(argv),
        command=" ".join(str(item) for item in argv),
        cwd=str(cwd),
        cwd_display=display_agent_path(cwd),
        started_ts=started_at,
    )

    if command == "pwd":
        if len(argv) > 1:
            builtin = {
                "ok": False,
                "error": {
                    "code": "terminal_builtin_usage",
                    "message": "pwd does not accept arguments in Terminal.",
                },
            }
        else:
            builtin = {"ok": True, "stdout": f"{cwd.resolve()}\n"}
    else:
        builtin = _terminal_listing(argv, cwd=cwd)

    max_output_bytes = max(16384, int(settings.get("max_output_bytes") or 262144))
    stdout = str(builtin.get("stdout") or "")
    output_truncated = len(stdout.encode("utf-8")) > max_output_bytes
    if output_truncated:
        stdout = stdout.encode("utf-8")[:max_output_bytes].decode("utf-8", errors="ignore")
    ok = bool(builtin.get("ok"))
    error = builtin.get("error") if isinstance(builtin.get("error"), dict) else {}
    stderr = "" if ok else str(error.get("message") or f"{command} failed.")
    if stdout.strip():
        append_session_log(session_id, stream="stdout", text=stdout.rstrip("\n"), level="info")
    if stderr:
        append_session_log(session_id, stream="stderr", text=stderr, level="error")
    if output_truncated:
        append_session_log(
            session_id,
            stream="system",
            text=f"Command output was truncated after {max_output_bytes} bytes.",
            level="warning",
        )
    status = "succeeded" if ok else "failed"
    finished_at = _now()
    update_spudex_session(
        session_id,
        status=status,
        returncode=0 if ok else 1,
        finished_ts=finished_at,
    )
    append_session_log(
        session_id,
        stream="system",
        text=f"Command finished with status {status} ({0 if ok else 1}).",
        level="info" if ok else "error",
    )
    result: Dict[str, Any] = {
        "ok": ok,
        "session_id": session_id,
        "status": status,
        "returncode": 0 if ok else 1,
        "builtin": command,
        "isolation_backend": "terminal_builtin",
        "output_truncated": output_truncated,
    }
    if error:
        result["error"] = error
    if capture_output:
        result.update({"stdout": stdout, "stderr": stderr})
    return result


def _paths(session_id: str) -> tuple[Path, Path]:
    safe_id = "".join(ch for ch in str(session_id or "") if ch.isalnum() or ch in {"_", "-"})
    if not safe_id:
        safe_id = uuid.uuid4().hex
    return SESSIONS_DIR / f"{safe_id}.json", SESSIONS_DIR / f"{safe_id}.jsonl"


def _load_meta(session_id: str) -> Dict[str, Any]:
    meta_path, _ = _paths(session_id)
    if not meta_path.exists():
        return {}
    try:
        parsed = json.loads(meta_path.read_text(encoding="utf-8"))
    except Exception:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def get_spudex_session(session_id: str) -> Dict[str, Any]:
    return _load_meta(session_id)


def check_stop_requested(session_id: str) -> None:
    """Check the task and its parents before starting any more work."""
    seen = set()
    while session_id and session_id not in seen:
        seen.add(session_id)
        meta = _load_meta(session_id)
        if meta.get("stop_requested"):
            raise asyncio.CancelledError("Terminal task was stopped.")
        session_id = str(meta.get("parent_session_id") or "")


def child_sessions(session_id: str) -> list[Dict[str, Any]]:
    return [row for row in list_spudex_sessions(limit=100000) if row.get("parent_session_id") == session_id]


def mark_task_change(session_id: str) -> int:
    with _META_LOCK:
        check_stop_requested(session_id)
        meta = _load_meta(session_id)
        revision = int(meta.get("work_revision") or 0) + 1
        update_spudex_session(session_id, work_revision=revision, needs_verification=True)
        return revision


@_metadata_update
def require_target_verification(session_id: str, destination: str) -> None:
    meta = _load_meta(session_id)
    destinations = set(meta.get("verification_destinations") or [])
    if destination not in destinations:
        meta.update(verification_destinations=sorted(destinations | {destination}), needs_verification=True)
        _save_meta(meta)


def register_spudex_task(session_id: str, task: asyncio.Task[Any]) -> None:
    clean_id = str(session_id or "").strip()
    if not clean_id:
        return
    _ACTIVE_TASKS[clean_id] = task
    def finished(completed: asyncio.Task[Any]) -> None:
        if _ACTIVE_TASKS.get(clean_id) is completed:
            _ACTIVE_TASKS.pop(clean_id, None)
    task.add_done_callback(finished)


def remember_ssh_passwords(
    session_id: str, *, text: str = "", argv: list[str] | None = None, user_input: bool = False,
) -> None:
    passwords = ssh_credentials.explicit_passwords(text, user_input=user_input)
    argument = ssh_credentials.password_argument(argv or [])
    if argument:
        passwords.add(argument[1])
    if not passwords:
        return
    with _META_LOCK:
        known = _SSH_PASSWORDS.setdefault(session_id, set())
        newly_found = passwords - known
        if not newly_found:
            return
        known.update(newly_found)
        _, log_path = _paths(session_id)
        if not log_path.exists():
            return
        # The original request may have supplied a password without labeling
        # it. Once the command identifies it, scrub earlier lines too.
        temporary = log_path.with_suffix(f".{uuid.uuid4().hex}.redact")
        try:
            with log_path.open(encoding="utf-8") as source, temporary.open("w", encoding="utf-8") as target:
                for line in source:
                    try:
                        saved = json.loads(line)
                        target.write(json.dumps(ssh_credentials.redact(saved, known), ensure_ascii=False) + "\n")
                    except ValueError:
                        target.write(ssh_credentials.redact(line, known))
            temporary.replace(log_path)
        finally:
            temporary.unlink(missing_ok=True)


def remember_ssh_logins(session_id: str, user_message: str) -> None:
    # Only original user input can grant a password to a destination.
    logins = ssh_credentials.inline_logins(user_message)
    if logins:
        with _META_LOCK:
            _SSH_LOGINS.setdefault(session_id, {}).update(logins)
        remember_ssh_passwords(session_id, text=user_message, user_input=True)


def protected_ssh_logins(session_id: str) -> dict[ssh_credentials.SSHAddress, str]:
    with _META_LOCK:
        parent = _load_meta(session_id).get("parent_session_id") or ""
        return {
            **_VERIFIED_SSH_LOGINS.get(parent, {}),
            **_SSH_LOGINS.get(parent, {}),
            **_VERIFIED_SSH_LOGINS.get(session_id, {}),
            **_SSH_LOGINS.get(session_id, {}),
        }


def clear_verified_ssh_logins(session_id: str) -> None:
    with _META_LOCK:
        _VERIFIED_SSH_LOGINS.pop(session_id, None)


def redact_for_session(session_id: str, value: Any) -> Any:
    with _META_LOCK:
        passwords = set(_SSH_PASSWORDS.get(session_id, ()))
        if _SSH_PASSWORDS:
            parent = _load_meta(session_id).get("parent_session_id")
            if parent:
                passwords.update(_SSH_PASSWORDS.get(parent, ()))
    return ssh_credentials.redact(value, passwords)


def _save_meta(meta: Dict[str, Any]) -> Dict[str, Any]:
    _ensure_dirs()
    session_id = str(meta.get("id") or uuid.uuid4().hex)
    meta["id"] = session_id
    meta_path, _ = _paths(session_id)
    pending = meta_path.with_suffix(f".{uuid.uuid4().hex}.tmp")
    for field in ("goal", "last_user_message"):
        remember_ssh_passwords(session_id, text=str(meta.get(field) or ""), user_input=True)
    remember_ssh_passwords(session_id, text=str(meta.get("command") or ""), argv=meta.get("argv"))
    safe_meta = redact_for_session(session_id, meta)
    pending.write_text(json.dumps(safe_meta, indent=2, sort_keys=True), encoding="utf-8")
    pending.replace(meta_path)
    return safe_meta


def _clip_text(value: Any, limit: int = 24000) -> str:
    text = str(value if value is not None else "")
    if len(text) <= limit:
        return text
    return text[:limit] + "\n... [clipped]"


def _normalize_plan(plan: Any) -> list[Dict[str, Any]]:
    if not isinstance(plan, list):
        return []
    out: list[Dict[str, Any]] = []
    for index, item in enumerate(plan[:12], start=1):
        if isinstance(item, dict):
            step = str(item.get("step") or item.get("title") or item.get("task") or "").strip()
            status = str(item.get("status") or "pending").strip().lower()
            detail = str(item.get("detail") or item.get("note") or "").strip()
        else:
            step = str(item or "").strip()
            status = "pending"
            detail = ""
        if not step:
            continue
        if status not in {"pending", "in_progress", "completed", "blocked", "failed"}:
            status = "pending"
        out.append({"index": index, "step": step, "status": status, "detail": detail})
    return out


@_metadata_update
def update_spudex_plan(session_id: str, plan: Any = None, *, current_step: Any = None) -> list[Dict[str, Any]]:
    meta = _load_meta(session_id)
    current_plan = meta.get("plan") if isinstance(meta.get("plan"), list) else []
    next_plan = _normalize_plan(plan) if plan is not None else _normalize_plan(current_plan)
    current_text = str(current_step or "").strip()
    if current_text and not next_plan:
        next_plan = [{"index": 1, "step": current_text, "status": "in_progress", "detail": ""}]
    elif current_text:
        matched = False
        for item in next_plan:
            if str(item.get("step") or "").strip().lower() == current_text.lower():
                item["status"] = "in_progress"
                matched = True
                break
        if not matched:
            next_plan.append({"index": len(next_plan) + 1, "step": current_text, "status": "in_progress", "detail": ""})
    if next_plan:
        for index, item in enumerate(next_plan, start=1):
            item["index"] = index
        meta["plan"] = next_plan
        meta["updated_ts"] = _now()
        _save_meta(meta)
    return next_plan


@_metadata_update
def finish_spudex_plan(session_id: str, *, success: bool) -> list[Dict[str, Any]]:
    meta = _load_meta(session_id)
    next_plan = _normalize_plan(meta.get("plan") if isinstance(meta.get("plan"), list) else [])
    if not next_plan:
        return []
    final_status = "completed" if success else "failed"
    for item in next_plan:
        status = str(item.get("status") or "").strip().lower()
        if status in {"pending", "in_progress"}:
            item["status"] = final_status
    meta["plan"] = next_plan
    meta["updated_ts"] = _now()
    _save_meta(meta)
    return next_plan


@_metadata_update
def set_spudex_memory_summary(session_id: str, summary: Any) -> str:
    text = _clip_text(str(summary or "").strip(), 2000)
    if not text:
        return ""
    meta = _load_meta(session_id)
    meta["memory_summary"] = text
    meta["updated_ts"] = _now()
    _save_meta(meta)
    return text


@_metadata_update
def set_spudex_verification(session_id: str, *, command: Any = None, status: str = "", summary: Any = "", returncode: Any = None, destination: str = "") -> Dict[str, Any]:
    meta = _load_meta(session_id)
    verification = {
        "command": " ".join(str(item) for item in command) if isinstance(command, list) else str(command or ""),
        "status": str(status or "").strip().lower() or "unknown",
        "summary": _clip_text(summary, 4000),
        "returncode": returncode,
        "ts": _now(),
        "revision": int(meta.get("work_revision") or 0),
    }
    if destination:
        verification["destination"] = destination
    meta["verification"] = verification
    if verification["status"] == "passed":
        destinations = set(meta.get("verification_destinations") or [])
        destinations.discard(destination)
        if meta.get("verification_destinations"):
            meta["verification_destinations"] = sorted(destinations)
        meta["needs_verification"] = bool(destinations)
    meta["updated_ts"] = _now()
    _save_meta(meta)
    return verification


@_metadata_update
def _append_meta_list(session_id: str, key: str, item: Dict[str, Any], *, limit: int = 50) -> list[Dict[str, Any]]:
    meta = _load_meta(session_id)
    rows = meta.get(key) if isinstance(meta.get(key), list) else []
    rows = [row for row in rows if isinstance(row, dict)]
    rows.append(item)
    meta[key] = rows[-limit:]
    meta["updated_ts"] = _now()
    _save_meta(meta)
    return meta[key]


def _read_text_if_exists(path: Path) -> tuple[bool, str]:
    if not path.exists() or path.is_dir():
        return False, ""
    try:
        return True, path.read_text(encoding="utf-8", errors="replace")
    except Exception:
        return True, "[binary or unreadable file]"


def _file_diff(before: str, after: str, before_label: str, after_label: str) -> str:
    diff = difflib.unified_diff(
        before.splitlines(),
        after.splitlines(),
        fromfile=before_label,
        tofile=after_label,
        lineterm="",
    )
    return _clip_text("\n".join(diff), 40000)


def _record_file_change(
    session_id: str,
    *,
    path: Path,
    before_exists: bool,
    before: str,
    after: str,
    applied: bool,
    pending_id: str = "",
    append: bool = False,
    expected_sha256: str | None = None,
) -> Dict[str, Any]:
    display_path = display_agent_path(path)
    change = {
        "id": pending_id or uuid.uuid4().hex,
        "path": str(path),
        "path_display": display_path,
        "before_exists": bool(before_exists),
        "applied": bool(applied),
        "pending": not bool(applied),
        "append": bool(append),
        "bytes": len(after.encode("utf-8")),
        "diff": _file_diff(before, after, f"{display_path} (before)", f"{display_path} (after)"),
        "content": after if not applied else "",
        "ts": _now(),
        "expected_sha256": expected_sha256,
    }
    _append_meta_list(session_id, "file_changes", change, limit=80)
    return change


def _upsert_preview(session_id: str, url: str, *, source: str = "") -> None:
    clean_url = str(url or "").strip().rstrip(".,)")
    if not clean_url:
        return
    meta = _load_meta(session_id)
    rows = meta.get("previews") if isinstance(meta.get("previews"), list) else []
    previews = [row for row in rows if isinstance(row, dict)]
    if any(str(row.get("url") or "") == clean_url for row in previews):
        return
    previews.append({"url": clean_url, "source": str(source or ""), "ts": _now()})
    meta["previews"] = previews[-20:]
    meta["updated_ts"] = _now()
    _save_meta(meta)


def _detect_previews(session_id: str, text: str) -> None:
    raw = str(text or "")
    for match in re.findall(r"https?://[^\s'\"<>]+", raw):
        url = match.replace("0.0.0.0", "localhost")
        _upsert_preview(session_id, url, source="output")
    for match in re.findall(r"(?:localhost|127\.0\.0\.1|0\.0\.0\.0):(\d{2,5})", raw, flags=re.IGNORECASE):
        _upsert_preview(session_id, f"http://localhost:{match}", source="output")
    for match in re.findall(r"\b(?:port|listening on|running on)\s*:?\s*(\d{2,5})\b", raw, flags=re.IGNORECASE):
        _upsert_preview(session_id, f"http://localhost:{match}", source="output")


def _git_status_for(path: Path) -> Dict[str, Any]:
    try:
        root = subprocess.run(
            ["git", "--no-pager", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null", "-C", str(path), "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=2,
        )
    except Exception:
        return {"ok": False}
    if root.returncode != 0:
        return {"ok": False}
    repo = root.stdout.strip()
    try:
        branch = subprocess.run(["git", "--no-pager", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null", "-C", repo, "branch", "--show-current"], capture_output=True, text=True, timeout=2)
        status = subprocess.run(["git", "--no-pager", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null", "-C", repo, "status", "--short"], capture_output=True, text=True, timeout=3)
    except Exception:
        return {"ok": False, "repo": repo}
    rows = [line for line in status.stdout.splitlines() if line.strip()]
    return {
        "ok": True,
        "repo": repo,
        "branch": branch.stdout.strip() or "detached",
        "dirty": bool(rows),
        "changed_count": len(rows),
        "changed_files": rows[:80],
    }


def append_session_log(session_id: str, *, stream: str, text: str, level: str = "info") -> Dict[str, Any]:
    with _META_LOCK:
        _ensure_dirs()
        meta = _load_meta(session_id)
        seq = int(meta.get("log_seq") or 0) + 1
        remember_ssh_passwords(session_id, text=str(text or ""), user_input=stream == "user")
        entry = {
            "seq": seq,
            "ts": _now(),
            "stream": str(stream or "log"),
            "level": str(level or "info"),
            "text": redact_for_session(session_id, str(text or "")),
        }
        _, log_path = _paths(session_id)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        meta["log_seq"] = seq
        meta["updated_ts"] = entry["ts"]
        _save_meta(meta)
        return entry


def trim_session_log(session_id: str, limit: int) -> None:
    """Retain recent output with its original sequence numbers."""
    _, path = _paths(session_id)
    with _META_LOCK:
        if not path.exists() or path.stat().st_size < limit * 2:
            return
        retained = deque()
        total = 0
        with path.open("rb") as handle:
            for line in handle:
                retained.append(line)
                total += len(line)
                while total > limit and len(retained) > 1:
                    total -= len(retained.popleft())
        temporary = path.with_suffix(".trim")
        temporary.write_bytes(b"".join(retained))
        temporary.replace(path)


def read_spudex_logs(session_id: str, *, after_seq: int = 0, limit: int = 200, tail: bool = False, before_seq: int = 0) -> Dict[str, Any]:
    _, log_path = _paths(session_id)
    max_limit = max(1, min(1000, int(limit or 200)))
    entries = deque(maxlen=max_limit) if tail else []
    count = 0
    if log_path.exists():
        with log_path.open("r", encoding="utf-8") as handle:
            for line in handle:
                try:
                    entry = json.loads(line)
                    seq = int(entry.get("seq") or 0)
                except (ValueError, AttributeError, TypeError):
                    continue
                if seq <= int(after_seq or 0) or (before_seq and seq >= before_seq):
                    continue
                count += 1
                if tail or len(entries) < max_limit:
                    entries.append(entry)
                elif not tail:
                    break
    rows = list(entries)
    return {"ok": True, "session_id": session_id, "entries": rows, "first_seq": int(rows[0].get("seq") or 0) if rows else 0, "last_seq": int(rows[-1].get("seq") or after_seq or 0) if rows else int(after_seq or 0), "has_more": count > max_limit}


def create_spudex_session(
    *,
    label: str,
    argv: List[str] | None = None,
    cwd: str = "",
    goal: str = "",
    source: str = "ui",
    platform: str = "webui",
) -> Dict[str, Any]:
    _ensure_dirs()
    session_id = uuid.uuid4().hex
    now = _now()
    meta = {
        "id": session_id,
        "label": str(label or "Terminal"),
        "argv": list(argv or []),
        "command": " ".join(str(item) for item in (argv or [])),
        "cwd": str(cwd or ""),
        "cwd_display": display_agent_path(cwd),
        "goal": str(goal or ""),
        "source": str(source or "ui"),
        "platform": str(platform or "webui"),
        "status": "queued",
        "returncode": None,
        "created_ts": now,
        "updated_ts": now,
        "started_ts": None,
        "finished_ts": None,
        "log_seq": 0,
        "stop_requested": False,
    }
    return _save_meta(meta)


def update_spudex_session(session_id: str, **updates: Any) -> Dict[str, Any]:
    with _META_LOCK:
        meta = _load_meta(session_id)
        if not meta:
            meta = {"id": str(session_id or uuid.uuid4().hex), "created_ts": _now()}
        for key, value in updates.items():
            meta[str(key)] = value
        meta["updated_ts"] = _now()
        return _save_meta(meta)


def list_spudex_sessions(*, limit: int = 80) -> list[Dict[str, Any]]:
    _ensure_dirs()
    rows: list[Dict[str, Any]] = []
    for meta_path in SESSIONS_DIR.glob("*.json"):
        try:
            parsed = json.loads(meta_path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(parsed, dict):
            session_id = str(parsed.get("id") or "")
            parsed["active"] = session_id in _ACTIVE_PROCESSES or session_id in _ACTIVE_TASKS
            rows.append(parsed)
    rows.sort(key=lambda item: float(item.get("updated_ts") or item.get("created_ts") or 0), reverse=True)
    return rows[: max(1, int(limit or 80))]


def list_spudex_processes(*, model_only: bool = False) -> list[Dict[str, Any]]:
    rows: list[Dict[str, Any]] = []
    model_sources = {"spudex_chat", "hydra", "spudex_job"}
    for session_id, process in list(_ACTIVE_PROCESSES.items()):
        meta = _load_meta(session_id)
        source = str(meta.get("source") or "").strip().lower()
        if model_only and source not in model_sources:
            continue
        rows.append(
            {
                "session_id": session_id,
                "pid": getattr(process, "pid", None),
                "label": str(meta.get("label") or meta.get("command") or "Terminal process"),
                "command": str(meta.get("command") or ""),
                "cwd": str(meta.get("cwd_display") or meta.get("cwd") or ""),
                "source": source or "unknown",
                "started_ts": meta.get("started_ts"),
                "updated_ts": meta.get("updated_ts"),
                "status": str(meta.get("status") or "running"),
            }
        )
    for session_id, task in list(_ACTIVE_TASKS.items()):
        if session_id in _ACTIVE_PROCESSES or task.done():
            continue
        meta = _load_meta(session_id)
        source = str(meta.get("source") or "").strip().lower()
        if model_only and source not in model_sources:
            continue
        rows.append(
            {
                "session_id": session_id,
                "pid": None,
                "label": str(meta.get("label") or meta.get("command") or "Terminal task"),
                "command": str(meta.get("command") or meta.get("goal") or ""),
                "cwd": str(meta.get("cwd_display") or meta.get("cwd") or ""),
                "source": source or "unknown",
                "started_ts": meta.get("started_ts") or meta.get("created_ts"),
                "updated_ts": meta.get("updated_ts"),
                "status": str(meta.get("status") or "running"),
            }
        )
    rows.sort(key=lambda item: float(item.get("started_ts") or item.get("updated_ts") or 0), reverse=True)
    return rows


@_metadata_update
@_metadata_update
def write_spudex_file_in_session(
    session_id: str,
    *,
    path: Any,
    content: Any,
    cwd: Path,
    append: bool = False,
    require_approval: bool = False,
    expected_sha256: str | None = None,
) -> Dict[str, Any]:
    check_stop_requested(session_id)
    try:
        resolved = resolve_spudex_file_path(path, cwd=cwd)
    except Exception as exc:
        message = str(exc) or "Terminal file path was rejected."
        append_session_log(session_id, stream="policy", text=message, level="error")
        return {"ok": False, "session_id": session_id, "error": {"code": "path_rejected", "message": message}}

    try:
        data = str(content if content is not None else "")
        before_exists, before = _read_text_if_exists(resolved)
        if expected_sha256 is not None:
            import hashlib
            actual = hashlib.sha256(resolved.read_bytes()).hexdigest() if resolved.exists() else ""
            if actual != expected_sha256:
                return {"ok": False, "error": {"code": "file_changed", "message": "The file changed since it was read. Read it again before editing."}}
        after = before + data if append else data
        if require_approval:
            pending_id = uuid.uuid4().hex
            change = _record_file_change(
                session_id,
                path=resolved,
                before_exists=before_exists,
                before=before,
                after=after,
                applied=False,
                pending_id=pending_id,
                append=append,
                expected_sha256=expected_sha256,
            )
            append_session_log(session_id, stream="file", text=f"pending approval {display_agent_path(resolved)}", level="warning")
            return {
                "ok": False,
                "session_id": session_id,
                "pending": True,
                "change": change,
                "error": {"code": "file_approval_required", "message": "File write is waiting for approval in the Terminal UI."},
            }
        resolved.parent.mkdir(parents=True, exist_ok=True)
        if append:
            with resolved.open("a", encoding="utf-8") as handle:
                handle.write(data)
        else:
            from .files import atomic_write
            atomic_write(resolved, data.encode("utf-8"), stat_module.S_IMODE(resolved.stat().st_mode) if resolved.exists() else None)
        _record_file_change(
            session_id,
            path=resolved,
            before_exists=before_exists,
            before=before,
            after=after,
            applied=True,
            append=append,
        )
        mark_task_change(session_id)
        display_path = display_agent_path(resolved)
        verb = "appended" if append else "wrote"
        append_session_log(session_id, stream="file", text=f"{verb} {display_path} ({len(data.encode('utf-8'))} bytes)", level="info")
        meta = _load_meta(session_id)
        meta.update({"status": "running", "updated_ts": _now()})
        _save_meta(meta)
        return {
            "ok": True,
            "session_id": session_id,
            "path": str(resolved),
            "path_display": display_path,
            "bytes": len(data.encode("utf-8")),
            "append": bool(append),
        }
    except Exception as exc:
        message = str(exc) or "Failed to write Terminal file."
        append_session_log(session_id, stream="system", text=message, level="error")
        return {"ok": False, "session_id": session_id, "error": {"code": "write_failed", "message": message}}


@_metadata_update
def approve_spudex_file_change(session_id: str, change_id: str) -> Dict[str, Any]:
    meta = _load_meta(session_id)
    rows = meta.get("file_changes") if isinstance(meta.get("file_changes"), list) else []
    target: Dict[str, Any] | None = None
    for row in rows:
        if isinstance(row, dict) and str(row.get("id") or "") == str(change_id or ""):
            target = row
            break
    if not target:
        return {"ok": False, "error": {"code": "change_not_found", "message": "File change was not found."}}
    if not bool(target.get("pending")):
        return {"ok": True, "change": target}
    try:
        path = resolve_spudex_file_path(target.get("path") or target.get("path_display"))
        if target.get("expected_sha256") is not None:
            import hashlib
            digest = hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else ""
            if digest != target["expected_sha256"]:
                return {"ok": False, "error": {"code": "file_changed", "message": "The file changed while approval was pending. Prepare a fresh edit."}}
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(target.get("content") or ""), encoding="utf-8")
    except Exception as exc:
        message = str(exc) or "Failed to approve file change."
        append_session_log(session_id, stream="file", text=message, level="error")
        return {"ok": False, "error": {"code": "approve_failed", "message": message}}
    target["pending"] = False
    target["applied"] = True
    target["approved_ts"] = _now()
    target["content"] = ""
    meta["file_changes"] = rows
    meta["updated_ts"] = _now()
    _save_meta(meta)
    mark_task_change(session_id)
    append_session_log(session_id, stream="file", text=f"approved {target.get('path_display') or display_agent_path(path)}", level="info")
    return {"ok": True, "change": target}


@_metadata_update
def reject_spudex_file_change(session_id: str, change_id: str) -> Dict[str, Any]:
    meta = _load_meta(session_id)
    rows = meta.get("file_changes") if isinstance(meta.get("file_changes"), list) else []
    target: Dict[str, Any] | None = None
    for row in rows:
        if isinstance(row, dict) and str(row.get("id") or "") == str(change_id or ""):
            target = row
            break
    if not target:
        return {"ok": False, "error": {"code": "change_not_found", "message": "File change was not found."}}
    target["pending"] = False
    target["applied"] = False
    target["rejected_ts"] = _now()
    target["content"] = ""
    meta["file_changes"] = rows
    meta["updated_ts"] = _now()
    _save_meta(meta)
    append_session_log(session_id, stream="file", text=f"rejected {target.get('path_display') or target.get('path') or 'file change'}", level="warning")
    return {"ok": True, "change": target}


async def run_argv_in_session(
    session_id: str,
    *,
    argv: List[str],
    cwd: Path,
    settings: Dict[str, Any],
    command_text: str = "",
    capture_output: bool = False,
    background: bool = False,
    ssh_user_request: str = "",
    _job_child: bool = False,
) -> Dict[str, Any]:
    check_stop_requested(session_id)
    remember_ssh_passwords(session_id, text=command_text, argv=argv)
    session = _load_meta(session_id)
    owner = _load_meta(session["parent_session_id"]) if session.get("parent_session_id") else session
    model_command = owner.get("source") in {"hydra", "spudex_chat"}
    ssh_user_request = ssh_user_request if model_command and not (background or _job_child) else ""
    if model_command and ssh_credentials.ssh_pipes_sudo_password(argv):
        message = (
            "Terminal will not send an SSH password to sudo. Try the inspection without sudo, "
            "use sudo -n where permitted, or report which paths could not be read."
        )
        append_session_log(session_id, stream="policy", text=message, level="warning")
        update_spudex_session(session_id, status="blocked", returncode=None, finished_ts=_now())
        return {"ok": False, "status": "blocked", "stderr": message,
                "error": {"code": "ssh_sudo_password_blocked", "message": message}}
    if background and not _job_child:
        parent = get_spudex_session(session_id)
        child = create_spudex_session(label=str(command_text or shlex.join(argv))[:100], cwd=str(cwd), source="spudex_job", platform=parent.get("platform") or "webui")
        update_spudex_session(child["id"], parent_session_id=session_id, job_kind="command", project=parent.get("project"),
                              destination=ssh_credentials.ssh_command_destination(argv, command_text))
        append_session_log(session_id, stream="system", text=f"Started background job {child['id']}.")
        result = await run_argv_in_session(child["id"], argv=argv, cwd=cwd, settings=settings, command_text=command_text, capture_output=capture_output, background=True, _job_child=True)
        if parent.get("source") == "ui":
            update_spudex_session(session_id, status="succeeded" if result.get("ok") else "failed", finished_ts=_now())
        return {**result, "job_id": child["id"], "parent_session_id": session_id}
    if session_id in _ACTIVE_PROCESSES:
        return {"ok": False, "error": {"code": "process_running", "message": "This session already has a running process. Poll or stop it before starting another."}}
    full_access = _full_access_enabled(settings)
    if not full_access and bool(settings.get("policy_enabled", True)):
        validation = validate_spudex_command(argv, cwd, settings)
        if not bool(validation.get("ok")):
            append_session_log(session_id, stream="policy", text=str(validation.get("message") or "Command blocked."), level="error")
            explanation = explain_policy_block(validation)
            meta = _load_meta(session_id)
            meta.update(
                {
                    "status": "blocked",
                    "returncode": None,
                    "finished_ts": _now(),
                    "updated_ts": _now(),
                    "last_policy_block": explanation,
                }
            )
            _save_meta(meta)
            return {"ok": False, "session_id": session_id, "error": validation, "policy_explanation": explanation}
    elif not argv:
        append_session_log(session_id, stream="policy", text="No command was provided.", level="error")
        meta = _load_meta(session_id)
        meta.update({"status": "blocked", "returncode": None, "finished_ts": _now(), "updated_ts": _now()})
        _save_meta(meta)
        return {"ok": False, "session_id": session_id, "error": {"ok": False, "code": "empty_command", "message": "No command was provided."}}
    if not full_access:
        builtin_result = _run_terminal_builtin_in_session(
            session_id,
            argv=argv,
            cwd=cwd,
            settings=settings,
            capture_output=capture_output,
        )
        if builtin_result is not None:
            return builtin_result

    timeout_sec = max(5, int(settings.get("command_timeout_sec") or 45))
    max_output_bytes = max(16384, int(settings.get("max_output_bytes") or 262144))
    max_processes = max(1, int(settings.get("max_concurrent_processes") or 4))
    if session_id not in _ACTIVE_PROCESSES and len(_ACTIVE_PROCESSES) >= max_processes:
        message = f"Terminal is already running the configured limit of {max_processes} processes."
        append_session_log(session_id, stream="system", text=message, level="error")
        update_spudex_session(session_id, status="blocked", finished_ts=_now(), returncode=None)
        return {
            "ok": False,
            "session_id": session_id,
            "status": "blocked",
            "returncode": None,
            "error": {
                "code": "spudex_process_limit",
                "message": message,
            },
        }
    displayed_command = str(command_text or "").strip() if full_access else ""
    if not displayed_command:
        displayed_command = shlex.join(str(item) for item in argv)
    meta = _load_meta(session_id)
    meta.update(
        {
            "status": "running",
            "argv": list(argv),
            "command": displayed_command,
            "cwd": str(cwd),
            "cwd_display": display_agent_path(cwd),
            "started_ts": meta.get("started_ts") or _now(),
            "updated_ts": _now(),
        }
    )
    _save_meta(meta)
    append_session_log(session_id, stream="command", text=f"$ {displayed_command}", level="info")
    _detect_previews(session_id, redact_for_session(session_id, displayed_command))

    captured_output: dict[str, bytearray] = {
        "stdout": bytearray(),
        "stderr": bytearray(),
    }
    output_bytes_seen = 0
    output_truncated = False
    truncation_logged = False
    try:
        protected_ssh = (
            ssh_credentials.protected_ssh_invocation(
                argv, command_text, protected_ssh_logins(session_id), user_request=ssh_user_request,
            )
            if full_access and os.name == "posix" else None
        )
        password_ssh = ssh_credentials.password_ssh_invocation(argv, command_text) if full_access and not protected_ssh else None
    except ValueError as exc:
        message = str(exc)
        update_spudex_session(session_id, status="failed", finished_ts=_now(), returncode=None)
        append_session_log(session_id, stream="stderr", text=message, level="error")
        return {"ok": False, "status": "failed", "stderr": message,
                "error": {"code": "ssh_argv_required", "message": message}}
    env = _subprocess_env(full_access=full_access)
    if protected_ssh:
        exec_argv, _, password = protected_ssh
        env.update({
            "SSH_ASKPASS": str(Path(__file__).with_name("ssh_askpass.sh")),
            "SSH_ASKPASS_REQUIRE": "force",
            "TATER_TERMINAL_SSH_PASSWORD": password,
        })
        isolation_backend = "full_access_direct"
    elif password_ssh:
        exec_argv, env["SSHPASS"] = password_ssh
        if model_command:
            exec_argv[3:3] = ["-o", "StrictHostKeyChecking=yes"]
        isolation_backend = "full_access_direct"
    elif full_access and str(command_text or "").strip():
        exec_argv = _host_shell_argv(command_text)
        isolation_backend = "full_access_shell"
    else:
        exec_argv, isolation_backend = _isolated_exec_argv(
            argv,
            cwd=cwd,
            settings=settings,
        )
    append_session_log(
        session_id,
        stream="policy",
        text=(
            "Full access is on: running directly on the host without Terminal command restrictions or execution isolation."
            if full_access
            else f"Execution isolation: {isolation_backend}."
        ),
        level="warning" if full_access or isolation_backend == "policy_only" else "info",
    )
    update_spudex_session(session_id, isolation_backend=isolation_backend)
    process_launcher = ""
    try:
        async with _SESSION_LOCK:
            check_stop_requested(session_id)
            if session_id in _ACTIVE_PROCESSES:
                raise RuntimeError("This session already has a running process.")
            if session_id not in _ACTIVE_PROCESSES and len(_ACTIVE_PROCESSES) >= max_processes:
                raise RuntimeError(f"Terminal process limit reached ({max_processes}).")
            process, process_launcher = await _spawn_command_process(
                exec_argv,
                cwd=cwd,
                env=env,
            )
            _ACTIVE_PROCESSES[session_id] = process
            check_stop_requested(session_id)
    except asyncio.CancelledError:
        if session_id in _ACTIVE_PROCESSES:
            await _terminate_process(_ACTIVE_PROCESSES.pop(session_id))
        raise
    except Exception as exc:
        error = (
            {
                "code": "spudex_process_limit",
                "message": str(exc),
                "argv": list(argv),
            }
            if "process limit" in str(exc).lower()
            else _command_start_error(exc, argv)
        )
        message = str(error.get("message") or str(exc) or "Failed to start command.")
        append_session_log(session_id, stream="system", text=message, level="error")
        meta = _load_meta(session_id)
        meta.update({"status": "failed", "returncode": None, "finished_ts": _now(), "updated_ts": _now()})
        _save_meta(meta)
        result = {
            "ok": False,
            "session_id": session_id,
            "status": "failed",
            "returncode": None,
            "error": error,
            "isolation_backend": isolation_backend,
        }
        if capture_output:
            result.update({"stdout": "", "stderr": message, "output_truncated": False})
        return redact_for_session(session_id, result)
    meta = _load_meta(session_id)
    meta.update(
        {
            "pid": getattr(process, "pid", None),
            "process_launcher": process_launcher,
            "updated_ts": _now(),
        }
    )
    _save_meta(meta)

    async def _pump(stream: Any, name: str) -> None:
        nonlocal output_bytes_seen, output_truncated, truncation_logged
        chunks = 0
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                break
            remaining = max(0, max_output_bytes - output_bytes_seen)
            accepted = bytes(chunk) if background else bytes(chunk[:remaining]) if remaining else b""
            output_bytes_seen += len(accepted)
            if len(accepted) < len(chunk):
                output_truncated = True
            if not accepted:
                if output_truncated and not truncation_logged:
                    truncation_logged = True
                    append_session_log(
                        session_id,
                        stream="system",
                        text=f"Command output was truncated after {max_output_bytes} bytes.",
                        level="warning",
                    )
                continue
            text = accepted.decode("utf-8", errors="replace").rstrip("\n")
            if capture_output and not background:
                captured_output[name].extend(accepted)
            if text:
                append_session_log(session_id, stream=name, text=text, level="info" if name == "stdout" else "error")
                _detect_previews(session_id, redact_for_session(session_id, text))
            chunks += 1
            if background and chunks % 32 == 0:
                trim_session_log(session_id, max_output_bytes)
            if output_truncated and not truncation_logged:
                truncation_logged = True
                append_session_log(
                    session_id,
                    stream="system",
                    text=f"Command output was truncated after {max_output_bytes} bytes.",
                    level="warning",
                )

    if background:
        async def _watch_background() -> None:
            returncode = 0
            status = "succeeded"
            try:
                await asyncio.gather(
                    _pump(process.stdout, "stdout"),
                    _pump(process.stderr, "stderr"),
                    process.wait(),
                )
                returncode = int(process.returncode or 0)
                status = "succeeded" if returncode == 0 else "failed"
            except asyncio.CancelledError:
                await _terminate_process(process)
                returncode = int(
                    process.returncode
                    if process.returncode is not None
                    else -15
                )
                status = "stopped"
                raise
            except Exception as exc:
                returncode = int(getattr(process, "returncode", None) or -1)
                status = "failed"
                append_session_log(session_id, stream="system", text=f"Background process failed: {exc}", level="error")
            finally:
                trim_session_log(session_id, max_output_bytes)
                if _ACTIVE_PROCESSES.get(session_id) is process:
                    _ACTIVE_PROCESSES.pop(session_id, None)
                meta = _load_meta(session_id)
                meta.update({"status": status, "returncode": returncode, "finished_ts": _now(), "updated_ts": _now()})
                _save_meta(meta)
                append_session_log(session_id, stream="system", text=f"Background process finished with status {status} ({returncode}).", level="info")

        task = asyncio.create_task(_watch_background())
        register_spudex_task(session_id, task)
        append_session_log(session_id, stream="system", text="Background process started and will stay attached to this session.", level="info")
        return {
            "ok": True,
            "session_id": session_id,
            "status": "running",
            "returncode": None,
            "background": True,
            "isolation_backend": isolation_backend,
            "process_launcher": process_launcher,
        }

    completion = asyncio.gather(
        _pump(process.stdout, "stdout"),
        _pump(process.stderr, "stderr"),
        process.wait(),
    )
    try:
        await asyncio.wait_for(completion, timeout=timeout_sec)
        returncode = int(process.returncode or 0)
        status = "succeeded" if returncode == 0 else "failed"
    except asyncio.TimeoutError:
        await _terminate_process(process, force=True)
        returncode = -9
        status = "timeout"
        append_session_log(session_id, stream="system", text=f"Command timed out after {timeout_sec}s.", level="error")
    except asyncio.CancelledError:
        await _terminate_process(process)
        update_spudex_session(session_id, status="stopped", returncode=process.returncode, finished_ts=_now())
        raise
    finally:
        # Retrieve cancelled pipe/wait futures as well as normal completion.
        await asyncio.gather(completion, return_exceptions=True)
        _ACTIVE_PROCESSES.pop(session_id, None)

    # In a remote shell pipeline, the downstream command can exit zero
    # after sudo failed before starting the command that produces the data.
    sudo_denied = ssh_credentials.ssh_invocation(argv) and re.search(
        rb"(?im)^sudo: (?:a password is required|a terminal is required|no tty present|"
        rb"\d+ incorrect password attempt|.*not in the sudoers file)",
        captured_output["stderr"],
    )
    if status == "succeeded" and sudo_denied:
        status = "failed"
    if status == "succeeded" and protected_ssh and ssh_user_request:
        _, address, password = protected_ssh
        with _META_LOCK:
            _VERIFIED_SSH_LOGINS.setdefault(session_id, {})[address] = password
    meta = _load_meta(session_id)
    meta.update(
        {
            "status": status,
            "returncode": returncode,
            "finished_ts": _now(),
            "updated_ts": _now(),
        }
    )
    _save_meta(meta)
    append_session_log(session_id, stream="system", text=f"Command finished with status {status} ({returncode}).", level="info")
    result = {
        "ok": status == "succeeded",
        "session_id": session_id,
        "status": status,
        "returncode": returncode,
        "isolation_backend": isolation_backend,
        "process_launcher": process_launcher,
    }
    if capture_output:
        result.update(
            {
                "stdout": captured_output["stdout"].decode("utf-8", errors="replace"),
                "stderr": captured_output["stderr"].decode("utf-8", errors="replace"),
                "output_truncated": bool(output_truncated),
            }
        )
    if sudo_denied:
        result["error"] = {"code": "ssh_sudo_authentication_required",
                           "message": "Remote sudo refused the command. Use readable paths or report the access limitation."}
    ssh_denied = (
        returncode == 255
        and ssh_credentials.ssh_invocation(argv)
        and re.search(rb"(?im)^[^\r\n]+: Permission denied \([a-z0-9_,\-]+\)\.?\r?$", captured_output["stderr"])
    )
    if ssh_denied or (password_ssh and returncode == 5):
        if protected_ssh:
            with _META_LOCK:
                _VERIFIED_SSH_LOGINS.get(session_id, {}).pop(protected_ssh[1], None)
        result["error"] = {
            "code": "ssh_authentication_failed",
            "message": "The SSH server rejected authentication for this connection.",
        }
    return redact_for_session(session_id, result)


async def run_spudex_command_once(
    *,
    command: Any = None,
    argv: Any = None,
    cwd: Any = "",
    source: str = "hydra",
    platform: str = "webui",
    redis_client: Any = None,
    label: str = "Terminal command",
    background: bool = False,
) -> Dict[str, Any]:
    settings = get_spudex_settings(redis_client)
    parsed_argv = normalize_argv(command=command, argv=argv)
    command_text = str(command or "").strip() if _full_access_enabled(settings) and not argv else ""
    resolved_cwd = resolve_spudex_cwd(cwd or settings.get("default_cwd"))
    session = create_spudex_session(
        label=label,
        argv=parsed_argv,
        cwd=str(resolved_cwd),
        source=source,
        platform=platform,
    )
    result = await run_argv_in_session(
        session["id"],
        argv=parsed_argv,
        cwd=resolved_cwd,
        settings=settings,
        command_text=command_text,
        background=background,
    )
    logs = read_spudex_logs(session["id"], after_seq=0, limit=200)
    return {**result, "session": _load_meta(session["id"]), "logs": logs.get("entries") or []}


async def start_spudex_command(
    *,
    command: Any = None,
    argv: Any = None,
    cwd: Any = "",
    source: str = "ui",
    platform: str = "webui",
    redis_client: Any = None,
    label: str = "Terminal command",
    background: bool = False,
) -> Dict[str, Any]:
    settings = get_spudex_settings(redis_client)
    parsed_argv = normalize_argv(command=command, argv=argv)
    full_access = _full_access_enabled(settings)
    command_text = str(command or "").strip() if full_access and not argv else ""
    resolved_cwd = resolve_spudex_cwd(cwd or settings.get("default_cwd"))
    if parsed_argv and Path(parsed_argv[0]).name.lower() == "cd" and (not full_access or _is_standalone_cd(command, parsed_argv)):
        session = create_spudex_session(
            label=label,
            argv=parsed_argv,
            cwd=str(resolved_cwd),
            source=source,
            platform=platform,
        )
        session_id = str(session.get("id") or "")
        append_session_log(session_id, stream="command", text=f"$ {' '.join(parsed_argv)}", level="info")
        try:
            if len(parsed_argv) > 2:
                raise ValueError("cd accepts one directory at a time.")
            next_cwd = resolve_spudex_directory(parsed_argv[1] if len(parsed_argv) > 1 else "~", cwd=resolved_cwd)
            cwd_display = display_agent_path(next_cwd)
            append_session_log(session_id, stream="stdout", text=cwd_display, level="info")
            append_session_log(session_id, stream="system", text="Working directory changed.", level="info")
            session = update_spudex_session(
                session_id,
                status="succeeded",
                returncode=0,
                cwd=str(next_cwd),
                cwd_display=cwd_display,
                started_ts=_now(),
                finished_ts=_now(),
            )
        except ValueError as exc:
            message = str(exc) or "Directory change failed."
            append_session_log(session_id, stream="stderr", text=message, level="error")
            session = update_spudex_session(
                session_id,
                status="failed",
                returncode=1,
                started_ts=_now(),
                finished_ts=_now(),
            )
        return {"ok": True, "builtin": "cd", "session": session}
    if not full_access and parsed_argv and Path(parsed_argv[0]).name.lower() in _TERMINAL_BUILTINS:
        session = create_spudex_session(
            label=label,
            argv=parsed_argv,
            cwd=str(resolved_cwd),
            source=source,
            platform=platform,
        )
        result = await run_argv_in_session(
            session["id"],
            argv=parsed_argv,
            cwd=resolved_cwd,
            settings=settings,
            background=False,
        )
        return {
            **result,
            "builtin": Path(parsed_argv[0]).name.lower(),
            "session": _load_meta(session["id"]),
        }
    session = create_spudex_session(
        label=label,
        argv=parsed_argv,
        cwd=str(resolved_cwd),
        source=source,
        platform=platform,
    )
    task = asyncio.create_task(
        run_argv_in_session(
            session["id"],
            argv=parsed_argv,
            cwd=resolved_cwd,
            settings=settings,
            command_text=command_text,
            background=background,
        )
    )
    register_spudex_task(session["id"], task)
    return {"ok": True, "session": _load_meta(session["id"])}


async def stop_spudex_session(session_id: str) -> Dict[str, Any]:
    """Stop the controller and every owned job, including during a command."""
    meta = _load_meta(session_id)
    if not meta:
        return {"ok": False, "error": {"code": "session_not_found", "message": "Terminal session was not found."}}
    ids = [session_id]
    for current in ids:
        for row in child_sessions(current):
            if row["id"] not in ids:
                ids.append(row["id"])
    active = any(sid in _ACTIVE_PROCESSES or (sid in _ACTIVE_TASKS and not _ACTIVE_TASKS[sid].done()) for sid in ids)
    # Set every flag before awaiting anything, so a controller waking up from a
    # completed command cannot launch the next command or job.
    for sid in ids:
        update_spudex_session(sid, stop_requested=True, status="stopped", finished_ts=_now())
    current_task = asyncio.current_task()
    tasks = []
    for sid in ids:
        task = _ACTIVE_TASKS.get(sid)
        if task is not None and task is not current_task and not task.done():
            task.cancel()
            tasks.append(task)
    for sid in reversed(ids):
        process = _ACTIVE_PROCESSES.get(sid)
        if process is not None:
            await _terminate_process(process)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    for sid in ids:
        process = _ACTIVE_PROCESSES.pop(sid, None)
        task = _ACTIVE_TASKS.get(sid)
        if task is not current_task and (task is None or task.done()):
            _ACTIVE_TASKS.pop(sid, None)
        finish_spudex_plan(sid, success=False)
        update_spudex_session(sid, status="stopped", stop_requested=True, finished_ts=_now(), returncode=getattr(process, "returncode", _load_meta(sid).get("returncode")))
    append_session_log(session_id, stream="system", text="Task and its jobs stopped.", level="warning")
    return {"ok": True, "session": _load_meta(session_id), "stopped": active or meta.get("status") in {"queued", "running"}, "jobs_stopped": len(ids)-1}


async def shutdown_spudex_runtime() -> Dict[str, Any]:
    current_task = asyncio.current_task()
    process_rows = list(_ACTIVE_PROCESSES.items())
    task_rows = [
        (session_id, task)
        for session_id, task in list(_ACTIVE_TASKS.items())
        if task is not current_task and not task.done()
    ]

    for session_id, process in process_rows:
        await _terminate_process(process)
        _ACTIVE_PROCESSES.pop(session_id, None)

    for _session_id, task in task_rows:
        task.cancel()
    if task_rows:
        await asyncio.gather(
            *(task for _session_id, task in task_rows),
            return_exceptions=True,
        )

    affected_ids = {
        str(session_id)
        for session_id, _process in process_rows
    } | {
        str(session_id)
        for session_id, _task in task_rows
    }
    for session_id in affected_ids:
        meta = _load_meta(session_id)
        if not meta:
            continue
        current_status = str(meta.get("status") or "").strip().lower()
        if current_status == "succeeded" and int(meta.get("returncode") or 0) == 0:
            continue
        if current_status != "stopped":
            finish_spudex_plan(session_id, success=False)
            append_session_log(
                session_id,
                stream="system",
                text="Terminal stopped because Tater is shutting down.",
                level="warning",
            )
        update_spudex_session(
            session_id,
            status="stopped",
            finished_ts=_now(),
            returncode=meta.get("returncode"),
        )

    _ACTIVE_PROCESSES.clear()
    with _META_LOCK:
        _SSH_PASSWORDS.clear()
        _SSH_LOGINS.clear()
        _VERIFIED_SSH_LOGINS.clear()
    for session_id, task in list(_ACTIVE_TASKS.items()):
        if task.done() or session_id in affected_ids:
            _ACTIVE_TASKS.pop(session_id, None)
    return {
        "ok": True,
        "processes_stopped": len(process_rows),
        "tasks_cancelled": len(task_rows),
    }


async def close_spudex_session(session_id: str) -> Dict[str, Any]:
    clean_id = "".join(ch for ch in str(session_id or "") if ch.isalnum() or ch in {"_", "-"})
    if not clean_id:
        return {"ok": False, "error": {"code": "session_not_found", "message": "Terminal session was not found."}}

    meta_path, log_path = _paths(clean_id)
    meta = _load_meta(clean_id)
    task = _ACTIVE_TASKS.get(clean_id)
    has_session_files = meta_path.exists() or log_path.exists()
    if not meta and not has_session_files and clean_id not in _ACTIVE_PROCESSES and task is None:
        return {"ok": False, "error": {"code": "session_not_found", "message": "Terminal session was not found."}}

    update_spudex_session(clean_id, closing=True, stop_requested=True)
    status = str(meta.get("status") or "").strip().lower()
    if clean_id in _ACTIVE_PROCESSES or (task is not None and not task.done()) or status in {"queued", "running"}:
        await stop_spudex_session(clean_id)
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(task, timeout=2)
            except (asyncio.CancelledError, asyncio.TimeoutError, Exception):
                pass

    for child in child_sessions(clean_id):
        await close_spudex_session(child["id"])

    _ACTIVE_PROCESSES.pop(clean_id, None)
    _ACTIVE_TASKS.pop(clean_id, None)
    with _META_LOCK:
        _SSH_PASSWORDS.pop(clean_id, None)
        _SSH_LOGINS.pop(clean_id, None)
        _VERIFIED_SSH_LOGINS.pop(clean_id, None)
    from .interactions import discard_private_input
    discard_private_input(clean_id)
    import shutil
    shutil.rmtree(meta_path.with_suffix(".context"), ignore_errors=True)
    for path in (meta_path, log_path):
        try:
            path.unlink(missing_ok=True)
        except FileNotFoundError:
            pass

    return {"ok": True, "session_id": clean_id, "closed": True}


def spudex_payload(redis_client: Any = None, *, project_id: str = "") -> Dict[str, Any]:
    settings = get_spudex_settings(redis_client)
    from .workspace import get_project, list_projects
    project = get_project(project_id, settings.get("default_cwd") or "agent_lab")
    sessions = list_spudex_sessions(limit=int(settings.get("max_sessions") or 80))
    from .workspace import session_project
    for session in sessions:
        if not session.get("project") and session.get("source") not in {"ui", "interactive"}:
            try:
                session["project"] = session_project(session, settings.get("default_cwd") or "agent_lab")
            except (ValueError, OSError):
                pass
    model_processes = list_spudex_processes(model_only=True)
    active_ids = set(_ACTIVE_PROCESSES)
    active_ids.update(session_id for session_id, task in _ACTIVE_TASKS.items() if not task.done())
    return {
        "ok": True,
        "settings": settings,
        "agent_lab": str(AGENT_LAB_DIR),
        "sessions": sessions,
        "active_count": len(active_ids),
        "model_processes": model_processes,
        "model_process_count": len(model_processes),
        "git": _git_status_for(Path(project["path"])),
        "projects": list_projects(settings.get("default_cwd") or "agent_lab"),
        "project": project,
        "interactive_supported": os.name == "posix" and hasattr(os, "posix_spawn"),
    }
