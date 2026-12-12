"""Exact file edits and staged text patches with preimage checks."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import stat
import subprocess
import tempfile
from typing import Any

from . import runner
from .policy import resolve_spudex_file_path

MAX_EDIT_BYTES = 8 * 1024 * 1024


def _read(path: Path) -> bytes | None:
    if not path.exists():
        return None
    if not path.is_file() or path.stat().st_size > MAX_EDIT_BYTES:
        raise ValueError("Edit tools accept text files up to 8 MiB. Use a host command for larger files.")
    raw = path.read_bytes()
    if b'\0' in raw:
        raise ValueError("This tool edits text files; the target contains binary data.")
    raw.decode('utf-8')
    return raw


def _sha(raw: bytes | None) -> str:
    return hashlib.sha256(raw).hexdigest() if raw is not None else ''


def atomic_write(path: Path, raw: bytes, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix='.tater-edit-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(raw)
            if mode is not None:
                os.fchmod(handle.fileno(), mode)
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def edit_file(task_id: str, *, path: str, cwd: Path, old_text: str, new_text: str,
              replace_all: bool = False, expected_sha256: str | None = None,
              require_approval: bool = False) -> dict[str, Any]:
    if not isinstance(old_text, str) or not old_text:
        raise ValueError("old_text must contain the exact text to replace.")
    if not isinstance(new_text, str):
        raise ValueError("new_text must be a string.")
    target = resolve_spudex_file_path(path, cwd=cwd)
    with runner._META_LOCK:
        runner.check_stop_requested(task_id)
        before = _read(target)
        if before is None:
            raise ValueError("Read an existing file before editing it.")
        if expected_sha256 is not None and _sha(before) != expected_sha256:
            raise ValueError("The file changed since it was read. Read it again before editing.")
        text = before.decode('utf-8')
        count = text.count(old_text)
        if not count:
            raise ValueError("The exact old_text was not found. Read the relevant file section again.")
        if count != 1 and not replace_all:
            raise ValueError(f"old_text matches {count} places. Supply more context or explicitly set replace_all=true.")
        after = text.replace(old_text, new_text, -1 if replace_all else 1)
        return runner.write_spudex_file_in_session(task_id, path=str(target), cwd=cwd, content=after,
            require_approval=require_approval, expected_sha256=_sha(before))


def apply_patch(task_id: str, *, patch: str, project: dict[str, Any], full_access: bool) -> dict[str, Any]:
    if not full_access:
        raise PermissionError("Patch application requires Full host access. Exact file edits support restricted-mode approvals.")
    if not isinstance(patch, str) or not patch.strip() or len(patch.encode('utf-8')) > 4 * 1024 * 1024:
        raise ValueError("Supply a unified text diff up to 4 MiB, with a/ and b/ paths.")
    root = Path(project['path']).resolve()
    command = ['git', '-c', 'core.hooksPath=/dev/null', '-c', 'core.fsmonitor=false', '-c', 'core.autocrlf=false',
               'apply', '--no-index', '--whitespace=nowarn']
    def git_apply(directory: Path, *args: str) -> bytes:
        result = subprocess.run([*command, *args], input=patch.encode('utf-8'), cwd=directory, capture_output=True, timeout=15)
        if result.returncode:
            raise ValueError(result.stderr.decode('utf-8', 'replace').strip()[:2000] or 'Patch validation failed.')
        return result.stdout
    with tempfile.TemporaryDirectory(prefix='tater-patch-') as temporary:
        stage = Path(temporary)
        records = git_apply(stage, '--numstat', '-z').split(b'\0')
        names = []
        for record in records:
            if not record:
                continue
            parts = record.split(b'\t', 2)
            if len(parts) != 3 or parts[0] == b'-' or parts[1] == b'-' or not parts[2]:
                raise ValueError('Use a text patch with ordinary add, edit or delete operations; binary patches and renames are unsupported.')
            name = parts[2].decode('utf-8')
            relative = Path(name)
            if relative.is_absolute() or '..' in relative.parts or '.git' in relative.parts:
                raise ValueError('Patch paths must stay inside the selected project.')
            if name not in names:
                names.append(name)
        if not names or len(names) > 100:
            raise ValueError('A patch must contain between 1 and 100 text files.')
        before: dict[str, bytes | None] = {}
        modes: dict[str, int | None] = {}
        for name in names:
            target = root / name
            if not target.resolve().is_relative_to(root) or any(p.is_symlink() for p in [target, *target.parents] if p != root.parent):
                raise ValueError('Patch targets must be regular files inside the project, without symbolic links.')
            before[name] = _read(target)
            modes[name] = stat.S_IMODE(target.stat().st_mode) if target.exists() else None
            if before[name] is not None:
                staged = stage / name
                staged.parent.mkdir(parents=True, exist_ok=True)
                staged.write_bytes(before[name])
                staged.chmod(modes[name])
        git_apply(stage, '--check')
        git_apply(stage)
        after = {}
        after_modes = {}
        for name in names:
            target = stage / name
            if target.is_symlink():
                raise ValueError('Symbolic-link patches are unsupported.')
            after[name] = _read(target)
            after_modes[name] = stat.S_IMODE(target.stat().st_mode) if target.exists() else None
        applied = []
        with runner._META_LOCK:
            runner.check_stop_requested(task_id)
            for name in names:
                if _read(root / name) != before[name]:
                    raise ValueError(f'{name} changed during patch preparation. Read it again before applying the patch.')
            try:
                for name in names:
                    target = root / name
                    if after[name] is None:
                        target.unlink()
                    else:
                        atomic_write(target, after[name], after_modes[name])
                    applied.append(name)
            except BaseException:
                for name in reversed(applied):
                    target = root / name
                    if _read(target) == after[name]:
                        if before[name] is None:
                            target.unlink(missing_ok=True)
                        else:
                            atomic_write(target, before[name], modes[name])
                raise
            changes = []
            for name in names:
                change = runner._record_file_change(task_id, path=root/name, before_exists=before[name] is not None,
                    before=(before[name] or b'').decode('utf-8'), after=(after[name] or b'').decode('utf-8'), applied=True)
                changes.append({'path':name,'deleted':after[name] is None,'change_id':change['id']})
            runner.mark_task_change(task_id)
            runner.append_session_log(task_id, stream='file', text=f'Applied text patch to {len(names)} file(s).')
        return {'ok':True,'changes':changes,'files':len(names)}
