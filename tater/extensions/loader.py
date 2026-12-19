from tater._compat import expose_legacy as _expose_legacy
_expose_legacy(__name__)

import importlib.util
import os
import re
from pathlib import Path
from typing import Dict, Optional

from tater.extensions.base import ToolVerba
from tater.extensions.media_tools import TOOL_IDS as BUILTIN_MEDIA_IDS

_SAFE_ID_RE = re.compile(r"^[a-zA-Z0-9_\-]+$")


def _verba_dir() -> Path:
    verba_dir = os.getenv("TATER_VERBA_DIR", "verba")
    return Path(verba_dir)


def _verba_dirs(verba_dir: Optional[str] = None) -> list[Path]:
    primary = Path(verba_dir) if verba_dir else _verba_dir()
    dirs = [primary]
    builtin = str(os.getenv("TATER_VERBA_BUILTIN_DIR", "") or "").strip()
    if builtin:
        dirs.append(Path(builtin))

    out: list[Path] = []
    seen = set()
    for raw in dirs:
        path = raw.expanduser().resolve()
        token = str(path)
        if token and token not in seen:
            seen.add(token)
            out.append(path)
    return out


def load_verbas_from_directory(
    verba_dir: Optional[str] = None,
    *,
    id_from_filename: bool = False,
) -> Dict[str, ToolVerba]:
    """
    Load verbas by scanning a directory for *.py files and importing them directly
    from file paths. Each module must expose a global `verba` instance.
    """
    registry: Dict[str, ToolVerba] = {}

    for index, base in enumerate(_verba_dirs(verba_dir)):
        if index == 0:
            base.mkdir(parents=True, exist_ok=True)
        if not base.exists() or not base.is_dir():
            continue

        # Stable order: deterministic loads help debugging.
        for path in sorted(base.glob("*.py")):
            name = path.stem
            if name.startswith("_") or name in BUILTIN_MEDIA_IDS:
                continue
            if not _SAFE_ID_RE.fullmatch(name):
                print(f"WARNING: Skipping verba with unsafe filename: {path.name}")
                continue

            try:
                module_name = f"tater_verba_{name}_{int(path.stat().st_mtime_ns)}"
                spec = importlib.util.spec_from_file_location(module_name, str(path))
                if spec is None or spec.loader is None:
                    print(f"WARNING: Verba load failed (no spec/loader): {path}")
                    continue
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)  # type: ignore[attr-defined]
            except Exception as exc:
                print(f"WARNING: Verba import failed: {path.name}: {exc}")
                continue

            verba = getattr(module, "verba", None)
            if not isinstance(verba, ToolVerba):
                continue

            declared_id = str(getattr(verba, "name", "") or "").strip()
            vid = declared_id or name
            if id_from_filename:
                vid = name
                if declared_id and declared_id != name:
                    current_label = str(getattr(verba, "verba_name", "") or "").strip()
                    if not current_label:
                        verba.verba_name = declared_id
                    print(
                        f"WARNING: Verba '{path.name}' declares name '{declared_id}'; "
                        f"using filename id '{name}'."
                    )
            vid = str(vid).strip() or name

            if vid in BUILTIN_MEDIA_IDS:
                continue

            # Normalize verba.name to registry id.
            verba.name = vid

            if not str(getattr(verba, "verba_name", "") or "").strip():
                verba.verba_name = vid

            try:
                examples = getattr(verba, "example_calls", None)
                if not isinstance(examples, list) or not examples:
                    usage = getattr(verba, "usage", "") or ""
                    if isinstance(usage, str) and usage.strip():
                        verba.example_calls = [usage.strip()]
            except Exception:
                pass

            if vid in registry:
                print(f"WARNING: Duplicate verba id '{vid}' from file {path.name}; skipping.")
                continue

            verba._tater_source_path = path
            registry[vid] = verba

    return registry
