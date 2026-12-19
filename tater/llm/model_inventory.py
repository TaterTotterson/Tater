"""Classify local models and pair speculative sidecars to a specific model family."""

import re
from pathlib import Path
from typing import Any


DRAFT_METHODS = {"draft-mtp": ("MTP", 3), "draft-dflash": ("DFlash", 15), "draft-dspark": ("DSpark", 7)}
_DECISION_NAME = re.compile(r"(?:^|[^a-z0-9])(?:decision|system[-_ ]?one|jev(?:k?\d+[a-z]?)?|d3[-_ ]?flash|tater[-_ ]dual)(?=$|[^a-z0-9])")
_DRAFT_WORDS = frozenset({"draft", "sidecar", "speculator", "speculative", "mtp", "dflash", "dspark", "multitoken",
                         "nothink", "imatrix", "ud"})
_DRAFT_ALIASES = re.compile(r"(?<![a-z0-9])(?:multi[-_. ]token[-_. ]prediction|d[-_. ]flash|d[-_. ]spark)(?![a-z0-9])")
_QUANT_SUFFIX = re.compile(r"[-_.](?:i?q\d+(?:_[a-z0-9]+)*|(?:bf|fp|f)(?:16|32))$")
_SHARD_SUFFIX = re.compile(r"[-_.]\d{5}-of-\d{5}$")


def is_decision_only(row: dict[str, Any]) -> bool:
    """Keep advertised classifiers out of chat even when native System One is unavailable."""
    if row.get("supports_decisions") or row.get("decision_only") or row.get("decision_type"):
        return True
    return any(
        _DECISION_NAME.search(str(row.get(key) or "").lower())
        for key in ("model", "repo_id", "id", "filename")
    )


def speculative_family(row: dict[str, Any]) -> str:
    """Ignore quantization and draft suffixes, but keep version/size/variant identity."""
    name = str(row.get("filename") or row.get("model") or "").lower()
    name = name.rsplit("::", 1)[-1].rsplit("/", 1)[-1]
    if not name.endswith(".gguf"):
        return ""
    name = _SHARD_SUFFIX.sub("", name[:-5])
    name = _QUANT_SUFFIX.sub("", name)
    name = _DRAFT_ALIASES.sub("", name)
    tokens = [token for token in re.findall(r"[a-z0-9]+", name) if token not in _DRAFT_WORDS]
    # An unlabelled draft or a model nicknamed only by size isn't a reliable match.
    return "-".join(tokens) if len(tokens) >= 2 and any(character.isalpha() for character in tokens[0]) else ""


def matching_drafts(base: dict[str, Any], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    family = speculative_family(base)
    if not family or is_decision_only(base) or base.get("is_speculative_draft"):
        return []
    return [row for row in rows
            if row.get("model") != base.get("model") and row.get("is_speculative_draft")
            and not is_decision_only(row) and row.get("speculative_method") in DRAFT_METHODS
            and speculative_family(row) == family]


def cached_gguf_files(repo_dir: Path) -> list[tuple[str, Path, Path]]:
    """Find installed GGUFs by relative filename across all cached HF revisions.

    Snapshots are partial downloads; the latest directory may contain only the
    Base model while a different revision contains the draft files. Prefer the
    cached main revision for a duplicate, then the newest copy that exists.
    """
    snapshots_dir = repo_dir / "snapshots"
    preferred = ""
    try:
        preferred = (repo_dir / "refs" / "main").read_text(encoding="utf-8").strip()
    except (OSError, ValueError):
        pass
    revisions = []
    for snapshot in snapshots_dir.glob("*"):
        try:
            if snapshot.is_dir():
                revisions.append((snapshot.name == preferred, snapshot.stat().st_mtime_ns, snapshot.name, snapshot))
        except OSError:
            continue
    files: dict[str, tuple[Path, Path]] = {}
    for _, _, _, snapshot in sorted(revisions, reverse=True):
        for path in sorted(snapshot.rglob("*.gguf")):
            if "mmproj" in path.name.lower():
                continue
            filename = path.relative_to(snapshot).as_posix()
            if filename not in files and path.is_file():
                files[filename] = (path, snapshot)
    return [(name, path, snapshot) for name, (path, snapshot) in files.items()]
