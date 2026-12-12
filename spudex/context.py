"""Carry the user's words to Terminal separately from a planner's instructions."""
from __future__ import annotations

from typing import Any


def terminal_request_context(user_request: str, history: Any = None) -> dict[str, Any]:
    """Keep recent conversation verbatim, without importing identity or tool arguments.

    Bound history by whole messages. Cutting a message in the middle can turn a
    username, path, password, or correction into a different value.
    """
    rows: list[dict[str, str]] = []
    remaining = 16000
    source = history if isinstance(history, list) else []
    for item in reversed(source):
        if not isinstance(item, dict) or item.get("role") not in {"user", "assistant"}:
            continue
        content = item.get("content")
        if not isinstance(content, str) or not content.strip():
            continue
        if len(content) > remaining:
            # Preserve a contiguous recent window; do not resurrect older facts
            # while silently omitting a more recent correction.
            break
        rows.append({"role": item["role"], "content": content})
        remaining -= len(content)
        if len(rows) >= 16:
            break
    return {"user_request": str(user_request or ""), "conversation": list(reversed(rows))}
