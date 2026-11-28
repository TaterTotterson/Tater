"""Project the dashboard's cached home summaries onto the SpudLink API."""

import math
import re
from typing import Any, Dict, Mapping, Optional


# The dashboard Overview can also summarize Personal Outlook and system data.
# Publish only these sections, and only their display text and timestamps.
HOME_BRIEF_SECTIONS = (("environment", "Weather"), ("awareness", "Awareness"))


def _clip_text(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    prefix = text[: limit - 1]
    if " " in prefix:
        prefix = prefix.rsplit(" ", 1)[0]
    return prefix.rstrip(" ,;:") + "…"


def build_cached_home_brief(rows: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    sections = []
    excerpts = []
    for section_id, title in HOME_BRIEF_SECTIONS:
        row = rows.get(section_id)
        if not isinstance(row, dict) or not isinstance(row.get("text"), str):
            continue
        text = " ".join(row["text"].split())
        try:
            updated_at = float(row.get("updated_at"))
        except (ValueError, TypeError, OverflowError):
            continue
        if not text or not math.isfinite(updated_at) or updated_at <= 0:
            continue
        sections.append(
            {"id": section_id, "title": title, "text": _clip_text(text, 600), "updated_at": updated_at}
        )
        # Don't cut a sentence at a decimal, time abbreviation, or single initial.
        lead = re.split(r"(?<!\s[A-Za-z]\.)(?<![AaPp]\.[Mm]\.)(?<=[.!?])\s+(?=[A-Z])", text, maxsplit=1)[0]
        excerpts.append(_clip_text(lead, 160))

    if not sections:
        return None
    return {
        "text": " ".join(excerpts),
        "updated_at": min(section["updated_at"] for section in sections),
        "sections": sections,
    }
