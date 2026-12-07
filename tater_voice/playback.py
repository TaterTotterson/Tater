"""Call satellite audio services on the loop that owns their device connections."""

from __future__ import annotations

from typing import Any


def play_sync(payload: dict[str, Any], *, group: bool = False, timeout: float = 180.0) -> dict[str, Any]:
    # Lazy imports keep audio workers from importing the voice runtime while
    # the application is still importing its shared helpers.
    from . import native_satellite
    from .voice_pipeline import playback

    operation = playback.native_satellite_play_group if group else playback.native_satellite_play
    return native_satellite.run_on_runtime_loop(operation(payload), timeout=timeout)
