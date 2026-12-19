"""Finished native songs stored independently of the generation runtime."""

import json
import math
import os
import re
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from tater.runtime.paths import agent_lab_path

SONG_ID = re.compile(r"[a-f0-9]{32}")


@dataclass(frozen=True)
class MusicTrack:
    id: str
    title: str
    filename: str
    duration_seconds: float
    created_at: str
    size: int


def _root() -> Path:
    return agent_lab_path("music_generation", "library")


def save_track(song_id: str, title: str, duration_seconds: float, audio: bytes) -> MusicTrack:
    if not SONG_ID.fullmatch(song_id) or not audio:
        raise ValueError("A finished song with a valid ID and audio is required.")
    title = " ".join(title.split())[:120] or "Untitled song"
    stem = re.sub(r"[^\w-]+", "-", title[:60]).strip("-_") or "ace-song"
    duration = duration_seconds if math.isfinite(duration_seconds) and duration_seconds > 0 else 0.0
    track = MusicTrack(song_id, title, f"{stem}.mp3", duration, datetime.now(timezone.utc).isoformat(), len(audio))
    root = _root()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".saving-", dir=root) as temp:
        staged = Path(temp) / "track"
        staged.mkdir(mode=0o700)
        (staged / "track.mp3").write_bytes(audio)
        (staged / "track.json").write_text(json.dumps(asdict(track)), encoding="utf-8")
        os.replace(staged, root / song_id)
    return track


def _read_track(directory: Path) -> tuple[MusicTrack, Path]:
    audio = directory / "track.mp3"
    metadata = directory / "track.json"
    if directory.is_symlink() or audio.is_symlink() or metadata.is_symlink() or not audio.is_file():
        raise FileNotFoundError(directory.name)
    return MusicTrack(**json.loads(metadata.read_text(encoding="utf-8"))), audio


def get_track(song_id: str) -> tuple[MusicTrack, Path]:
    if not SONG_ID.fullmatch(song_id):
        raise FileNotFoundError(song_id)
    return _read_track(_root() / song_id)


def list_tracks(offset: int, limit: int) -> tuple[list[MusicTrack], bool]:
    tracks = []
    for directory in _root().glob("*"):
        if not SONG_ID.fullmatch(directory.name):
            continue
        try:
            track, _ = _read_track(directory)
        except (FileNotFoundError, ValueError, TypeError):
            continue
        tracks.append(track)
    tracks.sort(key=lambda track: (track.created_at, track.id), reverse=True)
    return tracks[offset:offset + limit], len(tracks) > offset + limit


def delete_track(song_id: str) -> None:
    _, audio = get_track(song_id)
    with tempfile.TemporaryDirectory(prefix=".deleting-", dir=audio.parent.parent) as temp:
        os.replace(audio.parent, Path(temp) / "track")
