"""Video gallery available even when the selected model is disabled."""

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from tater.images.gallery import Gallery, GalleryItem
from tater.runtime.paths import agent_lab_path


@dataclass(frozen=True)
class GalleryVideo(GalleryItem):
    duration_seconds: int
    audio: bool


def gallery() -> Gallery[GalleryVideo]:
    return Gallery(agent_lab_path("video_generation", "gallery"), "video.mp4", GalleryVideo)


def save_video(video: bytes, thumbnail: bytes, *, title: str, model: str, mode: str,
               width: int, height: int, duration_seconds: int, audio: bool) -> GalleryVideo:
    title = " ".join(title.split())[:100] or "Untitled video"
    stem = re.sub(r"[^\w-]+", "-", title[:50]).strip("-_") or "tater-video"
    item = GalleryVideo(uuid4().hex, title, f"{stem}.mp4", model, mode, width, height,
                        datetime.now(timezone.utc).isoformat(), duration_seconds, audio)
    return gallery().save(item, video, thumbnail)
