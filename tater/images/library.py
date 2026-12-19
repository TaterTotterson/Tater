"""Private gallery of finished images, available independently of the renderer."""

import io
import re
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from PIL import Image

from tater.images.gallery import Gallery, GalleryItem as GalleryImage
from tater.runtime.paths import agent_lab_path


def _root() -> Path:
    return agent_lab_path("image_generation", "gallery")


def _gallery() -> Gallery[GalleryImage]:
    return Gallery(_root(), "image.png", GalleryImage)


def save_image(image: bytes, *, title: str, model: str, mode: str) -> GalleryImage:
    title = " ".join(title.split())[:100] or "Untitled image"
    stem = re.sub(r"[^\w-]+", "-", title[:50]).strip("-_") or "tater-image"
    with Image.open(io.BytesIO(image), formats=["PNG"]) as preview, io.BytesIO() as thumbnail:
        width, height = preview.size
        preview.thumbnail((480, 480), Image.Resampling.LANCZOS)
        preview.convert("RGB").save(thumbnail, format="JPEG", quality=85, optimize=True)
        item = GalleryImage(uuid4().hex, title, f"{stem}.png", model, mode, width, height, datetime.now(timezone.utc).isoformat())
        return _gallery().save(item, image, thumbnail.getvalue())


def get_image(image_id: str, thumbnail: bool = False) -> tuple[GalleryImage, Path]:
    return _gallery().get(image_id, thumbnail)


def list_images(offset: int, limit: int) -> tuple[list[GalleryImage], bool]:
    return _gallery().page(offset, limit)


def delete_image(image_id: str) -> None:
    _gallery().delete(image_id)
