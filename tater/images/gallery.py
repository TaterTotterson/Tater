"""Private, atomic gallery storage shared by generated images and video."""

import json
import re
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Generic, TypeVar

_ITEM_ID = re.compile(r"[a-f0-9]{32}")


@dataclass(frozen=True)
class GalleryItem:
    id: str
    title: str
    filename: str
    model: str
    mode: str
    width: int
    height: int
    created_at: str


T = TypeVar("T", bound=GalleryItem)


class Gallery(Generic[T]):
    def __init__(self, root: Path, media: str, item_type: type[T]):
        self.root = root
        self.media = media
        self.metadata = Path(media).with_suffix(".json").name
        self.item_type = item_type

    def save(self, item: T, binary: bytes, thumbnail: bytes) -> T:
        if not _ITEM_ID.fullmatch(item.id):
            raise ValueError("Invalid gallery ID.")
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        with tempfile.TemporaryDirectory(prefix=".saving-", dir=self.root) as temporary:
            stage = Path(temporary) / "entry"
            stage.mkdir(mode=0o700)
            (stage / self.media).write_bytes(binary)
            (stage / "thumbnail.jpg").write_bytes(thumbnail)
            (stage / self.metadata).write_text(json.dumps(asdict(item)), encoding="utf-8")
            stage.rename(self.root / item.id)
        return item

    def get(self, item_id: str, thumbnail: bool = False) -> tuple[T, Path]:
        if not _ITEM_ID.fullmatch(item_id):
            raise FileNotFoundError(item_id)
        directory = self.root / item_id
        metadata = directory / self.metadata
        path = directory / ("thumbnail.jpg" if thumbnail else self.media)
        if directory.is_symlink() or metadata.is_symlink() or path.is_symlink() or not path.is_file():
            raise FileNotFoundError(item_id)
        try:
            item = self.item_type(**json.loads(metadata.read_text(encoding="utf-8")))
        except (ValueError, TypeError) as exc:
            raise FileNotFoundError(item_id) from exc
        if item.id != item_id:
            raise FileNotFoundError(item_id)
        return item, path

    def page(self, offset: int, limit: int) -> tuple[list[T], bool]:
        items = []
        for directory in self.root.glob("*"):
            try:
                item, _ = self.get(directory.name)
            except FileNotFoundError:
                continue
            items.append(item)
        items.sort(key=lambda item: (item.created_at, item.id), reverse=True)
        return items[offset:offset + limit], len(items) > offset + limit

    def delete(self, item_id: str) -> None:
        _, path = self.get(item_id)
        with tempfile.TemporaryDirectory(prefix=".deleting-", dir=self.root) as temporary:
            path.parent.rename(Path(temporary) / "entry")
