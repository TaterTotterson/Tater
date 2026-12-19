"""Built-in media tools follow the local model selections, independently of Shop settings."""

from functools import cache
import logging

logger = logging.getLogger(__name__)

MUSIC = "ace_music"
IMAGE = "tater_generate_image"
EDIT = "tater_edit_image"
VIDEO = "tater_generate_video"
TOOL_IDS = frozenset({MUSIC, IMAGE, EDIT, VIDEO})


@cache
def _tools():
    # The loader also uses TOOL_IDS during startup. Delay imports until Hydra needs a handler.
    from tater.audio.music_tool import AceMusicVerba
    from tater.images.verba import EditImageVerba, GenerateImageVerba
    from tater.video.verba import GenerateVideoVerba

    return {tool.name: tool for tool in (
        AceMusicVerba(), GenerateImageVerba(), EditImageVerba(), GenerateVideoVerba(),
    )}


def get_tool(tool_id: str):
    return _tools()[tool_id] if tool_id in TOOL_IDS else None


def enabled_ids(client) -> set[str]:
    """Read current selections without starting a download or loading model weights."""
    if client is None:
        return set()
    from tater.audio.music_generation import ace_music_enabled
    from tater.images.generation import selected_models
    from tater.video.generation import selected_model

    enabled = set()
    try:
        if ace_music_enabled(client):
            enabled.add(MUSIC)
        images = selected_models(client)
        if images.get("generate"):
            enabled.add(IMAGE)
        if images.get("edit"):
            enabled.add(EDIT)
        if selected_model(client):
            enabled.add(VIDEO)
    except Exception:
        logger.warning("Could not read media model selections", exc_info=True)
        return set()
    return enabled
