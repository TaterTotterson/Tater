"""Advisory text for Settings and Verbas. This never changes tool availability."""

from tater.extensions import media_tools, verbas
from tater.extensions.kernel import verba_display_name
from tater.extensions.settings import VERBA_ENABLED_HASH, enabled_value

# Existing Shop workflows predate generation tags. Third-party tools can also
# declare their capabilities with tags such as "image-generation" or ["image", "editing"].
_WORKFLOWS = {
    "automatic_plugin": {media_tools.IMAGE},
    "comfyui_image_plugin": {media_tools.IMAGE},
    "comfyui_image_edit": {media_tools.EDIT},
    "comfyui_audio_ace": {media_tools.MUSIC},
    "comfyui_image_video": {media_tools.VIDEO},
    "comfyui_video_plugin": {media_tools.VIDEO},
    "comfyui_music_video": {media_tools.MUSIC, media_tools.VIDEO},
    "lowfi_video": {media_tools.MUSIC, media_tools.VIDEO},
}
_LABELS = {
    media_tools.IMAGE: "image generation",
    media_tools.EDIT: "image editing",
    media_tools.MUSIC: "music generation",
    media_tools.VIDEO: "video generation",
}
_MODES = {
    "music": {"generate": media_tools.MUSIC},
    "images": {"generate": media_tools.IMAGE, "edit": media_tools.EDIT},
    "video": {"generate": media_tools.VIDEO},
}


def _overlaps(plugin_id, plugin) -> set[str]:
    if plugin_id in media_tools.TOOL_IDS:
        return set()
    if plugin_id in _WORKFLOWS:
        return _WORKFLOWS[plugin_id]
    raw = getattr(plugin, "tags", None)
    if isinstance(raw, str):
        raw = raw.split(",")
    if not isinstance(raw, (tuple, list, set, frozenset)):
        return set()
    tags = {str(tag).strip().lower().replace("_", "-").replace(" ", "-") for tag in raw}
    matches = set()
    for tool_id, label in _LABELS.items():
        kind, action = label.split()
        kinds = {"audio", "music"} if kind == "music" else {kind}
        actions = {"edit", "editing"} if action == "editing" else {"generation", "generate", "generator"}
        if kinds & tags and actions & tags or any(f"{k}-{a}" in tags for k in kinds for a in actions):
            matches.add(tool_id)
    if "image-to-video" in tags or "text-to-video" in tags:
        matches.add(media_tools.VIDEO)
    if "text-to-image" in tags:
        matches.add(media_tools.IMAGE)
    return matches


def active_labels(plugin_id, plugin, enabled: set[str]) -> list[str]:
    return sorted(_LABELS[key] for key in enabled & _overlaps(plugin_id, plugin))


def for_settings(status: dict, kind: str, client) -> dict:
    """Report only installed, enabled alternatives. Omit all Verba configuration and prompts."""
    modes = _MODES[kind]
    names = {mode: set() for mode in modes}
    flags = client.hgetall(VERBA_ENABLED_HASH) or {}
    for plugin_id, plugin in verbas.get_verba_registry_snapshot().items():
        if not enabled_value(flags.get(plugin_id)):
            continue
        overlaps = _overlaps(plugin_id, plugin)
        if not overlaps:
            continue
        source = getattr(plugin, "_tater_source_path", None)
        if source is None or not source.is_file():
            continue
        for mode, tool_id in modes.items():
            if tool_id in overlaps:
                names[mode].add(verba_display_name(plugin))
    return {**status, "conflicting_verbas": {mode: sorted(items, key=str.casefold) for mode, items in names.items()}}
