"""Generate Video delivery for chat and voice satellites."""

import asyncio
import logging
from concurrent.futures import Future

from tater.extensions.base import ToolVerba
from tater.extensions.results import action_failure, action_success
from tater.images.verba import reference_bytes
from tater.video import generation, library

logger = logging.getLogger(__name__)


def _playback_event(selector, event, session):
    if event in {"ended", "error", "stop"}:
        from tater_voice.shared_media_relay import revoke_shared_media_file

        revoke_shared_media_file(session["provider_data"]["relay_id"])


async def _play_when_ready(selector: str, render: Future[generation.GeneratedVideo]) -> None:
    from tater_voice import display_video, native_satellite, shared_media_relay

    try:
        item = (await asyncio.wrap_future(render)).item
    except (generation.VideoGenerationUnavailable, ValueError):
        # The renderer records cancellation and failure in Video generation settings.
        return

    relay = None
    try:
        base = await native_satellite.client_service_base_url(selector)
        if not base or display_video.session_payload(selector).get("active"):
            return
        # Resolve the original gallery entry on every request, so deleting the
        # video also stops new reads. Keep the prompt out of the playback URL.
        relay = shared_media_relay.register_shared_media_file(
            lambda: library.gallery().get(item.id)[1], filename="clip.mp4", media_type="video/mp4",
        )
        url = f"{base.rstrip('/')}/api/media/shared/{relay['relay_id']}/clip.mp4?token={relay['token']}"
        display_video.register_provider_handler("generated_video", _playback_event)
        await display_video.play(
            selector, url, title="Your video", subtitle="Tater", duration_ms=item.duration_seconds * 1000,
            fps=24, media_type="video/mp4", requesting_screen_only=True,
            provider="generated_video", provider_data={"relay_id": relay["relay_id"]},
        )
    except Exception:
        if relay:
            shared_media_relay.revoke_shared_media_file(relay["relay_id"])
        logger.warning("Generated video saved, but the requesting screen could not start playback.")


class LocalVideoVerba(ToolVerba):
    def __init__(self):
        self._jobs: set[asyncio.Task] = set()

    async def handle_discord(self, args=None, llm_client=None, context=None, origin=None):
        return await self._handle(args, context, origin)

    handle_openai_api = handle_discord
    handle_matrix = handle_discord
    handle_telegram = handle_discord
    handle_macos = handle_discord
    handle_tater_open_webui = handle_discord
    handle_little_spud = handle_discord

    async def handle_voice_core(self, args=None, llm_client=None, context=None, origin=None):
        return await self._handle(args, context, origin, background=True)

    async def _handle(self, args, context, origin, *, background=False):
        args = args or {}
        prompt = str(args.get("request") or "").strip()
        if not prompt:
            return action_failure(code="video_request_required", message="Describe the video you want to create.")
        ctx = context if isinstance(context, dict) else {}
        supplied = origin if isinstance(origin, dict) else ctx.get("origin")
        artifacts = supplied if isinstance(supplied, dict) else ctx
        artifact_id = str(args.get("artifact_id") or "").strip()
        duration = args.get("duration_seconds", 3)
        source = None
        try:
            generation.require_model()
            # Only a current attachment is implicit. History requires a deliberate reference.
            inputs = artifacts.get("input_artifacts")
            has_photo = isinstance(inputs, list) and any(
                isinstance(item, dict) and (item.get("type") == "image" or str(item.get("mimetype") or "").startswith("image/"))
                for item in inputs
            )
            explicit = bool(artifact_id) or args.get("use_image") is True
            if explicit or (has_photo and args.get("use_image") is not False):
                scope = artifacts if artifact_id or not has_photo else {"input_artifacts": inputs}
                source = await asyncio.to_thread(reference_bytes, scope, artifact_id)
                if not source:
                    return action_failure(code="video_source_required", message="Attach the image you want to animate or choose an image in this chat.")
            if background:
                selector = str(ctx.get("satellite_selector") or artifacts.get("satellite_selector") or "").strip()
                playable = False
                if selector:
                    from tater_voice import native_satellite

                    try:
                        playable = await native_satellite.client_has_capability(selector, "screen_video_playback")
                    except Exception:
                        logger.warning("Could not check video support. Saving the clip to the gallery only.")
                render = generation.start_video(prompt, source=source, duration_seconds=duration)
                if playable:
                    job = asyncio.create_task(_play_when_ready(selector, render))
                    self._jobs.add(job)
                    job.add_done_callback(self._jobs.discard)
                return action_success(
                    facts={"background_started": True},
                    summary_for_user=(
                        "I’m creating your video. I’ll save it in the gallery and play it here if the screen is free."
                        if playable else "I’m creating your video. You’ll find it in Tater’s video gallery when it’s ready."
                    ),
                )
            result = await generation.render_video(prompt, source=source, duration_seconds=duration)
        except generation.VideoGenerationUnavailable as exc:
            return action_failure(code=exc.code, message=str(exc))
        except ValueError as exc:
            return action_failure(code="video_input_invalid", message=str(exc))
        except Exception:
            logger.exception("Could not generate a local video")
            return action_failure(code="video_failed", message="Tater couldn’t finish the video. Check Video generation settings.")
        return action_success(
            summary_for_user="Your video is attached and saved in the video gallery.",
            facts={"video_id": result.item.id, "model": result.item.model,
                   "duration_seconds": result.item.duration_seconds, "audio": result.item.audio},
            artifacts=[{"type": "video", "mimetype": "video/mp4", "name": result.item.filename,
                        "bytes": result.video_bytes, "size": len(result.video_bytes)}],
        )


class GenerateVideoVerba(LocalVideoVerba):
    name = "tater_generate_video"
    verba_name = "Generate Video"
    description = "Create a short video from a description or animate a photo or chat image with Tater’s built-in video models."
    when_to_use = "Create a video clip from text or animate a still image in this chat."
    how_to_use = (
        "Pass the complete scene, motion, camera and sound request. Set use_image for a photo or previous image. "
        "For a specific image supply its artifact ID from this chat. Omit duration unless requested. "
        "Clips last 2 to 5 seconds. FastWan is silent and LTX supports sound. Do not use for editing existing videos."
    )
    usage = '{"function":"tater_generate_video","arguments":{"request":"Animate this photo so the sailboat glides past the lighthouse.","use_image":true}}'
    argument_schema = {
        "type": "object",
        "properties": {
            "request": {"type": "string", "description": "The full natural-language video request, including desired motion and any sound."},
            "use_image": {"type": "boolean", "description": "True to animate an attached or recent image, false for text only. By default only a new attachment is used."},
            "artifact_id": {"type": "string", "description": "Optional ID of a specific image in this conversation."},
            "duration_seconds": {"type": "integer", "minimum": 2, "maximum": 5, "description": "Clip length in whole seconds. Defaults to 3."},
        },
        "required": ["request"],
        "additionalProperties": False,
    }
    common_needs = ["request"]
    tags = ["video", "generation", "animation"]
    platforms = ["webui", "discord", "matrix", "telegram", "voice_core", "macos", "tater_open_webui", "little_spud"]
    waiting_prompt_template = "Briefly acknowledge the video request and say rendering can take a few minutes. Output only that message."

    async def handle_webui(self, args, llm_client, context=None, origin=None):
        return await self._handle(args, context, origin)
