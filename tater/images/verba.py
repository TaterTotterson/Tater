"""Chat and satellite delivery for the two built-in image tools."""

import asyncio
import base64
import io
import logging
import time

from PIL import Image

from tater.extensions.base import ToolVerba
from tater.extensions.results import action_failure, action_success
from tater.extensions.tools import _read_artifact_bytes
from tater.images import generation

logger = logging.getLogger(__name__)


def reference_bytes(origin: dict, artifact_id: str) -> bytes | None:
    for key in ("input_artifacts", "available_artifacts"):
        rows = origin.get(key)
        if not isinstance(rows, list):
            continue
        for item in rows:
            if not isinstance(item, dict):
                continue
            if item.get("type") != "image" and not str(item.get("mimetype") or "").startswith("image/"):
                continue
            if artifact_id and str(item.get("artifact_id") or "") != artifact_id:
                continue
            binary, _, _, _ = _read_artifact_bytes(item)
            if binary:
                return binary
    return None


async def _display_image(selector: str, result: generation.GeneratedImage) -> None:
    from tater_voice import native_satellite

    binary = result.image_bytes
    mime = "image/png"
    if len(binary) > 2 * 1024 * 1024:
        with Image.open(io.BytesIO(binary)) as source, io.BytesIO() as output:
            source.thumbnail((800, 800), Image.Resampling.LANCZOS)
            source.convert("RGB").save(output, format="JPEG", quality=85)
            binary, mime = output.getvalue(), "image/jpeg"
    now = time.time()
    await native_satellite.send_command(selector, "display.notification", {
        "id": f"image-{result.item.id}", "kind": "image", "display_label": "Your image",
        "title": "Your image", "source": "Tater", "image_fit": "contain", "priority": "normal",
        "created_at": now, "expires_at": now + 120, "ttl_seconds": 120,
        "image_data_b64": base64.b64encode(binary).decode("ascii"), "image_content_type": mime,
    })


class LocalImageVerba(ToolVerba):
    """Shared delivery and scoped attachment resolution for native image tools."""

    mode = "generate"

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
        ctx = context if isinstance(context, dict) else {}
        supplied = origin if isinstance(origin, dict) else ctx.get("origin")
        origin_ctx = supplied if isinstance(supplied, dict) else {}
        selector = str(ctx.get("satellite_selector") or origin_ctx.get("satellite_selector") or "").strip()
        return await self._handle(args, ctx, origin_ctx, voice_selector=selector)

    async def _handle(self, args, context, origin, *, voice_selector=None):
        args = args or {}
        ctx = context if isinstance(context, dict) else {}
        supplied_origin = origin if isinstance(origin, dict) else ctx.get("origin")
        artifact_context = supplied_origin if isinstance(supplied_origin, dict) else ctx
        prompt = str(args.get("request") or "").strip()
        if not prompt:
            return action_failure(code="image_request_required", message="Describe the image you want to create or change.")
        try:
            generation.require_model(self.mode)
            source = None
            if self.mode == "edit":
                source = await asyncio.to_thread(reference_bytes, artifact_context, str(args.get("artifact_id") or "").strip())
                if source is None:
                    return action_failure(code="image_source_required", message="Attach an image or identify the image in this chat you want to edit.")
            if voice_selector is not None:
                job = asyncio.create_task(self._render_for_satellite(prompt, source, voice_selector))
                self._jobs.add(job)
                job.add_done_callback(self._jobs.discard)
                return action_success(
                    facts={"background_started": True},
                    summary_for_user="I’ll save the finished image in the Tater image gallery.",
                )
            result = await generation.render_image(prompt, source=source, mode=self.mode)
        except generation.ImageGenerationUnavailable as exc:
            return action_failure(code=exc.code, message=str(exc))
        except ValueError as exc:
            return action_failure(code="image_input_invalid", message=str(exc))
        except Exception:
            logger.exception("Local image %s failed", self.mode)
            return action_failure(code="image_render_failed", message="Tater couldn’t finish the image. Check the selected model in Images settings and try again.")
        return action_success(
            summary_for_user="Your image is attached." if self.mode == "generate" else "The edited image is attached.",
            facts={"image_id": result.item.id, "model": result.item.model},
            artifacts=[{
                "type": "image", "mimetype": "image/png", "name": result.item.filename,
                "bytes": result.image_bytes, "size": len(result.image_bytes),
            }],
        )

    async def _render_for_satellite(self, prompt, source, selector):
        try:
            result = await generation.render_image(prompt, source=source, mode=self.mode)
            if selector:
                from tater_voice import native_satellite

                if await native_satellite.client_has_capability(selector, "screen_notifications"):
                    await _display_image(selector, result)
        except Exception:
            logger.exception("Local image %s on satellite failed", self.mode)


class GenerateImageVerba(LocalImageVerba):
    name = "tater_generate_image"
    verba_name = "Generate Image"
    description = "Create an original image from a description with Tater’s built-in image models."
    when_to_use = "Generate a new image, illustration, poster, or artwork from text in Tater."
    how_to_use = "Pass the complete request, preserving the subject, style, and any wording to render. Use Edit Image for changes to an existing photo or image."
    usage = '{"function":"tater_generate_image","arguments":{"request":"Create a watercolor of a dog in a spaceship."}}'
    argument_schema = {
        "type": "object",
        "properties": {"request": {"type": "string", "description": "The complete natural-language request to create a new image."}},
        "required": ["request"],
    }
    common_needs = ["request"]
    tags = ["image", "generation"]
    platforms = ["webui", "discord", "matrix", "telegram", "voice_core", "macos", "tater_open_webui", "little_spud"]
    waiting_prompt_template = "Briefly acknowledge the request for an image. Output only that message."

    async def handle_webui(self, args, llm_client, context=None, origin=None):
        return await self._handle(args, context, origin)


class EditImageVerba(LocalImageVerba):
    name = "tater_edit_image"
    verba_name = "Edit Image"
    mode = "edit"
    description = "Change an attached or recent chat image with Tater’s built-in image editing models."
    when_to_use = "Edit an existing photo or chat image according to the user’s instructions."
    how_to_use = "Pass the full editing request. Use the current attachment or recent image in this chat. Supply an artifact ID from the chat when the user identifies a specific image."
    usage = '{"function":"tater_edit_image","arguments":{"request":"Add a red scarf to the dog in this photo."}}'
    argument_schema = {
        "type": "object",
        "properties": {
            "request": {"type": "string", "description": "The complete natural-language description of what to change in the image."},
            "artifact_id": {"type": "string", "description": "Optional ID of the referenced image from the current conversation’s available artifacts."},
        },
        "required": ["request"],
    }
    common_needs = ["request"]
    tags = ["image", "editing"]
    platforms = ["webui", "discord", "matrix", "telegram", "voice_core", "macos", "tater_open_webui", "little_spud"]
    waiting_prompt_template = "Briefly acknowledge the request to edit the image. Output only that message."

    async def handle_webui(self, args, llm_client, context=None, origin=None):
        return await self._handle(args, context, origin)
