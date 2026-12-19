"""Exercise local image setup and delivery without downloading model weights."""

import hashlib
import io
import tempfile
import threading
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from PIL import Image

from tater.images import engine, generation, library, verba
from tater.images.catalog import MODELS, Download
from tater.images.downloads import verified_download


def make_png(color="orange", size=(64, 64)):
    with io.BytesIO() as output:
        Image.new("RGB", size, color).save(output, format="PNG")
        return output.getvalue()


class _Settings:
    def __init__(self):
        self.values = {}

    def hget(self, key, field):
        return self.values.get((key, field))

    def hset(self, key, field, value):
        self.values[key, field] = value


class ImageDownloadTests(unittest.TestCase):
    def test_ranged_download_preserves_partial_bytes_and_verifies_checksum(self):
        binary = b"123456"
        asset = Download("https://example.test/weights.gguf", len(binary), hashlib.sha256(binary).hexdigest())
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            partial = root / (asset.filename + ".part")
            partial.write_bytes(binary[:3])
            response = Mock(status_code=206, headers={"Content-Range": "bytes 3-5/6"})
            response.iter_content.return_value = [b"4", b"56"]
            progress = Mock()
            with patch("tater.images.downloads.requests.get", return_value=nullcontext(response)) as get:
                path = verified_download(asset, root, threading.Event(), progress)
            self.assertEqual(get.call_args.kwargs["headers"]["Range"], "bytes=3-")
            self.assertEqual([call.args[0] for call in progress.call_args_list], [3, 4, 6])
            self.assertEqual(path.read_bytes(), binary)
            self.assertFalse(partial.exists())

    def test_settings_choose_independent_defaults_and_share_selected_model(self):
        settings = _Settings()
        with patch.object(engine, "backend", return_value="metal"), patch.object(generation.runtime, "select") as select:
            with self.assertRaisesRegex(ValueError, "supports this mode"):
                generation.configure_images("edit", "z-image-turbo", client=settings)
            snapshot = generation.configure_images("generate", "flux-klein-4b", client=settings)
            self.assertEqual(snapshot["selected"], {"generate": "flux-klein-4b", "edit": ""})
            snapshot = generation.configure_images("edit", "flux-klein-4b", client=settings)
            self.assertEqual(snapshot["selected"], {"generate": "flux-klein-4b", "edit": "flux-klein-4b"})
            select.assert_called_with({"flux-klein-4b"})
            snapshot = generation.configure_images("generate", None, client=settings)
            self.assertEqual(snapshot["selected"], {"generate": "", "edit": "flux-klein-4b"})
            select.assert_called_with({"flux-klein-4b"})

    def test_managed_installer_reports_weight_progress_for_the_selected_model(self):
        runtime = generation._ImageRuntime()
        model = MODELS["z-image-turbo"]
        snapshots = []

        def download(asset, directory, cancel, progress):
            progress(asset.size // 2)
            snapshots.append(runtime.status(model))
            progress(asset.size)

        with (
            patch.object(engine, "backend", return_value="metal"),
            tempfile.TemporaryDirectory() as temporary,
            patch.object(engine, "root", return_value=Path(temporary)),
            patch.object(engine.shutil, "disk_usage", return_value=Mock(free=model.size)),
            patch.object(engine, "install_engine"),
            patch.object(engine, "verified_download", side_effect=download),
            patch.object(threading, "Thread") as thread,
        ):
            runtime.select({model.id})
            self.assertEqual(runtime.status(model)["phase"], "queued")
            args = thread.call_args.kwargs["args"]
            runtime._install(*args)
        self.assertTrue(all(row["phase"] == "downloading" for row in snapshots))
        self.assertEqual(runtime.status(model)["downloaded_bytes"], model.size)
        self.assertEqual(runtime.status(model)["phase"], "ready")


class ImageRenderTests(unittest.IsolatedAsyncioTestCase):
    async def test_edit_passes_reference_and_writes_a_gallery_copy(self):
        model = MODELS["flux-klein-4b"]

        async def fake_engine(command, work):
            self.assertIn("--ref-image", command)
            self.assertNotIn("Add a scarf", command)
            self.assertEqual((work / "prompt.txt").read_text(), "Add a scarf")
            with Image.open(work / "reference.png") as source:
                self.assertEqual(source.size, (512, 384))
            (work / "image.png").write_bytes(make_png("red"))

        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(generation, "require_model", return_value=model),
            patch.object(engine, "backend", return_value="metal"),
            patch.object(generation, "_run_engine", side_effect=fake_engine),
        ):
            root = Path(temporary)
            with patch.object(engine, "root", return_value=root), patch.object(library, "_root", return_value=root / "gallery"):
                result = await generation.render_image("Add a scarf", source=make_png(size=(512, 384)), mode="edit")
                item, path = library.get_image(result.item.id)
                self.assertEqual(item.mode, "edit")
                self.assertEqual(item.model, model.name)
                self.assertEqual(path.read_bytes(), result.image_bytes)
                with Image.open(library.get_image(item.id, thumbnail=True)[1]) as thumbnail:
                    self.assertEqual(thumbnail.format, "JPEG")
                library.delete_image(item.id)
                self.assertEqual(library.list_images(0, 10), ([], False))

    async def test_requests_while_downloading_return_before_starting_a_render(self):
        settings = _Settings()
        settings.hset(generation.SETTINGS_KEY, "generate", "z-image-turbo")
        with (
            patch.object(generation, "redis_client", settings),
            patch.object(engine, "backend", return_value="metal"),
            patch.object(generation.runtime, "status", return_value={"phase": "downloading"}),
            patch.object(generation, "_run_engine", new=AsyncMock()) as run_engine,
        ):
            with self.assertRaises(generation.ImageGenerationUnavailable) as caught:
                await generation.render_image("Draw a parrot")
            self.assertEqual(caught.exception.code, "image_preparing")
            run_engine.assert_not_awaited()

    async def test_edit_resolves_only_image_artifacts_from_trusted_chat_context(self):
        plugin = verba.LocalImageVerba()
        plugin.mode = "edit"
        result = generation.GeneratedImage(make_png(), library.GalleryImage(
            "a" * 32, "Parrot", "parrot.png", "FLUX.2 Klein 4B", "edit", 64, 64, "2026-12-14T12:00:00+00:00",
        ))
        origin = {"available_artifacts": [{"artifact_id": "att1", "type": "image", "bytes": b"image from this chat"}]}
        with patch.object(generation, "require_model"), patch.object(generation, "render_image", new=AsyncMock(return_value=result)) as render:
            failure = await plugin.handle_discord({"request": "Make it red", "artifact_id": "foreign"}, origin=origin)
            self.assertEqual(failure["error"]["code"], "image_source_required")
            render.assert_not_awaited()
            response = await plugin.handle_matrix({"request": "Make it red", "artifact_id": "att1"}, origin=origin)
            render.assert_awaited_once_with("Make it red", source=b"image from this chat", mode="edit")
            self.assertEqual(response["artifacts"][0]["bytes"], result.image_bytes)

    async def test_satellite_generation_queues_and_displays_on_the_requesting_screen(self):
        from tater_voice import native_satellite

        plugin = verba.LocalImageVerba()
        result = generation.GeneratedImage(make_png(), library.GalleryImage(
            "b" * 32, "Parrot", "parrot.png", "Z-Image-Turbo", "generate", 64, 64, "2026-12-14T12:00:00+00:00",
        ))
        with (
            patch.object(generation, "require_model"),
            patch.object(generation, "render_image", new=AsyncMock(return_value=result)) as render,
            patch.object(native_satellite, "client_has_capability", new=AsyncMock(return_value=True)) as capability,
            patch.object(native_satellite, "send_command", new=AsyncMock()) as send,
        ):
            response = await plugin.handle_voice_core({"request": "Draw a parrot"}, origin={"satellite_selector": "host:echo"})
            self.assertTrue(response["facts"]["background_started"])
            render.assert_not_awaited()
            await next(iter(plugin._jobs))
            capability.assert_awaited_once_with("host:echo", "screen_notifications")
            self.assertEqual(send.await_args.args[:2], ("host:echo", "display.notification"))
            self.assertEqual(send.await_args.args[2]["image_content_type"], "image/png")
