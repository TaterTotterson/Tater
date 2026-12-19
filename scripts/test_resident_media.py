"""Offline coverage for the optional persistent image/video renderer."""

import asyncio
import base64
import hashlib
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch
from zipfile import ZipFile

from scripts.test_image_generation import _Settings, make_png
from tater.images import downloads, engine, generation as images, library, resident
from tater.images.catalog import Download
from tater.video import fastwan, generation as video
from tater.web import application as app, startup_models

FLUX = images.MODELS["flux-klein-4b"]
WAN = video.MODELS["fastwan-2.2-5b"]
LTX = video.MODELS["ltx-2.3-distilled"]


class ResidencySettingsTests(unittest.TestCase):
    def setUp(self):
        self.store = _Settings()
        self.enterContext(patch.object(engine, "backend", return_value="metal"))
        self.enterContext(patch.object(video, "_encoder", return_value="ffmpeg"))
        self.enterContext(patch.object(images, "runtime", images._ImageRuntime()))
        self.enterContext(patch.object(video, "runtime", video.VideoRuntime()))
        self.start = self.enterContext(patch.object(resident.Renderer, "start"))
        self.addCleanup(images.runtime.stop)
        self.addCleanup(video.runtime.stop)
        for runtime in (images.runtime, video.runtime):
            for mid in runtime.models:
                runtime.states[mid] = {"phase": "ready", "error": ""}

    def image(self, mode, mid=FLUX.id, keep=None):
        return images.configure_images(mode, mid, client=self.store, keep_loaded=keep)

    def test_one_process_for_generate_and_edit_and_restored_at_boot(self):
        self.image("generate")
        self.image("edit")
        self.start.assert_not_called()
        self.image("edit", keep=True)
        worker = images.runtime.renderer(FLUX)
        self.assertEqual(images.runtime.status(FLUX)["residency"], "loading")
        self.image("generate", None)
        self.assertIs(images.runtime.renderer(FLUX), worker)
        self.start.assert_called_once()
        images.runtime.stop()
        self.assertTrue(worker.retired.is_set())
        images.warm_image_generation(self.store)
        self.assertEqual(self.start.call_count, 2)
        self.image("edit", keep=False)
        self.assertIsNone(images.runtime.renderer(FLUX))
        self.assertEqual(images.runtime.status(FLUX)["phase"], "ready")
        self.assertEqual(images.selected_models(self.store)["edit"], FLUX.id)

    def test_switch_model_and_disable_release_memory_without_erasing_preference(self):
        def select(mid, keep=None):
            video.configure_video(mid, client=self.store, keep_loaded=keep)
        select(WAN.id)
        select(WAN.id, True)
        worker = video.runtime.renderer(WAN)
        select(LTX.id)
        self.assertTrue(worker.retired.is_set())
        self.assertIsNone(video.runtime.renderer(LTX))
        with self.assertRaises(ValueError):
            select(WAN.id, False)
        self.assertEqual(video.selected_model(self.store), LTX.id)
        select(WAN.id)
        self.assertEqual(self.start.call_count, 2)
        select(None)
        self.assertFalse(video.runtime.workers)

    def test_invalid_and_stale_switches_cannot_change_selection(self):
        self.image("generate")
        with self.assertRaises(ValueError):
            self.image("edit", keep=True)
        with patch.object(app, "redis_client", self.store):
            for save in (app.save_image_generation_settings, app.save_video_generation_settings,
                         app.save_music_generation_settings):
                for value in ("false", 1, None):
                    with self.assertRaises(app.HTTPException) as err:
                        save({"enabled": True, "model_id": FLUX.id, "mode": "generate", "keep_loaded": value})
                    self.assertEqual(err.exception.status_code, 400)
        self.start.assert_not_called()

    def test_startup_reports_real_load_and_handles_process_exit(self):
        self.image("generate")
        self.image("edit")
        self.image("edit", keep=True)
        worker = images.runtime.renderer(FLUX)
        def row():
            rows = list(startup_models._media_rows(self.store, True))
            self.assertEqual(len(rows), 1)
            return rows[0]
        self.assertEqual(row()["status"], "loading")
        worker.process = Mock()
        worker.process.poll.return_value = None
        worker.state = "loaded"
        self.assertEqual(row()["status"], "loaded")
        worker.process.poll.return_value = 1
        self.assertEqual(row()["status"], "error")
        self.assertIn("on demand", row()["error"])

    def test_no_preload_when_memory_is_low(self):
        worker = resident.Renderer(FLUX)
        with (patch.object(resident, "_system_ram_snapshot", return_value={"available_bytes": 1024}),
              patch.object(resident.subprocess, "Popen") as launch):
            worker._warm()
            launch.assert_not_called()
            self.assertEqual(worker.state, "error")
            self.assertIn("memory", worker.error)

    def test_extract_only_matching_server_for_old_cli(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "test.zip"
            with ZipFile(archive, "w") as z:
                z.writestr("foo/sd-server", b"server")
                z.writestr("sd-cli", b"new")
            asset = Download("https://example.test/bin.zip", archive.stat().st_size,
                             hashlib.sha256(archive.read_bytes()).hexdigest())
            archive.rename(root / asset.filename)
            folder = root / asset.sha256[:12]
            folder.mkdir()
            (folder / "sd-cli").write_bytes(b"original")
            server = downloads.install_server(asset, root, threading.Event())
            self.assertEqual(server.read_bytes(), b"server")
            self.assertEqual((folder / "sd-cli").read_bytes(), b"original")


class RenderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(engine, "root", return_value=self.root))
        self.enterContext(patch.object(library, "_root", return_value=self.root / "gallery"))
        self.enterContext(patch.object(images, "require_model", return_value=FLUX))
        self.renderer = resident.Renderer(FLUX)
        self.renderer.state = "loaded"
        self.enterContext(patch.object(images.runtime, "renderer", return_value=self.renderer))

    async def test_edit_reuses_renderer_and_saves_png(self):
        result = {"output_format": "png", "images": [{"b64_json": base64.b64encode(make_png()).decode()}]}
        with (patch.object(self.renderer, "_job", return_value=result) as job,
              patch.object(images, "_run_engine", new=AsyncMock()) as cli):
            image = await images.render_image("red", source=make_png(), mode="edit")
            self.assertEqual(image.item.mode, "edit")
            self.assertTrue(image.image_bytes)
            self.assertIn("ref_images", job.call_args.args[1])
            cli.assert_not_called()

    async def test_broken_server_retries_in_cli_without_a_second_request(self):
        async def cli(args, work):
            (work / "image.png").write_bytes(make_png())
        with (patch.object(self.renderer, "_job", side_effect=ConnectionRefusedError()),
              patch.object(images, "_run_engine", side_effect=cli) as run):
            image = await images.render_image("blue")
            self.assertTrue(image.image_bytes)
            self.assertEqual(self.renderer.state, "error")
            run.assert_awaited_once()

    async def test_cancel_stops_worker_without_starting_cli(self):
        began = threading.Event()
        def wait(route, payload, cancel, progress):
            began.set()
            cancel.wait(2)
            raise InterruptedError()
        with (patch.object(self.renderer, "_job", side_effect=wait),
              patch.object(self.renderer, "start") as restart,
              patch.object(images, "_run_engine", new=AsyncMock()) as run):
            task = asyncio.create_task(images.render_image("blue"))
            self.assertTrue(await asyncio.to_thread(began.wait, 1))
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            run.assert_not_called()
            restart.assert_called_once()
        self.assertFalse(engine.compute_lock.locked())
        self.assertFalse(engine.render_lock.locked())

    def test_video_reference_and_audio_export(self):
        runtime = video.VideoRuntime()
        worker = runtime.workers[LTX.id] = resident.Renderer(LTX)
        worker.state = "loaded"
        result = {"output_format": "webm", "b64_json": base64.b64encode(b"test").decode()}
        with (patch.object(worker, "_job", return_value=result) as job,
              patch.object(video, "_export", return_value=(b"clip", b"thumb")) as export,
              patch.object(video.library, "save_video") as save, patch.object(video, "_run") as cli):
            video._render(LTX, "boat", make_png(), 3, runtime)
            self.assertEqual(job.call_args.args[0], "vid_gen")
            self.assertIn("init_image", job.call_args.args[1])
            self.assertEqual(job.call_args.args[1]["video_frames"], 73)
            self.assertTrue(export.call_args.kwargs["audio"])
            self.assertEqual(save.call_args.kwargs["mode"], "animate")
            cli.assert_not_called()

    def test_mlx_keeps_input_separate_from_script(self):
        image = self.root / "first.png"
        image.write_bytes(make_png())
        prompt = 'A "bright" boat with snow'
        request = fastwan.sample_request(WAN, prompt, 128, 128, 5, image)
        self.assertEqual(request["inputs"]["prompt"]["value"], prompt)
        self.assertNotIn("bright", request["source"])
        self.assertIn("image::decode(ref)", request["source"])
        self.assertIn("output/latents.npy", request["source"])
