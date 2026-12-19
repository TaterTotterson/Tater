"""Exercise short video setup, process management, MP4 export and delivery offline."""

import asyncio
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from PIL import Image

from scripts.test_image_generation import _Settings, make_png
from tater.images import engine, generation as images
from tater.video import fastwan, generation as video, library, verba
from tater.video.catalog import MODELS

FAST, LTX = MODELS.values()


class VideoTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.settings = _Settings()
        self.job = video.VideoRuntime()
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(video, "redis_client", self.settings))
        self.enterContext(patch.object(video, "runtime", self.job))
        self.enterContext(patch.object(engine, "root", return_value=self.root))
        self.enterContext(patch.object(engine, "backend", return_value="metal"))
        self.memory = self.enterContext(patch.object(fastwan, "_system_ram_snapshot", return_value={"available_bytes": 0}))
        self.mlx = self.enterContext(patch.object(fastwan, "find_spec", return_value=object()))
        self.enterContext(patch.object(library, "agent_lab_path", return_value=self.root / "gallery"))
        self.addCleanup(self.job.stop)

    def ready(self, model=FAST):
        self.settings.hset(video.SETTINGS_KEY, "generate", model.id)
        self.job.states[model.id] = {"phase": "ready"}

    def test_fastwan_download_size_and_quantized_files(self):
        with patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(self.job, "select") as select:
            settings = video.configure_video(FAST.id)
            select.assert_called_once_with({FAST.id})
        row = next(model for model in settings["models"] if model["id"] == FAST.id)
        self.assertEqual(row["total_bytes"], 9_697_088_640)
        self.assertFalse(row["audio"])
        args = engine.model_args(FAST)
        self.assertTrue(args[args.index("--diffusion-model") + 1].endswith("FastWan2.2-TI2V-5B-Q6_K.gguf"))
        self.assertTrue(args[args.index("--t5xxl") + 1].endswith("umt5-xxl-encoder-Q5_K_M.gguf"))
        self.assertTrue(args[args.index("--vae") + 1].endswith("wan2.2_vae.safetensors"))

    def test_apple_decoder_checks_available_ram_and_runtime(self):
        for free, expected in [(0, "standard"), (13, "standard"), (14, "compact"), (17, "compact"), (18, "full")]:
            self.memory.return_value = {"total_bytes": 96 * 1024**3, "available_bytes": free * 1024**3}
            self.assertEqual(fastwan.decoder_mode(FAST), expected)
        self.assertEqual(fastwan.decoder_mode(LTX), "standard")
        with patch.object(engine, "backend", return_value="vulkan"):
            self.assertEqual(fastwan.decoder_mode(FAST), "standard")
        self.mlx.return_value = None
        self.assertEqual(fastwan.decoder_mode(FAST), "standard")
        self.mlx.side_effect = ModuleNotFoundError("mlx")
        self.assertEqual(fastwan.decoder_mode(FAST), "standard")

    async def test_apple_video_preserves_prompt_and_reference_and_rechecks_memory(self):
        self.ready()
        self.memory.side_effect = [{"available_bytes": gb * 1024**3} for gb in (32, 15)]
        prompt = 'A "bright" boat.\nSnow-capped peaks. # Blue water'
        ffmpeg = video._encoder()
        if not ffmpeg:
            self.skipTest("No FFmpeg available")
        original_run = video._run
        stages = []

        def run(command, work, job, *, timeout, steps=0):
            self.assertNotIn(prompt, str(command))
            if "dgl" in command:
                stages.append("sample")
                self.assertEqual(command[command.index("--autodl") + 1], "off")
                script = (work / "sample.dgl").read_text()
                self.assertIn(json.dumps(prompt), script)
                self.assertIn("denoise_mask", script)
                with Image.open(work / "first.png") as first:
                    self.assertEqual(first.size, (480, 832))
            elif "-I" in command:
                stages.append("decode")
                self.assertEqual(command[-1], "compact")
                self.assertEqual(job.job["phase"], "decoding")
                with (work / "frames.rgb").open("wb") as raw:
                    raw.truncate(480 * 832 * 3 * 33)
            else:
                stages.append("export")
                self.assertIn("rawvideo", command)
                return original_run(command, work, job, timeout=timeout)

        with patch.object(video, "_run", side_effect=run):
            result = await video.render_video(prompt, source=make_png(size=(384, 512)), duration_seconds=2)
        self.assertEqual(stages, ["sample", "decode", "export"])
        self.assertEqual(result.item.mode, "animate")
        self.assertEqual(result.video_bytes[4:8], b"ftyp")
        self.assertFalse(list(self.root.glob(".video-*")))

    async def test_apple_failure_or_partial_frames_retry_stock_renderer_once(self):
        self.ready()
        self.memory.return_value = {"available_bytes": 32 * 1024**3}
        for failure in ("sample", "decode", "short"):
            calls = []

            def run(command, work, job, **kwargs):
                stage = "sample" if "dgl" in command else "decode" if "-I" in command else "stock"
                calls.append(stage)
                if stage == failure:
                    raise video.VideoGenerationUnavailable("video_failed", "worker failed")
                if stage == "decode":
                    (work / "frames.rgb").write_bytes(b"partial")
                if stage == "stock":
                    self.assertIn("--vae-tiling", command)
                    self.assertEqual(job.job["step"], 0)

            with (patch.object(video, "_encoder", return_value="/ffmpeg"),
                  patch.object(video, "_run", side_effect=run),
                  patch.object(video, "_export", return_value=(b"mp4", b"cover")) as export,
                  self.assertLogs(video.logger, level="WARNING")):
                await video.render_video("A lake")
            self.assertEqual(calls, ["sample", "stock"] if failure == "sample" else ["sample", "decode", "stock"])
            self.assertIsNone(export.call_args.kwargs["raw_video"])
        self.assertEqual(len(library.gallery().page(0, 10)[0]), 3)

    async def test_apple_cancellation_never_restarts_as_a_standard_job(self):
        self.ready()
        self.memory.return_value = {"available_bytes": 32 * 1024**3}
        cancelled = video.VideoGenerationUnavailable("video_cancelled", "cancelled")
        with (patch.object(video, "_encoder", return_value="/ffmpeg"),
              patch.object(video, "_run", side_effect=[None, cancelled]) as run,
              self.assertRaises(video.VideoGenerationUnavailable) as err):
            await video.render_video("A lake")
        self.assertEqual(err.exception.code, "video_cancelled")
        self.assertEqual(run.call_count, 2)
        self.assertFalse(engine.render_lock.locked())
        self.assertEqual(library.gallery().page(0, 5), ([], False))

    def test_disabled_by_default_and_independent_of_image_selection(self):
        self.settings.hset(images.SETTINGS_KEY, "generate", "flux-klein-4b")
        self.assertEqual(video.video_settings()["selected"], {"generate": ""})
        with self.assertRaises(video.VideoGenerationUnavailable) as err:
            video.start_video("An otter")
        self.assertEqual(err.exception.code, "video_disabled")
        with patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(self.job, "select") as select:
            with self.assertRaises(ValueError):
                video.configure_video("flux-klein-4b")
            video.configure_video(LTX.id)
            select.assert_called_with({LTX.id})
            video.warm_video_generation()
            select.assert_called_with({LTX.id})
            video.configure_video(None)
            select.assert_called_with(set())
        self.assertEqual(images.image_settings(self.settings)["selected"]["generate"], "flux-klein-4b")

    def test_install_progress_retry_and_no_render_before_ready(self):
        received = []

        def download(asset, directory, cancel, progress):
            progress(asset.size)
            self.assertEqual(self.job.status(FAST)["phase"], "verifying")
            received.append(self.job.status(FAST)["downloaded_bytes"])

        with (patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(engine, "install_engine"),
              patch.object(engine.shutil, "disk_usage", return_value=Mock(free=FAST.size)),
              patch.object(engine, "verified_download", side_effect=download),
              patch.object(threading, "Thread") as thread):
            video.configure_video(FAST.id)
            with self.assertRaises(video.VideoGenerationUnavailable) as err:
                video.start_video("The clouds move")
            self.assertEqual(err.exception.code, "video_preparing")
            args = thread.call_args.kwargs["args"]
            video.configure_video(None)
            self.assertTrue(args[1].is_set())
            self.job._install(*args)
            self.assertEqual(received, [])
            video.configure_video(FAST.id)
            self.job._install(*thread.call_args.kwargs["args"])
            self.assertEqual(received, sorted(received))
            self.assertEqual(received[-1], FAST.size)
            self.assertEqual(video.require_model(), FAST)

    def test_insufficient_disk_space_preserves_partial_files(self):
        weights = self.root / "weights"
        weights.mkdir()
        partial = weights / (FAST.files[0][1].filename + ".part")
        partial.write_bytes(b"partial")
        with (patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(engine, "install_engine"),
              patch.object(engine.shutil, "disk_usage", return_value=Mock(free=1)),
              patch.object(engine, "verified_download") as download, patch.object(threading, "Thread") as thread,
              self.assertLogs(engine.logger, level="WARNING")):
            video.configure_video(FAST.id)
            self.job._install(*thread.call_args.kwargs["args"])
            download.assert_not_called()
        self.assertEqual(partial.read_bytes(), b"partial")
        self.assertIn("disk space", self.job.status(FAST)["error"])

    def test_unsupported_computer_or_missing_encoder_does_not_download(self):
        with patch.object(video, "_encoder", return_value=""), patch.object(self.job, "select") as select:
            self.assertFalse(video.video_settings()["supported"])
            with self.assertRaises(ValueError):
                video.configure_video(FAST.id)
            select.assert_not_called()

    def test_clip_length_and_prompt_limits(self):
        for seconds in (1, 6, True, "3", -2, 2.5):
            with self.assertRaises(ValueError):
                video.start_video("A sunrise", duration_seconds=seconds)
        for prompt in ("", "x" * 6001, "x\0y"):
            with self.assertRaises(ValueError):
                video.start_video(prompt)

    async def test_mp4_export_and_gallery_for_both_models(self):
        ffmpeg = video._encoder()
        if not ffmpeg:
            self.skipTest("No FFmpeg available")
        original_run = video._run

        def run(command, work, job, *, timeout, steps=0):
            if not steps:
                return original_run(command, work, job, timeout=timeout)
            self.assertEqual(command[command.index("--video-frames") + 1], str(2 * model.fps + 1))
            self.assertNotIn("A cloud moves", command)
            self.assertEqual((work / "prompt.txt").read_text(), "A cloud moves")
            self.assertIn("--disable-image-metadata", command)
            self.assertEqual("--init-img" in command, bool(source))
            self.assertEqual("--audio-vae" in command, model.audio)
            self.assertEqual(len(command[command.index("--sigmas") + 1].split(",")), steps + 1)
            width = command[command.index("--width") + 1]
            height = command[command.index("--height") + 1]
            if source:
                self.assertLess(int(width), int(height))
            # Exercise real export with a small generated VP8 fixture in place of inference.
            args = [ffmpeg, "-loglevel", "error", "-f", "lavfi", "-i", f"color=blue:s={width}x{height}:r={model.fps}:d=2"]
            if model.audio:
                args.extend(["-f", "lavfi", "-i", "sine=frequency=340:duration=2", "-c:a", "libopus"])
            args.extend(["-c:v", "libvpx", "-deadline", "realtime", "-threads", "2", str(work / "render.webm")])
            subprocess.run(args, check=True, timeout=20)

        for model, source in [(FAST, None), (LTX, make_png(size=(384, 512)))]:
            self.ready(model)
            with patch.object(video, "_run", side_effect=run):
                result = await video.render_video("A cloud moves", source=source, duration_seconds=2)
            self.assertEqual(result.video_bytes[4:8], b"ftyp")
            self.assertEqual(self.job.job["phase"], "complete")
            self.assertEqual(result.item.mode, "animate" if source else "generate")
            self.assertEqual(result.item.audio, model.audio)
            item, path = library.gallery().get(result.item.id)
            self.assertEqual(item, result.item)
            self.assertEqual(path.read_bytes(), result.video_bytes)
            with Image.open(library.gallery().get(item.id, True)[1]) as preview:
                self.assertEqual(preview.format, "JPEG")
            info = subprocess.run([ffmpeg, "-hide_banner", "-i", str(path), "-f", "null", "-"],
                                  capture_output=True, text=True, check=True, timeout=15).stderr
            self.assertIn("Video: h264", info)
            self.assertEqual("Audio: aac" in info, model.audio)
            self.assertNotIn("A cloud moves", info)
        video.configure_video(None)
        items, more = library.gallery().page(0, 1)
        self.assertTrue(more)
        self.assertEqual(items, [result.item])
        library.gallery().delete(result.item.id)
        self.assertEqual(len(library.gallery().page(0, 10)[0]), 1)
        self.assertFalse(list(self.root.glob(".video-*")))

    async def test_cancel_stops_worker_and_releases_shared_render_slot(self):
        self.ready()
        original_run = video._run

        def wait(command, work, job, *, timeout, steps):
            fixture = "import time;print('\\r|====>  | 1/3 - 1.25s/it', flush=True); time.sleep(30)"
            original_run([sys.executable, "-c", fixture], work, job, timeout=10, steps=steps)

        with patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(video, "_run", side_effect=wait):
            future = video.start_video("A sunset")
            until = time.monotonic() + 4
            while self.job.job["step"] != 1 and time.monotonic() < until:
                await asyncio.sleep(.02)
            active = video.video_settings()["job"]
            self.assertEqual(active["step"], 1)
            self.assertTrue(engine.render_lock.locked())
            with self.assertRaises(video.VideoGenerationUnavailable) as err:
                video.start_video("Second")
            self.assertEqual(err.exception.code, "video_busy")
            with self.assertRaises(ValueError):
                video.configure_video(None)
            self.assertFalse(self.job.cancel("stale-id"))
            self.assertTrue(self.job.cancel(active["id"]))
            with self.assertRaises(video.VideoGenerationUnavailable) as err:
                await asyncio.wait_for(asyncio.wrap_future(future), timeout=4)
            self.assertEqual(err.exception.code, "video_cancelled")
            self.assertFalse(engine.render_lock.locked())
            self.assertEqual(self.job.job["phase"], "cancelled")
            self.assertEqual(library.gallery().page(0, 5), ([], False))
            self.assertFalse(list(self.root.glob(".video-*")))

    async def test_disconnecting_chat_preserves_the_running_gallery_job(self):
        self.ready()
        started, finish = threading.Event(), threading.Event()

        def render(command, work, job, **kwargs):
            started.set()
            finish.wait(4)

        with (patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(video, "_run", side_effect=render),
              patch.object(video, "_export", return_value=(b"test-mp4", b"poster"))):
            request = asyncio.create_task(video.render_video("A waterfall"))
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 2))
                request.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await request
                self.assertTrue(engine.render_lock.locked())
                self.assertFalse(self.job.cancelled.is_set())
                worker = self.job.worker
            finally:
                finish.set()
            await asyncio.to_thread(worker.join, 2)
            self.assertEqual(self.job.job["phase"], "complete")
            self.assertEqual(library.gallery().page(0, 10)[0][0].title, "A waterfall")

    def test_ltx_rejects_silent_output(self):
        ffmpeg = video._encoder()
        if not ffmpeg:
            self.skipTest("No FFmpeg available")
        subprocess.run([ffmpeg, "-loglevel", "error", "-f", "lavfi", "-i", "color=blue:s=64x64:d=1",
                        "-an", "-c:v", "libvpx", str(self.root / "render.webm")], check=True, timeout=15)
        with self.assertRaises(video.VideoGenerationUnavailable) as err:
            video._export(self.root, self.job, audio=True, duration=2)
        self.assertEqual(err.exception.code, "video_failed")
        self.assertEqual(library.gallery().page(0, 5), ([], False))

    async def test_invalid_attachment_and_failed_render_publish_nothing(self):
        self.ready()
        with patch.object(video, "_encoder", return_value="/ffmpeg"), patch.object(video, "_run", side_effect=OSError()) as run:
            with self.assertRaises(ValueError):
                await video.render_video("Animate", source=b"not a picture")
            run.assert_not_called()
            with self.assertLogs(video.logger, level="WARNING"), self.assertRaises(video.VideoGenerationUnavailable):
                await video.render_video("An owl")
            self.assertFalse(engine.render_lock.locked())
            self.assertEqual(self.job.job["phase"], "error")
            self.assertEqual(library.gallery().page(0, 5), ([], False))

    def test_gallery_rejects_traversal_and_symlinks(self):
        gallery = library.gallery()
        for bad in ("../", "test", "a" * 32 + "/../b", "a" * 33):
            with self.assertRaises(FileNotFoundError):
                gallery.get(bad)
        gallery.root.mkdir()
        (gallery.root / ("b" * 32)).symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(FileNotFoundError):
            gallery.delete("b" * 32)

    async def test_scoped_image_and_text_only_chat_delivery(self):
        item = library.GalleryVideo("a" * 32, "Bird", "Bird.mp4", LTX.name, "animate", 768, 512, "now", 3, True)
        result = video.GeneratedVideo(b"clip", item)
        plugin = verba.LocalVideoVerba()
        photo = {"artifact_id": "abc", "type": "image", "bytes": b"trusted"}
        with (patch.object(video, "require_model"), patch.object(video, "render_video", new=AsyncMock(return_value=result)) as render):
            args = {"request": "A bird", "origin": {"input_artifacts": [photo]}}
            await plugin.handle_matrix(args, origin={"available_artifacts": [photo]})
            render.assert_awaited_with("A bird", source=None, duration_seconds=3)
            response = await plugin.handle_discord(args, origin={"input_artifacts": [photo]})
            render.assert_awaited_with("A bird", source=b"trusted", duration_seconds=3)
            self.assertEqual(response["artifacts"][0]["mimetype"], "video/mp4")
            self.assertEqual(response["artifacts"][0]["bytes"], b"clip")
            await plugin.handle_macos(dict(args, use_image=False), origin={"input_artifacts": [photo]})
            render.assert_awaited_with("A bird", source=None, duration_seconds=3)
            await plugin.handle_telegram(dict(args, artifact_id="abc"), origin={"available_artifacts": [photo]})
            render.assert_awaited_with("A bird", source=b"trusted", duration_seconds=3)
            render.reset_mock()
            failed = await plugin.handle_little_spud(dict(args, artifact_id="foreign"), origin={"available_artifacts": [photo]})
            self.assertEqual(failed["error"]["code"], "video_source_required")
            unavailable = {"input_artifacts": [{"type": "image"}], "available_artifacts": [photo]}
            with patch.object(verba, "reference_bytes", return_value=None) as resolve:
                failed = await plugin.handle_telegram(args, origin=unavailable)
                self.assertEqual(failed["error"]["code"], "video_source_required")
                self.assertNotIn("available_artifacts", resolve.call_args.args[0])
            render.assert_not_awaited()

    async def test_voice_returns_after_start_and_does_not_claim_playback(self):
        with patch.object(video, "require_model"), patch.object(video, "start_video") as start:
            message = await verba.LocalVideoVerba().handle_voice_core({"request": "A boat", "duration_seconds": 4})
            start.assert_called_once_with("A boat", source=None, duration_seconds=4)
            self.assertTrue(message["facts"]["background_started"])
            self.assertIn("gallery", message["summary_for_user"])
