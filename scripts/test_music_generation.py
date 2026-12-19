from __future__ import annotations

import unittest
from pathlib import Path
import tempfile
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from tater.audio import music_generation as music
from tater.audio import music_library


class _Settings:
    def __init__(self):
        self.values = {}

    def hget(self, key, field):
        return self.values.get((key, field))

    def hset(self, key, field, value):
        self.values[key, field] = value


class MusicStartupTests(unittest.TestCase):
    def test_boot_loads_the_model_when_enabled(self):
        settings = _Settings()
        with patch.object(music.runtime, "start") as start:
            music.warm_music_generation(settings)
            start.assert_not_called()
            settings.hset(music.SETTINGS_KEY, "enabled", "1")
            music.warm_music_generation(settings)
            start.assert_called_once_with(keep_loaded=True)
            self.assertTrue(music.music_generation_status(settings)["keep_loaded"])
            music.configure_music_generation(True, client=settings, keep_loaded=False)
            music.warm_music_generation(settings)
            start.assert_called_with(keep_loaded=False)

    def test_enable_starts_and_disable_stops_model(self):
        settings = _Settings()
        with (
            patch.object(music, "_release", return_value=("cli", "checksum")),
            patch.object(music.runtime, "start") as start,
            patch.object(music.runtime, "stop") as stop,
        ):
            initial = music.music_generation_status(settings)
            self.assertFalse(initial["enabled"])
            self.assertNotIn("provider", initial)
            with self.assertRaisesRegex(ValueError, "whether to enable"):
                music.configure_music_generation("ace_music", client=settings)
            start.assert_not_called()
            status = music.configure_music_generation(True, client=settings)
            self.assertTrue(status["enabled"])
            self.assertEqual(status["license_url"], music.LICENSE_URL)
            self.assertFalse(status["keep_loaded"])
            start.assert_called_once_with(keep_loaded=False)
            status = music.configure_music_generation(False, client=settings)
            self.assertFalse(status["enabled"])
            stop.assert_called_once()

    def test_download_only_stops_before_starting_service(self):
        runtime = music._AceMusicRuntime()
        runtime.keep_loaded = False
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(music, "agent_lab_path", return_value=Path(tmp)),
              patch.object(music, "_release", return_value=("cli", "checksum")),
              patch.object(music, "_install_cli", return_value="ace"),
              patch.object(music.subprocess, "Popen") as launch):
            launch.return_value.wait.return_value = 0
            runtime._prepare()
            self.assertEqual([call.args[0][1] for call in launch.call_args_list], ["setup", "download"])
            self.assertEqual(runtime.status()["phase"], "downloaded")
            self.assertIsNone(runtime.process)

    def test_installed_runtime_loads_models_on_boot_without_downloading_again(self):
        runtime = music._AceMusicRuntime()
        process = Mock()
        process.poll.return_value = None
        listener = MagicMock()
        listener.__enter__.return_value.getsockname.return_value = ("127.0.0.1", 24680)
        session = MagicMock()
        session.__enter__.return_value.get.side_effect = [
            Mock(ok=True, json=Mock(return_value={"service": "acemusic"})),
            Mock(json=Mock(return_value={"readiness": "ready"})),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / f"setup-{music.CLI_VERSION}").touch()
            executable = root / "acemusic"
            with (
                patch.object(music, "agent_lab_path", return_value=root),
                patch.object(music, "_release", return_value=("cli", "checksum")),
                patch.object(music, "_install_cli", return_value=executable),
                patch.object(music.socket, "socket", return_value=listener),
                patch.object(music.requests, "Session", return_value=session),
                patch.object(music.subprocess, "Popen", return_value=process) as launch,
            ):
                runtime._prepare()
            self.assertEqual(runtime.ready_url(), "http://127.0.0.1:24680")
            launch.assert_called_once()
            self.assertEqual(
                launch.call_args.args[0],
                [executable, "serve", "--port", "24680", "--models", str(root / "weights"), "--out", str(root / "songs")],
            )

    def test_status_reports_live_progress_only_from_the_current_download(self):
        runtime = music._AceMusicRuntime()
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "runtime.log"
            log.write_bytes(b"\r\x1b[K  97.5%  9.87 / 10.12 GiB  2.1 MiB/s  old.safetensors\n")
            runtime.download_log = (log, log.stat().st_size)
            runtime.phase = "downloading"
            self.assertIsNone(runtime.status()["download_progress"])
            with log.open("ab") as stream:
                stream.write(b"\r\x1b[K  10.4%  1.06 / 10.12 GiB  2.1 MiB/s  dit/weights.safetensors")
                stream.write(b"\r\x1b[K  10.6%  1.07 / 10.12 GiB  2.4 MiB/s  dit/weights.safetensors")
            self.assertEqual(runtime.status()["download_progress"], {
                "percent": 10.6, "transferred": "1.07 / 10.12 GiB", "rate": "2.4 MiB/s",
            })
            runtime.phase = "warming"
            self.assertNotIn("download_progress", runtime.status())


class _Response:
    def __init__(self, body=None, audio=b""):
        self.body = body
        self.content = self
        self.audio = audio

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    def raise_for_status(self):
        pass

    async def json(self):
        return self.body

    async def iter_chunked(self, _size):
        yield self.audio


class MusicRenderTests(unittest.IsolatedAsyncioTestCase):
    async def test_first_song_waits_and_only_last_request_arms_idle_release(self):
        runtime = music._AceMusicRuntime()
        runtime.keep_loaded = False
        runtime.phase = "downloaded"
        def load():
            runtime.phase = "warming"
        def ready(*args):
            runtime.phase = "ready"
            runtime.process = Mock()
            runtime.process.poll.return_value = None
            runtime.url = "http://127.0.0.1:24680"
        with (patch.object(music, "runtime", runtime),
              patch.object(music, "ace_music_enabled", return_value=True),
              patch.object(runtime, "start", side_effect=load) as start,
              patch.object(music.asyncio, "sleep", new=AsyncMock(side_effect=ready)),
              patch.object(music, "_render_song", new=AsyncMock(return_value="song")),
              patch.object(music.threading, "Timer") as timer,
              patch.object(runtime, "_terminate") as terminate):
            progress = []
            self.assertEqual(await music.generate_music("test", on_progress=progress.append), "song")
            self.assertEqual(progress, ["loading"])
            start.assert_called_once()
            self.assertEqual(timer.call_args.args[0], 900)
            old = timer.call_args.args[1]
            async with runtime.session(None):
                async with runtime.session(None):
                    old()
                self.assertIsNone(runtime.idle_timer)
                terminate.assert_not_called()
            timer.call_args.args[1]()
            terminate.assert_called_once()
            self.assertEqual(runtime.phase, "downloaded")
            self.assertIsNone(runtime.process)

    async def test_generation_replies_while_downloading_before_contacting_the_service(self):
        runtime = music._AceMusicRuntime()
        runtime.phase = "downloading"
        with (
            patch.object(music, "runtime", runtime),
            patch.object(music, "ace_music_enabled", return_value=True),
            patch.object(music.aiohttp, "ClientSession") as session,
        ):
            with self.assertRaisesRegex(music.MusicGenerationUnavailable, "still downloading") as error:
                await music.generate_music("Warm keys")
            self.assertEqual(error.exception.code, "music_preparing")
            session.assert_not_called()

    async def test_shared_generator_waits_for_completion_and_returns_song_bytes(self):
        host = "http://127.0.0.1:24680"
        song_id = "b" * 32
        session = _Response()
        session.post = Mock(side_effect=[_Response({"id": song_id, "status": "queued"}), _Response()])
        session.get = Mock(side_effect=[
            _Response({"status": "running"}),
            _Response({"status": "complete", "song": {"title": "Rain", "seconds": 30.5}}),
            _Response(audio=b"ID3test"),
        ])
        progress = Mock()
        with (
            tempfile.TemporaryDirectory() as library_dir,
            patch.object(music_library, "_root", return_value=Path(library_dir)),
            patch.object(music, "ace_music_enabled", return_value=True),
            patch.object(music.runtime, "ready_url", return_value=host),
            patch.object(music.aiohttp, "ClientSession", return_value=session),
            patch.object(music.asyncio, "sleep", new=AsyncMock()),
        ):
            track = await music.generate_music("Warm keys", lyrics="[Verse] Rain", duration_seconds=30, on_progress=progress)
            saved, path = music_library.get_track(song_id)
            self.assertEqual(path.read_bytes(), track.audio_bytes)
            self.assertEqual(saved.filename, track.filename)
            self.assertEqual(track.track_id, saved.id)
        self.assertEqual(session.post.call_count, 2)
        session.post.assert_any_call(
            f"{host}/api/sessions",
            json={"caption": "Warm keys", "lyrics": "[Verse] Rain", "duration": 30},
            allow_redirects=False,
        )
        cleanup = session.post.call_args
        self.assertEqual(cleanup.args, (f"{host}/api/library",))
        self.assertEqual(cleanup.kwargs["json"], {"action": "delete_song", "id": song_id})
        session.get.assert_called_with(f"{host}/api/sessions/{song_id}/mp3", allow_redirects=False)
        self.assertEqual(["queued", "running", "complete"], [call.args[0] for call in progress.call_args_list])
        self.assertEqual((b"ID3test", "Rain", 30.5), (track.audio_bytes, track.title, track.duration_seconds))
        self.assertEqual((track.attribution_name, track.attribution_url), ("ACE Music", "https://acemusic.ai"))

    async def test_failed_generation_never_returns_partial_audio(self):
        session = _Response()
        session.post = Mock(return_value=_Response({"id": "b" * 32, "status": "failed"}))
        session.get = Mock()
        with (
            patch.object(music, "ace_music_enabled", return_value=True),
            patch.object(music.runtime, "ready_url", return_value="http://127.0.0.1:24680"),
            patch.object(music.aiohttp, "ClientSession", return_value=session),
            patch.object(music_library, "save_track") as save,
        ):
            with self.assertRaisesRegex(RuntimeError, "generation failed"):
                await music.generate_music("Warm keys")
        session.get.assert_not_called()
        save.assert_not_called()
