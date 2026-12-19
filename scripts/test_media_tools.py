"""Exercise built-in media discovery, real Hydra dispatch and advisory UI data offline."""

import asyncio
from concurrent.futures import Future
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from urllib.parse import parse_qs, urlsplit
from unittest.mock import AsyncMock, Mock, patch

import hydra
from scripts.test_image_generation import _Settings
from tater.audio import external, music_generation as music, music_tool, playback, speech
from tater.extensions import media_tools as tools, runtime
from tater.extensions.loader import load_verbas_from_directory
from tater.images import generation as images
from tater.video import generation as video, library as videos
from tater_voice import display_video, native_satellite, sendspin_playback, shared_media_relay, voice_pipeline
from tater.web import generation_notices as notices


class MediaToolTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = _Settings()
        self.store.hset(music.SETTINGS_KEY, "enabled", "1")
        self.store.hset(images.SETTINGS_KEY, "generate", "z-image-turbo")
        self.store.hset(images.SETTINGS_KEY, "edit", "flux-klein-4b")
        self.store.hset(video.SETTINGS_KEY, "generate", next(iter(video.MODELS)))
        self.enterContext(patch.object(runtime, "default_redis", self.store))
        self.enterContext(patch.object(runtime, "get_hydra_kernel_tools", return_value=[]))
        self.enterContext(patch.object(runtime, "spudex_hydra_tool_rows", return_value=[]))
        self.restricted = self.enterContext(patch.object(runtime, "is_admin_only_plugin", return_value=False))
        self.enterContext(patch.object(runtime, "origin_has_full_tool_access", return_value=False))
        self.admin = self.enterContext(patch.object(runtime, "origin_is_admin", return_value=False))

    async def call(self, name, platform="webui", portal_origin=None, context=None, **args):
        result = await hydra._execute_tool_call(
            llm_client=None, tool_call={"function": name, "arguments": args},
            platform=platform, registry={}, enabled_predicate=lambda _: False, context=context,
            user_text=args.get("request", ""), origin=portal_origin, scope="chat:current", wait_callback=None,
        )
        return result["payload"]

    def test_selection_controls_catalog_and_native_parameters_independently(self):
        def visible(platform="webui", origin=None):
            return tools.TOOL_IDS.intersection(runtime.kernel_tool_ids(platform=platform, origin=origin))

        for platform in ("webui", "matrix", "telegram", "voice_core", "discord"):
            self.assertEqual(visible(platform), tools.TOOL_IDS)
        self.assertFalse(visible("irc"))
        self.assertFalse(visible("little_spud", {"kernel_tools_enabled": False}))
        for key in tools.TOOL_IDS:
            schema = hydra._native_tool_for_step(current_plan_step={"tool_hint": key}, platform="webui",
                                                 registry={}, enabled_predicate=lambda _: False)
            self.assertEqual(schema["function"]["parameters"], tools.get_tool(key).argument_schema)
            self.assertEqual(schema["function"]["parameters"]["required"], ["request"])
            self.assertNotIn("Verba → Installed", json.dumps(schema, ensure_ascii=False))
            self.assertNotIn("conflicting_verbas", json.dumps(schema))
        self.store.hset(images.SETTINGS_KEY, "generate", "")
        self.assertEqual(visible(), {tools.MUSIC, tools.EDIT, tools.VIDEO})
        self.store.hset(images.SETTINGS_KEY, "edit", "z-image-turbo")  # Wrong mode
        self.store.hset(video.SETTINGS_KEY, "generate", "unknown")
        self.assertEqual(visible(), {tools.MUSIC})
        self.store.hset(music.SETTINGS_KEY, "enabled", "0")
        self.assertFalse(visible())

    async def test_stale_calls_disabled_portals_and_per_tool_permissions(self):
        with patch.object(video, "require_model") as ready:
            self.restricted.return_value = True
            denied = await self.call(tools.VIDEO, request="A bird")
            self.assertEqual(denied["error"]["code"], "admin_only_tool")
            self.restricted.assert_called_with(tools.VIDEO)
            self.admin.return_value = True
            denied = await self.call(tools.VIDEO, "little_spud", {"kernel_tools_enabled": False}, request="A bird")
            self.assertEqual(denied["error"]["code"], "kernel_tools_disabled")
            unsupported = await self.call(tools.VIDEO, "irc", request="A bird")
            self.assertEqual(unsupported["error"]["code"], "unsupported_platform")
            self.store.hset(video.SETTINGS_KEY, "generate", "")
            disabled = await self.call(tools.VIDEO, request="A bird")
            self.assertEqual(disabled["error"]["code"], "media_disabled")
            ready.assert_not_called()

    async def test_edit_and_animate_only_the_current_chats_image(self):
        photo = {"type": "image", "artifact_id": "photo", "bytes": b"trusted"}
        origin = {"available_artifacts": [photo]}
        item = SimpleNamespace(id="result", filename="image.png", model="test", duration_seconds=4, audio=True)
        with (patch.object(images, "require_model"), patch.object(video, "require_model"),
              patch.object(images, "render_image", return_value=images.GeneratedImage(b"png", item)) as edit,
              patch.object(video, "render_video", return_value=video.GeneratedVideo(b"mp4", item)) as animate):
            forged = await self.call(tools.EDIT, request="New color", origin=origin)
            self.assertEqual(forged["error"]["code"], "image_source_required")
            edit.assert_not_awaited()
            result = await self.call(tools.EDIT, "matrix", origin, request="New color", artifact_id="photo")
            edit.assert_awaited_once_with("New color", mode="edit", source=b"trusted")
            self.assertEqual(result["artifacts"][0]["bytes"], b"png")
            result = await self.call(tools.VIDEO, "discord", origin, request="Fly", artifact_id="photo", duration_seconds=4)
            animate.assert_awaited_once_with("Fly", source=b"trusted", duration_seconds=4)
            self.assertEqual(result["artifacts"][0]["bytes"], b"mp4")
            result = await self.call(tools.IMAGE, "telegram", origin, request="New scene")
            edit.assert_awaited_with("New scene", mode="generate", source=None)
            self.assertEqual(result["artifacts"][0]["bytes"], b"png")

    def video_display(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(videos, "agent_lab_path", return_value=folder))
        self.enterContext(patch.object(display_video, "_sessions", {}))
        self.enterContext(patch.object(display_video, "_provider_handlers", {}))
        self.enterContext(patch.object(shared_media_relay, "_files", {}))
        self.enterContext(patch.object(native_satellite, "_load_selector_aliases", return_value={}))
        self.enterContext(patch.object(native_satellite, "_vp", return_value=SimpleNamespace(
            _service_base_url_for_peer=lambda host: "http://tater.test:8501",
        )))
        screen = {"connected": True, "queue": asyncio.Queue(), "client_host": "192.0.2.1",
                  "hello": {"payload": {"capabilities": {"screen_video_playback": True}}}}
        other = dict(screen, queue=asyncio.Queue())
        self.enterContext(patch.object(native_satellite, "_clients", {"native:echo": screen, "native:other": other}))
        self.enterContext(patch.object(video, "require_model"))
        render = Future()
        self.enterContext(patch.object(video, "start_video", return_value=render))
        return screen, other, render

    def saved_clip(self):
        item = videos.save_video(b"clip", b"poster", title="Private scene", model="LTX", mode="generate",
                                 width=768, height=512, duration_seconds=3, audio=True)
        return video.GeneratedVideo(b"clip", item)

    async def test_voice_video_starts_only_on_requesting_screen_and_survives_playback_end(self):
        screen, other, render = self.video_display()
        response = await self.call(tools.VIDEO, "voice_core", context={"satellite_selector": "native:echo"},
                                   request="Private scene", selector="native:other", origin={"satellite_selector": "native:other"})
        self.assertTrue(response["facts"]["background_started"])
        self.assertTrue(screen["queue"].empty())
        clip = self.saved_clip()
        render.set_result(clip)
        await asyncio.gather(*tools.get_tool(tools.VIDEO)._jobs)
        event = screen["queue"].get_nowait()
        self.assertEqual(event["type"], "display.video")
        payload = event["payload"]
        self.assertEqual(payload["duration_ms"], 3000)
        self.assertFalse(payload["loop"])
        self.assertNotIn("Private", str(payload))
        self.assertTrue(other["queue"].empty())
        url = urlsplit(payload["url"])
        self.assertEqual(url.netloc, "tater.test:8501")
        relay_id, token = url.path.split("/")[-2], parse_qs(url.query)["token"][0]
        source = shared_media_relay.describe_shared_media_relay(relay_id, token)
        self.assertEqual(source["path"].read_bytes(), b"clip")
        await display_video.handle_device_action("native:echo", "display.video.ended", {"session_id": payload["session_id"]})
        with self.assertRaises(shared_media_relay.SharedMediaRelayError):
            shared_media_relay.describe_shared_media_relay(relay_id, token)
        self.assertEqual(videos.gallery().get(clip.item.id)[1].read_bytes(), b"clip")

    async def test_voice_video_unavailable_or_busy_screens_still_save_and_never_reroute(self):
        for case in ("unsupported", "disconnected", "playing", "send_error"):
            with self.subTest(case=case):
                screen, other, render = self.video_display()
                if case == "unsupported":
                    screen["hello"]["payload"]["capabilities"] = {"screen_notifications": True}
                response = await self.call(tools.VIDEO, "voice_core", context={"satellite_selector": "native:echo"},
                                           request="Private scene")
                self.assertIn("gallery", response["summary_for_user"])
                if case == "unsupported":
                    self.assertNotIn("play", response["summary_for_user"])
                if case == "disconnected":
                    screen["connected"] = False
                if case == "playing":
                    display_video._sessions["native:echo"] = {"active": True, "session_id": "movie"}
                if case == "send_error":
                    screen["queue"] = None
                clip = self.saved_clip()
                render.set_result(clip)
                await asyncio.gather(*tools.get_tool(tools.VIDEO)._jobs)
                self.assertTrue(other["queue"].empty())
                if screen["queue"] is not None:
                    self.assertTrue(screen["queue"].empty())
                self.assertFalse(shared_media_relay._files)
                self.assertEqual(videos.gallery().get(clip.item.id)[1].read_bytes(), b"clip")
                if case == "playing":
                    self.assertEqual(display_video.session_payload("native:echo")["session_id"], "movie")

    async def test_cancelled_video_does_not_send_playback(self):
        screen, _, render = self.video_display()
        await self.call(tools.VIDEO, "voice_core", context={"satellite_selector": "native:echo"}, request="A clip")
        render.set_exception(video.VideoGenerationUnavailable("video_cancelled", "Cancelled"))
        await asyncio.gather(*tools.get_tool(tools.VIDEO)._jobs)
        self.assertTrue(screen["queue"].empty())
        self.assertFalse(shared_media_relay._files)

    def music_stubs(self):
        track = SimpleNamespace(audio_bytes=b"ID3demo", title="Cloud Song", track_id="a" * 32,
                                filename="Cloud-Song.mp3", content_type="audio/mpeg", duration_seconds=22.5)
        plan = {"caption": "Acoustic guitar", "lyrics": "[Verse]\nClouds drift by", "duration_seconds": 22.5}
        self.enterContext(patch.object(music, "require_music_ready"))
        planner = self.enterContext(patch.object(music_tool, "llm_structured_chat", new=AsyncMock(
            return_value={"message": {"content": json.dumps(plan)}})))
        generate = self.enterContext(patch.object(music, "generate_music", return_value=track))
        return planner, generate

    async def test_chat_song_planning_and_mp3_attachment(self):
        planner, generate = self.music_stubs()
        query = "Make an acoustic song with the lyric ‘Clouds drift by’. Aim for 22.5 seconds."
        for platform in ("webui", "discord", "matrix", "telegram"):
            result = await self.call(tools.MUSIC, platform, request=query)
            self.assertTrue(result["ok"], result)
            self.assertIn("https://acemusic.ai", result["flair"])
            self.assertEqual(result["facts"]["track_id"], "a" * 32)
            self.assertEqual(result["artifacts"], [{
                "type": "audio", "bytes": b"ID3demo", "mimetype": "audio/mpeg", "name": "Cloud-Song.mp3", "size": 7,
            }])
            self.assertEqual(planner.call_args.kwargs["messages"][-1]["content"], query)
            generate.assert_awaited_with("Acoustic guitar", lyrics="[Verse]\nClouds drift by", duration_seconds=22.5)
        self.assertEqual(generate.await_count, 4)

    async def test_voice_song_queues_and_plays_on_requesting_satellite(self):
        _, generate = self.music_stubs()
        background = AsyncMock()
        with (patch.object(music_tool, "get_primary_llm_client_from_env", return_value=background),
              patch("tater.audio.playback.play_media_url_targets", return_value={"ok": True}) as play):
            missing = await self.call(tools.MUSIC, "voice_core", request="A song")
            self.assertEqual(missing["error"]["code"], "missing_satellite")
            result = await self.call(tools.MUSIC, "voice_core", context={"satellite_selector": "host:sat1"}, request="A song")
            self.assertTrue(result["facts"]["background_started"])
            self.assertFalse(result["artifacts"])
            generate.assert_not_awaited()
            job, = tools.get_tool(tools.MUSIC)._satellite_jobs
            await job
            self.assertEqual(play.call_args.args, (["voice_core:host:sat1"], ""))
            self.assertFalse(play.call_args.kwargs["respect_reply_playback"])
            self.assertEqual(play.call_args.kwargs["audio_bytes"], b"ID3demo")
            background.__aexit__.assert_awaited_once()

    async def test_voice_song_uses_real_sendspin_routing_and_reports_late_errors(self):
        self.music_stubs()
        selector = "native:echo"
        target = {"logical_selector": selector, "selector": selector, "volume_percent": 100}
        with (
            patch.object(music_tool, "get_primary_llm_client_from_env", return_value=AsyncMock()),
            patch.object(playback, "_runtime_media_source_url", return_value="http://localhost/song.mp3"),
            patch.object(playback, "_voice_core_handoff_media_sync", return_value={}),
            patch.object(external, "release_external_audio_selectors"),
            patch.object(native_satellite, "run_on_runtime_loop", side_effect=lambda coro, **kw: asyncio.run(coro)),
            patch.object(native_satellite, "sendspin_targets_for_selectors", return_value=[target]) as targets,
            patch.object(sendspin_playback, "start_media_url_stream",
                         return_value={"ok": True, "members": [selector]}) as stream,
            patch.object(speech, "speak_announcement_targets", return_value={"ok": True}) as speak,
        ):
            await self.call(tools.MUSIC, "voice_core", context={"satellite_selector": selector}, request="A song")
            await asyncio.gather(*tools.get_tool(tools.MUSIC)._satellite_jobs)
            targets.assert_awaited_once_with([selector])
            stream.assert_awaited_once()
            stream_id, members, url = stream.await_args.args
            self.assertEqual(members[0]["volume_percent"], 100)
            self.assertEqual(url, "http://localhost/song.mp3")
            finished = stream.await_args.kwargs["on_finished"]
            self.assertIsNone(finished(stream_id, ""))
            speak.assert_not_awaited()
            await finished(stream_id, "source failed")
            speak.assert_awaited_once()
            self.assertEqual(speak.await_args.kwargs["targets"], ["voice_core:native:echo"])
            self.assertIn("saved", speak.await_args.kwargs["text"])

    async def test_voice_song_announces_failure_only_on_originating_satellite(self):
        _, generate = self.music_stubs()
        for stage in ("generation", "playback", "exception"):
            with (
                self.subTest(stage=stage),
                patch.object(music_tool, "get_primary_llm_client_from_env", return_value=AsyncMock()),
                patch.object(playback, "play_media_url_targets", return_value={"ok": False}) as play,
                patch.object(speech, "speak_announcement_targets", return_value={"ok": True}) as speak,
                self.assertLogs(music_tool.logger, "WARNING") as logs,
            ):
                generate.side_effect = ValueError("private lyrics") if stage == "generation" else None
                if stage == "exception":
                    play.side_effect = RuntimeError("private url")
                await self.call(tools.MUSIC, "voice_core", context={"satellite_selector": "native:echo"},
                                request="private song")
                await asyncio.gather(*tools.get_tool(tools.MUSIC)._satellite_jobs)
                self.assertEqual(play.call_count, int(stage != "generation"))
                speak.assert_awaited_once()
                self.assertEqual(speak.await_args.kwargs["targets"], ["voice_core:native:echo"])
                self.assertEqual("saved" in speak.await_args.kwargs["text"], stage != "generation")
                self.assertNotIn("private", str(speak.await_args))
                self.assertNotIn("private", str(logs.output))

    async def test_song_notice_waits_for_original_reply_and_handles_disconnected_speaker(self):
        selector = "native:echo"
        state = {"processing_session_id": "reply"}
        async def advance(_delay):
            if state.pop("processing_session_id", None):
                state["awaiting_announcement"] = True
            else:
                state.clear()

        with (
            patch.dict(voice_pipeline._voice_selector_runtime, {selector: state}),
            patch.object(asyncio, "sleep", side_effect=advance) as sleep,
            patch.object(speech, "speak_announcement_targets", side_effect=RuntimeError("offline")) as speak,
            self.assertLogs(music_tool.logger, "WARNING"),
        ):
            await music_tool._announce_song_failure(selector, saved=True)
        self.assertEqual(sleep.await_count, 2)
        speak.assert_awaited_once()

    async def test_preparing_does_not_start_a_song_or_plan(self):
        with (patch.object(music, "require_music_ready", side_effect=music.MusicGenerationUnavailable(
                "music_preparing", "ACE Music is still downloading its models.")),
              patch.object(music_tool, "llm_structured_chat", new=AsyncMock()) as plan):
            for platform in ("webui", "voice_core"):
                result = await self.call(tools.MUSIC, platform, request="A song")
                self.assertEqual(result["error"]["code"], "music_preparing")
                self.assertIn("downloading", result["error"]["message"])
            plan.assert_not_awaited()
            self.assertFalse(tools.get_tool(tools.MUSIC)._satellite_jobs)

    def test_local_copies_cannot_shadow_builtin_tools(self):
        with tempfile.TemporaryDirectory() as directory:
            for name in (*tools.TOOL_IDS, "other"):
                (Path(directory) / f"{name}.py").write_text("from tater.extensions.base import ToolVerba\nverba = ToolVerba()\n")
            self.assertEqual(set(load_verbas_from_directory(directory)), {"other"})


class GenerationNoticeTests(unittest.TestCase):
    def test_only_installed_enabled_matching_verbas_appear(self):
        def plugin(name, *tags):
            return SimpleNamespace(verba_name=name, tags=tags, _tater_source_path=Path(__file__))

        registry = {
            "automatic_plugin": plugin("Automatic1111 Image"), "comfyui_image_edit": plugin("ComfyUI Image Edit"),
            "comfyui_audio_ace": plugin("ComfyUI Audio Ace"), "comfyui_video_plugin": plugin("ComfyUI Video"),
            "custom": plugin("Other generator", "image", "generation"),
            "custom_video": plugin("Animate", "image-to-video"), "music_assistant": plugin("Playback", "audio", "playback"),
            "analyze": plugin("Transcribe", "audio", "transcription"), "removed": plugin("Removed", "video-generation"),
        }
        registry["removed"]._tater_source_path = Path(__file__).with_name("missing.py")
        flags = {key: "true" for key in registry}
        flags["comfyui_image_edit"] = "false"
        client = Mock()
        client.hgetall.return_value = flags
        with patch.object(notices.verbas, "get_verba_registry_snapshot", return_value=registry):
            def read(kind):
                return notices.for_settings({}, kind, client)["conflicting_verbas"]
            self.assertEqual(read("images"), {"generate": ["Automatic1111 Image", "Other generator"], "edit": []})
            self.assertEqual(read("music"), {"generate": ["ComfyUI Audio Ace"]})
            self.assertEqual(read("video"), {"generate": ["Animate", "ComfyUI Video"]})
            flags["comfyui_audio_ace"] = "0"
            self.assertEqual(read("music"), {"generate": []})
            self.assertEqual(notices.active_labels("custom_video", registry["custom_video"], {tools.VIDEO}), ["video generation"])
            self.assertEqual(notices.active_labels("custom_video", registry["custom_video"], {tools.IMAGE}), [])
        client.hset.assert_not_called()
