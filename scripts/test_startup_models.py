"""Startup UI progress should observe loaders without running them."""
import json
import unittest
from unittest.mock import Mock, patch

from scripts.test_image_generation import _Settings
from tater.web import application as app, startup_models as progress


class StartupModelTests(unittest.TestCase):
    def setUp(self):
        self.decision = self.enterContext(patch.object(app.decision_bundle, "status", return_value={
            "phase": "loaded", "name": "Tater Dual", "progress": 100, "error": "", "message": "Ready on CPU",
        }))
        self.store = _Settings()
        self.store.get = Mock(return_value=None)
        self.store.hgetall = Mock(return_value={})
        self.enterContext(patch.object(progress.voice_pipeline.SileroVadBackend, "startup_status", ""))
        self.enterContext(patch.object(app, "redis_client", self.store))
        self.enterContext(patch.object(app, "bootstrap_state", {"model_phase": "loading", "restore_complete": False}))
        self.enterContext(patch.object(app, "_speech_model_warmup_on_startup_enabled", return_value=True))
        self.settings = self.enterContext(patch.object(app, "get_shared_speech_settings", return_value={
            "stt_backend": "voxtral_realtime_llama_cpp", "tts_backend": "pocket_tts",
            "tts_voice": "private-filename", "openai_compatible_tts_api_key": "private-key",
            "announcement_tts_backend": "qwen3_tts", "announcement_tts_model": "Qwen/Qwen3-TTS",
        }))
        self.language = self.enterContext(patch.object(app, "_hf_llm_warmup_snapshot", side_effect=lambda: {
            "reason": "startup", "running": True, "items": [
                {"key": "chat", "model": "example", "roles": ["Base", "Image"], "status": "loading", "progress": 36},
            ],
        }))
        self.speech = self.enterContext(patch.object(app, "_speech_model_warmup_snapshot", return_value={}))

    def snapshot(self):
        return app.get_hf_llm_warmup(startup=True)

    def finish_boot(self):
        app.bootstrap_state.update(restore_complete=True, model_phase="scheduled")
        self.language.side_effect = None
        self.language.return_value = {"reason": "startup", "items": []}

    def test_planned_items_are_local_enabled_and_private(self):
        self.store.hset(progress.speaker_id.SPEAKER_ID_SETTINGS_HASH_KEY, "VOICE_SPEAKER_ID_ENABLED", "true")
        self.store.hset(progress.voice_pipeline.VOICE_CORE_SETTINGS_HASH_KEY, "VOICE_VAD_BACKEND", "silero")
        result = self.snapshot()
        rows = {row["key"]: row for row in result["items"]}
        self.assertEqual(list(rows), ["chat", "tater-dual", "vad", "stt", "tts", "announcement", "speaker_id"])
        self.assertEqual(rows["chat"]["progress"], 36)
        self.assertEqual(rows["stt"]["model"], "Voxtral Realtime")
        self.assertEqual(rows["announcement"]["role"], "Announcement voice")
        self.assertNotIn("private-", json.dumps(result))
        self.assertEqual(self.snapshot(), result)
        self.settings.assert_called_once()
        self.assertNotIn("private-", json.dumps(app.bootstrap_state["planned_speech"]))
        self.assertEqual(len(app.get_hf_llm_warmup()["items"]), 1)
        self.assertNotIn("group", app.get_hf_llm_warmup()["items"][0])

    def test_remote_providers_and_disabled_features_make_no_rows(self):
        self.settings.return_value = {"stt_backend": "wyoming", "tts_backend": "openai_compatible"}
        self.store.hset(progress.voice_pipeline.VOICE_CORE_SETTINGS_HASH_KEY, "VOICE_VAD_BACKEND", "webrtc")
        with patch.object(progress, "should_use_hub", return_value=True):
            self.assertEqual([r["key"] for r in self.snapshot()["items"]], ["chat", "tater-dual"])
        self.finish_boot()
        self.assertFalse(self.snapshot()["running"])

    def test_speech_after_language_and_shared_hub_models(self):
        self.store.hset(progress.emotion_id.EMOTION_ID_SETTINGS_HASH_KEY, "VOICE_EMOTION_ID_ENABLED", "1")
        with patch.object(progress, "should_use_hub", side_effect=lambda kind, **kwargs: kind == "tts"):
            planned = self.snapshot()["items"]
        self.assertIn("emotion_id", [row["key"] for row in planned])
        self.assertNotIn("tts", [row["key"] for row in planned])
        self.finish_boot()
        self.speech.return_value = {"reason": "startup", "running": True, "items": [
            {"kind": "stt", "backend": "parakeet_onnx", "status": "loaded"},
            {"kind": "emotion_id", "backend": "emotion2vec", "status": "loading"},
        ]}
        result = self.snapshot()
        self.assertTrue(result["running"])
        self.assertEqual([r["status"] for r in result["items"]], ["loaded", "loaded", "loading"])
        self.assertIsNone(result["items"][2]["progress"])

    def test_unavailable_renderer_finishes_with_an_actionable_error(self):
        self.finish_boot()
        self.store.hset(progress.video.SETTINGS_KEY, "generate", "fastwan-2.2-5b")
        result = self.snapshot()
        self.assertFalse(result["running"])
        self.assertIn("Video generation", result["errors"][0])

    def test_speech_worker_marks_current_load_and_preserves_skips_and_errors(self):
        observed = []
        def warm(item):
            observed.append([row["status"] for row in app.speech_model_warmup_state["items"]])
            if item["kind"] == "tts":
                raise RuntimeError("Test speech failure")
            return "loaded STT" if item["kind"] == "stt" else "skipped disabled"

        with patch.object(app, "speech_model_warmup_state", {}), patch.object(app, "_warm_speech_model_item", warm), \
                patch.object(progress.voice_pipeline, "clear_stt_model_caches"), \
                patch.object(progress.voice_pipeline, "_resolve_stt_backend_selected", return_value=("parakeet_onnx", "")), \
                patch.object(app.system_task_manager, "request_run_debounced"):
            app._run_speech_model_warmup({"stt_backend": "parakeet_onnx", "tts_backend": "pocket_tts"}, reason="startup")
            self.speech.return_value = app.speech_model_warmup_state
            self.finish_boot()
            result = self.snapshot()
        self.assertEqual(observed[0], ["loading", "pending", "pending", "pending"])
        self.assertEqual(observed[1][:2], ["loaded", "loading"])
        self.assertFalse(result["running"])
        self.assertEqual([r["status"] for r in result["items"]], ["loaded", "loaded", "error"])
        self.assertIn("Test speech failure", result["errors"][0])

    def test_ready_on_demand_and_music_continue_after_bootstrap(self):
        self.finish_boot()
        self.store.hset(progress.music.SETTINGS_KEY, "enabled", "1")
        self.store.hset(progress.images.SETTINGS_KEY, "generate", "flux-klein-4b")
        self.store.hset(progress.images.SETTINGS_KEY, "edit", "flux-klein-4b")
        vid = progress.video.MODELS["fastwan-2.2-5b"]
        self.store.hset(progress.video.SETTINGS_KEY, "generate", vid.id)
        ready = {"phase": "ready", "error": ""}
        with patch.object(progress.music.runtime, "status", return_value={
            "phase": "downloading", "download_progress": {"percent": 32.1}, "error": "",
        }) as music, patch.object(progress.images.runtime, "status", return_value=ready), \
                patch.object(progress.video.runtime, "status", return_value={
                    "phase": "downloading", "downloaded_bytes": vid.size // 2, "error": "",
                }) as video:
            result = self.snapshot()
            self.assertTrue(result["running"])
            self.assertEqual([row["progress"] for row in result["items"]], [100, 32.1, 100, 50])
            self.assertEqual(result["items"][2]["role"], "Image generation · Image editing")
            music.return_value = {"phase": "warming", "error": ""}
            video.return_value = ready
            self.assertTrue(self.snapshot()["running"])
            music.return_value = ready
            done = self.snapshot()
            self.assertFalse(done["running"])
            self.assertEqual([r["status"] for r in done["items"]], ["loaded", "loaded", "downloaded", "downloaded"])
            music.return_value = {"phase": "preparing", "error": ""}
            self.assertFalse(self.snapshot()["running"], "A settings change must not restart the boot popup")

    def test_face_loading_and_unrelated_settings_jobs(self):
        self.finish_boot()
        self.speech.return_value = {"reason": "settings-save", "running": True, "items": [{"kind": "tts"}]}
        self.language.return_value = {"reason": "settings-save", "running": True, "items": [{"model": "other"}]}
        with patch.object(progress.face, "is_enabled", return_value=True), patch.object(progress.face, "status", return_value={
            "state": "loading", "model": "SFace", "message": "Preparing", "error": "",
        }) as face:
            self.assertTrue(self.snapshot()["running"])
            face.return_value.update(state="ready")
            done = self.snapshot()
            self.assertFalse(done["running"])
            self.assertEqual([r["key"] for r in done["items"]], ["tater-dual", "face"])

    def test_decision_download_alone_keeps_dialog_open_and_failure_finishes(self):
        self.finish_boot()
        self.decision.return_value.update(phase="downloading", progress=38, message="Downloading")
        snapshot = self.snapshot()
        self.assertTrue(snapshot["running"])
        row = snapshot["items"][0]
        self.assertEqual((row["model"], row["role"], row["progress"]), ("Tater Dual", "Decision Router", 38))
        self.decision.return_value.update(phase="error", error="Using full planning")
        done = self.snapshot()
        self.assertFalse(done["running"])
        self.assertIn("Using full planning", done["errors"])

    def test_disabled_router_does_not_appear_or_delay_startup(self):
        self.finish_boot()
        self.decision.return_value.update(enabled=False, phase="disabled", progress=None)
        result = self.snapshot()
        self.assertFalse(result["running"])
        self.assertNotIn("tater-dual", [item["key"] for item in result["items"]])
        self.assertEqual(result["errors"], [])

    def test_bootstrap_failure_does_not_wait_for_unscheduled_work(self):
        app.bootstrap_state.update(restore_error="Startup failed", restore_complete=True)
        self.store.hset(progress.music.SETTINGS_KEY, "enabled", "1")
        result = self.snapshot()
        self.assertFalse(result["running"])
        self.assertIn("Startup failed", result["errors"])
        self.settings.assert_not_called()
