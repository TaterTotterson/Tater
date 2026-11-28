"""Exercise the phone adapter without booting Tater or touching real devices."""

import ast
import asyncio
import contextlib
import io
import re
import shutil
import tempfile
import threading
import unittest
import wave
from pathlib import Path
from typing import Any, Dict
from unittest.mock import AsyncMock, Mock, patch

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.testclient import TestClient

from tater.audio import managed
from tater.audio.managed import normalize_phone_voice_sample
from tater.llm import model_inventory
from tater.spudlink import mobile_settings as phone_settings
from tater.web.schemas import AppSettingsRequest, CoreTabActionRequest, MobileSettingsAccessRequest, MobileSettingsActionRequest, WebUIThemeRequest


class MobileSettingsFormsTests(unittest.TestCase):
    def test_fields_are_capability_scoped_and_hide_urls_and_maintenance(self):
        payload = {"ui": {"item_forms": [{
            "id": "native:sat1", "group": "satellite", "title": "Office", "connected": True,
            "popup_fields": [
                {"type": "section", "label": "Device controls"},
                {"key": "wake_sound", "type": "select", "label": "Wake sound", "value": "bell",
                 "options": [{"value": "bell", "label": "Bell"}, {"value": "custom", "label": "Custom"}]},
                {"key": "wake_sound_url", "type": "text", "value": "https://example.invalid/sample.wav"},
                {"key": "ssh_password", "type": "text", "value": "private"},
                {"key": "led_listening_animation", "type": "select", "value": "pulse",
                 "options": [{"value": "pulse", "label": "Pulse"}]},
                {"key": "eq_bands", "type": "equalizer", "value": [0] * 8, "min": -12, "max": 12},
            ],
        }]}}
        row = phone_settings.satellite_rows(payload)[0]
        keys = {field["key"] for field in row["fields"]}
        self.assertEqual(keys, {"wake_sound", "led_listening_animation", "eq_bands"})
        self.assertEqual(row["fields"][0]["options"], [{"value": "bell", "label": "Bell"}])
        with self.assertRaises(ValueError):
            phone_settings.parse_changes(row["fields"], {"wake_sound": "custom"})
        with self.assertRaises(ValueError):
            phone_settings.parse_changes(row["fields"], {"led_brightness": "0"})
        with self.assertRaises(ValueError):
            phone_settings.parse_changes(row["fields"], {"eq_bands": "nan,0,0,0,0,0,0,0"})
        changes = phone_settings.parse_changes(row["fields"], {"eq_bands": "2,0,0,0,0,0,0,-2"})
        self.assertEqual(changes["eq_bands"], [2, 0, 0, 0, 0, 0, 0, -2])
        self.assertEqual(changes["eq_preset"], "manual")

    def test_named_eq_preset_has_consistent_firmware_payload(self):
        rows = [
            {"key": "eq_preset", "kind": "select", "label": "Preset", "options": [{"value": "warm"}]},
            {"key": "eq_bands", "kind": "equalizer", "label": "EQ", "min": -12, "max": 12},
            {"key": "eq_loudness", "kind": "checkbox", "label": "Boost"},
        ]
        self.assertEqual(phone_settings.parse_changes(rows, {
            "eq_preset": "warm", "eq_bands": "1,0,0,0,0,0,0,-1", "eq_loudness": "false",
        }), {"eq_preset": "warm"})


def sample_wav() -> bytes:
    data = io.BytesIO()
    with wave.open(data, "wb") as file:
        file.setnchannels(1)
        file.setsampwidth(2)
        file.setframerate(8000)
        file.writeframes(b"\0\0" * 8000)
    return data.getvalue()


class MobileSettingsEndpointTests(unittest.TestCase):
    def setUp(self):
        self.app = FastAPI()
        self.phone = {"id": "phone", "role": "little_spud", "token_hash": "token-a"}
        self.actor = self.phone
        self.granted = {}
        self.web_password = True
        redis = Mock()
        self.shared_theme = "tater"
        redis.hget.side_effect = lambda key, field: self.granted.get(field) if key == phone_settings.ACCESS_KEY else self.phone
        redis.hset.side_effect = lambda key, field, value: self.granted.__setitem__(field, value)
        redis.hdel.side_effect = lambda key, field: self.granted.pop(field, None)
        selection = {
            "_mobile_settings_granted", "_mobile_settings_node", "get_mobile_settings", "set_mobile_settings_access",
            "_normalize_webui_theme", "_save_webui_theme", "update_appearance_theme",
            "_mobile_base_model_row", "_mobile_base_drafts",
            "update_mobile_settings", "upload_mobile_voice_sample", "get_mobile_settings_panel", "_mobile_decision_mode",
            "_voice_sample_fields", "_voice_samples", "_voice_sample_snapshot", "_find_voice_sample", "_activate_voice_sample",
            "_preview_voice_sample", "_select_voice_sample", "_managed_tts_profile_scope", "get_speech_voice_samples",
            "preview_speech_voice_sample", "activate_speech_voice_sample", "get_mobile_voice_samples",
            "preview_mobile_voice_sample", "activate_mobile_voice_sample",
            "_remove_voice_sample", "remove_speech_voice_sample", "remove_mobile_voice_sample",
        }
        self.decision_mode = "off"
        self.base_model = "old"
        self.speculative = (False, "draft-mtp", "")
        self.models = [
            {"model": "sample/model::demo.gguf", "supports_vision": False},
            {"model": "sample/gemma4::gemma.gguf", "supports_vision": True, "supports_audio": True},
            {"model": "sample/decision::decision.gguf", "supports_decisions": True, "supports_vision": True},
            {"model": "sample/JevK5-GGUF::jevk5-4b-v0.2-Q4_K_M.gguf", "supports_decisions": False, "supports_vision": True},
            {"model": "sample/draft::draft.gguf", "is_speculative_draft": True, "supports_vision": True},
        ]
        self.speech = {}
        def save_reference(path, transcript, *, profile):
            prefix = "announcement_" if profile == "announcement" else ""
            self.speech.update({f"{prefix}tts_clone_audio": path, f"{prefix}tts_clone_text": transcript})
        redis.get.side_effect = lambda key: {"decision-mode": self.decision_mode, "tater:webui:theme": self.shared_theme}.get(key)
        def set_setting(key, value):
            if key == "tater:webui:theme":
                self.shared_theme = value
        redis.set.side_effect = set_setting
        self.save_audio = AsyncMock(return_value={"audio": {"configured": True, "name": "demo.wav"}})
        self.update = Mock()
        self.voice_action = Mock()
        self.satellite = {
            "id": "native:sat1", "online": True, "volume_action": "voice_native_satellite_settings_save",
            "fields": [{"key": "led_brightness", "label": "LED brightness", "kind": "number", "min": 0, "max": 100}],
            "room_fields": [{"key": "volume_percent", "label": "Playback volume", "kind": "range", "min": 0, "max": 100}],
        }
        self.shared_fields = [{"key": "wake_sound", "label": "Wake sound", "kind": "select", "options": [{"value": "bell"}]}]
        required = {
            "app": self.app, "phone_settings": phone_settings, "redis_client": redis, "asyncio": asyncio, "Path": Path,
            "SPUD_LINK_MODE_LITTLE_SPUD": "little_spud", "SPUD_LINK_NODES_KEY": "nodes", "WEBUI_AUTH_COOKIE_NAME": "admin",
            "_webui_password_is_set": lambda: self.web_password, "_webui_session_is_valid": lambda token: token == "signed-in",
            "_spud_link_parse_node_row": lambda _, row: row,
            "_require_spud_link_node_request": lambda request: ({}, self.actor),
            "_tater_assistant_first_name": lambda: "Tater",
            "_hf_llm_warmup_snapshot": lambda: {"running": False},
            "_mobile_installed_models": lambda: self.models,
            "get_shared_vision_settings": lambda: {"mode": "dedicated", "model": "existing", "api_key": "not-for-phones"},
            "get_media_understanding_settings": lambda _: {"mode": "base"},
            "HYDRA_DECISION_ROUTER_MODE_KEY": "decision-mode", "HYDRA_DECISION_ROUTER_MODEL_KEY": "decision-model",
            "DEFAULT_HYDRA_DECISION_ROUTER_MODE": "off",
            "WEBUI_THEME_KEY": "tater:webui:theme", "DEFAULT_WEBUI_THEME": "tater",
            "WEBUI_THEME_CHOICES": {"tater", "tater-light", "blueberry", "mint", "grape", "strawberry"},
            "HYDRA_LLM_PROVIDER_LLAMA_CPP": "llama_cpp", "_mobile_speculative_config": lambda: self.speculative,
            "resolve_hydra_base_servers": lambda **_: [{"provider": "llama_cpp", "model": self.base_model, "llama_cpp_slot": "1"},
                                                      {"provider": "openai", "model": "other", "api_key": "preserved"}],
            "update_settings": self.update, "_mobile_model_jobs": lambda: {"running": True, "jobs": []},
            "_save_uploaded_voice_sample": self.save_audio,
            "_mobile_satellites": lambda: [self.satellite],
            "_mobile_shared_voice_fields": lambda: self.shared_fields,
            "run_voice_runtime_action": self.voice_action,
            "_voice_sample_lock": threading.RLock(), "get_shared_speech_settings": lambda: self.speech.copy(),
            "clone_audio_library": managed.clone_audio_library, "clone_audio_info": managed.clone_audio_info,
            "validate_clone_audio_path": managed.validate_clone_audio_path, "save_tts_clone_reference": save_reference,
            "save_clone_audio_transcript": managed.save_clone_audio_transcript, "get_clone_audio_transcript": managed.get_clone_audio_transcript,
            "remove_clone_audio": managed.remove_clone_audio,
            "clear_managed_tts_workers": Mock(),
        }
        namespace = dict(globals(), **required)
        source = Path(__file__).resolve().parents[1] / "tater/web/application.py"
        tree = ast.parse(source.read_text())
        subset = ast.Module(body=[node for node in tree.body
                                 if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in selection],
                            type_ignores=[])
        exec(compile(subset, str(source), "exec"), namespace)
        self.client = TestClient(self.app)

    def grant(self):
        result = self.client.post("/api/settings/spud-link/device-access", json={"node_id": "phone", "enabled": True},
                                  cookies={"admin": "signed-in"})
        self.assertEqual(result.status_code, 200)

    def test_pairing_and_linked_identity_do_not_authorize_settings(self):
        self.phone["linked_person_id"] = "owner"
        self.assertFalse(self.client.get("/api/spudlink/v1/settings").json()["can_manage"])
        request = self.client.post("/api/spudlink/v1/settings/action", json={"action": "assistant", "values": {"name": "Edited"}})
        self.assertEqual(request.status_code, 403)
        self.update.assert_not_called()
        self.assertEqual(self.client.post("/api/settings/spud-link/device-access",
                                         json={"node_id": "phone", "enabled": True}).status_code, 403)

    def test_grant_follows_pairing_token_and_can_be_revoked(self):
        self.grant()
        self.assertTrue(self.client.get("/api/spudlink/v1/settings").json()["can_manage"])
        self.phone["token_hash"] = "new-token"
        self.assertFalse(self.client.get("/api/spudlink/v1/settings").json()["can_manage"])
        self.grant()
        self.web_password = False
        self.assertFalse(self.client.get("/api/spudlink/v1/settings").json()["can_manage"])
        self.web_password = True
        self.assertEqual(self.client.post("/api/settings/spud-link/device-access", json={"node_id": "phone", "enabled": False},
                                          cookies={"admin": "signed-in"}).status_code, 200)
        self.assertFalse(self.client.get("/api/spudlink/v1/settings").json()["can_manage"])

    def test_model_switch_only_updates_the_selected_role_and_installed_model(self):
        self.grant()
        model = "sample/model::demo.gguf"
        for target, role in (("not-installed", "chat"), (model, "vision")):
            result = self.client.post("/api/spudlink/v1/settings/action", json={"action": "use", "target": target, "role": role})
            self.assertEqual(result.status_code, 400)
        result = self.client.post("/api/spudlink/v1/settings/action", json={"action": "use", "target": model, "role": "chat"})
        self.assertEqual(result.status_code, 200)
        settings = self.update.call_args.args[0]
        self.assertEqual(settings.hydra_base_servers[0]["model"], model)
        self.assertEqual(settings.hydra_base_servers[1]["model"], "other")

    def test_paired_phones_follow_the_web_theme_and_only_granted_phones_can_change_it(self):
        root = "/api/spudlink/v1/settings"
        self.shared_theme = "mint"  # The same preference that WebUI writes.
        self.assertEqual(self.client.get(root).json()["webui_theme"], "mint")
        request = {"action": "theme", "target": "tater-light"}
        self.assertEqual(self.client.post(root + "/action", json=request).status_code, 403)
        self.assertEqual(self.shared_theme, "mint")
        self.grant()
        self.assertEqual(self.client.post(root + "/action", json={**request, "target": "custom"}).status_code, 400)
        self.assertEqual(self.client.post(root + "/action", json=request).json()["webui_theme"], "tater-light")
        self.assertEqual(self.shared_theme, "tater-light")
        self.actor = {"id": "other-phone", "role": "little_spud", "token_hash": "new-token"}
        second_phone = self.client.get(root).json()
        self.assertEqual(second_phone["webui_theme"], "tater-light")
        self.assertFalse(second_phone["can_manage"])

    def test_web_theme_autosave_shares_theme_without_saving_identity_settings(self):
        result = self.client.post("/api/settings/appearance/theme", json={"webui_theme": "blueberry"})
        self.assertEqual(result.json(), {"ok": True, "webui_theme": "blueberry"})
        self.assertEqual(self.client.get("/api/spudlink/v1/settings").json()["webui_theme"], "blueberry")
        self.assertEqual(self.client.post("/api/settings/appearance/theme", json={"webui_theme": "custom"}).status_code, 400)
        self.assertEqual(self.shared_theme, "blueberry")
        self.update.assert_not_called()

    def test_model_roles_use_capabilities_without_leaking_settings(self):
        self.grant()
        result = self.client.get("/api/spudlink/v1/settings/panel/models")
        self.assertEqual(result.status_code, 200)
        payload = result.json()
        self.assertNotIn("not-for-phones", result.text)
        self.assertEqual([role["id"] for role in payload["roles"]], ["chat", "vision", "decision", "audio", "video"])
        self.assertEqual({row["title"]: row["roles"] for row in payload["models"]}, {
            self.models[0]["model"]: ["chat"], self.models[1]["model"]: ["chat", "vision", "audio"],
            self.models[2]["model"]: ["decision"],
        })

    def test_auto_and_decision_change_only_their_own_role(self):
        self.grant()
        path = "/api/spudlink/v1/settings/action"
        decision = self.models[2]["model"]
        for role in ("chat", "vision", "video"):
            self.assertEqual(self.client.post(path, json={"action": "use", "role": role, "target": decision}).status_code, 400)
        self.assertEqual(self.client.post(path, json={"action": "use", "role": "vision", "target": "auto"}).status_code, 200)
        self.assertEqual(self.update.call_args.args[0].model_dump(exclude_unset=True), {"vision_mode": "auto"})
        for starting_mode, expected in (("off", "observe"), ("active", "active")):
            self.decision_mode = starting_mode
            self.assertEqual(self.client.post(path, json={"action": "use", "role": "decision", "target": decision}).status_code, 200)
            settings = self.update.call_args.args[0]
            self.assertEqual(settings.hydra_decision_router_mode, expected)
            self.assertEqual(settings.hydra_decision_router_model, decision)
            self.assertEqual(settings.hydra_local_model_load_targets[0]["roles"], ["Decision Router"])
        gemma = self.models[1]["model"]
        self.assertEqual(self.client.post(path, json={"action": "use", "role": "vision", "target": gemma}).status_code, 200)
        self.assertEqual(self.update.call_args.args[0].hydra_local_model_load_targets[0]["media_kinds"], ["vision"])

    def test_mobile_filters_unverified_decision_models_and_rejects_loading_them_as_base(self):
        self.grant()
        jev = "sample/JevK5-GGUF::jevk5-4b-v0.2-Q4_K_M.gguf"
        rows = self.client.get("/api/spudlink/v1/settings/panel/models").json()["models"]
        self.assertNotIn(jev, [item["id"] for item in rows])
        for role in ("chat", "decision", "vision"):
            response = self.client.post("/api/spudlink/v1/settings/action", json={"action": "use", "role": role, "target": jev})
            self.assertEqual(response.status_code, 400)
        self.update.assert_not_called()

    def test_base_drafts_are_suggested_and_validated_for_the_selected_base(self):
        self.grant()
        base = "org/Gemma::gemma-4-26B-A4B-it-UD-Q4_K_M.gguf"
        matching = "org/Gemma::gemma-4-26B-A4B-it-DFlash-Q8_0.gguf"
        wrong_size = "org/Gemma::gemma-4-31B-it-DFlash-Q8_0.gguf"
        self.models.extend([
            {"model": base},
            {"model": matching, "is_speculative_draft": True, "speculative_method": "draft-dflash"},
            {"model": wrong_size, "is_speculative_draft": True, "speculative_method": "draft-dflash"},
        ])
        self.base_model = base
        payload = self.client.get("/api/spudlink/v1/settings/panel/models").json()
        self.assertEqual([row["id"] for row in payload["base_drafts"]["options"]], [matching])
        self.assertNotIn(matching, [row["id"] for row in payload["models"]])
        path = "/api/spudlink/v1/settings/action"
        def set_draft(target, expected=base):
            return self.client.post(path, json={"action": "base-draft", "target": target, "values": {"base_model": expected}})
        self.assertEqual(set_draft(matching, "old").status_code, 409)
        self.assertEqual(set_draft(wrong_size).status_code, 400)
        self.assertEqual(set_draft(matching).status_code, 200)
        settings = self.update.call_args.args[0]
        self.assertTrue(settings.hydra_llama_cpp_mtp_enabled)
        self.assertEqual(settings.hydra_llama_cpp_speculative_method, "draft-dflash")
        self.assertEqual(settings.hydra_llama_cpp_mtp_draft_tokens, 15)
        self.assertEqual(settings.hydra_local_model_load_targets, [{"provider": "llama_cpp", "model": base}])
        self.assertEqual(set_draft("").status_code, 200)
        self.assertFalse(self.update.call_args.args[0].hydra_llama_cpp_mtp_enabled)
        self.speculative = (True, "draft-dflash", matching)
        self.assertEqual(self.client.post(path, json={"action": "use", "role": "chat", "target": self.models[0]["model"]}).status_code, 200)
        settings = self.update.call_args.args[0]
        self.assertFalse(settings.hydra_llama_cpp_mtp_enabled)
        self.assertEqual(settings.hydra_llama_cpp_mtp_draft_model, "")

    def test_remove_voice_recordings_by_exact_id_on_phone_and_web(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(managed, "agent_lab_path", side_effect=Path(folder).joinpath):
            token = "pocket_tts"
            active = managed.store_clone_audio(token, filename="Recording.wav", data=sample_wav())
            inactive = managed.store_clone_audio(token, filename="Recording.wav", data=sample_wav())
            spare = managed.store_clone_audio(token, filename="Backup.wav", data=sample_wav())
            managed.save_clone_audio_transcript(inactive, "inactive transcript")
            self.speech.update(tts_clone_audio=active, tts_clone_text="active transcript",
                               announcement_tts_clone_audio=active, announcement_tts_backend="same_as_direct")
            ids = {row["path"]: row["id"] for row in managed.clone_audio_library(token, "direct")}
            phone = "/api/spudlink/v1/settings/voice-samples"
            web = "/api/settings/speech/voice-samples"
            self.assertEqual(self.client.post(f"{phone}/{ids[inactive]}/remove").status_code, 403)
            self.assertTrue(Path(inactive).exists())
            self.grant()
            removed = self.client.post(f"{phone}/{ids[inactive]}/remove").json()
            self.assertFalse(removed["removed_active"])
            self.assertFalse(Path(inactive).exists())
            self.assertFalse(Path(inactive + ".transcript.json").exists())
            self.assertEqual(self.speech["tts_clone_text"], "active transcript")
            self.assertEqual(self.client.get(f"{web}/{ids[inactive]}/preview").status_code, 404)
            self.assertEqual(self.client.delete(f"{web}/{ids[active]}?scope=unknown").status_code, 400)
            self.assertTrue(Path(active).exists())
            removed = self.client.delete(f"{web}/{ids[active]}").json()
            self.assertTrue(removed["removed_active"])
            self.assertFalse(removed["audio"]["configured"])
            self.assertEqual(self.speech["tts_clone_audio"], "")
            self.assertEqual(self.speech["tts_clone_text"], "")
            self.assertEqual(self.speech["announcement_tts_clone_audio"], "")
            self.assertEqual([row["id"] for row in removed["samples"]], [ids[spare]])
            self.assertTrue(Path(spare).exists())

    def test_remove_protects_other_voice_profiles(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(managed, "agent_lab_path", side_effect=Path(folder).joinpath):
            token = "pocket_tts"
            path = managed.store_clone_audio(token, filename="Shared.wav", data=sample_wav())
            sample_id = managed.clone_audio_library(token, "direct")[0]["id"]
            self.speech.update(tts_clone_audio=path, announcement_tts_clone_audio=path, announcement_tts_backend="pocket_tts")
            web = f"/api/settings/speech/voice-samples/{sample_id}"
            self.assertEqual(self.client.delete(web).status_code, 409)
            self.assertEqual(self.client.delete(f"{web}?scope=announcement").status_code, 409)
            self.assertTrue(Path(path).exists())

    @unittest.skipUnless(shutil.which("ffmpeg"), "requires FFmpeg")
    def test_voice_library_previews_and_reselects_private_samples_across_clients(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(managed, "agent_lab_path", side_effect=Path(folder).joinpath):
            token = "pocket_tts"
            first = managed.store_clone_audio(token, filename="First.wav", data=sample_wav())
            second = managed.store_clone_audio(token, filename="Second.wav", data=sample_wav())
            managed.save_clone_audio_transcript(first, "first words")
            self.speech.update(tts_clone_audio=second, tts_clone_text="second words (edited)")
            rows = managed.clone_audio_library(token, "direct")
            first_id = next(row["id"] for row in rows if row["path"] == first)
            second_id = next(row["id"] for row in rows if row["path"] == second)
            phone = "/api/spudlink/v1/settings/voice-samples"
            web = "/api/settings/speech/voice-samples"
            self.assertEqual(self.client.get(phone).status_code, 403)
            self.assertEqual(self.client.get(f"{phone}/{first_id}/preview").status_code, 403)
            self.assertEqual(self.client.post(f"{phone}/{first_id}/activate").status_code, 403)
            self.grant()
            self.assertEqual(self.client.get(phone).json()["sample_name"], "Second.wav")
            preview = self.client.get(f"{phone}/{first_id}/preview")
            self.assertEqual(preview.status_code, 200)
            self.assertEqual(preview.headers["cache-control"], "private, no-store")
            with wave.open(io.BytesIO(preview.content), "rb") as file:
                self.assertEqual(file.getframerate(), 24000)
            self.assertEqual(self.client.get(f"{web}/{first_id}/preview").content, preview.content)
            self.assertEqual(self.client.post(f"{phone}/{first_id}/activate").json()["sample_name"], "First.wav")
            self.assertEqual(self.speech["tts_clone_text"], "first words")
            restored = self.client.post(f"{web}/{second_id}/activate").json()
            self.assertEqual(restored["clone_text"], "second words (edited)")
            self.assertEqual(len(restored["samples"]), 2)
            self.assertNotIn("path", restored["samples"][0])
            self.assertEqual(self.client.get(f"{web}/{first_id}/preview?scope=announcement").status_code, 404)

    def test_satellite_and_shared_settings_use_scoped_runtime_actions(self):
        self.grant()
        path = "/api/spudlink/v1/settings/action"
        self.assertEqual(self.client.post(path, json={
            "action": "satellite", "target": "native:sat1", "values": {"wake_sound_url": "http://example.invalid"},
        }).status_code, 400)
        self.satellite["online"] = False
        self.assertEqual(self.client.post(path, json={
            "action": "satellite", "target": "native:sat1", "values": {"led_brightness": "40"},
        }).status_code, 409)
        self.voice_action.assert_not_called()
        self.satellite["online"] = True
        self.assertEqual(self.client.post(path, json={
            "action": "satellite", "target": "native:sat1", "values": {"led_brightness": "40"},
        }).status_code, 200)
        self.assertEqual(self.client.post(path, json={
            "action": "shared-voice", "values": {"wake_sound": "bell"},
        }).status_code, 200)
        scoped, shared = [call.args[0] for call in self.voice_action.call_args_list]
        self.assertEqual(scoped.action, "voice_native_satellite_settings_save")
        self.assertEqual(scoped.payload, {"selector": "native:sat1", "values": {"led_brightness": 40}})
        self.assertEqual(shared.action, "voice_global_satellite_settings_save")
        self.assertEqual(shared.payload, {"values": {"wake_sound": "bell"}})

    @unittest.skipUnless(shutil.which("ffmpeg"), "requires FFmpeg")
    def test_upload_requires_consent_and_valid_audio_before_replacing_sample(self):
        self.grant()
        path = "/api/spudlink/v1/settings/voice-sample"
        self.assertEqual(self.client.post(path, content=sample_wav()).status_code, 400)
        headers = {"x-tater-voice-consent": "confirmed", "x-filename": "demo.wav"}
        self.assertEqual(self.client.post(path, content=b"not audio", headers=headers).status_code, 400)
        self.save_audio.assert_not_awaited()
        result = self.client.post(path, content=sample_wav(), headers=headers)
        self.assertEqual(result.status_code, 200)
        self.assertTrue(result.json()["sample_ready"])
        _, _, _, normalized = self.save_audio.await_args.args
        with wave.open(io.BytesIO(normalized), "rb") as file:
            self.assertEqual(file.getframerate(), 24000)


if __name__ == "__main__":
    unittest.main()
