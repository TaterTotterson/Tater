from __future__ import annotations

import pathlib
import sys
import types
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
helpers_stub = types.ModuleType("helpers")
helpers_stub.redis_client = mock.Mock()
sys.modules.setdefault("helpers", helpers_stub)
from tater_voice import native_live_settings as settings

SELECTOR = "native:atom-test"
CAPS = {"activation_mode_selection": True, "wake_boundary": True}


class ActivationSettingsTests(unittest.TestCase):
    def setUp(self):
        self.device = {}
        self.redis = mock.Mock()

        def read(key):
            if str(key).startswith(settings.DEVICE_SETTINGS_HASH_PREFIX):
                return dict(self.device)
            return {
                settings.GLOBAL_SATELLITE_SETTINGS_MIGRATION_KEY: "true",
                settings.WAKE_FAMILY_SETTINGS_MIGRATION_KEY: "true",
                settings.UNIFIED_WAKE_SETTINGS_MIGRATION_KEY: "true",
            }

        def write(key, *, mapping):
            if str(key).startswith(settings.DEVICE_SETTINGS_HASH_PREFIX):
                self.device.update(mapping)

        self.redis.hgetall.side_effect = read
        self.redis.hset.side_effect = write
        def seed(key, field, value):
            if field in self.device:
                return 0
            self.device[field] = value
            return 1
        self.redis.hsetnx.side_effect = seed
        self.redis.hget.return_value = "off"
        self.patch = mock.patch.object(settings, "redis_client", self.redis)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def payload(self, board="atom-echo"):
        return settings.firmware_settings_snapshot(SELECTOR, board=board, capabilities=CAPS if board == "atom-echo" else {})

    def test_device_fields_show_all_modes_and_experimental_boundary(self):
        fields = {x["key"]: x for x in settings.settings_fields(SELECTOR, board="atom-echo", capabilities=CAPS)}
        self.assertEqual([x["value"] for x in fields["activation_mode"]["options"]], ["wake_word", "push_to_talk", "both"])
        self.assertNotIn("wake_boundary_enabled", fields)
        self.assertIn("automatically", fields["activation_section"]["description"])
        for selector, board in [(SELECTOR, "voice-pe"), ("", "atom-echo")]:
            keys = {x["key"] for x in settings.settings_fields(selector, board=board)}
            self.assertNotIn("activation_mode", keys)
            self.assertNotIn("wake_boundary_enabled", keys)

    def test_first_handshake_preserves_setup_then_adopts_reported_values(self):
        self.assertTrue(settings.DEVICE_ACTIVATION_KEYS.isdisjoint(self.payload()))
        self.assertTrue(settings.adopt_reported_device_activation(
            {"activation_mode": "push_to_talk", "wake_boundary_enabled": False},
            selector=SELECTOR, board="atom-echo", capabilities=CAPS,
        ))
        payload = self.payload()
        self.assertEqual(payload["activation_mode"], "push_to_talk")
        self.assertNotIn("wake_boundary_enabled", payload)
        self.assertTrue(settings.DEVICE_ACTIVATION_KEYS.isdisjoint(self.payload("voice-pe")))

    def test_saved_mode_survives_stale_heartbeat_and_reconnect(self):
        settings.save_settings({"activation_mode": "both", "wake_boundary_enabled": False}, selector=SELECTOR, board="atom-echo")
        self.assertFalse(settings.adopt_reported_device_activation(
            {"activation_mode": "wake_word", "wake_boundary_enabled": True},
            selector=SELECTOR, board="atom-echo", capabilities=CAPS,
        ))
        self.assertEqual(self.payload()["activation_mode"], "both")
        self.assertNotIn("wake_boundary_enabled", self.payload())

    def test_unrelated_save_does_not_replace_unknown_setup_choices(self):
        settings.save_settings({"volume_percent": 42}, selector=SELECTOR, board="atom-echo")
        self.assertTrue(settings.DEVICE_ACTIVATION_KEYS.isdisjoint(self.device))
        self.assertTrue(settings.DEVICE_ACTIVATION_KEYS.isdisjoint(self.payload()))

    def test_modes_and_boundary_are_normalized(self):
        for mode in settings.ACTIVATION_MODES:
            self.assertEqual(settings.normalize_settings({"activation_mode": mode})["activation_mode"], mode)
        self.assertEqual(settings.normalize_settings({"activation_mode": "invalid"})["activation_mode"], "both")
        self.assertNotIn("wake_boundary_enabled", settings.normalize_settings({"wake_boundary_enabled": "false"}))

    def test_global_save_cannot_set_device_activation(self):
        settings.save_settings({"activation_mode": "push_to_talk", "wake_boundary_enabled": True})
        for call in self.redis.hset.call_args_list:
            self.assertTrue(settings.DEVICE_ACTIVATION_KEYS.isdisjoint(call.kwargs.get("mapping", {})))

    def test_streamed_audio_requires_the_firmware_capability(self):
        self.assertNotIn("wake_audio_streaming", self.payload())
        payload = settings.firmware_settings_snapshot(SELECTOR, board="atom-echo",
            capabilities={**CAPS, "wake_audio_streaming_version": 1})
        self.assertTrue(payload["wake_audio_streaming"])
        self.assertEqual(payload["wake_verifier_window_ms"], 1500)
        payload = settings.firmware_settings_snapshot(SELECTOR, board="voice-pe",
            capabilities={"wake_audio_streaming_version": 2})
        self.assertTrue(payload["wake_audio_streaming"])
        self.assertEqual(payload["wake_audio_streaming_version"], 2)
        ranged = settings.firmware_settings_snapshot(SELECTOR, board="linux", capabilities={"wake_audio_streaming_version": 3})
        self.assertTrue(ranged["wake_audio_streaming"])
        self.assertEqual(ranged["wake_audio_streaming_version"], 3)
        self.assertEqual(ranged["wake_verifier_window_ms"], payload["wake_verifier_window_ms"])
        self.assertEqual(payload["wake_verifier_window_ms"], 1000)


if __name__ == "__main__":
    unittest.main()
