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

SELECTOR = "native:bluetooth-test"
CAPS = {"ble_continuous_scan": True}


class ContinuousBluetoothSettingsTests(unittest.TestCase):
    def setUp(self):
        self.rows = {settings.SETTINGS_HASH_KEY: {
            settings.GLOBAL_SATELLITE_SETTINGS_MIGRATION_KEY: "true",
            settings.WAKE_FAMILY_SETTINGS_MIGRATION_KEY: "true",
            settings.UNIFIED_WAKE_SETTINGS_MIGRATION_KEY: "true",
        }}
        redis = mock.Mock()
        redis.hgetall.side_effect = lambda key: dict(self.rows.get(key, {}))
        redis.hget.return_value = "off"
        redis.hset.side_effect = lambda key, *, mapping: self.rows.setdefault(key, {}).update(mapping)
        redis.hdel.side_effect = lambda key, *keys: [self.rows.get(key, {}).pop(x, None) for x in keys]
        patch = mock.patch.object(settings, "redis_client", redis)
        patch.start()
        self.addCleanup(patch.stop)

    def payload(self, capabilities=CAPS):
        return settings.firmware_settings_snapshot(SELECTOR, board="voice-pe", capabilities=capabilities)

    def test_off_by_default_and_capability_gated(self):
        self.assertFalse(self.payload()["ble_continuous_scan"])
        self.assertNotIn("ble_continuous_scan", self.payload({}))
        global_keys = {f["key"] for section in settings.global_voice_runtime_settings_sections() for f in section["fields"]}
        self.assertIn("ble_continuous_scan", global_keys)
        fields = settings.settings_fields(SELECTOR, board="voice-pe", capabilities=CAPS)
        self.assertIn("ble_continuous_scan_mode", {f["key"] for f in fields})
        self.assertNotIn("ble_continuous_scan_mode", {f["key"] for f in settings.settings_fields(SELECTOR)})

    def test_global_changes_follow_inheritance_after_unrelated_device_saves(self):
        settings.save_settings({"volume_percent": 42}, selector=SELECTOR)
        settings.save_settings({"ble_continuous_scan": True})
        self.assertTrue(self.payload()["ble_continuous_scan"])
        settings.save_settings({"volume_percent": 43}, selector=SELECTOR)
        settings.save_settings({"ble_continuous_scan": False})
        self.assertFalse(self.payload()["ble_continuous_scan"])

    def test_device_override_survives_global_changes_and_can_return_to_global(self):
        settings.save_settings({"ble_continuous_scan_mode": "on"}, selector=SELECTOR)
        settings.save_settings({"ble_continuous_scan": False})
        self.assertTrue(self.payload()["ble_continuous_scan"])
        settings.save_settings({"ble_continuous_scan": True})
        settings.save_settings({"ble_continuous_scan_mode": "off"}, selector=SELECTOR)
        self.assertFalse(self.payload()["ble_continuous_scan"])
        settings.save_settings({"ble_continuous_scan_mode": "inherit"}, selector=SELECTOR)
        self.assertTrue(self.payload()["ble_continuous_scan"])


if __name__ == "__main__":
    unittest.main()
