#!/usr/bin/env python3
"""Atom OTA catalog routing and recovery must use the original ESP32 image."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from test_firmware_board_revision import firmware
from tater_voice import esp_usb

firmware.esphome_runtime.as_bool = lambda value, default=False: default if value is None else bool(value)


class AtomFirmwareTests(unittest.TestCase):
    def device(self):
        return {
            "key": "atom_echo",
            "board": "atom-echo",
            "label": "M5Stack Atom Echo",
            "chip_family": "ESP32",
            "flash_size": "4MB",
            "firmware_version": "native-atom-echo-0.7.1",
            "artifacts": {
                "ota": {"path": "atom-ota.bin", "flash_size": "4MB"},
                "factory": {"path": "atom-factory.bin", "flash_size": "4MB"},
            },
        }

    def test_original_atom_identities_select_one_firmware_family(self):
        for board in (
            "atom-echo",
            "atom_echo",
            "atomecho",
            "m5stack-atom-echo",
            "M5Stack Atom Echo",
            "native-atom-echo-0.7.0",
        ):
            with self.subTest(board=board):
                self.assertEqual(firmware._template_key_from_hardware_identity(board), "atom_echo")
                spec = firmware._match_template_spec("native:atomecho-test", {"board": board})
                self.assertEqual(spec["key"], "atom_echo")
        for board in ("atom-echos3r", "M5Stack Atom EchoS3R", "atom-echo-s3r"):
            self.assertEqual(firmware._template_key_from_hardware_identity(board), "")
            self.assertIsNone(firmware._match_template_spec("native:other", {"board": board}))

    def test_released_manifest_exposes_atom_and_selects_only_its_ota(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "latest.json").write_text(json.dumps({"version": "0.7.1", "manifest": "manifest.json"}))
            (root / "manifest.json").write_text(json.dumps({"version": "0.7.1", "devices": [self.device()]}))
            source = {
                "latest_url": "http://offline.invalid/latest.json",
                "local_latest": root / "latest.json",
                "local_roots": (root,),
                "raw_base_url": "http://offline.invalid",
            }
            with patch.object(firmware, "_firmware_manifest_source", return_value=source), patch.object(
                firmware, "_remote_json", side_effect=OSError("offline")
            ):
                keys = {row["key"] for row in firmware._native_template_specs(force_refresh=True)}
                self.assertIn("atom_echo", keys)
                info = firmware._prebuilt_firmware_info("atom_echo", force_refresh=True)
                self.assertTrue(info["available"])
                self.assertEqual(info["device"]["chip_family"], "ESP32")
                self.assertEqual(info["artifacts"]["ota"]["path"], "atom-ota.bin")
                self.assertEqual(info["version"], "native-atom-echo-0.7.1")

    def test_browser_recovery_keeps_atom_offsets_and_smaller_slot_bound(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            image = root / "atom.bin"
            image.write_bytes(b"app")
            context = {
                "template_key": "atom_echo",
                "prebuilt_firmware": {"native": True, "device": self.device(), "artifacts": self.device()["artifacts"]},
            }
            with patch.object(firmware, "FIRMWARE_WEB_FLASH_ROOT", root / "web"):
                result = firmware._create_browser_flash_artifact(context, image, flash_kind="ota")
                self.assertEqual(result["chip_family"], "ESP32")
                self.assertEqual(result["flash_size"], "4MB")
                self.assertEqual(result["flash_addresses"], [0x10000, 0x1D0000])
                self.assertTrue(result["preserves_settings"])
                image.write_bytes(bytes(0x1C0001))
                with self.assertRaisesRegex(RuntimeError, "too large"):
                    firmware._create_browser_flash_artifact(context, image, flash_kind="ota")

    def test_local_usb_uses_esp32_and_rejects_oversized_atom_image(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            image = root / "atom.bin"
            image.write_bytes(b"app")
            command = esp_usb.flash_command("/dev/test", image, flash_size="4MB", chip_family="ESP32", flash_kind="ota")
            self.assertEqual(command[command.index("--chip") + 1], "esp32")
            self.assertNotIn("--erase-all", command)
            self.assertEqual(command[-4:], ["0x10000", str(image.resolve()), "0x1d0000", str(image.resolve())])
            image.write_bytes(bytes(0x1C0001))
            with self.assertRaisesRegex(ValueError, "too large"):
                esp_usb.flash_command("/dev/test", image, flash_size="4MB", chip_family="ESP32", flash_kind="ota")


if __name__ == "__main__":
    unittest.main()
