from __future__ import annotations

import ast
import copy
from pathlib import Path
import sys
from typing import Any, Dict
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tater_voice import home, native_satellite, reply_playback, ui_helpers


SELECTOR = "native:voicepe-test"


def client(*, connected=True, ready=True, interface="usb_ethernet"):
    return {
        "device_id": "voicepe-test", "device_name": "Test Voice PE", "board": "voice-pe",
        "connected": connected, "host": "192.0.2.10", "last_seen_ts": 1700000000,
        "binary_frames": 128, "binary_bytes": 81920, "log_count": 12,
        "last_status": {
            "state": "idle", "wifi_rssi": -52,
            "network": {"active_interface": interface, "ethernet_link": True,
                        "ethernet_ip": "192.0.2.10", "wifi_ip": "192.0.2.11"},
            "wake_engine": {"ready": ready, "active_wake_word": "hey_tater",
                            "active_wake_label": "Hey Tater", "active_model_source": "url"},
            "transport": {"audio_send_failure_total": 0},
        },
    }


def cache():
    return {
        "header_stats": [{"label": "Connected", "value": 1}],
        "ui": {"item_forms": [{
            "id": SELECTOR, "group": "satellite", "connected": True,
            "connection_transport": "wifi", "connection_note": "Connected by Wi-Fi.",
            "hero_badges": [{"label": "Connected", "tone": "success"}],
            "popup_fields": [{"key": "volume_percent", "value": 61},
                             {"key": "wake_word", "value": "hey_tater"}],
            "fields": [{"key": "name", "value": "Test Voice PE"}],
            "detail_sections": [{"title": "Overview", "rows": [
                {"label": "State", "value": "starting"},
                {"label": "Wake Tuning", "value": "keep configured tuning"},
            ]}],
            "info_fields": ui_helpers._native_popup_fields_from_sections([
                {"title": "Connection", "rows": [{"label": "Last Seen", "value": "old"}]},
                {"title": "Diagnostics", "rows": [
                    {"label": "Network", "value": "Connected by Wi-Fi"},
                    {"label": "Wake Engine", "value": "microWakeWord · Not Ready"},
                    {"label": "Voice Session Frames", "value": "0"},
                ]},
                {"title": "Settings", "rows": [{"label": "Volume", "value": "61%"}]},
            ]),
        }, {"id": "other-form", "group": "platform", "fields": [{"key": "keep", "value": 42}]}]},
    }


def fields_in(item, section):
    result = {}
    active = False
    for field in item["info_fields"]:
        if field.get("type") == "section":
            active = field["label"] == section
        elif active:
            result[field["label"]] = field["value"]
    return result


class NativeSatelliteUiStatusTests(unittest.TestCase):
    def refresh(self, payload, row):
        with mock.patch.object(native_satellite, "status_snapshot_sync", return_value={
            "clients": {SELECTOR: row}
        }) as snapshot, mock.patch.object(
            reply_playback, "build_reply_playback_options", side_effect=AssertionError("discovery ran")
        ), mock.patch.object(
            native_satellite, "_live_settings_payload", side_effect=AssertionError("settings I/O ran")
        ):
            result = home.refresh_satellite_runtime_payload(payload)
        snapshot.assert_called_once_with(include_live_settings=False)
        return result

    def test_each_esp_board_uses_reported_active_interface(self):
        for board in ("voice-pe", "satellite1", "respeaker-xvf3800", "s3-box"):
            with self.subTest(board=board):
                row = client()
                row["board"] = board
                runtime = home._native_client_to_runtime_row(SELECTOR, row)
                self.assertEqual(runtime["connection_transport"], "ethernet")
                self.assertEqual(runtime["connection_note"], "Connected by USB Ethernet.")

    def test_active_wifi_wins_over_link_presence_and_legacy_ethernet_status(self):
        row = client(interface="wifi")
        row["last_status"]["usb_ethernet"] = {"active": True, "state": "rescue", "transport": "ethernet"}
        runtime = home._native_client_to_runtime_row(SELECTOR, row)
        self.assertEqual(runtime["connection_transport"], "wifi")
        self.assertEqual(runtime["connection_note"], "Connected by Wi-Fi.")
        self.assertFalse(runtime["connection_degraded"])

    def test_no_active_interface_is_not_reported_as_wifi(self):
        runtime = home._native_client_to_runtime_row(SELECTOR, client(interface="none"))
        self.assertEqual(runtime["connection_transport"], "unknown")
        self.assertIn("unavailable", runtime["connection_note"])

    def test_latest_heartbeat_replaces_cached_diagnostics_without_mutating_settings(self):
        payload = cache()
        original = copy.deepcopy(payload)
        result = self.refresh(payload, client())
        item = result["ui"]["item_forms"][0]
        details = fields_in(item, "Diagnostics")
        self.assertEqual(details["Network"], "Connected by USB Ethernet")
        self.assertEqual(details["Wake Engine"], "microWakeWord · Ready")
        self.assertEqual(details["Received Binary Frames"], "128")
        self.assertEqual(details["Received Binary Bytes"], "81920")
        self.assertNotIn("Voice Session Frames", details)
        self.assertEqual(details["Buffered Logs"], "12")
        self.assertEqual(fields_in(item, "Transport")["Audio Send Failures"], "0")
        self.assertNotEqual(fields_in(item, "Connection")["Last Seen"], "old")
        self.assertEqual(fields_in(item, "Settings")["Volume"], "61%")
        self.assertEqual(item["popup_fields"], original["ui"]["item_forms"][0]["popup_fields"])
        self.assertEqual(item["fields"], original["ui"]["item_forms"][0]["fields"])
        self.assertEqual(result["ui"]["item_forms"][1], original["ui"]["item_forms"][1])
        self.assertEqual(payload, original)

    def test_usb_reset_and_persisted_crash_report_are_independent(self):
        row = client(interface="wifi")
        row["board"] = "satellite1"
        row["last_status"]["reset"] = {
            "reason": "usb", "reason_code": 11, "coredump_valid": True,
            "coredump_present": True, "coredump_size": 21284,
            "panic_reason": "Stack overflow in task main", "crash_task": "main",
            "crash_pc": 0x40387C81, "backtrace": "0x40387c81 0x40387c49",
        }
        result = self.refresh(cache(), row)
        item = result["ui"]["item_forms"][0]
        diagnostics = fields_in(item, "Diagnostics")
        self.assertEqual(diagnostics["Last Reset"], "USB reset (11)")
        self.assertEqual(diagnostics["Network"], "Connected by Wi-Fi")
        self.assertNotIn("Panic Reason", diagnostics)
        self.assertEqual(fields_in(item, "Saved Crash Report")["Panic Reason"], "Stack overflow in task main")
        self.assertEqual(fields_in(item, "Saved Crash Report")["Crash PC"], "0x40387c81")

        row["last_status"]["reset"] = {"reason": "poweron", "coredump_present": False, "coredump_valid": False}
        next_item = self.refresh(result, row)["ui"]["item_forms"][0]
        self.assertEqual(fields_in(next_item, "Saved Crash Report"), {})

    def test_boundary_and_verifiers_use_live_reports_instead_of_configured_model(self):
        row = client()
        payload = cache()
        payload["ui"]["item_forms"][0]["popup_fields"].extend([
            {"key": "wake_detector_mode", "value": "mww_nww"},
            {"key": "wake_engine", "value": "off"},
        ])
        row["last_status"]["wake_engine"].update({
            "boundary": {"ready": True, "threshold": .75, "estimates": 2, "failures": 0, "last_score": .91, "last_offset_ms": -35},
            "room_verifier": {"ready": True, "enabled": True, "mode": "enforce", "profile_available": True,
                              "observed": 3, "would_reject": 1, "threshold": .72, "last_score": .9, "last_ms": 44},
            "verifier": {"pending": False, "completed": 4, "rejections": 1, "fail_open": 2},
        })
        item = self.refresh(payload, row)["ui"]["item_forms"][0]
        self.assertEqual(fields_in(item, "Wake Model")["Detector Mode"], "MWW only")
        self.assertEqual(fields_in(item, "Wake Model")["Source"], "Downloaded")
        self.assertEqual(fields_in(item, "Wake Boundary")["Last Offset"], "-35 ms")
        self.assertNotIn("Model", fields_in(item, "Wake Boundary"))
        self.assertEqual(fields_in(item, "On-device Verifier")["Status"], "Enforcing")
        self.assertEqual(fields_in(item, "On-device Verifier")["Checks"], "3")
        self.assertEqual(fields_in(item, "STT Wake Verification")["Continued Without a Result"], "2")

    def test_wake_verifier_form_uses_latest_on_device_counters(self):
        payload = cache()
        cached = {
            "group": "wake_verifier",
            "room_verifier": [{"selector": SELECTOR, "status": "Ready", "observed": 0}],
            "fields": [{"key": "wake_verifier_mode", "value": "off"}],
        }
        payload["ui"]["item_forms"].append(cached)
        row = client()
        row["last_status"]["wake_engine"]["room_verifier"] = {
            "mode": "enforce", "ready": True, "observed": 3, "would_reject": 1,
            "last_score": -1.1, "threshold": -1.628773, "last_ms": 321,
        }

        verifier = self.refresh(payload, row)["ui"]["item_forms"][-1]
        report = verifier["room_verifier"][0]
        self.assertEqual(report["status"], "Enforcing")
        self.assertEqual(report["mode"], "enforce")
        self.assertEqual(report["last_result"], "Accepted")
        self.assertEqual(report["observed"], 3)
        self.assertEqual(report["would_accept"], 2)
        self.assertEqual(report["would_reject"], 1)
        self.assertEqual(report["last_score"], -1.1)
        self.assertEqual(verifier["fields"], cached["fields"])
        self.assertEqual(cached["room_verifier"][0]["observed"], 0)

        row["last_status"]["wake_engine"]["room_verifier"].update(mode="off", ready=False)
        off_report = self.refresh(payload, row)["ui"]["item_forms"][-1]["room_verifier"][0]
        self.assertEqual(off_report["status"], "Off")
        self.assertEqual(off_report["mode"], "off")
        self.assertEqual(off_report["observed"], 3)
        self.assertEqual(off_report["would_accept"], 2)
        self.assertEqual(off_report["would_reject"], 1)
        self.assertIsNone(off_report["last_result"])
        self.assertIsNone(off_report["last_score"])
        self.assertIsNone(off_report["threshold"])
        self.assertIsNone(off_report["last_ms"])

    def test_poll_updates_ready_false_and_then_wifi_fallback(self):
        first = self.refresh(cache(), client())
        second = self.refresh(first, client(ready=False, interface="wifi"))
        item = second["ui"]["item_forms"][0]
        self.assertEqual(item["connection_transport"], "wifi")
        self.assertEqual(fields_in(item, "Diagnostics")["Wake Engine"], "microWakeWord · Not Ready")

    def test_ready_engine_does_not_turn_cache_success_note_into_an_error(self):
        row = client()
        row["last_status"]["wake_engine"]["last_error"] = "wake model cache loaded"
        item = self.refresh(cache(), row)["ui"]["item_forms"][0]
        self.assertEqual(fields_in(item, "Wake Model")["Status"], "Ready")

    def test_missing_first_status_is_unavailable_and_clears_old_transport(self):
        payload = self.refresh(cache(), client())
        row = client()
        row["last_status"] = {}
        result = self.refresh(payload, row)
        item = result["ui"]["item_forms"][0]
        self.assertEqual(fields_in(item, "Diagnostics")["Wake Engine"], "Not reported")
        self.assertEqual(item["connection_transport"], "unknown")
        self.assertEqual(fields_in(item, "Wake Boundary")["Status"], "Not reported")
        self.assertEqual(fields_in(item, "On-device Verifier")["Status"], "Not reported")
        self.assertEqual(fields_in(item, "Transport"), {})

    def test_disconnect_updates_card_badge_and_connection_count(self):
        result = self.refresh(cache(), client(connected=False))
        item = result["ui"]["item_forms"][0]
        self.assertFalse(item["connected"])
        self.assertEqual(item["connection_transport"], "offline")
        self.assertEqual(item["connection_note"], "Satellite is offline.")
        self.assertEqual(item["hero_badges"][0]["label"], "Offline")
        self.assertEqual(result["header_stats"][0]["value"], 0)

    def test_lightweight_synchronous_snapshot_skips_settings_io(self):
        row = {"hello": {"payload": {"board": "voice-pe"}}, "last_status": {"wake_engine": {"ready": True}}}
        with mock.patch.dict(native_satellite._clients, {SELECTOR: row}, clear=True), mock.patch.object(
            native_satellite, "_voice_snapshot", return_value={}
        ), mock.patch.object(native_satellite, "_live_settings_payload") as settings:
            snapshot = native_satellite.status_snapshot_sync(include_live_settings=False)
        settings.assert_not_called()
        self.assertTrue(snapshot["clients"][SELECTOR]["last_status"]["wake_engine"]["ready"])
        self.assertNotIn("live_settings", snapshot["clients"][SELECTOR])

    def test_real_cached_endpoint_applies_live_overlay_without_rebuilding_snapshot(self):
        path = Path(__file__).resolve().parents[1] / "tater/web/application.py"
        node = next(node for node in ast.parse(path.read_text()).body
                    if isinstance(node, ast.FunctionDef) and node.name == "get_voice_runtime_payload")
        node.decorator_list = []
        scheduler = mock.Mock()
        payload = cache()
        namespace = {"Any": Any, "Dict": Dict, "esphome_home_module": home,
                     "_esphome_platform_tab_spec": lambda: {},
                     "_voice_satellite_snapshot_load": lambda: (payload, {"age_seconds": 30}),
                     "VOICE_SATELLITE_SNAPSHOT_INTERVAL_SECONDS": 300,
                     "system_task_manager": scheduler}
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
        with mock.patch.object(native_satellite, "status_snapshot_sync", return_value={"clients": {SELECTOR: client()}}):
            result = namespace["get_voice_runtime_payload"]("satellites")
        self.assertEqual(fields_in(result["payload"]["ui"]["item_forms"][0], "Diagnostics")["Wake Engine"],
                         "microWakeWord · Ready")
        scheduler.request_run.assert_not_called()

        forms = payload["ui"]["item_forms"]
        forms.extend([
            {"id": "wake", "group": "wake_model_settings", "sections": [
                {"fields": [{"key": "wake_detector_mode", "value": "mww"}]},
            ]},
            {"id": "verify", "group": "wake_verifier", "sections": []},
            {"id": "settings", "group": "settings", "sections": []},
        ])
        original = copy.deepcopy(payload)
        fresh_wake = {"id": "wake", "group": "wake_model_settings", "sections": [
            {"fields": [{"key": "wake_detector_mode", "value": "mww_nww"}]},
        ]}
        fresh_verifier = {"id": "verify", "group": "wake_verifier", "room_verifier": [{"status": "Off"}]}
        fresh_voice = {"id": "settings", "group": "settings", "sections": [
            {"fields": [{"key": "VOICE_CONTINUED_CHAT_ENABLED", "value": False}]},
        ]}
        device_controls = ([{"key": "speaker_gain", "value": 1.25}], {"value": 72})
        namespace["_voice_satellite_snapshot_load"] = lambda: (payload, {"stale": True})
        row = {**client(), "device_name": "Renamed Voice PE", "room": "Office"}
        with (
            mock.patch.object(native_satellite, "status_snapshot_sync", return_value={"clients": {SELECTOR: row}}),
            mock.patch.object(home, "_shared_wake_model_settings_item_form", return_value=fresh_wake),
            mock.patch.object(home, "_wake_verifier_item_form", return_value=fresh_verifier),
            mock.patch.object(home.esphome_settings, "settings_item_form", return_value=fresh_voice),
            mock.patch.object(ui_helpers, "native_satellite_control_fields", return_value=device_controls),
            mock.patch.object(home.native_live_settings, "effective_settings_snapshot", return_value={"volume_percent": 72}),
            mock.patch.object(reply_playback, "build_reply_playback_options", side_effect=AssertionError("discovery ran")),
        ):
            result = namespace["get_voice_runtime_payload"]("satellites")["payload"]
        device, cached_other, wake, verifier, voice = result["ui"]["item_forms"]
        self.assertEqual(device["popup_fields"], device_controls[0])
        self.assertEqual(device["volume_control"], device_controls[1])
        self.assertEqual(fields_in(device, "Settings")["Volume"], "72%")
        self.assertEqual(device["fields"][0]["value"], "Renamed Voice PE")
        self.assertEqual((wake, verifier, voice), (fresh_wake, fresh_verifier, fresh_voice))
        self.assertEqual(cached_other, original["ui"]["item_forms"][1])
        self.assertEqual(payload, original)
        scheduler.request_run.assert_called_once_with("satellite_ui_snapshot", reason="satellites-stale")


if __name__ == "__main__":
    unittest.main()
