# Tater v3.0.14

## What's Changed

- **Optional continuous Bluetooth scanning:** Add an off-by-default global satellite setting and per-satellite Use global / On / Off overrides. Updated firmware keeps forwarding BLE sensor advertisements while idle and pauses scanning during voice activity. Preserve manual discovery, GATT connections and bonds; room presence and movement tracking remain removed.
- **Original Atom Echo firmware updates:** Recognize the original M5Stack Atom Echo for native OTA and USB recovery. Select ESP32, its 4 MB layout and smaller application slots, enforce image size limits, and keep Atom EchoS3R separate.
- **Bluetooth status:** Show continuous listening in the satellite Bluetooth workspace and accept background advertisements only from opted-in, capable satellites. Restore the preference after reconnect without enabling older firmware's automatic scanning.

Install matching updated satellite firmware to use continuous scanning. It stays off until enabled and may affect voice response performance. Physical Bluetooth coverage, voice-latency and Atom OTA testing remain pending.

**Full Changelog**: [v3.0.13...v3.0.14](https://github.com/TaterTotterson/Tater/compare/v3.0.13...v3.0.14)
