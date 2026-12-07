# Satellite Bluetooth discovery and proxy

Bluetooth stays off when unused unless continuous scanning is enabled. Open Settings → Satellites → Bluetooth, select
an updated satellite, and choose **Scan for devices**. Discovery lasts 15 seconds
in the UI, pauses during voice activity, and stops automatically. Stop ends
discovery without disconnecting a device already in use. An active connection,
such as Meshtastic, keeps Bluetooth enabled until that connection closes; the
radio powers down after a short idle delay. A saved bond alone does not enable it.

Native ESP32, Echo, ThirdReality, and supported Linux satellites share the same
GATT protocol. Firmware must advertise `ble_gatt` and `ble_on_demand`. Old firmware
must be updated to stop its previous automatic presence scanning. Linux hosts
need a BlueZ adapter and system D-Bus access; ThirdReality includes these in its
system image. The proxy is for BLE GATT peripherals, not Bluetooth speaker audio.
Continuous Bluetooth scanning is **off by default**. In Tater's global satellite
settings or the Home Assistant bridge's Voice Defaults, enable **Continuous
Bluetooth scanning** to receive ongoing BLE sensor broadcasts. Each capable
satellite can choose **Use global setting**, **On**, or **Off**. Scanning pauses
during voice activity. Turning it off preserves active GATT connections and
manual discovery. This does not restore Tater room presence or movement tracking;
HA integrations can consume the forwarded advertisements independently.


## WebUI access

Bluetooth controls require a configured WebUI password and a valid browser
session. The UI calls internal Bluetooth functions through these protected
routes. The former `/api/tater/satellite/v1/bluetooth` routes are removed; voice
API and developer keys do not bypass the browser login. See
[satellite access](native_satellite_access.md).

- `GET /api/settings/voice/bluetooth` returns connected scanners, recent
  discovery results, saved bond metadata, and scan status. It never starts a scan.
- `POST /api/settings/voice/bluetooth/scan` accepts `selector` (optional; blank
  scans through all capable connected satellites) and integer `duration_s` (5–60,
  default 15).
- `POST /api/settings/voice/bluetooth/stop` accepts optional `selector` and
  stops discovery on that satellite or all satellites with a discovery lease.
- `POST /api/settings/voice/bluetooth/pair` accepts `selector`, `address`, and
  the device's six ASCII digit `pin`. Discover the device through that satellite
  first. Pairing verifies an authenticated, encrypted bond and does not close a
  connection another consumer was already using.
- `POST /api/settings/voice/bluetooth/unpair` accepts `selector` and `address`.
  An offline or failed unpair retains the local bond record for a retry.

Discovery results stay in bounded memory and expire. Bond metadata is stored in
`~/.taterassistant/bluetooth_devices.json` with owner-only permissions. Override
this location with `TATER_BLUETOOTH_STATE_PATH`. PINs are never saved centrally;
the satellite retains its bond keys. Updating does not delete existing bonds or
Meshtastic transport settings.

## Native WebSocket protocol

Use an authenticated `ble.gatt` envelope with a uint32 `req` and `t` operation:

- `scan`: integer `duration_s` (5–60, default 15).
- `stop_scan`: end discovery while preserving active links.
- `slots`: read allocation/radio status without enabling Bluetooth.
- `connect`, `disconnect`, `pair`, `forget`, `services`, `read`, `write`: the
  existing Echo-compatible GATT contract, using `addr`, optional `addr_type`
  (0 public, 1 random), ATT `handle`, Base64 `value`, and `response` as applicable.

Replies use `ble.gatt.result` with `reply_to`, `req`, `ok`, and operation data or
`error`. `ble.gatt.event` carries `slots` (including `enabled`/`scanning`),
`notify`, and `disconnected` events. ESP32 supports one simultaneous link;
shared Linux/ThirdReality support two; Echo reports its backend's live limit.
Controller disconnection ends discovery and tears down that controller's links.

`ble.advertisements` batches contain raw hexadecimal AD `data` on Native/Echo.
BlueZ can instead supply decoded `name`, `service_uuids`, `manufacturer_data`
(company ID to hexadecimal bytes), and `service_data` (UUID to hexadecimal bytes),
plus `address`, `address_type`, and `rssi`. Controllers accept advertisements during an explicitly requested discovery
window or while continuous scanning is opted in.

## Continuous scanning settings

Capable firmware advertises `ble_continuous_scan: true` and
`ble_continuous_scan_version: 1`. Controllers send a boolean
`ble_continuous_scan` in the ordinary `settings` payload. False is the default;
old controllers and unsupported firmware keep on-demand behavior. Settings are
reapplied after reconnect; disconnect ends discovery and continuous listening.

Tater stores the global `ble_continuous_scan` default. Each device's
`ble_continuous_scan_mode` is `inherit`, `on`, or `off`; only the resolved boolean
is sent to firmware. The HA bridge uses the same settings and gates forwarding
on both the firmware capability and the resolved preference. Stop scan ends the
manual discovery window; use the setting to disable continuous listening.
