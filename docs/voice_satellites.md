# Set up a voice satellite

[Choose firmware for your device](../README.md#tater-voice-satellites) · [Ethernet and PoE](#ethernet-and-poe-adapters) · [Atom Echo](#atom-echo-wake-collection) · [Wake recordings](#shared-satellite-wake-recordings) · [Displays](#satellite-displays)

A satellite is a microphone and speaker that lets you talk to Tater from another room. Some models can also show replies and media on a screen.

## Pair a satellite

1. Install the [firmware for your device](../README.md#tater-voice-satellites) and connect the satellite to your network.
2. In Tater, open **Settings → Voice & devices → Satellites** and choose **Add Satellite**.
3. Enter the pairing code on the satellite’s setup page. Once it connects, try asking for the time.

If the code expires, create a new one. See [pairing and management access](native_satellite_access.md) for help reconnecting.

## Ethernet and PoE adapters

On compatible devices, a powered USB Ethernet adapter can carry both data and power over one cable. The tested [UCTRONICS B0B9ZLVGJ4 (U6113)](https://www.amazon.com/dp/B0B9ZLVGJ4) supplies 5 V from a compatible PoE switch or injector. A power-only splitter won’t carry USB Ethernet data.

**SAT1, Voice PE, ReSpeaker XVF3800, and ESP32-S3-BOX-3**

1. Install Tater Native Firmware **0.7.0 or later**.
2. Use a **data-capable Micro-USB female to USB-C male converter**.
3. With the satellite powered off, connect the adapter to the ESP32 USB port. On ReSpeaker, use the XIAO port. The separate XMOS port handles USB audio.
4. Power on the satellite through the adapter.

**Amazon Echo**

The same adapter was tested on Biscuit, Checkers, Cronos, Crown, Athena, and Rook. Biscuit can draw power from it. The other devices keep their usual power supplies. See the [Echo adapter instructions](https://github.com/TaterTotterson/Tater-Echo-Firmware#usb-ethernet-adapters) for each model.

## Atom Echo wake collection

On an original M5Stack Atom Echo, open its satellite settings and choose **Wake word**, **Push-to-talk**, or **Wake word and push-to-talk**. Hold the button while speaking and release to send. Changes take effect immediately on that device.

Wake bundles use the matching boundary model automatically when one is included. Other bundles use wake detection alone.

With updated native firmware, you can collect wake words and near misses for training and use speech-to-text (STT) to verify a wake word. The Atom sends up to 1.5 seconds of recent audio. Tater forwards captures to your trainer and uses your selected STT engine for verification. The verification window stays at 1.5 seconds. The shared wait setting still applies. Older Atom firmware leaves these features off.

<details>
<summary>Firmware updates and USB recovery</summary>

The firmware catalog uses the original Atom Echo’s board-specific image for over-the-air updates (`atom_echo` or `atom-echo`). USB recovery selects ESP32 and the two smaller app slots for its 4 MB layout. Atom EchoS3R uses a different firmware family.

</details>

## Shared satellite wake recordings

On updated Voice PE, Satellite1, ReSpeaker XVF3800, and S3 Box devices, Tater can use one recording for both wake verification and training. It checks the wake word first and receives the rest of the training clip while the satellite is idle. Your existing capture and verification settings still apply.

<details>
<summary>Recording formats and older firmware</summary>

Echo and Linux satellites support wake audio streaming version 3 (`TWA3`). Separate offsets preserve the verification and training clips inside a longer recording, even when the models take longer to agree. Tater runs STT when the verification range arrives and relays the training clip after the idle-only END message.

Atom Echo keeps its 1.5-second limit. Tater still supports Atom/TWA1, native ESP32-S3/TWA2, and legacy TWV1. Older firmware keeps its previous verification and trainer upload behavior. Echo cancellation, Sendspin, and command boundaries remain on the satellite. Timing is automatic.

</details>

## Satellite displays

On supported Echo GPU screens, open **Display → Appearance & Photos → Conversation Text**. Choose **Smooth** for standard text or **Matrix** for cycling symbols as speech and replies appear.

This setting applies to the individual satellite. You can also change it on its touchscreen. The option appears only on devices that support it.
