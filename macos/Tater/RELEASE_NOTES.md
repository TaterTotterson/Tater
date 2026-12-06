# Tater v3.0.16

## What's Changed

- **On-device wake verification.** See each satellite's verifier status, accepted and rejected wakes, last score and timing. A bundle without a verifier reports **Off**.
- **Wake word setup.** Choose a built-in model, a catalog model, an uploaded model, or a JSON URL. The picker previews the available detectors, wake boundary and verifier before you save. Legacy microWakeWord manifests and current Trainer wake bundles are supported.
- **Live voice settings.** Wake Word is the first Voice tab. Saved satellite settings and verifier status refresh live in the app.
- **Speaker Focus (experimental).** With the local extractor installed and a voice enrolled, Tater can follow the selected speaker and end listening when they stop. Automatic mode can use the wake phrase to choose a voice when Best Match is enabled. Tater uses regular listening when the model, enrollment or a clear match is unavailable. See the [Speaker Focus setup](https://github.com/TaterTotterson/Tater/blob/main/docs/voice-identity-models.md#speaker-focus-experiment).

### Using the on-device verifier

- **Satellite firmware.** On-device wake verification runs on supported satellites with [Tater Native 0.9.0](https://github.com/TaterTotterson/Tater-Native-Firmware/releases/tag/native-0.9.0) or [Tater Echo 5.1.0](https://github.com/TaterTotterson/Tater-Echo-Firmware/releases/tag/v5.1.0). The firmware can check built-in Hey Tater or a compatible custom wake bundle after the wake detector triggers.
- **Train a custom verifier.** [WakeWord Trainer for Apple Silicon](https://github.com/TaterTotterson/microWakeWord-Trainer-AppleSilicon/releases/tag/v49.1) and [WakeWord Trainer for NVIDIA Docker](https://github.com/TaterTotterson/microWakeWord-Trainer-Nvidia-Docker/releases/tag/v49.2) can include a verifier profile and wake boundary in an English microWakeWord training bundle. Paste the bundle JSON URL from the Trainer, GitHub, or another reachable host.
- **Offloaded STT wake check.** Keep the existing check enabled until the satellite shows **Enforcing** under **On-device wake verification** in Tater or the Home Assistant bridge. You can then disable the offloaded check to run wake verification entirely on the satellite.

**Full Changelog**: [v3.0.15...v3.0.16](https://github.com/TaterTotterson/Tater/compare/v3.0.15...v3.0.16)
