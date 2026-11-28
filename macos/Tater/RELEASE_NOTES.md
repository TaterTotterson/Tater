# Tater v3.0.13

## What's Changed

- **Shared satellite wake recordings:** Negotiate TWA1/TWA2/TWA3 recordings with compatible Atom, native ESP32-S3, Echo and Linux satellites. Run STT as soon as the configured verification range arrives, then relay optional trainer audio from bounded background chunks. Preserve explicit verification/trainer offsets, cancel stale recordings on reconnect, and retain legacy transport compatibility.
- **Original Atom Echo controls:** Add live per-device Wake word, Push-to-talk, and combined activation modes. Adopt firmware setup choices until an explicit controller preference is saved, and support the Atom's bounded 1.5-second verification/capture transport.
- **Paired phone settings:** Add person selection during phone pairing and explicit per-phone settings access. Expose supported room/satellite controls, model browsing/downloads, model-role settings and voice samples through scoped mobile APIs. Keep URLs, maintenance controls and private configuration out of the phone projections.
- **Reusable voice sample library:** Preserve uploads for response and announcement profiles instead of replacing the last sample. Preview, select and remove individual samples, retain their transcripts, and switch a recording and its transcript atomically. Normalize bounded phone uploads to a portable WAV and preserve existing configured recordings.
- **Better local model selection:** Inventory installed GGUF files across cached Hugging Face revisions, match MTP/DFlash/DSpark drafts to the selected model family, and reuse installed draft files. Keep draft and decision-only models out of ordinary chat/media choices, and avoid applying a draft to unrelated Vision or Hydra models.
- **Home controls and summaries:** Add RGB color and tunable-white controls where supported, clamp white temperature to each light's range, and refresh cached light color/state after successful actions. Add a cached Weather/Awareness home brief for Little Spud without exposing personal outlook, calendar data or provider logs.
- **Shared appearance and cleaner settings:** Save theme choices immediately across Tater and paired phones, retain error recovery, and refresh model/voice controls, settings navigation and the light-theme logo layout.

New wake streaming and Atom controls activate with compatible updated satellite firmware. Existing firmware retains its supported verification and capture paths.

**Full Changelog**: [v3.0.12...v3.0.13](https://github.com/TaterTotterson/Tater/compare/v3.0.12...v3.0.13)
