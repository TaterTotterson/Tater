# Tater v3.0.15

## What's Changed

- **Pause after the wake word:** Keep listening when you pause before speaking a command. Start the initial no-speech wait at the wake/command boundary and keep the firmware's 80 ms safety margin from triggering command VAD. Preserve all command audio for STT, including immediate and short commands, without extending the normal end-of-speech delay.
- **STT wake-check warm-up and recovery:** Prime Voxtral Realtime and LFM3-Audio verification with a silent transcription before real checks. Reuse the warmed session and recover in the background after a timeout or connection error. Return fail-open promptly while a replacement warms, and prevent old results from entering later checks. Existing verification wait and threshold settings stay unchanged.
- **Wake word catalog:** Add a quick link to [Tater Wake Words](https://taterwakewords.com/) for browsing or requesting wake words.

No satellite firmware update is required for these controller changes. Wake-check latency still depends on the selected STT engine, clip length and available compute.

**Full Changelog**: [v3.0.14...v3.0.15](https://github.com/TaterTotterson/Tater/compare/v3.0.14...v3.0.15)
