# Tater v3.0.20

## What's Changed

- **Integrations and rooms.** Connections open in their own settings view, and room devices open in a dedicated editor. Removing a room moves its devices to **Unassigned**.
- **People and accounts.** Refreshed the People directory and account settings, including linked sign-ins, passkeys, and recovery controls.
- **Models and intelligence.** Made base chat model settings clearer, labeled Tater Open WebUI explicitly, and kept advanced runtime settings visible. The model library shows compatible speculative-decoding models and downloads matching drafts alongside available vision companion files.
- **Voice and devices.** Reorganized voice settings, restored STT tuning sliders, and made global and per-satellite wake verification easier to find. Satellite settings group the device’s voice, playback, detection, and Bluetooth controls.
- **Satellite diagnostics.** Device Info shows the active wake engines and models, boundary and verifier details, and the difference between the latest reset and a saved crash dump.
- **Speaker Focus.** Tater can combine the wake clip and early command audio to identify an enrolled speaker. Confirmed speech can feed live transcription and end-of-speech detection, and Continued Chat remembers the confirmed speaker on the same satellite. Guests can still use the wake word. Unclear focused turns end quietly.
- **Connections, Privacy & access, and System.** Refreshed Spud Link pairing and Hub settings, application access, tool permissions, chat data, Redis storage, logs, and background tasks. Administrator-only tools lists installed tools.
- **Privacy and access controls.** Strengthened access checks for connected apps and portals, scoped Little Spud chat history, attachments, and notification media to their owner, and protected macOS logs with private file permissions.
- **Integration webhooks.** Installed, enabled integrations can declare which upload methods they accept and validate their own device credentials. Tater checks the declaration before loading the integration.
- **Ecowitt weather stations.** Uploads now go through the Ecowitt integration and preserve saved settings and readings. Use Ecowitt 1.0.1 or later and set your station’s Custom Server path to `/api/integrations/ecowitt/webhook`.
- **Terminal tasks.** Terminal receives the full request, uses native tool calls, and can work through tasks without a fixed step limit. It supports file edits, background jobs, interactive sessions, follow-up instructions, and verification after changes.
- **Terminal progress and SSH.** Chat can show task progress while staying open for new messages. Follow-ups can continue the same task, and remote commands use protected credentials with clearer authentication failures and completion reporting.
- **Chat routing.** Improved how Hydra handles planning timeouts, answers to clarification questions, and user corrections during multi-step tasks.
- **macOS and maintenance.** Restored standard Cut, Copy, Paste, and Select All keyboard shortcuts. Grouped Python runtime code by feature and kept compatibility imports for existing extensions.

[Full changelog](https://github.com/TaterTotterson/Tater/compare/v3.0.19...v3.0.20)
