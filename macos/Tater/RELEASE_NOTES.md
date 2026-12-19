# Tater v3.1.2

## What's Changed

- **Song playback on satellites.** Fixed a Sendspin error that could leave a finished ACE Music track in the gallery without playing it. When you ask a satellite to create a song, playback starts on that satellite after Tater finishes speaking, at your current volume.
- **Spoken updates when a song fails.** Tater now tells you whether it couldn’t create the song or saved it but couldn’t play it. You can still listen to saved tracks in the music gallery.
- **More reliable tool calls.** When a Core, Verba, or built-in tool needs a structured answer, Tater requires a native tool call on supported models. If the response is missing or invalid, Tater asks the model to correct it once. Regular chat still chooses when to use tools.
- **Clearer diagnostics.** New validation logs explain what went wrong, such as a missing field, without recording your prompt or the values the model returned.

Only Tater needs updating. You can keep your current satellite firmware.

[Full changelog](https://github.com/TaterTotterson/Tater/compare/v3.1.1...v3.1.2)
