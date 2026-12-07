# Satellite pairing and management access

## Pairing

In **Voice & devices → Satellites**, use **Add Satellite** and enter the code
on the satellite's setup page. A code normally lasts ten minutes.

Five different incorrect guesses expire the code. Reconnecting with the same
mistyped code counts once; spaces and hyphens in a six-digit code do not make it
a new guess. To recover after the code expires, create a fresh code and correct
the satellite's setup entry. Tater does not permanently ban the satellite's IP.

Failed guesses count against every pending pairing session because a rejected
connection cannot identify which code it was trying. Creating a new session
gives that code its own fresh limit.

After pairing, the satellite uses its saved device credential. Normal reconnects
do not consume pairing attempts. Interrupted first-time setup can still recover
the same credential during the short handoff retry window. An expired setup
code cannot be reused, and expiring a code does not revoke a saved device token.

## API access

Tater's own speech and media playback now call internal services on the
satellite runtime loop. They do not send HTTP requests back to Tater, and do
not require a voice API key or developer access.

The unused native control and status HTTP routes have been removed, including
`/status`, `/settings`, `/logs`, `/play`, `/play-group`, `/timers`, `/intercom`,
`/video`, and `/sat-chat` under `/api/tater/satellite/v1/`. Their normal UI and
voice features use internal functions. The legacy `/tater-ha/v1/voice/` routes,
display feed/events routes, and legacy health route have also been removed.
The old optional voice API authentication setting does not reopen these paths.

Satellite management in the WebUI requires an administrator account and a
valid browser session, including the older `/api/settings/esphome/` aliases.
The Bluetooth screen uses `/api/settings/voice/bluetooth` and its action routes,
which call the internal Bluetooth service. Neither a legacy voice API key nor
the developer key bypasses the browser login. If authentication storage is
unavailable, protected WebUI requests return 503 instead of allowing access.

Paired satellite connections still authenticate using their saved device
credentials. Downloads keep scoped URLs so firmware needs no changes: wake
packages use process-secret HMAC IDs, media uses expiring stream IDs, and
photos/snapshots use their opaque IDs. New firmware artifacts use full random
UUIDs. A download URL authorizes access only to its asset; it does not grant
satellite control. Trainer endpoints retain their pairing codes and tokens.

WebUI controls require an individual login. A new or upgrading installation
first completes the [administrator account setup](accounts.md). Existing paired satellites
continue operating without a browser session. Other required external
interfaces retain their own credentials and compatibility rules; see
[HTTP API access](http_api_access.md).

## Developer command API

`POST /api/tater/satellite/v1/command` is disabled by default. This security
update also closes it for existing installations: older API enable flags do
not opt in. Normal satellite connections, voice, playback, settings, and
firmware updates do not require this developer endpoint.

For development, sign in with an administrator account, open **Settings →
Advanced → Developer access**, generate and copy a developer key, enable
**Satellite command API**, and save. The key is separate from voice API and
OpenAI-compatible API keys. Requests must send it in `X-Tater-Token`; a browser
login or voice API key does not authorize raw commands. Only its SHA256 digest
is stored, and the saved key is never returned by the settings API.

The opt-in persists across restarts until disabled. Turn it off when finished;
disabling immediately rejects further HTTP commands, including those using
the saved key. Disabled requests return 404, missing/incorrect developer keys
return 401, and unavailable access settings return 503. Changing developer
access also fails closed if WebUI authentication cannot be checked.
