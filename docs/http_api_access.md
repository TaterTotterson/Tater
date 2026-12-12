# HTTP API access

Tater's WebUI requires individual accounts linked to People. The first-run or
migration wizard creates the first administrator before private views load.
Administrator-only APIs check the linked Person's current permissions; member
accounts can use their own chat and account controls. See [local accounts](accounts.md).
Authentication-store failures deny access rather than allowing the request.
The API documentation and OpenAPI schema also require an administrator login.

Tater's own backend uses internal services for satellite playback and control.
Unused satellite HTTP control wrappers have been removed. The optional raw
satellite command API is off on upgrade and requires its own developer key
when enabled in Advanced settings. See [satellite access](native_satellite_access.md).

Some HTTP and WebSocket interfaces are required by external clients:

| Interface | Access |
| --- | --- |
| Satellite WebSocket | Paired satellite credentials; pairing has its own authorization flow |
| Satellite trainer uploads and linking | Trainer credentials or pairing codes |
| Satellite firmware, wake packages, photos and audio | Scoped opaque download identifiers; audio URLs have expiry where supported |
| Spud Link | Pairing codes or paired node tokens, with per-route roles and grants |
| OpenAI-compatible `/v1/*` | Explicitly enabled API plus API key, or an authorized paired Tater OpenWebUI client |
| Native mascot status | Launcher token; this exemption covers only the status route |
| Runtime/shared audio and media downloads | Scoped identifiers or short-lived session tokens |
| Siri/HomeKit and Xbox Portal APIs | Existing Portal API authentication settings and `X-Tater-Token` |
| Integration webhooks | Authentication declared and enforced by the enabled integration |
| Ecowitt weather upload | Ecowitt integration's station PASSKEY, when set |
| Music Core artwork | Administrator login or an authorized paired Little Spud Music credential |

Core and Portal gateways no longer grant anonymous access to arbitrary
extension routes. Unknown Core webhooks require administrator login. Portal calls
require a configured Portal token or administrator login, except for the specific
legacy client routes below. Checks happen before extension import/invocation.
Configured Portal credentials are enforced at the gateway as well as by the
Portal handler. Store errors and enabled authentication without a key deny
access.

## Compatibility exceptions

Set the Ecowitt station’s Custom Server path to `/api/integrations/ecowitt/webhook`.
Tater enables the integration on startup when it detects existing Ecowitt
settings or readings and no integration preference has been saved.

The generic upload route is `/api/integrations/{integration_id}/webhook`.
Only enabled, installed modules with a literal `INTEGRATION["webhook"]`
declaration of `{"auth": "integration", "methods": ["GET", "POST"]}` can
receive those methods without a WebUI session. The module's
`handle_integration_webhook` validates device credentials before saving data.
The router checks the declaration before importing the module.

Existing Siri and Xbox installations may have Portal API authentication off.
To avoid breaking them, tokenless access is preserved for these routes only:

- HomeKit: `POST /tater-homekit/v1/message`.
- Xbox: `GET /tater-xbmc/v1/health`, `/weather`, `/skin/latest`,
  `/skin/latest.zip`, `/bgvideo.avi`; `POST /tater-xbmc/v1/message`, `/tts.wav`.

These paths are served under `/api/portals/{portal_key}/api/`. Other paths,
including a Portal's API documentation, do not inherit the legacy exemption.
Xbox background video is a fixed public release asset and remains accessible
without a token even when Portal authentication is enabled, because the video
client does not send credentials.

The Ecowitt integration validates the station PASSKEY when configured. Its
GET and POST upload route is accessible without a WebUI session.

**An installation using tokenless Siri/Xbox controls or keyless Ecowitt uploads
still has those intentional anonymous interfaces.** These integrations are not
made private by setting a WebUI password. To authenticate them, enable Portal
API authentication and configure the key on both Tater and its client, or set
the Ecowitt passkey on both Tater and the weather station.
