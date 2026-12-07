# Tater v3.0.17

## What's Changed

- **Personal accounts linked to People.** Create administrator and member logins with personal chat history, passwords, compatible Apple/Google/Windows passkeys, recovery codes, and optional email recovery. Tater manages accounts locally.
- **People & accounts settings.** The Account button opens your account settings. Administrators can invite people, manage access, configure recovery email delivery, and view previous shared conversations. The settings navigation now opens the correct account section reliably.
- **Stronger access protection.** Management controls require the appropriate signed-in account, and authorization failures deny access. Sessions expire, sensitive changes require verification, and login and recovery attempts are throttled.
- **Private internal Redis.** Tater upgrades its managed Redis, generates a private login automatically, and uses an owner-only local socket with no TCP listener. Existing saved data and settings are preserved.
- **Safer satellite controls.** Built-in playback and control use internal services. Unused HTTP control routes are removed. The optional developer command API is off after updating and requires its own key when enabled. Paired satellites, Spud Link, and existing Portal connections retain their supported access.
- **Updated dependencies and download protections.** Coordinated Python and WebUI dependency updates include voice, image, video, PDF, and encryption components. Public downloads validate redirects and DNS destinations and enforce size limits.

### Updating to this release

- **Existing installations:** sign in with your previous WebUI password, then link the first administrator login to an existing Person or create a Person. Existing People and satellite settings are preserved. Previous shared chat history remains available to administrators separately from personal conversations.
- **New installations:** open Tater and create the first administrator account directly in your browser or the desktop app. Docker users do not need a setup code or access to the container shell.
- **Local password login works over HTTP.** Open Tater's local IP address as before; certificates and a reverse proxy are optional for password login. HTTP traffic is unencrypted, so use HTTPS or a secure VPN for access outside your trusted network. Passkeys require a trusted HTTPS hostname, with a localhost exception for browser testing. Email recovery requires configured outgoing mail and a verified email address; recovery codes work without email. See the [account setup guide](https://github.com/TaterTotterson/Tater/blob/v3.0.17/docs/accounts.md).
- Back up your data and private runtime before updating, and close the previous Tater version. Avoid running an older version against migrated account data. Terminal permissions and existing external Redis and Portal authentication settings are preserved. See the [Redis migration and backup guide](https://github.com/TaterTotterson/Tater/blob/v3.0.17/docs/redis-security.md).

**Full Changelog**: [v3.0.16...v3.0.17](https://github.com/TaterTotterson/Tater/compare/v3.0.16...v3.0.17)
