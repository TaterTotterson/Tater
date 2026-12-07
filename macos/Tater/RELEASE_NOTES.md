# Tater v3.0.17

## What's Changed

- **Personal accounts linked to People.** Administrator and member accounts have individual logins and personal chat history. Sign in with a password or a compatible Apple, Google, or Windows passkey.
- **People & accounts settings.** Manage your password, recovery email, recovery codes, and passkeys in Settings. Administrators can invite people, manage login access, and view previous shared conversations.
- **Stronger security.** Improved sign-in and session protection, a protected internal Redis connection, safer satellite controls, and stronger public-download checks.
- **Optional satellite developer API.** Advanced settings include an opt-in command API with a dedicated key.
- **Updated components.** Dependency updates cover voice, images, video, PDF handling, and the WebUI.

### Updating to this release

- **Upgrading:** if you have a WebUI password, use it to begin account setup. Create your administrator login and link it to an existing Person or create a Person. Existing People, satellite settings, and previous shared conversations are preserved.
- **New installations:** open Tater and create your first administrator account during setup.
- **Optional sign-in features:** passkeys require a trusted HTTPS address. Email recovery requires outgoing mail settings and a verified email address. See the [account setup guide](https://github.com/TaterTotterson/Tater/blob/main/docs/accounts.md).
- Back up your data and private runtime before updating, and close the previous Tater version. See the [Redis migration and backup guide](https://github.com/TaterTotterson/Tater/blob/main/docs/redis-security.md).

**Full Changelog**: [v3.0.16...v3.0.17](https://github.com/TaterTotterson/Tater/compare/v3.0.16...v3.0.17)
