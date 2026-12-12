# Local accounts and People

Tater manages its own login accounts. A login account is linked to exactly one
Person by their stable Person ID. People who have no login account can continue
to be used by voice recognition and integrations. Creating a Person does not
create a login, and matching a name or email never claims an existing Person.
Administrator restrictions on privileged chat tools remain active even before
the first-admin wizard is completed; an empty People store does not grant
anonymous callers full tool access.

## First administrator

On an existing installation, sign in with the previous WebUI password to enter
the migration wizard. A WebUI session authenticated within 15 minutes can also enter that
wizard. It cannot use the new private APIs. Select an existing Person or create
a Person, then choose a username and a new personal password.
Stop the previous Tater version before running the update against the same
data directory. Older versions do not understand individual account access;
do not run them alongside the new version or downgrade against migrated data.

On a new installation, the first-admin wizard is mandatory. Open Tater in its
desktop app or from another device on your network and create the administrator
account directly.
Password setup and login work over HTTP on your local network. HTTP traffic is
not encrypted; use HTTPS or a secure VPN when accessing Tater outside your home.

The account and its Person's admin flag are committed together. Setup can
succeed only once, including with simultaneous requests. Successful migration
removes the previous shared password and sessions. Existing satellites and
independently authenticated integrations continue running during setup.

Tater prevents disabling the last active administrator account, demoting its
Person, or deleting its Person. Disable an account before deleting the linked
Person. People remains the source of administrator permissions.

## Passwords, sessions, and permissions

Passwords are 15–128 characters and use Argon2id through `pwdlib`. Login and
recovery attempts are throttled. Password hashing has a concurrency limit to
protect the memory used by voice services.

Browser sessions use random, HttpOnly, SameSite cookies. Cookies issued over
HTTPS also use Secure. Sessions expire after seven days at the latest, or
after 24 hours without activity. Password changes, account disabling, recovery,
and "Sign out other devices" revoke earlier sessions on the server. Security
changes require a recent sign-in or the current password. Browser mutations
require a session-bound CSRF proof, and cross-origin requests are rejected.

Administrator accounts can use settings, People, devices, integrations,
runtime controls, Terminal, and API documentation. Members can use their own
chat and account controls. The server enforces this boundary independently
of which controls are visible. Authenticated account identity also controls
the People admin gate for chat tools; tool arguments cannot replace it.

New WebUI history, model context, files, speed statistics, background chat jobs,
and job event streams belong to the signed-in Person. A posted display name,
Person ID, session ID, or another user's file/job identifier cannot override
ownership. The prior shared history is preserved separately and can be viewed
by administrators through **People & accounts → Login accounts → Previous shared conversations**. It is
not silently assigned to the first account or included in new model context.

## Paired apps and legacy portals

Spud Link discovery shows the server mode. The paired-device list and
connection details are available to administrators in **Settings → Connections**.
New Little Spud conversations and files belong to the paired device credential.
Existing pairings still work. History stored under the old shared labels remains
in storage and is excluded from new conversations because those labels do not
establish ownership. After pairing, change the linked Person from **People &
accounts** in Tater.

Siri shortcuts and Xbox clients need their Portal API key for chat. Xbox also
uses that key for voice synthesis and weather. Send the configured key in
`X-Tater-Token`. Shared Portal credentials grant access to their own service
conversations and standard tools. Administrator tools require a verified
administrator identity.

## Account controls and invitations

The **Account** button opens **Settings → People & accounts → Your account**.
Change your password and recovery email, manage passkeys and recovery codes,
or sign out here. Members see only their own account settings.

Administrators use **People & accounts → Login accounts** to invite people,
manage login access, configure the sign-in address and outgoing mail, or view
previous shared conversations. **People** remains the directory for names,
administrator status, linked identities, and recognition profiles. Its
**Login accounts** button opens account management directly.

Administrators invite a Person by choosing a unique username and optionally an
email. A new Person starts as a member. Linking an existing Person retains
their current People permissions, which are shown in the selector. Invitations
expire in 24 hours and work only once. Share the private activation link with
that person, or use configured mail delivery. The recipient chooses their own
password and receives recovery codes. Email addresses still need verification
before they can be used for recovery.
For an expired or lost pending invitation, use **Replace invitation**. The new
link immediately invalidates previous activation links for that account.

## HTTPS and passkeys

Password login, first-admin migration, invitations, and recovery codes work at
a local HTTP address such as `http://10.4.20.20:8501`, without certificates or a
reverse proxy. Authentication, administrator permissions, request-origin checks,
and CSRF protection still apply. HTTP does not encrypt passwords or session
traffic, so use it only on a trusted network or through a secure VPN.

The **Tater public URL** in account delivery settings is the address used in
invitation and recovery emails. It can be a local HTTP address for people on
that network, or an HTTPS address for secure access.

For passkeys, configure a stable, trusted HTTPS hostname such as
`https://tater.example.com`. A trusted HTTPS reverse proxy can forward to Tater
while preserving the host and HTTPS scheme. Trust forwarded headers only from
that proxy. Tater does not obtain a certificate or expose a public port
automatically. The hostname can resolve only on your network; public Internet
exposure is not required. Browser development may use `http://localhost`; an
ordinary HTTP LAN address or a numeric IP is not a passkey relying-party hostname.

Open the public URL in a compatible browser to add a passkey. Tater uses Duo's
`webauthn` library to verify the challenge, signature, relying-party ID, origin,
user handle, and user verification. Challenges expire in five minutes and
are consumed once. Tater stores public keys, not a device's private key or
biometric information. Compatible Apple, Google, Windows, and other passkey
providers can be used without federated Apple/Google login accounts.

For login from the Mac app's loopback view, **Sign in with a passkey** starts a
browser handoff when the public URL differs. Open the displayed browser link,
approve with your passkey, and return to the desktop window. Only the local
window that started the request has its secret polling proof. A completed
handoff is single-use, expires after ten minutes, and is invalidated by an
intervening credential revocation. It does not use an arbitrary redirect URL
or put a browser session credential in a link.

## Email and account recovery

Configure the SMTP host, port, username, password, sender, and Tater public URL.
SMTP uses STARTTLS or SSL/TLS with certificate verification. The saved mail
password is write-only through the API and remains in encrypted Redis.

Set and verify an account's email using **Send verification email**. Only a
verified email can receive a password recovery link. Recovery responses do not
reveal whether an account exists. Tokens expire after 30 minutes, are stored
under a digest, and are consumed once. Tokens are put in URL fragments and
removed from the browser address bar after the page reads them. They are not
sent in HTTP query strings or logged by Tater.

Recovery codes are available without SMTP or an Internet connection. Save the
initial ten codes somewhere private; only their hashes are stored. Generating
new codes invalidates the old set. Account recovery changes the password and
revokes all sessions, passkeys, and recovery codes. Sign in normally afterward
to register new passkeys and generate new codes. Losing all credentials and
recovery methods does not enable anonymous admin takeover or an automatic
password reset through the developer API.

## Validation

Install the selected runtime requirements plus `requirements-test.txt`, then
run `python -m unittest scripts.test_local_accounts`. These tests use isolated
Redis fixtures and real Argon2/WebAuthn verification, including signed P-256
credentials. SMTP is mocked: testing actual delivery requires configuring a
mail service. Browser compatibility and a real device's passkey prompt still
need checking at the installation's final HTTPS hostname.
