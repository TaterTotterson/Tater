# Private internal Redis

Tater's managed Redis uses a checksum-pinned Redis 6.2.24 executable. It stays
on the existing RDB/AOF format while incorporating the branch's security fixes.
The obsolete redislite executable is no longer bundled or installed. Native
macOS builds include Redis under `Native/redis`; command-line and container
setup build the same pinned official source and retain its license.

The default connection is an owner-only Unix socket, with no TCP listener.
Its directory is on the host's temporary filesystem rather than the data
volume, because external volumes may not enforce Unix ownership. Socket and
parent-directory permissions are 0700. Paths are kept short for macOS.
Redis's configuration, PID, port and log files also live inside the private
runtime directory. Database RDB/AOF files continue using the selected data
location; shared-volume permissions cannot expose or replace active server controls.

On first use Tater generates a unique Redis username and a 384-bit random
password for each data location. The default Redis user is disabled. The
credential file is stored under the private runtime's
`redis-private/<data-location-id>/credentials.json`, with directory permissions
0700 and file permissions 0600. Redis's configuration contains a password
hash, not the usable password. Credentials are never returned through the
WebUI, placed in process arguments, or included in normal logs.

Health checks, background AOF maintenance, shutdown, text/blob clients,
transactions, pub/sub and Lua locks use these credentials. Damaged credential
files fail closed rather than silently regenerating a password or allowing
anonymous access. Tater refuses to replace an active unidentified database
writer. A positively identified legacy Tater TCP instance is stopped safely
before the authenticated socket instance replays its existing AOF.

A deliberate `TATER_REDIS_USE_UNIX_SOCKET=false` override retains password
protection and loopback-only binding. External Redis settings remain separate;
Tater does not rotate an external administrator's credentials.

Back up the Redis data together with the runtime encryption key,
`redis_live_encryption.json`, and the `redis-private` directory. Close the old
Tater before upgrading. Do not run an older application against the upgraded
runtime or migrate data with two writers active.

These controls isolate Redis from unauthenticated local connections and other
OS users. Software running as the same OS user, including intentionally trusted
Terminal actions, can still read that user's private files. This is not
per-process isolation. WebUI authentication, Redis access control, and value
encryption protect different boundaries.

## Dependency and download protections

`requirements-security.txt` sets shared patched-version floors. Setup applies
these constraints to copied profile requirements and refreshes already
installed affected packages. Obsolete diskcache and redislite packages are
removed. The requirements fingerprint includes the security constraints so
future security updates trigger a runtime refresh.

The MoviePy compatibility wheel preserves the official 2.2.1 implementation
while allowing patched Pillow 13; see `vendor/wheels/common/README.md` for
provenance and the reproducible metadata patch. Voice/model dependencies are
updated together, including the matching TorchVision binary when installed.

Public-Internet download and webpage tools validate every redirect and DNS
answer. Connections use the validated numeric address while HTTPS verifies the
original hostname, closing the DNS rebinding gap. HTTPS redirects cannot
downgrade to HTTP. Download sizes are bounded while streaming, and failed
transfers cannot overwrite an existing destination. The default file limit is
256 MiB, adjustable by the host's `TATER_DOWNLOAD_MAX_BYTES` policy; a tool's
`max_bytes` can reduce that limit. Dedicated LAN integration clients keep their
separate network behavior.

Terminal's full-access and approval settings are intentionally unchanged.
