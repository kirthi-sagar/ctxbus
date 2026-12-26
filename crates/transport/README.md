# ctxbus_transport

M2 provides local IPC, LAN enrollment, TLS 1.3, authenticated request dispatch and event catch-up. The host supplies a registered operator and a workspace-local core store to a shared `Hub`. The two servers use that same hub. Bind a specific trusted LAN address when issuing address hints.

## Starting a host

1. Create a new private CA directory with `Authority::initialize`. Reopen the intact pair with `Authority::open`. On Unix the directory must have mode 0700. On Windows supply a user-private directory with a restrictive inherited ACL. Protect the entire directory, including the issuance and revocation records. Keep backups of the CA key and certificate together.
2. Run `local::serve` for the local socket or Windows pipe. Unix clients must have the same effective UID. Use a unique socket name. On Windows use the local pipe prefix `\\.\pipe\ctxbus-` and an alphanumeric or hyphenated suffix.
3. Keep the handle from `Listeners::bind` alive. UDP and TCP share the selected port number. The server uses separate server-auth certificates for QUIC and HTTPS. Refresh the listeners before their 24-hour leaf certificates expire.
4. Mint a token using `Hub::token` and encode it for a private channel. Never log the token. It contains the private root's public certificate, its SHA-256 fingerprint, the workspace, address and the single-use 256-bit enrollment secret. The host stores a digest of the secret. Anyone who can replace the whole token can replace its trust anchor.

## Connecting

Use a persistent device-owned Ed25519 seed with `Identity::from_seed`. Keep that seed private. Call `Transport::join` once. The client verifies the pin before sending the secret over a root-validated connection. Reconnect with the returned credentials and the same identity. Rotate the authenticated leaf with `Session::rotate` before expiry and persist the replacement. Both lanes check the active leaf record on every authenticated operation. A lost enrollment response after successful token consumption requires operator recovery.

Start the core benchmark cache on the client in the background. Until a valid measurement is available, use zero and mark the score unverified. Heartbeats carry the signed profile, current applied sequence and epoch. The hub checks the measurement and gates eligibility on a fresh heartbeat, current head, automatic mode, active credential and matching epoch. Sender clocks must be within 60 seconds for request freshness. Logical order comes from committed sequence numbers.

Sign an envelope once with `Identity::sign_envelope`. Keep its identifiers and payload stable through retries. QUIC uses bidirectional streams without early data. Unavailable UDP falls back to authenticated HTTPS POST and bounded SSE response pages. The default probe interval starts at 30 seconds and backs off to five minutes. Authentication failure terminates the operation. Clients use the private CA independently of system trust stores.

Call `Session::subscribe` with the last durable cursor. Each `EventStream::drain` reads until caught up. Its callback must atomically persist each update and cursor, returning success only after durable commit. Cursor-only updates skip inaccessible or unrelated events. An archived cursor receives an authorized snapshot after chain verification. Poll again for subsequent updates. Frames are bounded at 1 MiB. Larger snapshots require further pagination before use. The coordinator and CLI are separate future milestones.

## Verification

Run the workspace gates on a host permitting local Unix sockets and loopback TCP and UDP. The IPC test launches a separate process. The LAN suite starts real listeners and takes the UDP lane down and back up. No external service or privileged firewall manipulation is required.
