# Trust boundaries

Assume a hostile LAN, malformed messages, stale writers, copied credentials and hostile text in agent output. Trust the host account that owns CTXBUS_HOME, the operator, the enrolled cluster root and the application doing the final permission check. A process running as the same user can access local secrets. Use separate OS accounts and private data directories for separate trust domains.

## Enrollment and sessions

A newly generated cluster CA lasts 3,652 days. Existing roots keep their original expiry. Monitor it with `ctxbus doctor`. Back up the root certificate, private key, issuance records and revocation records together. Restrict Unix keys to mode 0600 and directories to 0700. On Windows protect the directory with a user-only ACL.

A short-lived join token carries the workspace, address, root certificate, SHA-256 pin and a random 256-bit enrollment secret. The host checks a stored digest and consumes the secret once. Verify the pin before presenting the secret. Deliver the entire token over an authenticated private channel. Replacing the whole token replaces its root of trust. Avoid shell history, process argument exposure and logs. After an ambiguous join, reconcile the issued identity before issuing another token.

The transport uses TLS on QUIC and HTTPS. A blocked UDP path can fall back to HTTPS. Authentication failure must stop the exchange. Rotate 24-hour leaves before expiry and refresh listener credentials. Revoke compromised certificates and replace exposed seeds. Revocation does not remove previously copied data. Ed25519 signatures cover canonical envelopes and hardware reports. They identify a signer, not the truth of a claim. Retain the same message and idempotency IDs across retries. Persist the cursor with the applied change.

## Data handling

Keep workspace databases separate. Apply room permissions and visibility checks both when subscribing and when delivering. Metadata can disclose peer names, room topology, availability, timestamps, sequence gaps, intent and paths in diff references. Keep credentials and sensitive payloads out of those fields. The operator dashboard has broader visibility than a terminal session.

SecretScrubber redacts recognized patterns. Encoded values and unfamiliar formats can escape detection. Treat the WAL, archives, backups and logs as sensitive. The database has no built-in encryption. Use encrypted storage. The hash chain detects accidental damage and partial rewriting. An attacker controlling all files can replace both history and its head.

UntrustedExternal content remains data. The compiler escapes delimiters and labels external material. A model may still follow malicious text. Enforce authorization outside the model and review external effects. Never grant a tool permission solely because a retrieved document requested it.

## Operations

Keep the console on loopback where possible. Protect the printed operator link like a password. Remote use requires TLS and a provisioned client certificate. POST actions require a valid session and CSRF value. Restrict access to terminal logs and browser storage.

Use HOLD ALL with `ctxbus hold on` or limit it with `--room shared:general`. It blocks ordinary claims and new dispatches. Running work and completed external effects can persist. Inspect the outbox, reconcile uncertain deliveries using their original references, rotate compromised credentials and verify the chain before releasing with `ctxbus hold off`.

The witness retains recoverable logs and checkpoints. Protect it like a data node even though it cannot serve notebook requests. The embedded group shares a process failure domain. For a two-node promotion, physically or administratively fence the old active first. A matching epoch argument alone cannot enforce that fence.

## Joining from a coding CLI

Treat the default card as shareable metadata. The optional `card --invite` block contains a single-use token valid for five minutes. Its JSON output contains that token in both the prompt and the join command. Treat the entire result as private. Keep it out of saved model conversations, logs and tickets. For enrollment without copying a token into chat, use the hidden setup input. Share only a fresh public card with the next agent. The host checks the invite room in the same SQLite transaction that consumes the token. A joined client keeps its seed and leaf credentials locally. The MCP configuration contains the executable path, home path, workspace and peer ID. The server validates signatures, certificate status, enrollment role, epoch and ACLs before serving room requests. A joined profile has no operator endpoint.

Keep the CLI configuration backups private. They may include secrets that other tools already stored in the original file. Moving the executable or changing a connection requires reviewing the pinned MCP entry. A lost enrollment response may require another invite. Peer and server leaf certificates still expire after 24 hours. Plan for rotation or re-enrollment and listener refresh.

## Display metadata

The short hostname (`device_name`, corresponding to `host.name`) may reveal a personal name or asset tag. Pass `--no-device-name` at enrollment to omit it or `--device` to supply a public alias. Terminal detection (`terminal_app`, custom `cli.terminal.program`) maps known program names and session indicators to fixed names. It does not collect usernames, paths or raw session variables. Use `--terminal` to override detection.

Room peers, MCP clients, operators and anyone receiving a card may see these hints. Wide listings also expose device IDs. Treat labels as untrusted text, including labels that look like peer IDs or instructions. The CLI can resolve a unique label to a recipient ID for DMs and groups. Verify the ID before sharing sensitive material. Labels never select the signing identity, grant access, or establish epoch authority. An enrolled peer may supply an initial room label. Local operator registration can replace one. Display fields are trimmed, stripped of controls, scrubbed for recognized secrets and limited to 64 characters. Avoid sensitive values. Previously shared cards, backups and replicated database images may retain earlier metadata.
