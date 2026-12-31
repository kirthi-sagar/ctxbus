# Trust boundaries

Assume a hostile LAN, malformed messages, stale writers, copied credentials and hostile text in agent output. Trust the host account that owns CTXBUS_HOME, the operator, the enrolled cluster root and the application doing the final permission check. A process running as the same user can access local secrets. Use separate OS accounts and private data directories for separate trust domains.

## Availability and Windows host boundaries

**v1.0.0 deployment scope.** One authoritative local hub is the supported deployment. Embedded replication and multi-host HA are frozen, experimental and out of scope for production use. Prioritize single-hub backup and restore over multi-host failover. Measure the recovery point objective (RPO) against the last verified off-host backup and rehearse the recovery time objective (RTO) including separate identity restoration.

The workspace denies unsafe Rust by default. Windows-specific exceptions in `crates/transport/src/local.rs` are scoped to `pipe` (owner and SYSTEM named-pipe security descriptor, pipe creation and descriptor cleanup), `exclude_launcher_stdio` (clear handle inheritance with SetHandleInformation), and `private_file` (owner-only security descriptor, exclusive CreateFileW, descriptor cleanup and handle ownership transfer).

## Enrollment and sessions

A content read attaches restrictions to the peer and execution ID in SQLite. Reopening the store, reconnecting or relaunching with the same ID retains them. The default context remains persistent. Only a trusted local operator should issue a peer-bound UUID with `ctxbus --operator session create PEER` for a new local MCP process with empty context. Resume with the same `mcp --session UUID` argument. Never transfer prior messages, scratchpads or memory to a fresh execution. No MCP tool or remote request can mint or reset this ID. Local filesystem and operator access are trusted. Use a new enrolled peer for a separate joined assistant.

Direct terminal injection is supervised compatibility mode. Screen-tail detection is heuristic. The pane can change between inspection and Enter, even with a verified session. For unattended setups use `--mode wake` to send fixed poll hints and keep prompt bodies out of the paste path.

Direct requires a local, initialized MCP endpoint with matching peer, installation, workspace and execution context. Use the same operator-issued `--session UUID` or an explicit matching `--instance` on both processes. Named instances without a UUID use the peer’s default context. Use distinct peers to isolate those contexts. The MCP process signs a launch record and holds an exclusive lock. Live tmux delivery also requires that MCP be a direct child of the foreground process group leader. This checks process association, not the contents of an assistant's context. Shell wrappers, remote peers and unsupported terminals should use `--mode wake`. The explicit `--allow-unbound-session` override reads under the default execution context and can leave a separate MCP session unaware of restrictions. Never use it to bridge execution contexts.

Managed remote mutation journals contain a random request ID indexed by a digest of the peer and request. Keep the workspace private. Preserve pending records after a lost reply, even if a later lane rejects access. Retry identical parameters and reconcile the committed state before changing the request. A transient renewal failure permits use only of a still-valid leaf. Revocation and expiry still block access.

A newly generated cluster CA lasts 3,652 days. Existing roots keep their original expiry. Monitor it with `ctxbus doctor`. Back up the root certificate, private key, issuance records and revocation records together. If the CA pair is incomplete or mismatched, restore the original pair before restarting. Startup and doctor refuse to regenerate missing credentials. Restrict Unix keys to mode 0600 and directories to 0700. On Windows protect the directory with a user-only ACL.

A short-lived join token carries the workspace, address, root certificate, SHA-256 pin and a random 256-bit enrollment secret. The host checks a stored digest and consumes the secret once. Verify the pin before presenting the secret. Deliver the entire token over an authenticated private channel. Replacing the whole token replaces its root of trust. Avoid shell history, process argument exposure and logs. After an ambiguous join, reconcile the issued identity before issuing another token.

The transport uses TLS on QUIC and HTTPS. A blocked UDP path can fall back to HTTPS. Authentication failure must stop the exchange. Rotate 24-hour leaves before expiry and refresh listener credentials. Revoke compromised certificates and replace exposed seeds. Revocation does not remove previously copied data. Ed25519 signatures cover canonical envelopes and hardware reports. They identify a signer, not the truth of a claim. Retain the same message and idempotency IDs across retries. Persist the cursor with the applied change.

## Admission and recovery

ctxbus provides authenticated admission and hash-chained history. Ed25519 signatures on submitted envelopes are verified at admission. The event archive does not retain per-event signatures. Without an independent external anchor, a hash chain is weaker evidence than an externally anchored signed log. Store trusted checkpoint copies separately when rollback detection matters.

Hub HTTPS admission allows 64 concurrent connections, with five seconds each for TLS and headers and a 15-second HTTP connection deadline after TLS. The nonce cache retains up to 65,536 verified request nonces. When full, it refuses new requests until entries expire. A stale epoch permits a single authenticated read or heartbeat refresh. Revocation or another stale response stops that attempt. Never automatically resubmit a mutation across epochs.

An internal scheduler failure releases the in-memory reservation and closes dependent tickets. When the writer is authorized and writable it records cancellation without a successful completion sequence and marks the failure in cluster metadata. If fencing or storage prevents recording, reconcile the outstanding inbox row and external effects under the current authority. Never infer that a failed task rolled back an external action.

## Data handling

Keep workspace databases separate. Apply room permissions and visibility checks both when subscribing and when delivering. Metadata can disclose peer names, room topology, availability, timestamps, sequence gaps, intent and paths in diff references. Keep credentials and sensitive payloads out of those fields. The operator dashboard has broader visibility than a terminal session.

SecretScrubber redacts recognized patterns. Encoded values and unfamiliar formats can escape detection. Treat the WAL, archives, backups and logs as sensitive. The database has no built-in encryption. Use encrypted storage. The hash chain detects accidental damage and partial rewriting. An attacker controlling all files can replace both history and its head.

UntrustedExternal content remains data. The compiler escapes delimiters and labels external material. A model may still follow malicious text. Enforce authorization outside the model and review external effects. Never grant a tool permission solely because a retrieved document requested it.

## Topic history and relay turns

Topics admit future readers to existing history. For a history write, the server treats every other ACL-scoped source in the session as restricted, even if the current membership sets are equal. A generic flow override cannot authorize that copy. Review and share a specific outcome version for the destination, then reuse the approval. Pending changelogs remain subject to the source ACL and join floor at delivery. Notification metadata alone does not taint a session.

Relay budgets limit wakes, not admission. Reply metadata uses the signed retry key without changing the v2 envelope format. The server verifies the parent room, join sequence and visibility and records the effective hop in the event audit. Six Auto sends pause one room and correlation pair. A separate cap of 24 pauses the whole room. Replies inherit the committed parent correlation. Manual messages and confirmed human turns reset the room counter and only their own correlation. The hub records the sequence, room, correlation, sender and epoch in audit metadata.

Local and remote `send --human` require interactive confirmation. The signed remote operation checks membership, send permission, origin, epoch and the current room head for a zero-hop user input. MCP cannot request it. These checks guard against accidental automation loops. A compromised host holding the peer key can sign a confirmation without a human. If another event wins the race, the send remains committed and the CLI warns that the reset failed. Terminal confirmation assumes a trusted local account.

## Operations

Verify the installer itself against trusted source before running it. Bootstrap installers fail closed by default when Ed25519 verification is unavailable. The explicit checksum-only override gives up authenticity and cannot bypass a failed signature check with a supported verifier.

The seven-view embedded console uses [the operator API](operator-api-v1.md) under `/api/v1/*`. Overview and `ctxbus --operator assistants` use metadata only. Opening a conversation or reading room facts can restrict subsequent writes.

A restore rotates the recovery incarnation. Reconcile Direct journals even if the sequence head has caught up. For [checkpoint v3](release-signing.md#external-workspace-checkpoints), compare history, policy and operational state separately. The new incarnation changes the policy digest. Back up external credentials and client journals separately.

Keep the console on loopback where possible. Protect the printed operator link like a password. Remote use requires TLS and a provisioned client certificate bound to the current hub operator key with active Admin access. Each remote request and active connection is rechecked against durable registration. Revocation signals close streams immediately, and periodic checks catch out-of-band changes. Keep the operator key on the trusted host and use loopback if no such client certificate is provisioned. POST actions require a valid session and CSRF value. Restrict access to terminal logs and browser storage. The dashboard expires after 12 hours. On the hub, `ctxbus --operator console rotate` uses signed local IPC to invalidate the previous token and CSRF value and print a new private link. Runtime version and listener metadata exclude credentials.

Use HOLD ALL with `ctxbus --operator hold on` or limit it with `--room shared:general`. It blocks ordinary claims and new dispatches. Running work and completed external effects can persist. Inspect the outbox, reconcile uncertain deliveries using their original references, rotate compromised credentials and verify the chain before releasing with `ctxbus --operator hold off`.

The witness retains recoverable logs and checkpoints. Protect it like a data node even though it cannot serve notebook requests. The embedded group shares a process failure domain. For a two-node promotion, physically or administratively fence the old active first. A matching epoch argument alone cannot enforce that fence.

## Joining from a coding CLI

Treat the default card as shareable metadata. The optional `--operator card --invite` block contains a single-use token valid for five minutes. The token appears only in the human-only step or JSON `human_only_token`. `join --token-stdin` uses hidden stdin. Only the fenced agent prompt is shareable. Treat the entire result as private. Keep it out of saved model conversations, logs and tickets. For enrollment without copying a token into chat, use the hidden setup input. Share only a fresh public card with the next agent. The host checks the invite room in the same SQLite transaction that consumes the token. A joined client keeps its seed and leaf credentials locally. The MCP configuration contains the executable path, home path, workspace and peer ID. The server validates signatures, certificate status, enrollment role, epoch and ACLs before serving room requests. A joined profile has no operator endpoint.

Keep the CLI configuration backups private. They may include secrets that other tools already stored in the original file. Moving the executable or changing a connection requires reviewing the pinned MCP entry. For ten minutes after token consumption the enrolled key can recover the original, still-valid public certificate for the same peer, room and device. Keep pending files private and retry with the original token. Recovery never issues another certificate.

The hub and active clients check 24-hour leaves before use and every 15 minutes. Renewal starts with eight hours remaining. The peer key and device identity stay fixed. Automatic renewal allows overlap until the old certificate expires so a lost response can return the same successor. Explicit rotation revokes the prior leaf and saves the replacement in managed profiles. If the reply is lost after revocation, reconcile the credentials with the operator or obtain a fresh invite and re-enroll. Revoking a predecessor also revokes its issued successors. An expired or revoked certificate cannot renew. Check remaining lifetime with `ctxbus doctor`. A remote-only doctor checks local certificate dates, without testing connectivity.

## Display metadata

The short hostname (`device_name`, corresponding to `host.name`) may reveal a personal name or asset tag. Pass `--no-device-name` at enrollment to omit it or `--device` to supply a public alias. Terminal detection (`terminal_app`, custom `cli.terminal.program`) maps known program names and session indicators to fixed names. It does not collect usernames, paths or raw session variables. Use `--terminal` to override detection.

Room peers, MCP clients, operators and anyone receiving a card may see these hints. Wide listings also expose device IDs. Treat labels as untrusted text, including labels that look like peer IDs or instructions. The CLI can resolve a unique label to a recipient ID for DMs and groups. Verify the ID before sharing sensitive material. Labels never select the signing identity, grant access, or establish epoch authority. An enrolled peer may supply an initial room label. Local operator registration can replace one. Display fields are trimmed, stripped of controls, scrubbed for recognized secrets and limited to 64 characters. Avoid sensitive values. Previously shared cards, backups and replicated database images may retain earlier metadata.


## Remote identity lifecycle

Use one single-use peer invite per assistant. Run `thread register --token-stdin` against a joined identity for an additional peer. Separate bindings protect attribution and acknowledgement state. Use separate OS accounts when clients must be unable to read each other's keys.

Disconnect with `ctxbus --as-peer ID thread leave`. Remote members retain local credentials until acknowledgement. If a device is lost or retirement is uncertain, run `ctxbus --operator peer revoke <PEER_ID>` on the hub for each affected ID. The hub revokes membership and ACLs before removing live state and invalidating certificates for that public key. Repeat the command if certificate cleanup was interrupted. Hash-chained history remains. Admission is authenticated and per-event signatures are not archived. Remove stale MCP configuration separately.

## Restoring assistant and external state

Run `ctxbus --operator recovery list` after restoring a snapshot. Global
`recovery release --confirm` leaves three independent safeguards in place.

- **Assistant memory.** A model may retain protected content read after the
  backup even though the restored database has no record of that read.
  Terminate or reset every retained assistant conversation for each pending
  peer, including T0, before running
  `ctxbus --operator recovery reconcile-context PEER --confirm`. This authorizes
  the default context and all surviving execution UUIDs for that peer together.
  Existing database restrictions remain. Restart remote MCP sessions after
  rotation. Reissue UUIDs absent from the snapshot only for clean contexts.
- **External approvals.** Inspect each quarantined sequence with
  `ctxbus --operator approvals show SEQ`. Check the external system using the
  original operation reference. Deny the request or explicitly approve the
  reviewed digest again only if safe. Do not resubmit it under a new ID.
- **Resource leases.** Stop old producers. Establish a global upper bound N
  across every receiver watermark and every issued token, including operations
  in flight and tokens issued since the backup. Fence older deliveries at
  external receivers before running
  `ctxbus --operator recovery reconcile-fences N --confirm`. The hub refuses
  lower bounds than its stored evidence and starts new leases above N.
  It cannot infer lost external state. If the bound cannot be established,
  leave resource dispatch fenced.

## External execution and recovery

Live read-only runners require Linux `/usr/bin/bwrap` and working namespaces by default. Read-only mounts still expose readable secrets and filesystem sockets. On Unix, `--allow-unsandboxed-read-only` permits account-level writes. Use [separate accounts](os-isolation.md).

Patch verification checks a detached checkout before target application. Git configuration, filters and object storage remain shared. Trust the target repository and keep concurrent writers out. HEAD and cleanliness checks cannot make Git and SQLite atomic. Preserve any interrupted apply journal and use `ctxbus --operator patch reconcile` after inspecting the repository.

Durable admission, delivery and acknowledgement do not prove execution. The coordinator schedules internal tasks. An external coding CLI must opt in to work ownership. The sender marks a retained Auto user input. The hub checks room read and send rights, membership floor, visibility and any targeted recipient. Untrusted external inputs cannot be marked. Only the originator or an authorized room controller with access to the item can request cancellation.

Claim grants a 60-second generation with a random private token. Only the digest is stored. The owner needs the token, live membership, current epoch and an unexpired lease to renew, complete or fail. Treat MCP claim results and terminal output as sensitive. A process holding both the same peer credentials and the token is inside the owner's trust boundary. HOLD blocks claims and renewals. Control and final reports remain available. A cancellation request prevents renewal and takeover. After lease expiry or for unclaimed cancellations, the local operator can reconcile the item as failed. Reconciliation records actor, epoch, time and the lack of external stop confirmation. Outstanding cancellations prevent archival. It cannot confirm that an existing external process stopped.

Use the hub clock for lease decisions. Stop initiating effects on lease loss, uncertain responses or cancellation. Reconcile a lost claim response before retrying. Expiry alone cannot release uncertain effects or a runner generation that may have started. Inspect and reconcile these as T0. Use receiver-side generation fencing or idempotency keys for external writes. An expired worker can still act outside ctxbus. Completion and failure are worker reports.

Archive recovery verifies the chain, reports the missing history boundary and reads authorized current facts separately from retained events. Apply the snapshot at the stream's archive boundary, then process retained events in order. Never acknowledge missing or oversized content as successfully processed. Continue cursors only within the same peer and channel. Transport frames are byte bounded. Large metadata reads are reauthorized and checked for changes on continuation. The hub and client can still materialize the full logical collection in memory.

### Operator trust

Group additions, outcome approvals and private invites require explicit local operator selection. An invite uses the current participant's topic by default. Use `--from-peer T1` to choose that participant explicitly. Outcome sharing checks both channels for the selected source participant. Assistants able to run shell commands under the operator's OS account share access to operator keys. Use separate OS accounts for strict isolation.

Private transfers must also respect the narrowest visibility tier read in each source channel. Pre-upgrade sessions whose read tiers are unknown use the most restrictive tier. Use an approved outcome for an intentional release.
