# ctxbus adapters

The CLI launches this adapter library for local and joined terminals. The [agent skill](skills/ctxbus/SKILL.md) describes the
tool protocol for an enrolled coding CLI.

## MCP over stdio in v1.0.0-rc.1

Run `ctxbus mcp` under the enrolled client. Both local and joined sessions
advertise the same sixteen tools. The server name is `ctxbus` and its version
comes from the workspace package version. Stdout carries JSON-RPC only.

- [2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle)
  uses `initialize`, the result's `serverInfo`, and `notifications/initialized`.
- [2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28/basic/lifecycle)
  uses per-request protocol version, client identity and capabilities in
  `params._meta`. The `server/discover` response provides `supportedVersions`
  and the identity in `_meta["io.modelcontextprotocol/serverInfo"]`.

Each tool publishes a title, hints and an object-rooted `outputSchema`.
On success, `structuredContent` contains the result object. Its canonical
JSON is also in `content[0].text`. Check `isError` before consuming a result.
Tool errors use a bounded message without internal diagnostics.

| Tool | Success fields |
|---|---|
| ctxbus_channels | channels array with channel, kind, label, member_count and unread_count |
| ctxbus_dm_open | channel for the caller and peer_id |
| ctxbus_group_create | committed, channel for the caller and members |
| ctxbus_submit | seq, message_id, correlation_id, client_op_id, delivery_mode, effect_class, attempt_state, display_block |
| ctxbus_work | work object with the requested listing or lease action result |
| ctxbus_journal | entries array of authorized delivery phases |
| ctxbus_send | message_id, correlation_id, event_id, seq, duplicate, state (accepted), display_block |
| ctxbus_publish | Compact receipt with committed, superseded, room_id, fact_key, version, seq and updated_by_seq |
| ctxbus_poll | through_seq, confidence, entries |
| ctxbus_peers | peers array with required id, room and state and optional cli_name, terminal_app, device_name, label and room_label |
| ctxbus_snapshot, ctxbus_conflicts | room_id, seq, facts |
| ctxbus_changelog | changes |
| ctxbus_subscribe | subscribed |
| ctxbus_resolve | fact containing the compact mutation receipt (or protected legacy result) |
| ctxbus_ack | acknowledged |

Treat all calls as scoped to the enrolled bus. Tool hints do not authorize
a call. Poll, peers, snapshot, conflicts and changelog are read-only.
Send can allocate a new message ID and must not be retried blindly.
Publication and resolution can replace data. Their compare-and-swap checks
reject a repeated successful write without another mutation. Duplicate
subscriptions do nothing. Acknowledgment can clear pending changes. Cursors
and receipts advance only for newer progress. A repeated cursor may return
`acknowledged: false` when nothing advanced.

MCP resources, prompts, SEP-2640 `skills/*` and Streamable HTTP are
intentionally deferred. The [Agent Skills](https://agentskills.io/specification)
file is installed locally by `ctxbus connect`. It grants no tool approvals.
Review and back up any older installed skill before replacing it. The
authenticated hub transport is separate from the MCP stdio interface.

## Channels and outcomes

Pass an optional canonical `channel` to send, poll, snapshot, publish, conflicts,
resolve, ack and changelog. Omission preserves home-room behavior and the
existing send destination syntax. Supply either `channel` or `to_room` on send.
Opening a DM returns the same pair each time. Creating a group always creates
a new channel. On `isError` with `structuredContent.error.code` equal to
`FlowDenied`, stop. Changing channels does not clear session read history.

Only a trusted host can call `Store::mark_shareable(auth, source, key, version, target)`.
Review the entire fact first. The operation audits the approval in the source
and returns its sequence. A participant can then use
`Store::reuse_outcome(auth, approval_seq, target)` through the host.
The destination receives the scrubbed key/value finding, version, author,
source sequence and approval event ID via poll. Changed versions require
fresh approval. External data cannot be approved. MCP exposes no override.

## Session ownership

The trusted launcher registers a terminal with `Terminal::register` or
attaches an existing identity with `Terminal::attach`. Keep the signing key
and coordinator writer in the trusted process. Never construct registration
claims from tool arguments. Each operation checks the current key, peer,
mode, room and tier, then uses that peer's permissions. Run one
`mcp::Server::stdio` per Auto terminal. Reserve stdout for JSON-RPC and
direct any tracing subscriber to stderr.

A Manual session accepts explicit imports with a caller-provided message ID
and correlation ID. Reuse them on retries. The adapter opens no clipboard,
watcher, subprocess or inbox worker. Auto tools and hooks reject Manual
sessions. A signed request queues work in the existing inbox. Tool completion
reports admission, separate from eventual worker execution.

Use `hook::Hook::completed` at a CLI turn boundary or `Hook::run` for a batch
command. The latter disconnects stdin and stderr, captures at most 1 MiB of
stdout and treats the result as external data. The launcher supplies routing
and any external effect reference. The hook never runs commands supplied by
a tool or follows embedded destinations. A terminal owner entering raw mode
passes its restoration callback to `raw_turn`. Drop the guard before draining
the ordered inbox. The batch wrapper does not change terminal settings.

## Context and recall

Create one `context::Compiler` per enrolled peer and session. The active
envelope’s destination selects a channel-specific checkpoint and scratchpad. Pass a validated active envelope
and a monotonic instant to `turn`. Call `open_call` and `close_call` around
tools. No new context is emitted while any call remains open. Use
`clear_scratch` after a task. Supply the client's token counter via
`with_tokenizer` or use the conservative UTF-8 byte budget. If mandatory
content cannot fit, compilation returns a budget error. The caller must
increase the budget or release completed scratch history. Never truncate a
pinned fact or an unresolved sibling list.

Checkpoints refresh after 25 authorized events or 60 seconds. Archive gaps
and removal of previously visible facts also invalidate cached content.
History search is literal, scoped to one authorized page. A direct match on
non-external content is supported, a token match or external match is related,
and an empty result is no_answer. These labels describe evidence in the
page. They do not establish factual truth. Inspect provenance and continue
paging as needed. Only acknowledge durably applied unfiltered progress.

## Verification

- Cases 5, 16, 17, 19 and 26 cover tool pairing, private context, checkpoint
  stability, overflow, conflicts and recall in context.rs and stdio.rs.
- Cases 9 and 11 cover split sessions, structured output, authorization and
  hostile data in split.rs, hooks.rs and context.rs.
- Cases 36 and 40 cover manual isolation and retry identity in hooks.rs and
  stdio.rs alongside the existing coordinator outbox recovery tests.

The stdio integration target uses its own test driver so a child process can
speak MCP without test-harness output on stdout. The Unix split-session test
needs permission to bind a local socket and loopback UDP/TCP. The shared WAL
fixture exercises standalone operation. It does not extend the embedded
[M3 replication group](../coordinator/README.md) to independent hosts or
change its sparse-image storage costs.

### Search and read tracking

With v0.9.4-compatible hubs, `ctxbus_poll` applies `query` and `correlation_id`
in the adapter after the hub records the authorized page as read. Even zero
matches can restrict later writes. Never acknowledge a filtered page.
See [operator API and provenance boundaries](../../docs/operator-api-v1.md).
