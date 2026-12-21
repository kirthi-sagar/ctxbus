# ctxbus adapters

This crate exposes a library for the terminal launcher. The executable and
console belong to M5. The [agent skill](skills/ctxbus/SKILL.md) describes the
tool protocol for an enrolled coding CLI.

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

Create one `context::Compiler` per session. Pass a validated active envelope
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
