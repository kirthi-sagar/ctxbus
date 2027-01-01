# Working on ctxbus

Run commands from the repository root. Read the README and the relevant crate tests before changing a contract. Keep six workspace members. The only shipping executable is `ctxbus`.

## Layout

| Directory | Responsibility |
|---|---|
| `crates/core/` | Room identity, canonical envelopes, ACLs, taint, ranking, changelogs and SQLite WAL. Store code lives in `src/store/` and schema changes in `migrations/`. |
| `crates/transport/` | Local sockets and pipes, Ed25519 identities, cluster CA, QUIC/TLS and HTTPS fallback. |
| `crates/coordinator/` | Single writer, scheduler, leases, outbox recovery, epoch fencing and embedded replication. |
| `crates/adapters/` | Manual imports, CLI hooks, MCP stdio tools and four-block context compiler. See the [agent skill](crates/adapters/skills/ctxbus/SKILL.md). |
| `crates/console/` | Embedded dashboard assets, SSE and POST handlers, alert batching and terminal UI. |
| `crates/cli/` | Command parsing, local home, daemon, diagnostics, demo and binary entry point. |
| `tests/invariants/` | Integration target and benchmark profiles registered in the CLI manifest. Reuse crate scenarios by path. |
| `docs/` | Security boundaries, architecture, test matrix, measurements and release evidence. |

## Verification

Use the pinned toolchain in rust-toolchain.toml. Install a C toolchain for bundled SQLite. Keep the lockfile in sync with intentional manifest changes.

```sh
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=3
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked --no-fail-fast
cargo test -p cli --test invariants --locked --no-fail-fast
cargo build --release --locked --bin ctxbus
cargo tree -p cli --edges features --locked
```

Local IPC and loopback TCP/UDP tests require socket permissions. Report blocked tests by name and repeat on a suitable host. Keep tests active. Do not use `#[ignore]`, `todo!` or `unimplemented!`. Use disposable CTXBUS_HOME directories for smoke tests. Never commit tokens, keys, live databases or build output.

## Invariants

- Keep workspace `unsafe_code = "deny"`. Confine any exception to a reviewed platform FFI boundary with a documented safety argument.
- Exclude WebSockets, OpenSSL libraries, native-TLS, AWS-LC and external CDNs. Preserve the embedded console's CSP hashes and authenticated POST checks.
- Scope all reads, routing and writes to the authenticated workspace. Apply room ACLs and visibility both at subscription and delivery. Manual mode accepts explicit imports only.
- Use `crates/core/src/canonical.rs` as the single source of truth for canonical bytes. Keep signing and verification consistent. Apply SecretScrubber before persistence and preserve external taint.
- Let ordinary tasks run to completion. Send retroactive changelogs after observed changes. Only signed, authorized, rate-limited amend or cancel requests can interrupt a running target at a safe checkpoint. Never interrupt a commit or automatically reverse completed effects.
- Preserve all concurrent versions in conflict_set. Require exact expected conflict IDs for CAS resolution. Keep automatic last-writer-wins restricted to opted-in ephemeral telemetry.
- Fence writes and dispatch with the coordinator epoch. Never hold a SQLite transaction across network I/O. Preserve IDs on retry and advance cursors only after durable apply.

## Limits

OpenRaft voters share one process. There is no cross-host Raft RPC. Sparse SQLite image replication costs grow with history. Virtual disks may rank as Unknown. Linux, macOS and Windows passed v0.4.0 CI. Benchmark figures cover one Linux host. Keep those qualifications in release notes until direct evidence changes them.

<!-- BEGIN:nextjs-agent-rules -->

## This is NOT the Next.js you know

This version has breaking changes — APIs, conventions, and file structure may all differ from your training data. Read the relevant guide in `node_modules/next/dist/docs/` (resolved from this file's directory; in monorepos the `next` package may not be visible from the repo root) before writing any code. Heed deprecation notices.

This block is written and re-added by `next dev` — verify at `node_modules/next/dist/server/lib/generate-agent-files.js`. Removing it from a diff only re-creates the uncommitted change; committing it with your work keeps the tree clean.

<!-- END:nextjs-agent-rules -->
