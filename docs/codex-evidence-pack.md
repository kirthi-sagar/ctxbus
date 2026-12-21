# ctxbus development evidence

## Eight stages

1. **Understand.** The problem was losing context across terminal tabs and machines. The revised scope kept six Rust crates and removed organization simulation. The [room diagram](architecture.svg) shows the default isolation boundary.
2. **Plan.** Separate workspace sequence, Raft log index and coordinator epoch. Require an external fence for manual two-node promotion. Keep the witness recoverable. Retain all offline siblings until an exact CAS.
3. **Build.** Implement the store first, then authenticated links, scheduling, adapters, operator interfaces and integration checks. The commit trail below gives the review order.
4. **Test.** Exercise real SQLite files, process IPC, signed controls, a 500-message burst and 200 deterministic fault schedules. See the [case matrix](edge-cases.md).
5. **Debug.** Reproduce failures with focused tests. The fixes below distinguish timing, persistence, platform and certificate issues.
6. **Review.** Inspect the resolved feature tree, check workspace isolation and signed control paths, and compare measured memory with the idle goal. Review [security boundaries](security.md) before deployment.
7. **Ship.** Build the locked release executable. Capture host measurements separately from sandbox runs. Record the license in the root and all six manifests.
8. **Automate.** The [CI workflow](../.github/workflows/ci.yml) runs formatting, Clippy, workspace tests and release builds on Linux, macOS and Windows for main pushes, pull requests and manual dispatch.

## Session and reasoning discipline

Use a fresh Codex session per milestone. Start from the approved parent, read [AGENTS.md](../AGENTS.md) and inspect the failing scenario before editing. Use high reasoning effort for architecture, invariants, race interleavings and recovery. Use routine effort for mechanical manifest edits and command execution. Git records changes and test sources. It cannot verify the historical model, effort settings or session boundaries.

## Commit trail

| Revision | Review focus |
|---|---|
| `df89aec` | M1 core engine and SQLite WAL |
| `d12eb46` | CPU benchmark jitter and epoch continuity across archives |
| `fbe60bc` | M2 IPC, CA enrollment and encrypted network lanes |
| `0058e9b` | Signed IPC framing and durable delivery tests without socket binding |
| `2a36a53` | QUIC pause and handshake race fix |
| `eea5550` | M3 embedded voting group, writer fencing and causal scheduler |
| `5300439` | M4 manual and hook adapters, MCP and context compiler |
| `a395c86` | M5 CLI, dashboard and TUI |
| `71f4e6b` | M6 integration suite, release profiles and CA lifetime |
| This commit, direct child of `71f4e6b` | Apache-2.0, contributor notes, Windows lint fix, host evidence and main CI trigger |

Resolve the final row with `git log -1 --diff-filter=A --format=%H -- docs/codex-evidence-pack.md`.

## Defects and regression evidence

- A loaded VM could exceed the 350 ms benchmark ceiling. The validator now allows up to one second while checking the score and workload. Archive rotation also used to reset the prior epoch to one. The second-segment regression test rejects a rehashed epoch rollback.
- Pausing QUIC could race socket teardown or reject fresh handshakes. The LAN suite exercises blocked UDP, cooldown, durable resume and deduplication after restoration.
- The scheduler and adapter suites test two loss scenarios. A late cancellation must preserve acknowledged external effects. A sibling update must leave an open tool pair intact. See cases 42 and 5.
- The M5 CA inherited a year-4096 expiry. M6 sets 3,652 days for new roots and verifies that reopening preserves the certificate.
- The Unix directory mode setter left an unused mutable binding on Windows. The mutable builder now exists only in the Unix block. Native Windows verification remains pending.

## Results and limits

The operator reported **199 passed, 0 failed, 0 ignored** for the live Linux workspace, including the custom stdio driver. The integration target repeats crate scenarios. The fault sweep passed **200/200** schedules. Earlier restricted runs returned EPERM on IPC and loopback sockets.

On instabox-gfg the idle daemon used 15,472 KiB and the web console added 608 KiB. Median local admission took 1,257 µs. QUIC delivered 738.57 sends/s and HTTPS delivered 650.42 sends/s. The release burst completed 500 requests at 316.14 messages/s. See [measurements and reproduction commands](benchmarks.md) for percentiles and workload boundaries.

The idle sample exceeds the 15 MB goal. Voters share a process and have no cross-host Raft RPC. Sparse image costs increase with history. Per-voter RSS cannot be isolated. Some virtual disks report Unknown. Live macOS and Windows results remain unverified.
