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
| `1d93af7` | Apache-2.0, contributor notes, Windows lint fix, host evidence and main CI trigger |
| `f7561e5` | v0.2.0 two-way remote access, setup and release archives |
| `31b1017` | MCP discovery and structured results for both stdio lifecycles |
| `34b1b83` | Quorum readiness, Windows disk paths and serialized CI tests |
| `1a7e52a` | v0.2.1 workspace and skill versions |
| `894fc31` | Preserve same-epoch writer handles through temporary quorum gaps |
| `4cb8a17` | Align test deadlines with Raft recovery and report phase timings |
| `199d5e1` | Per-user installers with checksum verification |
| `47bf506` | Human-readable output, explicit JSON and first-run guidance |
| `350047d` | v0.2.2 setup retries and installer smoke tests |
| `980f283` | v0.3.0 advisory peer and room labels |
| `095c7b1` | Wait for supervisor shutdown before checking the final fence |
| `6b57903` | Background hubs and graceful stop |
| `de73a39` | Built-in updater with verified downloads and tag selection |
| `2affed8` | Short Unix socket paths, detached Windows handles and bounded waits |
| `a882306` | v0.3.1 release metadata |
| `5c9f6b1` | Lazy pairwise DMs, forward-only groups and session flow checks |
| `29245bc` | Channel-scoped compiler and MCP tools, audited outcome sharing |
| `597fc22` | [v0.4.0](https://github.com/kirthi-sagar/ctxbus/releases/tag/v0.4.0) thread identities, DM and group commands, console and outcome controls |

## Defects and regression evidence

- A loaded VM could exceed the 350 ms benchmark ceiling. The validator now allows up to one second while checking the score and workload. Archive rotation also used to reset the prior epoch to one. The second-segment regression test rejects a rehashed epoch rollback.
- Pausing QUIC could race socket teardown or reject fresh handshakes. The LAN suite exercises blocked UDP, cooldown, durable resume and deduplication after restoration.
- The scheduler and adapter suites test two loss scenarios. A late cancellation must preserve acknowledged external effects. A sibling update must leave an open tool pair intact. See cases 42 and 5.
- The M5 CA inherited a year-4096 expiry. M6 sets 3,652 days for new roots and verifies that reopening preserves the certificate.
- The Unix directory mode setter left an unused mutable binding on Windows. The mutable builder now exists only in the Unix block.
- During temporary quorum loss, a writer could retire permanently. Tests now check that readiness is withdrawn, minority dispatch stays fenced and the same epoch can recover. Shutdown tests wait for channel closure before checking the final fence.
- Long checkout paths exceeded the Unix socket limit. Daemon tests now use short temporary homes and bound subprocess waits. Windows background startup isolates child handles.

## v0.4.0 verification

The tag `v0.4.0` resolves to `597fc22`. The operator verified these results on instabox-gfg.

| Host run | Passed | Failed | Ignored |
|---|---:|---:|---:|
| Workspace | 263 | 0 | 0 |
| Standalone invariants | 108 | 0 | 0 |

The workspace includes the invariants target. Its scenarios overlap with crate tests. The operator also verified a live upgrade from v0.3.1 to v0.4.0 using `ctxbus update`.

- [CI run 51699240044](https://github.com/kirthi-sagar/ctxbus/actions/runs/51699240044) succeeded on ubuntu-latest, macos-latest and windows-latest.
- [Release ctxbus v0.4.0 run 51701573431](https://github.com/kirthi-sagar/ctxbus/actions/runs/51701573431) succeeded on ubuntu-latest, macos-latest and windows-latest. The publish job also succeeded.

## Measurements and limits

On instabox-gfg the idle daemon used 15,472 KiB and the web console added 608 KiB. Median local admission took 1,257 µs. QUIC delivered 738.57 sends/s and HTTPS delivered 650.42 sends/s. The release burst completed 500 requests at 316.14 messages/s. See [measurements and reproduction commands](benchmarks.md) for percentiles and workload boundaries.

The idle sample exceeds the 15 MB goal. Voters share a process and have no cross-host Raft RPC. Sparse image costs increase with history. Per-voter RSS cannot be isolated. Some virtual disks report Unknown. These benchmarks cover one Linux host. The three-OS CI runs verify builds and tests only.

Local VM timestamp counter (TSC) skew can trip OpenRaft debug assertions when a process moves between vCPUs. On this host, run the affected tests with `taskset -c 0`. There is no auto-wake relay for idle agent threads yet.
