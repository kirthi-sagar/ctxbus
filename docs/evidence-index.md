# ctxbus evidence index

## Shipped release references

These are local Git tags and their peeled commit IDs. Scope summarizes the source changes since each preceding release, starting from v0.9.0. Reproduce with `git rev-parse TAG^{commit}` and `git log PREVIOUS..TAG`. These references establish source history only. They do not attest to CI results, downloaded assets or successful deployment.

| Tag | Commit | Selected scope |
| --- | --- | --- |
| v0.9.1 | `6aef8653e7b4dc666c024404d254fe5b19a16a37` | Operational checkpoint coverage, draft-before-sign workflow, bootstrap signature verification and update schema checks |
| v0.9.2 | `1b8b81fbcdf0c69cd07f7d432c2681e95d41a09f` | Expired runner fencing, execution mode restrictions, finish receipts, patch reconciliation and approval read checks |
| v0.9.3 | `e267753c91e7cf470114f0ed1c21a8a66dc25452` | Recovery incarnation, split checkpoint v3, archive planning, recovery inventory, oversized paging and receipt-backed cursors |
| v0.9.4 | `06fd4bb58a7de10bdb2d9f8d5148ff7d0b3c187d` | Linux read-only runner boundary, dashboard authorization, fail-closed installer defaults, adaptive retention and opt-in manifest v2 |
| v0.9.5 | `dddb3a59429e2fa0accc3d3c945c925eceff7879` | Metadata-only overview, [operator API v1](operator-api-v1.md), invalidation stream, activity pagination and bounded context projection |
| v0.9.6 | `7c77d9e6baa5d149081de83f1f5fbc3d93d80a72` | Seven embedded console views, live API integration and the read-only `ctxbus --operator assistants` directory |
| v0.9.7 | `04f2bf13730f4f3abb8d57751078831f5879e9ae` | Isolated Git patch verification, Windows worktree drive paths and frozen experimental HA scope |
| v0.9.8 | `8e20c0a48ec9f6a178701abee97e4ee75c862ade` | Restore interlock, single-use approvals, persistent effect uncertainty and patch reconciliation for additions, deletions and renames |
| v0.9.9 | `b1c119814cf33cb27c7c46c2d8d6a9e828a28fc7` | Causal and review access checks, invite checkpoint coverage, work revisions, workspace hazard counts, stale console clearing and exact fact rendering |
| v0.10.0 | `ab5c9fac99adae370417b82c49b969b59c230756` | Git path normalization, standalone disk preflight, oversized delivery alerts, Direct strict echo and signed installer qualification |
| v0.11.0 | `ca7a0fddd4484376154267649c5d157f21e31aa1` | Restored context and approval fencing, receiver watermarks, checkpoint coverage versions, patch reconciliation, bounded snapshots and prerelease support |

## Local test accounting

At `78eb450`, the Linux run of `cargo test --workspace --locked -- --test-threads=2` recorded **577 passed, 0 failed, 0 ignored**. This counts harness executions, including repeated invariant scenarios. It is local development evidence, separate from release qualification.

### Historical post-v0.9.6 run

This Linux development run includes the post-v0.9.6 isolated patch verification change. It is separate from release qualification.

Final run of `cargo test --workspace --locked --no-fail-fast -- --test-threads=2` passed with 550 passed, zero failed, ignored, filtered or sandbox-blocked tests. The standalone stdio executable also passed.

Count one scenario per distinct Rust test definition. The [invariants harness](../tests/invariants/main.rs) ran 162 tests. Matching each imported module to its source integration target and stripping the module alias from the test name identifies 160 repeats. Only `digest_window` and `faults::seeded_recovery` are specific to this harness. Thus 550 executions represent **390 distinct test definitions** (388 outside invariants plus two). This measure does not count individual seeds, assertions or logically similar cases separately. The [stdio executable](../crates/adapters/tests/stdio.rs) runs separately with the Rust test harness disabled and exercises both inline settings. It contributes no libtest rows.

The initial three-thread workspace run recorded 548 passes and two failures. Both `relay::direct::tests::direct_scope_isolates_installations_and_instances` and `relay::direct::tests::legacy_ack_does_not_suppress_mark_or_expired_generation` reported `workspace already in use`. All 55 CLI unit tests passed on a three-thread retry. The intermittent lock failures remain unexplained. Retries do not increase the scenario count.

## Historical measurements

[Benchmarks](benchmarks.md) records observations from a particular VM and build profile. The QUIC and HTTPS throughput figures predate the 60-request burst and 30 requests per second per-peer limiter. No fresh performance measurements were taken for this index. Repeat on an idle host with the release candidate and record the hardware, build, active peer count, limiter responses, latency distribution and memory use.

## Required manual qualification before v1.0.0

All checks below remain unexecuted for this qualification. Record the candidate commit, platform, procedure, redacted evidence and result for each. Keep a failed or incomplete check open.

- [ ] Run a seven-day mixed-workload [chaos soak](v0.8.0-chaos-soak.md) on the single authoritative hub. Exercise network loss, restarts, load, HOLD and reconciliation. Account for each delivery and investigate any duplicate effect or unexplained loss.
- [ ] Restore an off-host backup on a replacement host. Restore identity material separately, verify history against a trusted external checkpoint, explain policy and operational drift, and confirm old Direct journals stop on the new incarnation. Record measured data loss and time to service against agreed RPO and RTO.
- [ ] On Linux with working namespaces, run a live read-only job without the bypass. Confirm a known readable file is accessible and an otherwise writable host file cannot be changed through bwrap. Verify its bytes on the host afterward.
- [ ] Exercise all seven views in a browser against a populated disposable hub. Resolve a multi-sibling conflict, reject a stale choice, page through work and activity without omissions or repeats, and check session rotation clears content.
- [ ] On physical macOS and Windows devices, exercise installation, version, init, local IPC, MCP, operator commands, restart and update. Check supervised tmux Direct on macOS and preview-only behavior on Windows. Record unsupported operations and verify safe refusals.
