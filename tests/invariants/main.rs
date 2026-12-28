#![allow(
    clippy::duplicate_mod,
    reason = "Independent integration targets each declare their own private common fixture module"
)]
// This harness re-exports crate integration tests. Raw totals across harnesses
// include repeats and do not count unique scenarios.
// Compile the owning crates' scenarios directly so the integration and unit gates cannot drift.
#[path = "../../crates/adapters/tests/context.rs"]
mod adapters;
#[path = "../../crates/core/tests/recovery.rs"]
mod audit;
#[path = "../../crates/core/tests/changelogs.rs"]
mod changelogs;
#[path = "../../crates/coordinator/tests/scheduler.rs"]
mod concurrency;
#[path = "../../crates/core/tests/conflicts.rs"]
mod conflicts;
mod faults;
#[path = "../../crates/adapters/tests/hooks.rs"]
mod hooks;
#[path = "../../crates/core/tests/models.rs"]
mod isolation;
#[path = "../../crates/cli/tests/smoke.rs"]
mod operator;
#[path = "../../crates/core/tests/relations.rs"]
mod ordering;
#[path = "../../crates/core/tests/common/mod.rs"]
mod peers;
#[path = "../../crates/coordinator/tests/recovery.rs"]
mod recovery;
#[path = "../../crates/coordinator/tests/quorum.rs"]
mod replication;
#[path = "../../crates/core/tests/hardware_ranking.rs"]
mod routing;
#[path = "../../crates/core/tests/security.rs"]
mod security;
#[path = "../../crates/adapters/tests/split.rs"]
mod split;
#[path = "../../crates/core/tests/storage.rs"]
mod storage;
#[path = "../../crates/transport/tests/lan.rs"]
mod transports;

#[test]
fn digest_window() {
    let mut alerts = ctxbus_console::Alerts::default();
    let view = serde_json::json!({"peers":[{"id":"T2","state":"stuck"}]});
    for t in 0..10 {
        alerts.record("retry".into());
        assert!(alerts.update(&view, t).is_empty());
    }
    assert_eq!(alerts.update(&view, 10), ["T2 • stuck ×1", "retry ×10"]);
    assert!(alerts.update(&view, 20).is_empty());
}
