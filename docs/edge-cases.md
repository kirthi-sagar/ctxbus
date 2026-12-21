# Invariant coverage

Run `cargo test -p cli --test invariants --locked --no-fail-fast`. The CLI test target compiles the original crate scenarios by path. Names below are libtest filters within that target. The workspace also runs the source targets independently. These are repeated checks, not independent evidence. The Unix split test and the LAN tests require socket permission.

The numbering follows the case groups in the repository verification notes and the milestone requirements. This is a coverage map, not a claim that every host gate passed.

| # | Boundary | Owner | Test |
|---|---|---|---|
|1|Arrivals during work|coordinator| `concurrency::burst_500`, `ordering::ordinary_arrivals_do_not_change_target_state_or_predict_versions` |
|2|Concurrent claim|core| `storage::racing_writers_cannot_both_claim_one_resource` |
|3|Late holder after takeover|core| `storage::takeover_between_intent_and_dispatch_invalidates_old_fence` |
|4|Overlapping edits|coordinator| `concurrency::overlapping_paths_serialize_even_on_independent_peers` |
|5|Private tool pair|adapters| `adapters::raw_tool_pairs_private_and_intact_on_sibling_update` |
|6|Disconnected disjoint edits|core| `conflicts::staged_and_disjoint_edits_survive_restart_and_deduplicate` |
|7|Causal wait and progress|coordinator| `concurrency::independent_progress_and_causal_order`, `concurrency::invalid_dependencies_hops_and_epoch` |
|8|Forwarding loop|core| `isolation::signed_round_trip_and_forwarding_limit`, `changelogs::topic_boundaries_and_loop_breakers` |
|9|Split CLI sessions|adapters, transport| `split::one_correlation_across_uds_mcp_and_https` (Unix), `hooks::structured_and_freeform_outputs_keep_routing_and_signature` |
|10|Forged identity or body|transport| `transports::quic_signed_envelope_rotation_and_revocation` |
|11|External prompt injection|adapters| `adapters::escaped_external_data_cannot_close_its_own_boundary` |
|12|Secret persistence|core| `security::sensitive_payload_does_not_reach_sqlite` |
|13|Outbox crash replay|coordinator| `recovery::crash_boundaries_never_redispatch_uncertain_effects` |
|14|Disconnect and lost lease|coordinator| `concurrency::disconnect_expires_lease_before_next_checkpoint` |
|15|Slow worker isolation|coordinator| `concurrency::independent_progress_and_causal_order` |
|16|Prefix invalidation|adapters| `adapters::stable_until_twenty_five_relevant_events_or_sixty_seconds` |
|17|Overflow and pin retention|adapters| `adapters::overflow_retains_pins_and_fails_closed_if_impossible` |
|18|Selective updates|core| `changelogs::three_paths_are_deduplicated_and_isolated` |
|19|Conflict visibility|adapters| `adapters::conflict_banner_until_exact_cas` |
|20|Clock and sequence|core| `storage::sequence_ignores_clock_skew_and_epoch_is_fenced` |
|21|Canonical wire and replay|core| `audit::canonical_fixture_and_bad_wire_json`, `audit::retries_deduplicate_across_archive_and_preserve_observations` |
|22|TTY drain|coordinator| `concurrency::raw_tty_coalesces_until_turn_boundary` |
|23|Alert flood|console, cli| `digest_window` |
|24|Path collision and lock order|coordinator| `concurrency::overlapping_paths_serialize_even_on_independent_peers`, `recovery::reversed_lease_batches_and_receiver_fences` |
|25|Spawn and dependency bounds|coordinator| `concurrency::invalid_dependencies_hops_and_epoch` |
|26|Recall confidence|adapters| `hooks::shared_history_across_reopened_connections_and_mcp` |
|27|Tampered store|cli| `operator::doctor_detects_changed_history_and_corrupt_file` |
|28|Hardware trust and saturation|core, transport| `routing::spoofing_hysteresis_and_least_saturated_fallback`, `transports::signed_hardware_catchup_and_ttl` |
|29|Tie fairness|core| `routing::equal_rank_is_fair_and_prefers_idle` |
|30|Lag and catch-up|transport, coordinator| `transports::signed_hardware_catchup_and_ttl`, `replication::witness_recovers_a_missed_commit` |
|31|Ambiguous VM disk|core| `routing::disk_evidence_and_override` |
|32|QUIC fallback and replay|transport| `transports::blocked_udp_restored_after_cooldown_durable_resume_and_dedup` |
|33|Changelog storm|core| `changelogs::debounce_advances_only_on_receipt` |
|34|ACK bounce|core| `changelogs::topic_boundaries_and_loop_breakers` |
|35|Subscription revocation|core| `changelogs::authorized_at_subscribe_and_delivery` |
|36|Mixed delivery modes|adapters| `hooks::manual_is_inert_and_import_is_exactly_once` |
|37|Three writers and stale CAS|core| `conflicts::all_permutations_preserve_concurrent_values_and_delete_until_exact_cas` |
|38|Zombie writer|coordinator| `replication::active_kill_and_minority_fencing`, `recovery::pair_stops_on_partition_and_requires_fence` |
|39|Ambiguous room namespace|core| `security::workspace_boundary_closes_every_path` |
|40|External effect replay|coordinator| `concurrency::cancel_reports_acknowledged_effect_without_repeating_it` |
|41|Disk pressure and checkpoint|coordinator, core| `recovery::disk_pressure_reserves_control_and_resolution`, `audit::busy_reader_defers_truncation_without_losing_commits` |
|42|Signed controls and late arrivals|coordinator| `concurrency::safe_cancel_and_amend_and_late_control`, `concurrency::completion_wins_once_and_late_cancel_runs_normally`, `ordering::per_sender_limits_are_persistent_and_retries_are_free` |
|43|CA pin, expiry, replay and revocation|transport| `transports::pin_expiry_replay_and_https_revocation` |

## Fault sweep

Run `cargo test -p cli --locked --test invariants faults::seeded_recovery -- --exact --nocapture`. Each seed selects a logical timestamp, packet order, retry, reopen point, first terminal transition and outbox cut. Each of the four intent boundaries runs 50 times. Each of the two terminal outcomes wins 100 times. The schedule is deterministic. IDs remain fresh. Reopening exercises persisted state, not power loss. Signed controls run separately in the scheduler tests. Real sockets, OS timers and Raft elections are live checks.
