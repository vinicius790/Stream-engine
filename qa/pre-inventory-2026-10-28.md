# QA pre-inventory — 02-03-stream-engine — 2026-10-28

Static check only: `rg`/`ls`. No cargo test or clippy was run because GATE is HOLD. **This is not a GATE verdict.**
Source of truth: qa/CANONICAL-AC-PACK.md. The code has moved past the pack's "Baseline at cut" table, so that table is now stale.

| AC id | present? | evidence | notes |
|---|---|---|---|
| AC-BASE-TEST | yes (artifact) | tests/*.rs (11 files), scripts/run_tests.sh | Not run. Outcome unknown. |
| AC-BASE-CLIPPY | unknown | — | Not run. |
| AC-BASE-VECTORS | yes | tools/verify_vectors.py, tests/VECTORS.md | File is present, so not WARN. Not run. |
| AC-BASE-SMOKE | yes | scripts/smoke.sh | File is present, so not WARN. Not run. |
| AC-PF-TIMERS | partial | src/operator/process.rs: `trait KeyedProcessFunction`, `fn on_timer`, `register_event_time_timer`, `TimerService`. Inline tests: `event_timers_fire_in_order_on_watermark`, `delete_timer_and_keyed_isolation`, `processing_time_timers_use_injected_clock_and_dedup`, `timers_registered_in_on_timer_cascade`, `timer_service_register_delete` | The API exists, which contradicts the baseline "GAP". Risk: the test paths are `operator::process::tests::*`, so the filter `cargo test process_function` probably matches 0 tests, which the pack counts as FAIL. The `timer` filter should match. No integration test under tests/. |
| AC-PIPE-SLIDE-SESS | partial→likely yes | src/pipeline/builder.rs: `enum WindowKind { Sliding{slide_ms}, Session{gap_ms} }`. tests/windows_pipeline.rs: `pipeline_sliding_end_to_end`, `pipeline_session_end_to_end_with_watermarks`. examples sliding_window.rs and session_window.rs | Wired through the WindowKind config. Step 1 expects `fn sliding`/`fn session` builder methods; rg finds none, only enum variants. Expect a judgment call on whether WindowKind satisfies "builder exposes". |
| AC-CKPT-SLIDE-SESS | yes (static; pack retargeted) | src/checkpoint.rs: `capture_/restore_sliding_state`, `capture_/restore_session_state`. tests/checkpoint_windows.rs: `sliding_split_restore_equals_uninterrupted`, `session_split_restore_equals_uninterrupted`, `session_watermark_restored_and_merge_after_restore` | Coverage exists, but in **checkpoint_windows.rs**. The pack's literal step `--test checkpoint_restore sliding/session` matches 0 tests, and the rg check of checkpoint_restore.rs found no sliding or session test. Either the steps or the test location needs to be reconciled (do not edit Expected). |
| AC-SINK-2PC | yes (static) | src/sink/two_phase.rs: `trait TwoPhaseCommitSink` (begin_transaction/pre_commit/commit/abort), `FileTwoPhaseSink`, `abort_orphans`. tests/checkpoint_windows.rs: `two_phase_visible_only_after_checkpoint_complete`, `two_phase_crash_recovery_is_exactly_once`, `two_phase_out_of_order_checkpoint_rejected_and_fail_aborts`. tests/two_phase_pipeline.rs: `adapter_commits_only_after_checkpoint_complete`, `adapter_crash_before_complete_then_recover` | Contradicts the baseline "GAP". The `two_phase` filter should match. |
| AC-STATE-FILE | partial | src/state/durable.rs: `DurableKeyedState` (open/reopen). tests/checkpoint_windows.rs: `durable_state_compaction_and_reopen`, `durable_state_truncates_torn_tail_but_rejects_mid_corruption` | **No `StateBackend` trait and no `FileStateBackend`/`FsStateBackend`** (rg finds 0). Expected requires it to "implement the StateBackend trait". The filters `file_state`/`state_backend` probably match 0 tests. Likely gap. |
| AC-CLI-RESTORE-E2E | yes (static) | src/main.rs:326 bail "--restore-checkpoint exige --checkpoint-dir". tests/config_cli.rs: `cli_restore_checkpoint_requires_dir`, `cli_restore_checkpoint_e2e` | Both named tests exist. |
| AC-UNION-CONNECT | partial | src/operator/union.rs: `union_concat`, `union_by_event_time`. src/operator/connect.rs: `fn connect`, `trait CoProcessFunction`. tests/graph_extra.rs: `union_three_streams_sorted_and_counts`, `connect_coprocess_stateful_and_empty_sides` | Present at operator level. **`rg union\|connect src/pipeline` finds 0 hits**, so there is no Pipeline wiring. Under the pack note, the Pipeline-wiring part FAILs. |
| AC-COUNT-WINDOW | yes (static) | src/operator/count_window.rs `CountWindow`. Unit tests: `tumbling_count_per_key`, `sliding_count_emits_every_slide_over_last_size`, `avg_and_max_aggregates`. examples/count_window.rs | New AC. |
| AC-ASYNC-IO | yes (static) | src/operator/async_io.rs `AsyncIo`. Unit tests: `ordered_waits_for_head`, `unordered_emits_when_ready`, `timeout_and_capacity`. tests/async_broadcast.rs: `async_backpressure_buffer_by_caller_then_flush`, `async_ordered_timeout_blocks_then_releases` | New AC. |
| AC-INTERVAL-JOIN | yes (static) | src/operator/join.rs `IntervalJoin` (5 unit tests). tests/join_extra.rs `many_to_many_pairs_and_cleanup`. examples/interval_join.rs | New AC. |
| AC-COGROUP | yes (static) | src/operator/cogroup.rs `WindowedCoGroup`. Tests: `groups_both_sides_and_one_sided`, `late_dropped_after_fire`, `negative_times_floor` | New AC. |
| AC-BROADCAST | yes (static) | src/state/broadcast.rs `BroadcastState`, `put_remove_version`. tests/async_broadcast.rs `keyed_side_sees_latest_broadcast_rules` | New AC. |

## Summary (static)
- Ready-looking: 12 of 16 ACs (4 BASE artifacts with outcome unknown, plus CKPT-SLIDE-SESS, SINK-2PC, CLI-RESTORE-E2E, COUNT-WINDOW, ASYNC-IO, INTERVAL-JOIN, COGROUP, BROADCAST).
- Partial or gap: 4 (PF-TIMERS, PIPE-SLIDE-SESS (WindowKind vs builder methods), STATE-FILE (no StateBackend trait), UNION-CONNECT (no Pipeline wiring)).
- Hard gaps by rg: StateBackend trait, and Pipeline union/connect.

Update: the pack was retargeted to checkpoint_windows.rs, windows_pipeline.rs, and the operator::process filter. The step-name risks above for CKPT/PF are resolved in the pack. The open gaps are the StateBackend trait and Pipeline union/connect.

## Addendum — 2026-12-05
As lacunas marcadas como "Hard gaps" neste inventário (trait `StateBackend` e integração `union/connect` no Pipeline) **já não se confirmam no código**: existem em `src/state/backend.rs` e `src/pipeline/union_connect.rs`. Este documento de 28/10 está obsoleto; a situação atual exige execução de `cargo test` para ser confirmada.
