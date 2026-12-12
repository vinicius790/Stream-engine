# CANONICAL AC PACK — 02-03-stream-engine

- **Cut:** 2026-10-28 Lead reopen stream-engine expansion — revised 2026-10-28 deepen (static rg inventory, see qa/pre-inventory-2026-10-28.md)
- **Product:** 02-03-stream-engine
- **Surface:** box crate at /workspace/02-03-stream-engine (no web deploy)
- Run all steps from the crate root. Any BLOCK fail = GATE FAIL.

## Baseline at cut (2026-10-28 deepen): honest static inventory. This does NOT lower Expected.

| Area | State (rg only, not run) |
|---|---|
| ProcessFunction / timers | PRESENT: `KeyedProcessFunction`, `TimerService`, `on_timer` (src/operator/process.rs). 5 lib unit tests. No tests/ integration test. |
| Pipeline sliding/session | PRESENT via `WindowKind::{Sliding,Session}` (pipeline/builder.rs). Tests: `pipeline_sliding_end_to_end`, `pipeline_session_end_to_end_with_watermarks` |
| Sliding/Session checkpoint | PRESENT: capture_/restore_* + tests/checkpoint_windows.rs (sliding/session split-restore). checkpoint_restore.rs is still tumbling-only. |
| 2PC sink | PRESENT: `TwoPhaseCommitSink`, `FileTwoPhaseSink`, `TwoPhaseCommitDriver`. Tests in tests/two_phase_pipeline.rs and checkpoint_windows.rs (`two_phase_*`). Example: examples/two_phase_sink.rs |
| Durable state | PARTIAL: `DurableKeyedState` (src/state/durable.rs) + durable_state_* tests. **No `StateBackend` trait** (gap). |
| CLI restore E2E | PRESENT (both named tests) |
| Union/connect | PRESENT at operator level. **No Pipeline wiring** (rg union/connect src/pipeline = 0). Gap. |
| CountWindow | PRESENT: src/operator/count_window.rs + 3 unit tests + examples/count_window.rs |
| AsyncIo | PRESENT: src/operator/async_io.rs + 3 unit tests + tests/async_broadcast.rs async_* |
| IntervalJoin / WindowedCoGroup / BroadcastState | PRESENT (unit tests in join.rs/cogroup.rs/broadcast.rs; tests/join_extra.rs; tests/async_broadcast.rs keyed_side_sees_latest_broadcast_rules) |

## Baseline

### AC-BASE-TEST — BLOCK
Steps: `cargo test --locked`
Expected: exit 0; every `test result:` line `ok`, 0 failed.

### AC-BASE-CLIPPY — BLOCK
Steps: `cargo clippy --locked --all-targets -- -D warnings`
Expected: exit 0, zero warnings.

### AC-BASE-VECTORS — BLOCK (WARN if tools/verify_vectors.py missing)
Steps: `test -f tools/verify_vectors.py && python3 tools/verify_vectors.py`
Expected: exit 0, all vectors pass. Missing tool = WARN (not PASS).

### AC-BASE-SMOKE — BLOCK (WARN if scripts/smoke.sh missing)
Steps: `test -f scripts/smoke.sh && bash scripts/smoke.sh`
Expected: exit 0. Missing script = WARN (not PASS).

## Feature ACs (all BLOCK)

### AC-PF-TIMERS — BLOCK
Steps:
1. `rg -n 'trait KeyedProcessFunction|TimerService|fn register_event_time_timer|fn on_timer' src/operator/process.rs`
2. `cargo test --locked --lib operator::process` (0 matched = FAIL)
3. `cargo test --locked timer`
4. `cargo run --locked --example keyed_process`
Expected: public KeyedProcessFunction + TimerService with event-time and processing-time registration, delete, and an on_timer callback. Timers fire in timestamp order on watermark advance. Timers registered inside on_timer cascade. Dedup holds. Each filter matches ≥1 test and all pass. The example exits 0.

### AC-PIPE-SLIDE-SESS — BLOCK
Steps:
1. `rg -n 'Sliding \{|Session \{' src/pipeline/builder.rs`, which must show `WindowKind` variants consumed by the Pipeline builder or runner
2. `cargo test --locked --test windows_pipeline pipeline_sliding` ; `cargo test --locked --test windows_pipeline pipeline_session` (0 matched = FAIL)
3. `cargo run --locked --example sliding_window` ; `cargo run --locked --example session_window`
Expected: Pipeline accepts sliding and session windows through config/builder (not only the standalone operators). Pipeline-level tests pass. The examples exit 0 with windowed output.

### AC-CKPT-SLIDE-SESS — BLOCK
Steps:
1. `rg -n 'fn (capture|restore)_(sliding|session)_state' src/checkpoint.rs`
2. `cargo test --locked --test checkpoint_windows sliding_split_restore_equals_uninterrupted`
3. `cargo test --locked --test checkpoint_windows session_` (≥2 matched: split restore + watermark/merge after restore)
4. `cargo test --locked --test checkpoint_windows incompatible_restores_rejected_with_typed_errors`
Expected: sliding and session state is snapshotted and restored through a file checkpoint. Restored output == uninterrupted run. Incompatible snapshots return typed errors. Tumbling-only coverage = FAIL.

### AC-SINK-2PC — BLOCK
Steps:
1. `rg -n 'trait TwoPhaseCommitSink|struct FileTwoPhaseSink|struct TwoPhaseCommitDriver|fn (begin_transaction|pre_commit|commit|abort)' src/sink/two_phase.rs`
2. `cargo test --locked --test two_phase_pipeline`
3. `cargo test --locked --test checkpoint_windows two_phase_` (≥3 matched)
4. `cargo run --locked --example two_phase_sink`
Expected: the begin/pre_commit/commit/abort lifecycle is tied to checkpoint completion. No output is visible before commit. Crash before complete, then recover, is exactly-once. Out-of-order checkpoints are rejected and a failure aborts. Orphans are cleaned. The example exits 0.

### AC-STATE-FILE — BLOCK
Steps:
1. `rg -n 'DurableKeyedState|trait StateBackend' src/`
2. `cargo test --locked durable` (0 matched = FAIL)
3. `cargo run --locked --example durable_state`
Expected: file-backed keyed state persists → reopens with an identical round trip. Compaction preserves contents. A torn tail is truncated with stats, but mid-file corruption returns an error (not silent empty state). **A public `StateBackend` trait implemented by the file backend is required.** If only `DurableKeyedState` exists with no trait, that part FAILs.

### AC-CLI-RESTORE-E2E — BLOCK
Steps:
1. `rg -n 'restore-checkpoint' src/`
2. `cargo test --locked --test config_cli cli_restore_checkpoint_requires_dir`
3. `cargo test --locked --test config_cli cli_restore_checkpoint_e2e`
Expected: both named tests run (1 passed each, not 0 filtered) and pass. The flag without a dir errors non-zero. E2E restore resumes and output matches the baseline.

### AC-UNION-CONNECT — BLOCK
Steps:
1. `rg -n 'union_by_event_time|union_concat|fn connect|CoProcessFunction' src/`
2. `cargo test --locked --test graph_extra union_three_streams_sorted_and_counts`
3. `cargo test --locked --test graph_extra connect_coprocess_stateful_and_empty_sides`
4. `cargo test --locked --test graph_extra`
5. `rg -n 'union|connect' src/pipeline` (Pipeline-level wiring check)
Expected: union (same type, N streams) and connect (two typed streams, co-function) are public and Pipeline-wired. Dedicated tests pass. Watermark = min of inputs. Operator-only (step 5 = 0 hits) = the Pipeline-wiring part FAILs.

### AC-COUNT-WINDOW — BLOCK
Steps:
1. `rg -n 'pub struct CountWindow' src/operator/count_window.rs`
2. `cargo test --locked --lib count_window` (≥3 matched)
3. `cargo run --locked --example count_window`
Expected: per-key tumbling count windows fire exactly at N elements. Sliding count windows emit every `slide` over the last `size`. avg/max aggregates are correct. Keys are isolated. The example exits 0.

### AC-ASYNC-IO — BLOCK
Steps:
1. `rg -n 'pub struct AsyncIo' src/operator/async_io.rs`
2. `cargo test --locked --lib async_io` (≥3 matched)
3. `cargo test --locked --test async_broadcast async_` (≥2 matched)
Expected: ordered mode never emits past an incomplete head. Unordered mode emits when ready. Timeout produces a defined result. Capacity bounds in-flight requests (backpressure). All pass.

### AC-INTERVAL-JOIN — BLOCK
Steps:
1. `rg -n 'pub struct IntervalJoin' src/operator/join.rs`
2. `cargo test --locked --lib operator::join` (≥5 matched)
3. `cargo test --locked --test join_extra`
4. `cargo run --locked --example interval_join`
Expected: inner pairs only within [lower, upper]. Keys are isolated. An empty side does not panic. The watermark cleans buffers and drops late records. Allowed lateness retains buffers. Many-to-many is correct.

### AC-COGROUP — BLOCK
Steps:
1. `rg -n 'pub struct WindowedCoGroup' src/operator/cogroup.rs`
2. `cargo test --locked --lib cogroup` (≥3 matched)
Expected: both-sided and one-sided groups are emitted. Late records are dropped after a window fires. Negative timestamps floor correctly.

### AC-BROADCAST — BLOCK
Steps:
1. `rg -n 'pub struct BroadcastState' src/state/broadcast.rs`
2. `cargo test --locked --lib broadcast` (≥1 matched)
3. `cargo test --locked --test async_broadcast keyed_side_sees_latest_broadcast_rules`
Expected: put/remove bump the version. The keyed side sees the latest broadcast rules.

---
**Rules:** Eng CI CLEAN ≠ AC PASS. A filter that matches 0 tests = FAIL, not pass. Never edit Expected to go green. Hold GATE until Engineering Lead asks.
