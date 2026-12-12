# QA GATE RUN — 02-03-stream-engine — <YYYY-MM-DD HH:MM BRT>

- **Pack:** qa/CANONICAL-AC-PACK.md (cut 2026-10-28)
- **Crate root:** /workspace/02-03-stream-engine (box)
- **Commit/tree:** <git rev or sha256 of tree>
- **Toolchain:** <rustc -V> / <cargo -V>
- **Rule:** Any BLOCK fail = GATE FAIL. A filter matching 0 tests = FAIL. Eng CI CLEAN ≠ AC PASS. Never edit Expected.
- **VERDICT:** 

| AC id | sev | steps run | exit | tests matched/passed | result (PASS/FAIL/WARN) | evidence |
|---|---|---|---|---|---|---|
| AC-BASE-TEST | BLOCK | | | | | |
| AC-BASE-CLIPPY | BLOCK | | | | | |
| AC-BASE-VECTORS | BLOCK/WARN | | | | | |
| AC-BASE-SMOKE | BLOCK/WARN | | | | | |
| AC-PF-TIMERS | BLOCK | | | | | |
| AC-PIPE-SLIDE-SESS | BLOCK | | | | | |
| AC-CKPT-SLIDE-SESS | BLOCK | | | | | |
| AC-SINK-2PC | BLOCK | | | | | |
| AC-STATE-FILE | BLOCK | | | | | |
| AC-CLI-RESTORE-E2E | BLOCK | | | | | |
| AC-UNION-CONNECT | BLOCK | | | | | |

## Failures / notes


```yaml
gate:
  product: 02-03-stream-engine
  pack: qa/CANONICAL-AC-PACK.md
  run_at: ""
  commit: ""
  verdict: ""        # PASS | FAIL
  block_fails: []
  warns: []
  zero_match_filters: []
  logs_dir: ""
