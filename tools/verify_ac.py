#!/usr/bin/env python3
"""Verificador comportamental executável do Canonical AC Pack (qa/CANONICAL-AC-PACK.md).

Executa os testes Rust reais e exemplos canônicos via Cargo, falhando se
qualquer filtro casar 0 testes. Use --static-only apenas para auditoria rápida.
"""

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

STATIC_MARKERS = [
    ("AC-PF-TIMERS", [
        ("src/operator/process.rs", "KeyedProcessFunction"),
        ("src/operator/process.rs", "TimerService"),
        ("src/pipeline/", "process"),
        ("examples/keyed_process.rs", "main"),
    ]),
    ("AC-PIPE-SLIDE-SESS", [
        ("src/pipeline/builder.rs", "Sliding"),
        ("src/pipeline/builder.rs", "Session"),
        ("tests/windows_pipeline.rs", "pipeline_sliding"),
        ("tests/windows_pipeline.rs", "pipeline_session"),
    ]),
    ("AC-CKPT-SLIDE-SESS", [
        ("src/checkpoint.rs", "capture_sliding_state"),
        ("src/checkpoint.rs", "restore_sliding_state"),
        ("src/checkpoint.rs", "capture_session_state"),
        ("src/checkpoint.rs", "restore_session_state"),
        ("tests/checkpoint_windows.rs", "sliding_split_restore_equals_uninterrupted"),
    ]),
    ("AC-SINK-2PC", [
        ("src/sink/two_phase.rs", "TwoPhaseCommitSink"),
        ("src/sink/two_phase.rs", "FileTwoPhaseSink"),
        ("src/sink/two_phase.rs", "TwoPhaseCommitDriver"),
        ("tests/two_phase_pipeline.rs", "adapter_commits_only_after_checkpoint_complete"),
    ]),
    ("AC-STATE-FILE", [
        ("src/state/", "StateBackend"),
        ("src/state/durable.rs", "DurableKeyedState"),
        ("src/state/lsm_disk.rs", "DiskLsmStateBackend"),
        ("docs/wal-format.md", "SEWL"),
        ("examples/durable_state.rs", "main"),
    ]),
    ("AC-CLI-RESTORE-E2E", [
        ("src/main.rs", "restore_checkpoint"),
        ("tests/config_cli.rs", "cli_restore_checkpoint_requires_dir"),
        ("tests/config_cli.rs", "cli_restore_checkpoint_e2e"),
    ]),
    ("AC-UNION-CONNECT", [
        ("src/pipeline/", "StreamingUnionSource"),
        ("src/pipeline/", "connect"),
        ("tests/graph_extra.rs", "union_three_streams_sorted_and_counts"),
        ("tests/graph_extra.rs", "connect_coprocess_stateful_and_empty_sides"),
    ]),
    ("AC-EVOLUTION-6-WAVES", [
        ("src/pipeline/extensions.rs", "RecordInterceptor"),
        ("src/state/lsm_disk.rs", "DiskLsmStateBackend"),
        ("tests/evolution_complete.rs", "wave5_formal_model_checker_verifies_engine_protocols"),
    ]),
]

BEHAVIORAL_CHECKS = [
    ("AC-PF-TIMERS", 1, ["cargo", "test", "--locked", "--lib", "operator::process"]),
    ("AC-PF-TIMERS", 1, ["cargo", "test", "--locked", "timer"]),
    ("AC-PF-TIMERS", None, ["cargo", "run", "--locked", "--quiet", "--example", "keyed_process"]),
    ("AC-PIPE-SLIDE-SESS", 1, ["cargo", "test", "--locked", "--test", "windows_pipeline", "pipeline_sliding"]),
    ("AC-PIPE-SLIDE-SESS", 1, ["cargo", "test", "--locked", "--test", "windows_pipeline", "pipeline_session"]),
    ("AC-PIPE-SLIDE-SESS", None, ["cargo", "run", "--locked", "--quiet", "--example", "sliding_window"]),
    ("AC-PIPE-SLIDE-SESS", None, ["cargo", "run", "--locked", "--quiet", "--example", "session_window"]),
    ("AC-CKPT-SLIDE-SESS", 1, ["cargo", "test", "--locked", "--test", "checkpoint_windows", "sliding_split_restore_equals_uninterrupted"]),
    ("AC-CKPT-SLIDE-SESS", 2, ["cargo", "test", "--locked", "--test", "checkpoint_windows", "session_"]),
    ("AC-CKPT-SLIDE-SESS", 1, ["cargo", "test", "--locked", "--test", "checkpoint_windows", "incompatible_restores_rejected_with_typed_errors"]),
    ("AC-SINK-2PC", 1, ["cargo", "test", "--locked", "--test", "two_phase_pipeline"]),
    ("AC-SINK-2PC", 3, ["cargo", "test", "--locked", "--test", "checkpoint_windows", "two_phase_"]),
    ("AC-SINK-2PC", None, ["cargo", "run", "--locked", "--quiet", "--example", "two_phase_sink"]),
    ("AC-STATE-FILE", 1, ["cargo", "test", "--locked", "durable"]),
    ("AC-STATE-FILE", 2, ["cargo", "test", "--locked", "--lib", "state::lsm_disk"]),
    ("AC-STATE-FILE", None, ["cargo", "run", "--locked", "--quiet", "--example", "durable_state"]),
    ("AC-CLI-RESTORE-E2E", 1, ["cargo", "test", "--locked", "--test", "config_cli", "cli_restore_checkpoint_requires_dir"]),
    ("AC-CLI-RESTORE-E2E", 1, ["cargo", "test", "--locked", "--test", "config_cli", "cli_restore_checkpoint_e2e"]),
    ("AC-UNION-CONNECT", 1, ["cargo", "test", "--locked", "--test", "graph_extra", "union_three_streams_sorted_and_counts"]),
    ("AC-UNION-CONNECT", 1, ["cargo", "test", "--locked", "--test", "graph_extra", "connect_coprocess_stateful_and_empty_sides"]),
    ("AC-COUNT-WINDOW", 3, ["cargo", "test", "--locked", "--lib", "count_window"]),
    ("AC-COUNT-WINDOW", None, ["cargo", "run", "--locked", "--quiet", "--example", "count_window"]),
    ("AC-ASYNC-IO", 3, ["cargo", "test", "--locked", "--lib", "async_io"]),
    ("AC-ASYNC-IO", 2, ["cargo", "test", "--locked", "--test", "async_broadcast", "async_"]),
    ("AC-INTERVAL-JOIN", 5, ["cargo", "test", "--locked", "--lib", "operator::join"]),
    ("AC-INTERVAL-JOIN", 1, ["cargo", "test", "--locked", "--test", "join_extra"]),
    ("AC-INTERVAL-JOIN", None, ["cargo", "run", "--locked", "--quiet", "--example", "interval_join"]),
    ("AC-COGROUP", 3, ["cargo", "test", "--locked", "--lib", "cogroup"]),
    ("AC-BROADCAST", 1, ["cargo", "test", "--locked", "--lib", "broadcast"]),
    ("AC-EVOLUTION-6-WAVES", 5, ["cargo", "test", "--locked", "--test", "evolution_complete"]),
]

PASSED_RE = re.compile(r"test result:\s+ok\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;")


def search_content(rel_path: str, target: str) -> bool:
    path = ROOT / rel_path
    if path.is_file():
        return target in path.read_text(encoding="utf-8", errors="ignore")
    if path.is_dir():
        for root_dir, _, files in os.walk(path):
            for fname in files:
                if fname.endswith((".rs", ".md")):
                    if target in (Path(root_dir) / fname).read_text(encoding="utf-8", errors="ignore"):
                        return True
    return False


def run_static_inventory() -> bool:
    ok = True
    for ac, items in STATIC_MARKERS:
        for path, target in items:
            if not search_content(path, target):
                print(f"  [MISSING] {ac}: {path} -> {target}")
                ok = False
    print("Static markers:", "OK" if ok else "INCOMPLETE")
    return ok


def run_behavioral_checks() -> bool:
    ok = True
    for ac, min_passed, cmd in BEHAVIORAL_CHECKS:
        label = " ".join(cmd)
        proc = subprocess.run(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if proc.returncode != 0:
            print(f"  [FAIL] {ac} (exit {proc.returncode}): {label}")
            print(proc.stdout[-1200:])
            ok = False
            continue
        if min_passed is not None:
            matches = PASSED_RE.findall(proc.stdout)
            total_passed = sum(int(p) for p, _ in matches)
            total_failed = sum(int(f) for _, f in matches)
            if total_failed > 0 or total_passed < min_passed:
                print(f"  [FAIL] {ac}: expected >= {min_passed}, got passed={total_passed}, failed={total_failed} ({label})")
                ok = False
                continue
            print(f"  [PASS] {ac} ({total_passed} passed): {label}")
        else:
            print(f"  [PASS] {ac} (example exit 0): {label}")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--static-only", action="store_true")
    args = parser.parse_args()
    static_ok = run_static_inventory()
    if args.static_only:
        return 0 if static_ok else 1
    return 0 if (static_ok and run_behavioral_checks()) else 1


if __name__ == "__main__":
    sys.exit(main())
