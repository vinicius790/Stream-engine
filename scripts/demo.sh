#!/usr/bin/env bash
# Demo da CLI: word-count, telemetry, pipeline de arquivo e resume. Usa dir temporário.
set -euo pipefail
cd "$(dirname "$0")/.."

BASE="${TMPDIR:-${TEMP:-/tmp}}"
DEMO="$(mktemp -d "${BASE%/}/stream-engine-demo-XXXXXX")"
trap 'rm -rf "$DEMO"' EXIT

echo "== build =="
cargo build --locked -q

echo; echo "== word-count =="
cargo run --locked -q -- word-count --window-ms 1000

echo; echo "== telemetry =="
cargo run --locked -q -- telemetry --window-ms 2000

echo; echo "== file pipeline (offsets novos) =="
cargo run --locked -q -- run \
  --input data/sample.jsonl --output "$DEMO/windows.jsonl" \
  --offsets "$DEMO/offsets.json" --window-ms 5000 --auto-watermark
echo "saída:";   cat "$DEMO/windows.jsonl"
echo "offsets:"; cargo run --locked -q -- offsets --path "$DEMO/offsets.json"

echo; echo "== resume (deve processar 0 records) =="
cargo run --locked -q -- run \
  --input data/sample.jsonl --output "$DEMO/windows2.jsonl" \
  --offsets "$DEMO/offsets.json" --window-ms 5000 --auto-watermark

echo; echo "== v10 saba sliding window =="
cargo run --locked -q -- saba -n 1000 --window 10 --slide 2

echo; echo "== v10 distributed cluster simulation =="
cargo run --locked -q -- cluster-sim --workers 3

echo; echo "== v10 streaming sql =="
cargo run --locked -q -- sql

echo; echo "demo ok."
