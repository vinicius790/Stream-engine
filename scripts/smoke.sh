#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

BASE="${TMPDIR:-${TEMP:-/tmp}}"
SMOKE=$(mktemp -d "${BASE%/}/stream-engine-smoke-XXXXXX")
trap 'rm -rf "$SMOKE"' EXIT

echo "== cargo test =="
cargo test --all-targets --locked --quiet


run() {
  cargo run --locked --quiet -- run -i data/telemetry.jsonl -o "$SMOKE/$1" \
    --offsets "$SMOKE/offsets.json" --window-ms 1000 --agg count
}

echo "== CLI run (count) =="
out1=$(run windows.jsonl); echo "$out1"
[[ -s "$SMOKE/windows.jsonl" ]] || { echo "FAIL: output vazio"; exit 1; }

echo "== offsets =="
cargo run --locked --quiet -- offsets --path "$SMOKE/offsets.json"

echo "== resume (esperado 0 novos records) =="
out2=$(run windows2.jsonl); echo "$out2"
grep -q "records_in=0" <<<"$out2" || { echo "FAIL: resume reprocessou records"; exit 1; }

echo "== checkpoint + restore =="
cargo run --locked --quiet -- run -i data/telemetry.jsonl -o "$SMOKE/c1.jsonl" \
  --offsets "$SMOKE/off-chk.json" --checkpoint-dir "$SMOKE/chk" --checkpoint-every 2 >/dev/null
ls "$SMOKE/chk"/chk-*.json >/dev/null || { echo "FAIL: sem snapshot"; exit 1; }
out3=$(cargo run --locked --quiet -- run -i data/telemetry.jsonl -o "$SMOKE/c2.jsonl" \
  --offsets "$SMOKE/off-chk2.json" --checkpoint-dir "$SMOKE/chk" --restore-checkpoint); echo "$out3"
grep -q "restored checkpoint id=" <<<"$out3" || { echo "FAIL: restore"; exit 1; }

echo "== validate config =="
cat > "$SMOKE/cfg.toml" <<CFG
[source]
kind = "file"
path = "data/telemetry.jsonl"
CFG
cargo run --locked --quiet -- validate --config "$SMOKE/cfg.toml" >/dev/null   || { echo "FAIL: validate"; exit 1; }

echo "== bench in-memory =="
cargo run --locked --quiet -- bench -n 1000 --keys 4 >/dev/null || { echo "FAIL: bench"; exit 1; }

echo "== example interval_join =="
cargo run --locked --quiet --example interval_join >/dev/null || { echo "FAIL: join"; exit 1; }

echo "== v10 enterprise subcommands =="
cargo run --locked --quiet -- saba -n 1000 --window 10 --slide 2 >/dev/null || { echo "FAIL: saba"; exit 1; }
cargo run --locked --quiet -- cluster-sim --workers 3 >/dev/null || { echo "FAIL: cluster-sim"; exit 1; }
cargo run --locked --quiet -- sql >/dev/null || { echo "FAIL: sql"; exit 1; }

echo "smoke OK"
