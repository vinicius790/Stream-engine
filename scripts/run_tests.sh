#!/usr/bin/env bash
# Roda a suíte completa (testes, doctests e todos os examples).
set -euo pipefail
cd "$(dirname "$0")/.."

cargo test --all-targets --locked
cargo test --doc --locked
for f in examples/*.rs; do
  ex="$(basename "$f" .rs)"
  echo "== example: $ex =="
  cargo run --locked --quiet --example "$ex" >/dev/null
done
echo "todos os testes e examples OK"
