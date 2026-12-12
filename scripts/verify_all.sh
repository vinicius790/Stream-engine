#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo check --lib --no-default-features --locked
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --all-targets --locked
cargo test --doc --locked
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked
cargo bench --no-run --locked
python3 tools/verify_vectors.py
python3 tools/verify_ac.py
bash scripts/chaos_drill.sh
bash scripts/smoke.sh
echo "VERIFICATION GATE PASSED"
