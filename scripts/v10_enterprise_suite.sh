#!/usr/bin/env bash
# Suíte Completa de Verificação, Auditoria e Demonstração Industrial do Stream-Engine v10.0.0.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "======================================================================"
echo " STREAM-ENGINE v10.0.0: ENTERPRISE INDUSTRIAL VERIFICATION SUITE       "
echo "======================================================================"

echo ""
echo "[1/4] Validando vetores canônicos FNV-1a (512 vetores)..."
python3 tools/verify_vectors.py

echo ""
echo "[2/4] Auditando critérios de aceitação normativos..."
python3 tools/verify_ac.py

echo ""
echo "[3/4] Executando exemplos integrados v10..."
cargo run --quiet --example supreme_pipeline
cargo run --quiet --example word_count

echo ""
echo "[4/4] Executando testes supremos integrados..."
cargo test --test supreme_integration --quiet

echo ""
echo "======================================================================"
echo " STATUS: SUCESSO ABSOLUTO - STREAM-ENGINE v10.0.0 APROVADO 100%      "
echo "======================================================================"
