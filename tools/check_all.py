#!/usr/bin/env python3
"""Executa as verificações que rodam sem compilador (CI local).

Rust (cargo test/clippy/fmt), Go (go vet), helm lint e terraform validate exigem as ferramentas
correspondentes e são executados pelo CI; aqui são listados como pendentes.
"""
import os
import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
steps = [
    ("vetores FNV-1a", [sys.executable, "tools/verify_vectors.py"], ROOT),
    ("implantação e coerência", [sys.executable, "tools/verify_deploy.py"], ROOT),
    ("organização do repositório", [sys.executable, "tools/verify_structure.py"], ROOT),
    ("contratos OpenAPI x clientes", [sys.executable, "tools/verify_contracts.py"], ROOT),
    ("tipos gerados x OpenAPI", [sys.executable, "tools/gen_types.py", "--check"], ROOT),
    ("dados NDJSON x schemas", [sys.executable, "tools/verify_data.py"], ROOT),
    ("links de documentação", [sys.executable, "tools/verify_docs_links.py"], ROOT),
    ("comandos da documentação x CLI", [sys.executable, "tools/verify_cli_docs.py"], ROOT),
    ("análise, DLQ, replay e cardinalidade de NDJSON", [sys.executable, "-m", "unittest", "test_ndjson_dlq", "test_ndjson_profile", "test_ndjson_replay", "test_ndjson_cardinality", "test_gen_types"], ROOT / "tools"),
    ("SDK Python", [sys.executable, "-m", "unittest", "test_sdk", "test_sdk_errors", "test_sdk_contract"], ROOT / "bindings/python"),
]
if shutil.which("node") and shutil.which("tsc"):
    steps.append(("cliente TypeScript", ["sh", "-c", "tsc -p tsconfig.json && node --test test/client.test.mjs"], ROOT / "bindings/typescript"))
pending = ["cargo fmt --check", "cargo clippy -D warnings", "cargo test", "go vet", "helm lint", "terraform validate"]

DIST = ROOT / "bindings/typescript/dist"


def clean_build_outputs():
    """Remove a saída de build da etapa TypeScript para não deixar artefatos para a próxima execução."""
    shutil.rmtree(DIST, ignore_errors=True)


clean_build_outputs()
failed = []
for name, cmd, cwd in steps:
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)
    ok = proc.returncode == 0
    print(f"[{'OK' if ok else 'FALHA'}] {name}")
    if not ok:
        failed.append(name)
        print("----- saída da etapa -----")
        print((proc.stdout + proc.stderr).rstrip())
        print("---------------------------")
for p in pending:
    print(f"[PENDENTE] {p} (rodar no CI ou localmente)")
clean_build_outputs()
sys.exit(1 if failed else 0)
