#!/usr/bin/env python3
"""Garante a organização do repositório: arquivos obrigatórios presentes, nenhum artefato de build versionado,
e regras de ignorar essenciais nos arquivos .gitignore e .dockerignore."""
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
REQUIRED = [
    "README.md", "LICENSE", "CHANGELOG.md", "CONTRIBUTING.md", "SECURITY.md",
    "Cargo.toml", "Cargo.lock", "Dockerfile", "docker-compose.prod.yml",
    "docs/ARCHITECTURE.md", "docs/OPERATIONS.md", "docs/openapi.yaml", "docs/DATA_FORMAT.md", "docs/STATUS.md",
    "schemas/ndjson-input.schema.json", "schemas/ndjson-output.schema.json",
    "deploy/helm/stream-engine/Chart.yaml", "deploy/helm/stream-engine/values.yaml",
    ".github/workflows/ci.yml", ".gitignore", ".dockerignore",
]
FORBIDDEN_DIRS = {"__pycache__", "target", "node_modules", "dist"}
REQUIRED_IGNORES = {
    ".gitignore": ["/target/", "__pycache__/", "/data/offsets/", "bindings/typescript/node_modules/"],
    ".dockerignore": ["target/", ".git/", "__pycache__/", "bindings/typescript/node_modules/"],
}

errors = []
for rel in REQUIRED:
    if not (ROOT / rel).exists():
        errors.append(f"arquivo obrigatório ausente: {rel}")
for path in ROOT.rglob("*"):
    rel = path.relative_to(ROOT)
    if ".git" in rel.parts:
        continue
    if path.is_dir() and path.name in FORBIDDEN_DIRS:
        errors.append(f"artefato de build no repositório: {rel}/")
    if path.is_file() and path.suffix == ".pyc":
        errors.append(f"arquivo compilado versionado: {rel}")
for name, rules in REQUIRED_IGNORES.items():
    text = (ROOT / name).read_text(encoding="utf-8")
    for rule in rules:
        if rule not in text:
            errors.append(f"{name}: regra de ignorar ausente: {rule}")

if errors:
    print("FALHAS:")
    for e in errors:
        print("  -", e)
    sys.exit(1)
print(f"verify_structure: OK ({len(REQUIRED)} arquivos obrigatórios, sem artefatos de build)")
