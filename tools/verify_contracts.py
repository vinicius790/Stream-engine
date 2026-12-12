#!/usr/bin/env python3
"""Garante que os clientes (Python e TypeScript) só chamam rotas documentadas em docs/openapi.yaml.

Extrai as chamadas HTTP dos clientes e compara (método, caminho) com o contrato OpenAPI.
"""
import pathlib
import re
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
TEMPLATES = {"/state/": "/state/{key}", "/jobs/": "/jobs/{id}"}


def normalize(raw_path):
    """Corta a parte dinâmica (`{...}` ou `${...}`) e mapeia o prefixo para o template OpenAPI."""
    if raw_path.startswith("/jobs/") and raw_path.endswith("/cancel"):
        return "/jobs/{id}/cancel"
    base = re.sub(r"\$?\{.*$", "", raw_path)
    return TEMPLATES.get(base, base)


api = yaml.safe_load((ROOT / "docs/openapi.yaml").read_text(encoding="utf-8"))
documented = {
    (method, path)
    for path, ops in api["paths"].items()
    for method in ops
    if method in ("get", "post", "put", "delete")
}

py_text = (ROOT / "bindings/python/stream_engine_sdk.py").read_text(encoding="utf-8")
ts_text = (ROOT / "bindings/typescript/index.ts").read_text(encoding="utf-8")
py_calls = re.findall(r'_(?:json|request)\("(GET|POST)", f?"([^"]*)"', py_text)
ts_calls = [
    (method, literal or template)
    for method, literal, template in re.findall(
        r'(?:request|raw)\("(GET|POST)", (?:"([^"]*)"|`([^`]*)`)', ts_text
    )
]

errors = []
for name, calls in (("python", py_calls), ("typescript", ts_calls)):
    if not calls:
        errors.append(f"{name}: nenhuma chamada HTTP encontrada (padrão de extração desatualizado?)")
    for method, raw_path in calls:
        route = (method.lower(), normalize(raw_path))
        if route not in documented:
            errors.append(f"{name}: {method} {raw_path} não está documentado em docs/openapi.yaml")

if errors:
    print("FALHAS:")
    for e in errors:
        print("  -", e)
    sys.exit(1)
print(f"verify_contracts: OK ({len(py_calls)} chamadas Python, {len(ts_calls)} TypeScript)")
