#!/usr/bin/env python3
"""Gera tipos TypeScript e Python (TypedDict) a partir de components.schemas em docs/openapi.yaml.

O contrato OpenAPI é a fonte da verdade dos clientes. Gera:
  bindings/typescript/types.ts          interfaces e uniões de literais
  bindings/python/stream_engine_types.py TypedDict (campos opcionais em total=False)
Uso: python3 tools/gen_types.py           escreve os arquivos
     python3 tools/gen_types.py --check   sai com 1 se os arquivos gerados divergirem do contrato
Ferramentas maiores existem (openapi-typescript, datamodel-code-generator), mas exigem instalação;
este gerador cobre apenas o subconjunto usado aqui e não tem dependências além de PyYAML.
"""
import argparse
import json
import pathlib
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
SPEC = ROOT / "docs/openapi.yaml"
OUT_TS = ROOT / "bindings/typescript/types.ts"
OUT_PY = ROOT / "bindings/python/stream_engine_types.py"
RENAMES = {"Error": "ApiError"}  # evita colisão com o Error global do TypeScript
HEADER = "Gerado por tools/gen_types.py a partir de docs/openapi.yaml. NÃO EDITE à mão."


def name_of(ref):
    name = ref.rsplit("/", 1)[1]
    return RENAMES.get(name, name)


def _one_line(text):
    return " ".join(text.split())


def ts_type(schema):
    if "$ref" in schema:
        return name_of(schema["$ref"])
    if "enum" in schema:
        return " | ".join(json.dumps(v) for v in schema["enum"])
    kind = schema.get("type")
    if kind == "string":
        return "string"
    if kind in ("integer", "number"):
        return "number"
    if kind == "boolean":
        return "boolean"
    if kind == "array":
        return f"Array<{ts_type(schema['items'])}>"
    if kind == "object":
        if "properties" in schema:
            raise ValueError("objeto inline com propriedades não é suportado: use $ref")
        extra = schema.get("additionalProperties")
        return f"Record<string, {ts_type(extra)}>" if isinstance(extra, dict) else "Record<string, unknown>"
    raise ValueError(f"schema não suportado: {schema}")


def ts_decl(name, schema):
    lines = []
    if schema.get("description"):
        lines.append(f"/** {_one_line(schema['description'])} */")
    if schema.get("type") == "object" and "properties" in schema:
        required = set(schema.get("required", []))
        lines.append(f"export interface {name} {{")
        for prop, sub in schema["properties"].items():
            if sub.get("description"):
                lines.append(f"  /** {_one_line(sub['description'])} */")
            lines.append(f"  {prop}{'' if prop in required else '?'}: {ts_type(sub)};")
        lines.append("}")
    else:
        lines.append(f"export type {name} = {ts_type(schema)};")
    return "\n".join(lines)


def py_type(schema):
    if "$ref" in schema:
        return f'"{name_of(schema["$ref"])}"'
    if "enum" in schema:
        return "Literal[" + ", ".join(json.dumps(v) for v in schema["enum"]) + "]"
    kind = schema.get("type")
    simple = {"string": "str", "integer": "int", "number": "float", "boolean": "bool"}
    if kind in simple:
        return simple[kind]
    if kind == "array":
        return f"List[{py_type(schema['items'])}]"
    if kind == "object":
        if "properties" in schema:
            raise ValueError("objeto inline com propriedades não é suportado: use $ref")
        extra = schema.get("additionalProperties")
        return f"Dict[str, {py_type(extra)}]" if isinstance(extra, dict) else "Dict[str, Any]"
    raise ValueError(f"schema não suportado: {schema}")


def py_decl(name, schema):
    if not (schema.get("type") == "object" and "properties" in schema):
        return f"{name} = {py_type(schema)}"
    props = schema["properties"]
    required = [p for p in props if p in schema.get("required", [])]
    optional = [p for p in props if p not in schema.get("required", [])]
    fields = lambda names: [f"    {p}: {py_type(props[p])}" for p in names] or ["    pass"]  # noqa: E731
    if not optional:
        return "\n".join([f"class {name}(TypedDict):"] + fields(required))
    if not required:
        return "\n".join([f"class {name}(TypedDict, total=False):"] + fields(optional))
    base = f"_{name}Required"
    return "\n".join(
        [f"class {base}(TypedDict):"] + fields(required) + ["", "", f"class {name}({base}, total=False):"] + fields(optional)
    )


def render(spec):
    schemas = spec["components"]["schemas"]
    ts = [f"// {HEADER}", ""]
    py = [f'"""{HEADER}"""', "from typing import Any, Dict, List, Literal, TypedDict  # noqa: F401", ""]
    for raw_name, schema in schemas.items():
        name = RENAMES.get(raw_name, raw_name)
        ts += [ts_decl(name, schema), ""]
        py += ["", py_decl(name, schema), ""]
    return "\n".join(ts).rstrip() + "\n", "\n".join(py).rstrip() + "\n"


def check():
    """Devolve a lista de arquivos gerados que divergem do contrato."""
    ts, py = render(yaml.safe_load(SPEC.read_text(encoding="utf-8")))
    drift = []
    for path, text in ((OUT_TS, ts), (OUT_PY, py)):
        if not path.exists() or path.read_text(encoding="utf-8") != text:
            drift.append(str(path.relative_to(ROOT)))
    return drift


def main(argv=None):
    ap = argparse.ArgumentParser(description="Gera tipos dos clientes a partir do contrato OpenAPI.")
    ap.add_argument("--check", action="store_true", help="falha se os arquivos gerados divergirem do contrato")
    args = ap.parse_args(argv)
    if args.check:
        drift = check()
        if drift:
            print("FALHAS: tipos desatualizados em relação ao OpenAPI (rode tools/gen_types.py):")
            for d in drift:
                print("  -", d)
            return 1
        print("gen_types: OK (tipos gerados em dia com docs/openapi.yaml)")
        return 0
    ts, py = render(yaml.safe_load(SPEC.read_text(encoding="utf-8")))
    OUT_TS.write_text(ts, encoding="utf-8")
    OUT_PY.write_text(py, encoding="utf-8")
    print(f"escrito: {OUT_TS.relative_to(ROOT)}, {OUT_PY.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
