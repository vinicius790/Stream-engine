#!/usr/bin/env python3
"""Separa um NDJSON em registros válidos e uma fila de mortos (DLQ) classificada por classe de erro.

Roteamento por classe, como em pipelines de stream processing: cada rejeição recebe uma classe
(json_invalido, campo_obrigatorio, campo_nao_permitido, tipo_invalido, valor_invalido) e a linha
original é preservada para replay após correção. Usa o contrato de schemas/ndjson-input.schema.json.

Saídas:
  <prefixo>.valid.jsonl  registros válidos, prontos para o `platform`
  <prefixo>.dlq.jsonl    rejeições: {"line", "class", "error", "raw"}
Uso: python3 tools/ndjson_dlq.py entrada.jsonl --out prefixo
"""
import argparse
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from jsonschema_lite import validate  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parent.parent
SCHEMA = json.loads((ROOT / "schemas/ndjson-input.schema.json").read_text(encoding="utf-8"))

# (trecho da mensagem de erro, classe). A ordem importa: o primeiro trecho que casar define a classe.
CLASSES = [
    ("campo obrigatório ausente", "campo_obrigatorio"),
    ("campo não permitido", "campo_nao_permitido"),
    ("esperado ", "tipo_invalido"),
    ("comprimento mínimo", "valor_invalido"),
]


def classify(error):
    for needle, cls in CLASSES:
        if needle in error:
            return cls
    return "regra_invalida"


def split(lines, schema=SCHEMA):
    """Devolve (validos, dlq). Linhas vazias e comentários (#) são ignorados."""
    valid, dlq = [], []
    for number, line in enumerate(lines, 1):
        text = line.rstrip("\n")
        if not text.strip() or text.lstrip().startswith("#"):
            continue
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as err:
            dlq.append({"line": number, "class": "json_invalido", "error": err.msg, "raw": text})
            continue
        errors = validate(schema, obj)
        if errors:
            dlq.append({"line": number, "class": classify(errors[0]), "error": errors[0], "raw": text})
        else:
            valid.append(text)
    return valid, dlq


def main(argv=None):
    ap = argparse.ArgumentParser(description="Separa NDJSON válido e DLQ por classe de erro.")
    ap.add_argument("input", help="arquivo NDJSON de entrada")
    ap.add_argument("--out", required=True, help="prefixo dos arquivos de saída")
    args = ap.parse_args(argv)
    lines = pathlib.Path(args.input).read_text(encoding="utf-8").splitlines()
    valid, dlq = split(lines)
    pathlib.Path(f"{args.out}.valid.jsonl").write_text("".join(v + "\n" for v in valid), encoding="utf-8")
    pathlib.Path(f"{args.out}.dlq.jsonl").write_text(
        "".join(json.dumps(d, ensure_ascii=False) + "\n" for d in dlq), encoding="utf-8")
    counts = {}
    for d in dlq:
        counts[d["class"]] = counts.get(d["class"], 0) + 1
    print(f"válidos={len(valid)} rejeitados={len(dlq)} por_classe={json.dumps(counts, ensure_ascii=False, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
