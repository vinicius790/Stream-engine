#!/usr/bin/env python3
"""Valida os dados de exemplo e os exemplos de docs/DATA_FORMAT.md contra os schemas em schemas/."""
import json
import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from jsonschema_lite import validate  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parent.parent
inp = json.loads((ROOT / "schemas/ndjson-input.schema.json").read_text(encoding="utf-8"))
out = json.loads((ROOT / "schemas/ndjson-output.schema.json").read_text(encoding="utf-8"))
errors = []
counts = {"arquivos": 0, "exemplos_doc": 0, "registros": 0}


def check_lines(lines, schema, label):
    n = 0
    for i, line in enumerate(lines, 1):
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        n += 1
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as err:
            errors.append(f"{label}:{i}: JSON inválido ({err.msg})")
            continue
        errors.extend(f"{label}:{i}: {e}" for e in validate(schema, obj))
    return n


for path in sorted((ROOT / "data").glob("*.jsonl")):
    counts["arquivos"] += 1
    counts["registros"] += check_lines(path.read_text(encoding="utf-8").splitlines(), inp, str(path.relative_to(ROOT)))

doc = (ROOT / "docs/DATA_FORMAT.md").read_text(encoding="utf-8")
for kind, schema in (("ndjson-input", inp), ("ndjson-output", out)):
    blocks = re.findall(rf"```{kind}\n(.*?)```", doc, re.S)
    if not blocks:
        errors.append(f"docs/DATA_FORMAT.md: nenhum bloco ```{kind}``` encontrado")
    for block in blocks:
        counts["exemplos_doc"] += 1
        counts["registros"] += check_lines(block.splitlines(), schema, f"docs/DATA_FORMAT.md[{kind}]")

if errors:
    print("FALHAS:")
    for e in errors:
        print("  -", e)
    sys.exit(1)
print(f"verify_data: OK ({counts['arquivos']} arquivos, {counts['exemplos_doc']} exemplos, {counts['registros']} registros)")
