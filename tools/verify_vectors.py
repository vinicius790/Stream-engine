#!/usr/bin/env python3
"""Verifica tests/VECTORS.md: cada linha `<idx hex> <h64>` deve ser
FNV-1a-64(b"02-03-stream-engine" + str(idx decimal)). Saída != 0 em falha.
Também valida formato (512 linhas, índices sequenciais 0000..01ff).
docs/SPEC.md usa outro esquema (não identificado) e só tem o formato checado."""
import pathlib, re, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
PREFIX = b"02-03-stream-engine"


def fnv1a64(data: bytes) -> int:
    h = 0xCBF29CE484222325
    for b in data:
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def main() -> int:
    rows = re.findall(r"^([0-9a-f]{4}) ([0-9a-f]{16})$",
                      (ROOT / "tests/VECTORS.md").read_text(encoding="utf-8"), re.M)
    errors = []
    if len(rows) != 512:
        errors.append(f"VECTORS.md: esperado 512 vetores, achou {len(rows)}")
    for n, (idx, h) in enumerate(rows):
        i = int(idx, 16)
        if i != n:
            errors.append(f"índice fora de ordem: {idx} (esperado {n:04x})")
        exp = f"{fnv1a64(PREFIX + str(i).encode()):016x}"
        if h != exp:
            errors.append(f"{idx}: {h} != {exp}")
    spec = re.findall(r"^\| (\d+) \| ([0-9a-f]{16}) \|$",
                      (ROOT / "docs/SPEC.md").read_text(encoding="utf-8"), re.M)
    for n, (i, _) in enumerate(spec):
        if int(i) != n:
            errors.append(f"SPEC.md: índice {i} fora de ordem")
    for e in errors[:20]:
        print("FAIL", e)
    if errors:
        return 1
    print(f"OK: {len(rows)} vetores FNV-1a-64 conferem; SPEC.md {len(spec)} linhas com formato válido")
    return 0


if __name__ == "__main__":
    sys.exit(main())
