#!/usr/bin/env python3
"""Estima a memória de estado do motor a partir da cardinalidade de chaves.

Modelo aproximado (estimativa, não medida):
  entradas de estado = chaves distintas x janelas abertas simultaneamente;
  janelas abertas    = ceil((allowed_lateness + out_of_orderness) / window_ms) + 1;
  bytes              = entradas x (bytes médios da chave + overhead por entrada).
O overhead por entrada é um parâmetro (--overhead-bytes, padrão 64) e deve ser calibrado com uma medida real.

Uso: python3 tools/ndjson_cardinality.py entrada.jsonl --window-ms 1000 --allowed-lateness 2000
"""
import argparse
import json
import math
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from ndjson_dlq import split  # noqa: E402


def estimate(valid_lines, window_ms, allowed_lateness=0, out_of_orderness=0, overhead_bytes=64):
    if window_ms <= 0:
        raise ValueError("window_ms deve ser > 0")
    key_bytes = {}
    for line in valid_lines:
        key = json.loads(line)["key"]
        key_bytes[key] = len(key.encode("utf-8"))
    distinct = len(key_bytes)
    avg_key = sum(key_bytes.values()) / distinct if distinct else 0.0
    windows = math.ceil((max(allowed_lateness, 0) + max(out_of_orderness, 0)) / window_ms) + 1
    entries = distinct * windows
    return {
        "chaves_distintas": distinct,
        "bytes_medios_por_chave": round(avg_key, 2),
        "janelas_abertas": windows,
        "entradas_de_estado": entries,
        "bytes_estimados": int(entries * (avg_key + overhead_bytes)),
        "overhead_bytes": overhead_bytes,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description="Estima a memória de estado a partir da cardinalidade de chaves.")
    ap.add_argument("input")
    ap.add_argument("--window-ms", type=int, required=True)
    ap.add_argument("--allowed-lateness", type=int, default=0)
    ap.add_argument("--out-of-orderness", type=int, default=0)
    ap.add_argument("--overhead-bytes", type=int, default=64)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    lines = pathlib.Path(args.input).read_text(encoding="utf-8").splitlines()
    valid, _ = split(lines)
    result = estimate(valid, args.window_ms, args.allowed_lateness, args.out_of_orderness, args.overhead_bytes)
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        for name, value in result.items():
            print(f"{name}: {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
