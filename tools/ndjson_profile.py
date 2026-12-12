#!/usr/bin/env python3
"""Analisa um NDJSON antes de rodar o `platform`: simula o watermark e estima a tolerância necessária.

Modelo (o mesmo de src/watermark.rs):
  - o watermark é o máximo de (event_time - out_of_orderness) observado até então;
  - um registro é atrasado se event_time < watermark, e descartado se event_time < watermark - allowed_lateness;
  - a classificação usa o watermark ANTES de o próprio registro avançá-lo (ordem de chegada).
Registros sem event_time não entram na simulação (o motor deriva o tempo pela posição da linha).
Registros inválidos para o schema são contados à parte (ver tools/ndjson_dlq.py).

Uso: python3 tools/ndjson_profile.py entrada.jsonl --out-of-orderness 500 --allowed-lateness 1000
"""
import argparse
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from ndjson_dlq import split  # noqa: E402


def simulate(valid_lines, out_of_orderness=0, allowed_lateness=0):
    watermark = None
    stats = {
        "registros": 0, "sem_event_time": 0, "pontuais": 0,
        "atrasados_aceitos": 0, "descartados": 0, "tolerancia_necessaria_ms": 0,
    }
    keys = set()
    min_t = max_t = None
    for line in valid_lines:
        rec = json.loads(line)
        stats["registros"] += 1
        keys.add(rec["key"])
        if "event_time" not in rec:
            stats["sem_event_time"] += 1
            continue
        t = rec["event_time"]
        min_t = t if min_t is None else min(min_t, t)
        max_t = t if max_t is None else max(max_t, t)
        if watermark is None or t >= watermark:
            stats["pontuais"] += 1
        else:
            lateness = watermark - t
            stats["tolerancia_necessaria_ms"] = max(stats["tolerancia_necessaria_ms"], lateness)
            if lateness <= allowed_lateness:
                stats["atrasados_aceitos"] += 1
            else:
                stats["descartados"] += 1
        candidate = t - max(out_of_orderness, 0)
        watermark = candidate if watermark is None else max(watermark, candidate)
    stats["chaves_distintas"] = len(keys)
    stats["event_time_min"] = min_t
    stats["event_time_max"] = max_t
    stats["out_of_orderness_ms"] = out_of_orderness
    stats["allowed_lateness_ms"] = allowed_lateness
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description="Simula o watermark de um NDJSON e estima a tolerância necessária.")
    ap.add_argument("input", help="arquivo NDJSON")
    ap.add_argument("--out-of-orderness", type=int, default=0, help="desordem limitada em ms (igual ao platform)")
    ap.add_argument("--allowed-lateness", type=int, default=0, help="tolerância a atrasos em ms (igual ao platform)")
    ap.add_argument("--json", action="store_true", help="imprime o resultado em JSON")
    args = ap.parse_args(argv)
    lines = pathlib.Path(args.input).read_text(encoding="utf-8").splitlines()
    valid, dlq = split(lines)
    stats = simulate(valid, args.out_of_orderness, args.allowed_lateness)
    stats["rejeitados_schema"] = len(dlq)
    if args.json:
        print(json.dumps(stats, ensure_ascii=False, indent=2))
        return 0
    for name, value in stats.items():
        print(f"{name}: {value}")
    needed = stats["tolerancia_necessaria_ms"]
    if stats["descartados"]:
        print(f"sugestão: --allowed-lateness {needed} evita qualquer descarte com esta desordem")
    return 0


if __name__ == "__main__":
    sys.exit(main())
