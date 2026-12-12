#!/usr/bin/env python3
"""Reprocessa a DLQ: aplica correções e separa o que agora é válido.

Fluxo: `ndjson_dlq.py` gera `<prefixo>.dlq.jsonl`; você corrige os registros em `correcoes.json`
(número da linha original -> JSON corrigido); este script revalida cada registro com o mesmo schema.
Saídas:
  <prefixo>.replayed.jsonl    registros recuperados, prontos para o platform
  <prefixo>.still-dlq.jsonl   registros que continuam inválidos (classe e erro atualizados)
Uso: python3 tools/ndjson_replay.py --dlq vendas.dlq.jsonl --fixes correcoes.json --out vendas
"""
import argparse
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from ndjson_dlq import split  # noqa: E402


def replay(dlq_entries, fixes):
    """Devolve (recuperados, pendentes). `fixes` mapeia número da linha (str) para o texto corrigido."""
    recovered, pending = [], []
    for entry in dlq_entries:
        text = fixes.get(str(entry["line"]), entry["raw"])
        valid, dlq = split([text])
        if valid:
            recovered.append(valid[0])
        elif dlq:
            pending.append({"line": entry["line"], "class": dlq[0]["class"], "error": dlq[0]["error"], "raw": text})
        else:
            pending.append({"line": entry["line"], "class": "correcao_vazia",
                            "error": "correção vazia ou comentário", "raw": text})
    return recovered, pending


def main(argv=None):
    ap = argparse.ArgumentParser(description="Reprocessa a DLQ com correções e separa o que foi recuperado.")
    ap.add_argument("--dlq", required=True, help="arquivo .dlq.jsonl gerado por ndjson_dlq.py")
    ap.add_argument("--fixes", help="JSON {linha: texto corrigido}")
    ap.add_argument("--out", required=True, help="prefixo dos arquivos de saída")
    args = ap.parse_args(argv)
    entries = [json.loads(x) for x in pathlib.Path(args.dlq).read_text(encoding="utf-8").splitlines() if x.strip()]
    fixes = {}
    if args.fixes:
        fixes = {str(k): v for k, v in json.loads(pathlib.Path(args.fixes).read_text(encoding="utf-8")).items()}
    recovered, pending = replay(entries, fixes)
    pathlib.Path(f"{args.out}.replayed.jsonl").write_text("".join(r + "\n" for r in recovered), encoding="utf-8")
    pathlib.Path(f"{args.out}.still-dlq.jsonl").write_text(
        "".join(json.dumps(p, ensure_ascii=False) + "\n" for p in pending), encoding="utf-8")
    print(f"recuperados={len(recovered)} pendentes={len(pending)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
