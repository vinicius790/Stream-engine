#!/usr/bin/env python3
"""CLI do plano de controle REST do Stream Engine (usa o SDK em bindings/python).

Token: variável de ambiente STREAM_ENGINE_TOKEN (nunca como argumento). URL: --url ou STREAM_ENGINE_URL.
Exemplos:
  streamctl.py health
  streamctl.py jobs create --name vendas --kind ndjson --label input=vendas.jsonl
  streamctl.py jobs wait 3 --timeout 120
  streamctl.py state get sku:A
"""
import argparse
import json
import os
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "bindings" / "python"))
import stream_engine_sdk as sdk  # noqa: E402


def build_parser():
    p = argparse.ArgumentParser(prog="streamctl", description="CLI do plano de controle do Stream Engine.")
    p.add_argument("--url", default=os.environ.get("STREAM_ENGINE_URL", "http://127.0.0.1:8080"))
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("health")
    sub.add_parser("metrics")
    jobs = sub.add_parser("jobs").add_subparsers(dest="action", required=True)
    jobs.add_parser("list")
    create = jobs.add_parser("create")
    create.add_argument("--name", required=True)
    create.add_argument("--kind", required=True)
    create.add_argument("--label", action="append", default=[], metavar="K=V")
    for name in ("get", "cancel"):
        jobs.add_parser(name).add_argument("id")
    wait = jobs.add_parser("wait")
    wait.add_argument("id")
    wait.add_argument("--timeout", type=float, default=60.0)
    state = sub.add_parser("state").add_subparsers(dest="action", required=True)
    state.add_parser("get").add_argument("key")
    return p


def parse_labels(items):
    labels = {}
    for item in items:
        if "=" not in item:
            raise ValueError(f"label inválido (use K=V): {item}")
        key, value = item.split("=", 1)
        labels[key] = value
    return labels


def main(argv=None, out=sys.stdout):
    args = build_parser().parse_args(argv)
    client = sdk.ControlPlaneClient(args.url, os.environ.get("STREAM_ENGINE_TOKEN", ""))
    try:
        if args.cmd == "health":
            result = client.health()
        elif args.cmd == "metrics":
            result = client.metrics()
        elif args.cmd == "jobs":
            if args.action == "list":
                result = client.list_jobs()
            elif args.action == "create":
                result = client.create_job(args.name, args.kind, parse_labels(args.label))
            elif args.action == "get":
                result = client.get_job(args.id)
            elif args.action == "cancel":
                result = client.cancel_job(args.id)
            else:
                result = client.wait_job(args.id, timeout=args.timeout)
        else:
            result = client.get_state(args.key)
    except ValueError as err:
        print(f"erro de uso: {err}", file=sys.stderr)
        return 2
    except sdk.StreamEngineError as err:
        print(f"erro: {err}", file=sys.stderr)
        return 1
    if isinstance(result, str):
        out.write(result + "\n")
    else:
        out.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
