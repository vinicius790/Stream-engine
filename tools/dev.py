#!/usr/bin/env python3
"""Ferramenta de desenvolvimento e auditoria estrutural do repositório 02-03-stream-engine."""

from __future__ import annotations

import json
import os
import py_compile
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def check_balanced_delimiters(path: Path) -> None:
    s = path.read_text(encoding="utf-8")
    i, n = 0, len(s)
    stack: list[tuple[str, int]] = []
    pairs = {")": "(", "]": "[", "}": "{"}
    while i < n:
        c = s[i]
        if c == "/" and i + 1 < n and s[i + 1] == "/":
            while i < n and s[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and s[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if s[i] == "/" and i + 1 < n and s[i + 1] == "*":
                    depth += 1
                    i += 2
                elif s[i] == "*" and i + 1 < n and s[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if c in ("r", "b") and i + 1 < n:
            j = i + 1
            if c == "b" and j < n and s[j] == "r":
                j += 1
            if c == "r" or (c == "b" and j > i + 1):
                hashes = 0
                while j < n and s[j] == "#":
                    hashes += 1
                    j += 1
                if j < n and s[j] == '"':
                    end = '"' + "#" * hashes
                    pos = s.find(end, j + 1)
                    if pos == -1:
                        raise AssertionError(f"Raw string não terminada em {path}")
                    i = pos + len(end)
                    continue
        if c == '"':
            i += 1
            while i < n:
                if s[i] == "\\":
                    i += 2
                    continue
                if s[i] == '"':
                    i += 1
                    break
                i += 1
            continue
        if c == "'":
            if i + 2 < n and s[i + 1] == "\\":
                j = i + 2
                while j < n and s[j] != "'":
                    j += 1
                i = j + 1
                continue
            elif i + 2 < n and s[i + 2] == "'":
                i += 3
                continue
        if c in "([{":
            stack.append((c, i))
        elif c in ")]}":
            if not stack or stack[-1][0] != pairs[c]:
                line = s[:i].count("\n") + 1
                raise AssertionError(f"Delimitador '{c}' desbalanceado em {path}:{line}")
            stack.pop()
        i += 1
    if stack:
        ch, pos = stack[-1]
        line = s[:pos].count("\n") + 1
        raise AssertionError(f"Delimitador '{ch}' não fechado em {path}:{line}")


def cmd_audit() -> int:
    required_dirs = [
        "src", "tests", "examples", "benches", "specs", "web",
        "include", "bindings", "deploy", "scripts", "tools", "docs", "qa", "fixtures", "data",
    ]
    for d in required_dirs:
        if not (ROOT / d).is_dir():
            print(f"FAIL: diretório obrigatório ausente: {d}")
            return 1

    rs_count = 0
    for path in sorted(ROOT.rglob("*.rs")):
        if "target" in path.parts:
            continue
        check_balanced_delimiters(path)
        rs_count += 1

    for jf in sorted(ROOT.rglob("*.json")):
        if "target" in jf.parts:
            continue
        json.loads(jf.read_text(encoding="utf-8"))

    for pf in sorted(ROOT.rglob("*.py")):
        if "target" in pf.parts:
            continue
        py_compile.compile(str(pf), doraise=True)

    subprocess.run([sys.executable, str(ROOT / "tools/verify_vectors.py")], cwd=ROOT, check=True)
    subprocess.run([sys.executable, str(ROOT / "tools/verify_ac.py"), "--static-only"], cwd=ROOT, check=True)
    subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "bindings/python", "-p", "test_*.py"], cwd=ROOT, check=True)

    print(f"AUDIT OK: {rs_count} arquivos Rust balanceados, JSON/Python válidos, 512 vetores e ACs estáticos aprovados.")
    return 0


def cmd_check() -> int:
    rc = cmd_audit()
    if rc != 0:
        return rc
    for cmd in [
        ["cargo", "check", "--lib", "--no-default-features", "--locked"],
        ["cargo", "test", "--all-targets", "--locked"],
        ["cargo", "test", "--doc", "--locked"],
    ]:
        p = subprocess.run(cmd, cwd=ROOT)
        if p.returncode != 0:
            return p.returncode
    return 0


def main() -> int:
    action = sys.argv[1] if len(sys.argv) > 1 else "audit"
    if action == "audit":
        return cmd_audit()
    if action == "check":
        return cmd_check()
    print(f"Uso: {sys.argv[0]} [audit|check]")
    return 2


if __name__ == "__main__":
    sys.exit(main())
