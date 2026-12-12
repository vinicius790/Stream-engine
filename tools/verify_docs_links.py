#!/usr/bin/env python3
"""Verifica que os links relativos dos arquivos Markdown apontam para arquivos ou pastas existentes."""
import pathlib
import re
import sys
from urllib.parse import unquote

ROOT = pathlib.Path(__file__).resolve().parent.parent
SKIP_DIRS = {"target", "node_modules", "dist", ".git"}
LINK = re.compile(r"\]\(([^)\s]+)\)")
broken = []
checked = 0

for md in ROOT.rglob("*.md"):
    if SKIP_DIRS & set(md.relative_to(ROOT).parts):
        continue
    for target in LINK.findall(md.read_text(encoding="utf-8", errors="ignore")):
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        path = unquote(target.split("#", 1)[0])
        if not path:
            continue
        checked += 1
        if not (md.parent / path).exists():
            broken.append(f"{md.relative_to(ROOT)} -> {target}")

if broken:
    print(f"FALHAS: {len(broken)} link(s) quebrado(s):")
    for b in broken:
        print("  -", b)
    sys.exit(1)
print(f"verify_docs_links: OK ({checked} links relativos)")
