#!/usr/bin/env python3
"""Confere que subcomandos e flags citados na documentação e nos scripts existem na CLI (src/main.rs).

A CLI usa clap derive: subcomandos vêm das variantes de `enum Cmd` (kebab-case) e flags vêm dos campos
com `#[arg(...)]` (snake_case vira --kebab-case, salvo `long = "..."`).
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
src = (ROOT / "src/main.rs").read_text(encoding="utf-8")


def kebab(name):
    return re.sub(r"(?<!^)(?=[A-Z])", "-", name).lower()


enum = re.search(r"enum Cmd \{(.*?)\n\}", src, re.S)
if not enum:
    print("FALHA: enum Cmd não encontrado em src/main.rs")
    sys.exit(1)
subcommands = {kebab(v) for v in re.findall(r"^\s{4}([A-Z]\w*)\s*[({,]", enum.group(1), re.M)}

flags = {"help", "version"}
# Atributos `#[arg(...)]` seguidos do nome do campo, em qualquer posição (inline ou em linhas separadas).
for attr, field in re.findall(r"#\[arg\(([^\]]*)\)\]\s*(?:pub\s+)?(\w+)\s*:", src):
    m = re.search(r'long\s*=\s*"([\w-]+)"', attr)
    flags.add(m.group(1) if m else field.replace("_", "-"))

CARGO_FLAGS = {"locked", "release", "quiet", "all-targets", "lib", "bin", "all", "check", "features", "frozen", "offline",
               "example", "examples", "test", "tests", "bench", "benches", "package", "workspace", "verbose"}
# Linhas de exemplos/binários auxiliares têm parser próprio: suas flags não pertencem à CLI principal.
OTHER_TARGET = re.compile(r"--(example|bin|test|bench)\b")
DOC_FILES = [p for p in ROOT.rglob("*.md")
             if not ({"target", "node_modules", "dist", ".git", "plans", "qa"} & set(p.relative_to(ROOT).parts))
             and p.name != "CHANGELOG.md"]
SCRIPT_FILES = list((ROOT / "scripts").glob("*.sh")) + list((ROOT / "scripts").glob("*.ps1"))
CMD = re.compile(r"(?:stream-engine(?:\.exe)?|cargo run (?:-q |--locked |--release )*--)\s+([a-z][\w-]*)")
errors, checked = [], 0

for path in DOC_FILES + SCRIPT_FILES:
    for n, line in enumerate(path.read_text(encoding="utf-8", errors="ignore").splitlines(), 1):
        if "stream-engine" not in line and "cargo run" not in line:
            continue
        where = f"{path.relative_to(ROOT)}:{n}"
        for sub in CMD.findall(line):
            checked += 1
            if sub not in subcommands:
                errors.append(f"{where}: subcomando '{sub}' não existe na CLI")
        if OTHER_TARGET.search(line):
            continue
        for flag in re.findall(r"(?<![\w-])--([a-z][a-z0-9-]*)", line):
            if flag in CARGO_FLAGS:
                continue
            checked += 1
            if flag not in flags:
                errors.append(f"{where}: flag '--{flag}' não existe na CLI")

if errors:
    print(f"FALHAS: {len(errors)} referência(s) inexistente(s):")
    for e in errors:
        print("  -", e)
    sys.exit(1)
print(f"verify_cli_docs: OK ({len(subcommands)} subcomandos, {len(flags)} flags, {checked} referências)")
