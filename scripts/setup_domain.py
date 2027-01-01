#!/usr/bin/env python3
"""Заменяет example.com на ваш домен во всех файлах app/, config/ и systemd/."""
import pathlib, sys

if len(sys.argv) != 2 or "." not in sys.argv[1]:
    print("Использование: python3 scripts/setup_domain.py yourdomain.com")
    sys.exit(1)

new_dom = sys.argv[1].strip().lower().removeprefix("https://").removeprefix("http://").strip("/")
root = pathlib.Path(__file__).resolve().parent.parent
exts = {".py", ".service", ".timer", ".example", ".yml", ".yaml"}
changed = 0

for sub in ("app", "config", "systemd"):
    for p in sorted((root / sub).rglob("*")):
        if not p.is_file():
            continue
        if p.suffix not in exts and p.name != "Caddyfile.example":
            continue
        txt = p.read_text(encoding="utf-8", errors="ignore")
        if "example.com" in txt or "EXAMPLE.COM" in txt:
            nxt = txt.replace("example.com", new_dom).replace("EXAMPLE.COM", new_dom.upper())
            p.write_text(nxt, encoding="utf-8")
            changed += 1

print(f"Готово: домен {new_dom} прописан в {changed} файлах.")
