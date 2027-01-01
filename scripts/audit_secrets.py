#!/usr/bin/env python3
"""Универсальный security-аудит репозитория перед публикацией."""
import os, pathlib, re, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
FORBIDDEN_PATTERNS = [
    ("google_api_key", r"AIza[0-9A-Za-z_-]{25,}"),
    ("openrouter_key", r"sk-or-v1-[0-9a-f]{20,}"),
    ("openai_key", r"sk-(?:proj-)?[0-9A-Za-z_-]{32,}"),
    ("github_pat", r"gh[pousr]_[0-9A-Za-z]{20,}"),
    ("matrix_token", r"syt_[0-9A-Za-z_-]{15,}"),
    ("private_key", r"BEGIN (?:EC |RSA |OPENSSH )?PRIVATE KEY"),
    ("home_abs_path", r"/home/(?!YOUR_USER\b)[a-z][a-z0-9_-]{2,}/"),
]
FORBIDDEN_FILES = {
    "secrets.env", "grades_auth.json", "google_calendar.json",
    "grades_vapid.pem", "seen.db", "grades.db", "hosts.yml",
}

extra_file = os.environ.get("AUDIT_EXTRA_PATTERNS_FILE", "").strip()
if extra_file and pathlib.Path(extra_file).is_file():
    for i, ln in enumerate(pathlib.Path(extra_file).read_text(encoding="utf-8").splitlines(), 1):
        s = ln.strip()
        if s and not s.startswith("#"):
            FORBIDDEN_PATTERNS.append((f"extra_{i}", s))

errors = []
for p in sorted(ROOT.rglob("*")):
    if ".git" in p.parts or "__pycache__" in p.parts or not p.is_file():
        continue
    rel = p.relative_to(ROOT).as_posix()
    if p.name in FORBIDDEN_FILES or p.suffix in {".db", ".pem", ".sqlite", ".pyc"} or ".bak" in p.name:
        errors.append(f"[FORBIDDEN FILE] {rel}")
        continue
    if p.name == "audit_secrets.py":
        continue
    if p.suffix in {".png", ".ico", ".woff2", ".ttf", ".jpg", ".svg"}:
        continue
    txt = p.read_text(encoding="utf-8", errors="ignore")
    for lbl, pat in FORBIDDEN_PATTERNS:
        m = re.search(pat, txt, re.I)
        if m:
            errors.append(f"[{lbl}] {rel}: {m.group(0)!r}")

if errors:
    print("AUDIT FAILED:")
    for e in errors:
        print("  -", e)
    sys.exit(1)
print("AUDIT PASSED: 0 секретов и запрещённых файлов обнаружено.")
