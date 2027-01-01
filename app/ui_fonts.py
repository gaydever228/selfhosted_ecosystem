#!/usr/bin/env python3
import json, os, pathlib, sqlite3

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"

FONT_CATALOG = [
    {"id": "system",         "label": "System Sans (по умолч.)", "family": 'system-ui, -apple-system, "Segoe UI", sans-serif',          "gfont": ""},
    {"id": "serif",          "label": "Serif (системный)",       "family": 'Georgia, "Times New Roman", "Liberation Serif", serif',       "gfont": ""},
    {"id": "mono",           "label": "Mono (системный)",        "family": 'ui-monospace, "SF Mono", "JetBrains Mono", monospace',        "gfont": ""},
    {"id": "inter",          "label": "Inter",                   "family": '"Inter", system-ui, -apple-system, sans-serif',               "gfont": "Inter:wght@400;500;600;700"},
    {"id": "ibm-plex-sans",  "label": "IBM Plex Sans",           "family": '"IBM Plex Sans", system-ui, -apple-system, sans-serif',       "gfont": "IBM+Plex+Sans:wght@400;500;600;700"},
    {"id": "manrope",        "label": "Manrope",                 "family": '"Manrope", system-ui, -apple-system, sans-serif',             "gfont": "Manrope:wght@400;500;600;700"},
    {"id": "onest",          "label": "Onest",                   "family": '"Onest", system-ui, -apple-system, sans-serif',               "gfont": "Onest:wght@400;500;600;700"},
    {"id": "literata",       "label": "Literata (книжный)",      "family": '"Literata", Georgia, serif',                                  "gfont": "Literata:ital,opsz,wght@0,7..72,400;0,7..72,600;0,7..72,700;1,7..72,400"},
    {"id": "pt-serif",       "label": "PT Serif (журнальный)",   "family": '"PT Serif", Georgia, serif',                                  "gfont": "PT+Serif:ital,wght@0,400;0,700;1,400"},
    {"id": "source-serif-4", "label": "Source Serif 4",          "family": '"Source Serif 4", Georgia, serif',                            "gfont": "Source+Serif+4:ital,wght@0,400;0,600;0,700;1,400"},
    {"id": "jetbrains-mono", "label": "JetBrains Mono",          "family": '"JetBrains Mono", ui-monospace, monospace',                   "gfont": "JetBrains+Mono:wght@400;500;600;700"},
]
VALID_FONT_IDS = {f["id"] for f in FONT_CATALOG}
SITE_KEYS = ("plan", "dm", "articles", "culture", "yt_script")
DEFAULT_SITE_FONTS = {k: "system" for k in SITE_KEYS}


def load_site_fonts() -> dict:
    out = dict(DEFAULT_SITE_FONTS)
    try:
        con = sqlite3.connect(DB_PATH, timeout=15)
        con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
        row = con.execute("SELECT v FROM state WHERE k='site_fonts'").fetchone()
        con.close()
        if row and row[0]:
            raw = json.loads(row[0])
            if isinstance(raw, dict):
                for k in SITE_KEYS:
                    v = str(raw.get(k) or "system").strip()
                    if v in VALID_FONT_IDS:
                        out[k] = v
    except Exception:
        pass
    return out


def save_site_fonts(patch: dict) -> dict:
    cur = load_site_fonts()
    if isinstance(patch, dict):
        for k in SITE_KEYS:
            if k in patch:
                v = str(patch.get(k) or "system").strip()
                if v in VALID_FONT_IDS:
                    cur[k] = v
    con = sqlite3.connect(DB_PATH, timeout=15)
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
    con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('site_fonts', ?)", (json.dumps(cur, ensure_ascii=False),))
    con.commit()
    con.close()
    return cur


def get_payload() -> dict:
    return {"fonts": load_site_fonts(), "catalog": FONT_CATALOG}
