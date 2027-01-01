#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
import argparse, contextlib, datetime as dt, fcntl, json, os, pathlib, re, sqlite3, subprocess, sys, time, zoneinfo

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
VAULT_DIR = pathlib.Path(os.environ.get("OBSIDIAN_VAULT_DIR", pathlib.Path.home() / "vault-git")).expanduser()
GIT_LOCK_PATH = "/tmp/server_b_vault_git.lock"
KANBAN_REL = "videos/videoBan.md"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))

STAGES = [
    ("idea",    "Идея",      "ideas"),
    ("script",  "Сценарий",  "scripting"),
    ("filming", "Съёмка",    "syoming"),
    ("editing", "Монтаж",    "montajing"),
    ("polish",  "Полировка", "polish"),
    ("done",    "Готово",    "done"),
]
VALID_STAGES = {k for k, _, _ in STAGES}
STAGE_LABELS = {k: lbl for k, lbl, _ in STAGES}
STAGE_TO_KANBAN_HDR = {k: hdr for k, _, hdr in STAGES}

DEFAULT_CHECKLIST = [
    {"text": "Собрать фактуру и ссылки", "done": False},
    {"text": "Написать черновик сценария", "done": False},
    {"text": "Проверить тезисы / код / графики", "done": False},
    {"text": "Записать видео и скринкасты", "done": False},
    {"text": "Смонтировать и сделать графику", "done": False},
    {"text": "Сделать превью и заголовок", "done": False},
]


def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    return con


def init_youtube_db():
    with get_db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
        con.execute("""CREATE TABLE IF NOT EXISTS yt_projects (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            stage TEXT NOT NULL DEFAULT 'idea',
            priority INTEGER DEFAULT 2,
            summary TEXT DEFAULT '',
            checklist_json TEXT DEFAULT '[]',
            script_files_json TEXT DEFAULT '[]',
            obsidian_wiki TEXT DEFAULT '',
            target_date TEXT DEFAULT '',
            sort_order INTEGER DEFAULT 0,
            folder_rel TEXT DEFAULT '',
            main_script TEXT DEFAULT '',
            prod_file TEXT DEFAULT '',
            created_at TEXT,
            updated_at TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS yt_materials (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            url TEXT DEFAULT '',
            summary TEXT DEFAULT '',
            notes TEXT DEFAULT '',
            source TEXT DEFAULT 'manual',
            vault_rel_path TEXT DEFAULT '',
            tags TEXT DEFAULT '',
            project_id INTEGER DEFAULT NULL,
            project_ids_json TEXT DEFAULT '[]',
            used INTEGER DEFAULT 0,
            created_at TEXT,
            updated_at TEXT
        )""")
        for sql in (
            "ALTER TABLE yt_projects ADD COLUMN folder_rel TEXT DEFAULT ''",
            "ALTER TABLE yt_projects ADD COLUMN main_script TEXT DEFAULT ''",
            "ALTER TABLE yt_projects ADD COLUMN prod_file TEXT DEFAULT ''",
            "ALTER TABLE yt_materials ADD COLUMN project_ids_json TEXT DEFAULT '[]'",
        ):
            try:
                con.execute(sql)
            except sqlite3.OperationalError:
                pass
        # Миграция одиночного project_id -> project_ids_json
        for r in con.execute("SELECT id, project_id, project_ids_json FROM yt_materials WHERE project_id IS NOT NULL").fetchall():
            try:
                arr = json.loads(r["project_ids_json"] or "[]")
            except Exception:
                arr = []
            if int(r["project_id"]) not in arr:
                arr.append(int(r["project_id"]))
                con.execute("UPDATE yt_materials SET project_ids_json=? WHERE id=?", (json.dumps(arr), r["id"]))
        con.execute("CREATE INDEX IF NOT EXISTS idx_yt_mat_proj ON yt_materials(project_id)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_yt_mat_url ON yt_materials(url)")
        con.commit()


init_youtube_db()


@contextlib.contextmanager
def _git_lock():
    lf = open(GIT_LOCK_PATH, "a")
    fcntl.flock(lf, fcntl.LOCK_EX)
    try:
        yield
    finally:
        try:
            fcntl.flock(lf, fcntl.LOCK_UN)
            lf.close()
        except Exception:
            pass


def _git_run(args):
    r = subprocess.run(["git", *args], cwd=VAULT_DIR, capture_output=True, text=True, timeout=45)
    if r.returncode != 0:
        raise RuntimeError(f"Git error ({' '.join(args)}): {(r.stderr or r.stdout).strip()}")
    return r


def _git_pull_safe():
    try:
        _git_run(["pull", "--rebase", "-X", "theirs", "--autostash"])
    except Exception as e:
        print(f"[youtube_sync pull warning] {e}", file=sys.stderr)


def _git_push_safe():
    last_err = None
    for _ in range(3):
        try:
            _git_run(["pull", "--rebase", "-X", "theirs", "--autostash"])
            _git_run(["push"])
            return
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise last_err


def _norm(s: str) -> str:
    return re.sub(r"[^a-zа-яё0-9]+", "", (s or "").lower())


def _safe_name(title: str, fallback: str = "project") -> str:
    s = re.sub(r'[\\/*?:"<>|]', "", (title or "")).strip()
    s = re.sub(r"\s+", " ", s)
    return s[:75].strip(" .") or fallback


def _strip_frontmatter(md_text: str) -> str:
    m = re.match(r"^---\r?\n.*?\r?\n---(?:\r?\n|$)(.*)", md_text or "", re.S)
    return m.group(1) if m else (md_text or "")


def _script_metrics(md_text: str) -> dict:
    body = _strip_frontmatter(md_text)
    body_no_code = re.sub(r"```[\s\S]*?```", " ", body)
    notes_count = len(re.findall(r"==((?:(?!==|\r?\n\r?\n)[\s\S])+?)==", body_no_code))
    spoken = re.sub(r"%%[\s\S]*?%%", " ", body_no_code)
    spoken = re.sub(r"^[ \t]*>.*$", " ", spoken, flags=re.M)
    spoken = re.sub(r"\(\s*==(?:(?!==|\r?\n\r?\n)[\s\S])+?==\s*\)", " ", spoken)
    spoken = re.sub(r"==(?:(?!==|\r?\n\r?\n)[\s\S])+?==", " ", spoken)
    spoken = re.sub(r"\[\[[^\]|]+\|([^\]]+)\]\]", r"\1", spoken)
    spoken = re.sub(r"\[\[([^\]]+)\]\]", r"\1", spoken)
    spoken = re.sub(r"<[^>]+>", " ", spoken)
    spoken = re.sub(r"https?://\S+", " ", spoken)
    words = len(re.findall(r"[A-Za-zА-Яа-яЁё0-9]+", spoken))
    est_min = round(words / 130.0, 1) if words > 0 else 0.0
    first_line = ""
    for ln in body.splitlines():
        s = ln.strip().lstrip("#>-* ").strip()
        if len(s) >= 6:
            first_line = s[:120]
            break
    return {"words": words, "notes_count": notes_count, "chars": len(md_text or ""), "est_min": est_min, "preview": first_line}


def _resolve_safe_vault_path(rel_path: str, allow_dir: bool = False) -> pathlib.Path:
    rel = (rel_path or "").strip().lstrip("/")
    if not rel or ".." in pathlib.Path(rel).parts:
        raise ValueError("Некорректный путь")
    if any(part.startswith(".") for part in pathlib.Path(rel).parts):
        raise ValueError("Скрытые пути недоступны")
    root = VAULT_DIR.resolve()
    target = (root / rel).resolve()
    if not str(target).startswith(str(root) + os.sep):
        raise ValueError("Путь за пределами хранилища")
    if not allow_dir and target.suffix.lower() not in {".md", ".txt"}:
        raise ValueError("Поддерживаются только .md и .txt файлы")
    return target


def _list_md_in_folder(folder_rel: str) -> list:
    if not folder_rel:
        return []
    try:
        fdir = _resolve_safe_vault_path(folder_rel, allow_dir=True)
    except ValueError:
        return []
    if not fdir.is_dir():
        return []
    out = []
    for p in sorted(fdir.rglob("*.md")):
        if p.name.startswith("."):
            continue
        rel = p.relative_to(VAULT_DIR.resolve()).as_posix()
        if rel == KANBAN_REL:
            continue
        out.append(rel)
    return out


def _find_matching_vault_file(wiki_target: str, all_md_files: list) -> str:
    raw = (wiki_target or "").split("|", 1)[0].strip()
    if not raw:
        return ""
    raw_no_ext = raw[:-3] if raw.lower().endswith(".md") else raw
    low_rel = raw_no_ext.lower()
    low_stem = pathlib.Path(raw_no_ext).stem.lower()
    norm_stem = _norm(low_stem)

    exact_hits = []
    for rel in all_md_files:
        rl = rel[:-3].lower() if rel.lower().endswith(".md") else rel.lower()
        st = pathlib.Path(rel).stem.lower()
        if rl == low_rel or st == low_stem or _norm(st) == norm_stem:
            prio = 0 if rel.startswith("videos/") else 1
            exact_hits.append((prio, len(rel), rel))
    if exact_hits:
        exact_hits.sort()
        return exact_hits[0][2]

    base_clean = re.sub(r"^(?:\d+(?:\.\d+)?\s*[-—]\s*)", "", low_stem).strip()
    base_clean = re.sub(r"\s+\d+$", "", base_clean).strip()
    n_base = _norm(base_clean)
    if len(n_base) >= 8:
        for rel in all_md_files:
            if not rel.startswith("videos/"):
                continue
            nst = _norm(pathlib.Path(rel).stem)
            if n_base in nst or (len(nst) >= 8 and nst in n_base):
                return rel
    return ""


def _heading_to_stage(h: str) -> str:
    low = (h or "").strip().lower()
    if any(k in low for k in ("idea", "иде")):
        return "idea"
    if any(k in low for k in ("script", "сценар")):
        return "script"
    if any(k in low for k in ("syom", "film", "съем", "съём", "запис")):
        return "filming"
    if any(k in low for k in ("montaj", "edit", "монтаж")):
        return "editing"
    if any(k in low for k in ("polish", "полир", "превью", "доработ")):
        return "polish"
    if any(k in low for k in ("done", "готов", "опубл", "вышл")):
        return "done"
    return "idea"


def import_from_videoban(pull_first: bool = True) -> dict:
    if not VAULT_DIR.is_dir():
        return {"imported": 0, "updated": 0, "linked_files": 0}

    with _git_lock():
        if pull_first:
            _git_pull_safe()
        kb_path = VAULT_DIR / KANBAN_REL
        if not kb_path.is_file():
            return {"imported": 0, "updated": 0, "linked_files": 0}
        md_text = kb_path.read_text(encoding="utf-8", errors="ignore")
        all_md = [
            p.relative_to(VAULT_DIR).as_posix()
            for p in sorted(VAULT_DIR.rglob("*.md"))
            if not any(part.startswith(".") for part in p.relative_to(VAULT_DIR).parts)
        ]

    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    cur_stage = "idea"
    parsed_cards = []
    for ln in md_text.splitlines():
        s = ln.strip()
        if s.startswith("%%"):
            break
        if s.startswith("## "):
            cur_stage = _heading_to_stage(s[3:])
            continue
        m = re.match(r"^-\s*\[([ xX])\]\s+(.+)$", s)
        if not m:
            continue
        raw_item = m.group(2).strip()
        wiki_m = re.search(r"\[\[([^\]]+)\]\]", raw_item)
        wiki_name = wiki_m.group(1).strip() if wiki_m else ""
        disp_title = re.sub(r"\[\[([^\]|]+)\|([^\]]+)\]\]", r"\2", raw_item)
        disp_title = re.sub(r"\[\[([^\]]+)\]\]", r"\1", disp_title).strip()
        if not disp_title:
            continue
        matched_file = _find_matching_vault_file(wiki_name or disp_title, all_md)
        parsed_cards.append({"title": disp_title, "stage": cur_stage, "wiki": wiki_name, "file": matched_file})

    imported = updated = linked_files = 0
    with get_db() as con:
        existing_rows = [dict(r) for r in con.execute("SELECT * FROM yt_projects").fetchall()]
        by_norm = {_norm(r["title"]): r for r in existing_rows}
        by_wiki = {_norm(r["obsidian_wiki"]): r for r in existing_rows if r.get("obsidian_wiki")}

        for idx, c in enumerate(parsed_cards):
            nt = _norm(c["title"])
            nw = _norm(c["wiki"]) if c["wiki"] else ""
            ex = by_norm.get(nt) or (by_wiki.get(nw) if nw else None)
            inferred_folder = ""
            if c["file"]:
                par = pathlib.Path(c["file"]).parent.as_posix()
                if par not in {"videos", "videos/done", ".", ""}:
                    inferred_folder = par

            if ex:
                files = json.loads(ex.get("script_files_json") or "[]")
                changed = False
                if c["file"] and c["file"] not in files:
                    files.append(c["file"])
                    linked_files += 1
                    changed = True
                new_f = ex.get("folder_rel") or inferred_folder
                new_m = ex.get("main_script") or c["file"]
                if new_f != (ex.get("folder_rel") or "") or new_m != (ex.get("main_script") or "") or (c["wiki"] and not ex.get("obsidian_wiki")):
                    changed = True
                if changed:
                    con.execute(
                        "UPDATE yt_projects SET script_files_json=?, obsidian_wiki=?, folder_rel=?, main_script=?, updated_at=? WHERE id=?",
                        (json.dumps(files, ensure_ascii=False), ex.get("obsidian_wiki") or c["wiki"], new_f, new_m, now_str, ex["id"]),
                    )
                    updated += 1
                continue

            files = [c["file"]] if c["file"] else []
            if files:
                linked_files += 1
            con.execute(
                """INSERT INTO yt_projects
                   (title, stage, priority, summary, checklist_json, script_files_json, obsidian_wiki, target_date, sort_order, folder_rel, main_script, created_at, updated_at)
                   VALUES (?, ?, 2, '', '[]', ?, ?, '', ?, ?, ?, ?, ?)""",
                (c["title"], c["stage"], json.dumps(files, ensure_ascii=False), c["wiki"], idx * 10, inferred_folder, c["file"], now_str, now_str),
            )
            imported += 1

        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('yt_videoban_imported', '1')")
        con.commit()

    return {"imported": imported, "updated": updated, "linked_files": linked_files}


def export_to_videoban() -> dict:
    if not VAULT_DIR.is_dir():
        raise RuntimeError("Хранилище vault-git не найдено")

    rows = list_projects()
    by_stage = {k: [] for k, _, _ in STAGES}
    for r in rows:
        st = r["stage"] if r["stage"] in by_stage else "idea"
        by_stage[st].append(r)

    lines = ["---", "", "kanban-plugin: board", "", "---", ""]
    for st_key, _, kb_hdr in STAGES:
        lines.append(f"## {kb_hdr}")
        lines.append("")
        for r in by_stage[st_key]:
            box = "x" if st_key == "done" else " "
            wiki = (r.get("obsidian_wiki") or "").strip()
            if not wiki:
                ms = r.get("main_script") or ((r.get("script_files") or [""])[0])
                if ms:
                    wiki = pathlib.Path(ms).stem
            card_txt = f"[[{wiki}]]" if wiki else r["title"]
            lines.append(f"- [{box}] {card_txt}")
        lines.extend(["", ""])
    lines.extend(["%% kanban:settings", "```", '{"kanban-plugin":"board"}', "```", "%%", ""])
    out_md = "\n".join(lines)

    with _git_lock():
        _git_pull_safe()
        kb_path = VAULT_DIR / KANBAN_REL
        kb_path.parent.mkdir(parents=True, exist_ok=True)
        kb_path.write_text(out_md, encoding="utf-8")
        _git_run(["add", KANBAN_REL])
        st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_DIR)
        pushed = False
        if st.returncode != 0:
            _git_run(["commit", "-m", "Sync YouTube Kanban (plan.example.com)"])
            _git_push_safe()
            pushed = True
    return {"ok": True, "pushed": pushed, "projects": len(rows)}


def ensure_initial_import():
    with get_db() as con:
        done = con.execute("SELECT v FROM state WHERE k='yt_videoban_imported'").fetchone()
        cnt = con.execute("SELECT count(*) FROM yt_projects").fetchone()[0]
    if not done and cnt == 0:
        try:
            import_from_videoban(pull_first=False)
        except Exception as e:
            print(f"[youtube_sync initial import warning] {e}", file=sys.stderr)


# --- PROJECTS CRUD + ПАПКИ ПРОЕКТОВ ---
def _hydrate_project(r: dict) -> dict:
    out = dict(r)
    try:
        out["checklist"] = json.loads(out.pop("checklist_json", "[]") or "[]")
    except Exception:
        out["checklist"] = []
    try:
        manual_files = json.loads(out.pop("script_files_json", "[]") or "[]")
    except Exception:
        manual_files = []

    folder_rel = (out.get("folder_rel") or "").strip().strip("/")
    main_script = (out.get("main_script") or "").strip().lstrip("/")
    prod_file = (out.get("prod_file") or "").strip().lstrip("/")
    folder_files = _list_md_in_folder(folder_rel) if folder_rel else []

    merged = []
    for f in ([main_script] if main_script else []) + ([prod_file] if prod_file else []) + folder_files + manual_files:
        if f and f not in merged and (VAULT_DIR / f).is_file():
            merged.append(f)
    if not main_script and merged:
        main_script = merged[0]
    if prod_file and not (VAULT_DIR / prod_file).is_file():
        prod_file = ""
    auto_prod = ""
    if not prod_file:
        for f in merged:
            if f == main_script:
                continue
            fn_low = pathlib.Path(f).stem.lower()
            if any(k in fn_low for k in ("производ", "prod", "references", "референс")):
                auto_prod = f
                break

    out["folder_rel"] = folder_rel
    out["main_script"] = main_script
    out["prod_file"] = prod_file
    out["effective_prod_file"] = prod_file or auto_prod
    out["script_files"] = merged
    out["folder_file_count"] = len(folder_files)
    return out


def list_projects() -> list:
    ensure_initial_import()
    with get_db() as con:
        rows = con.execute(
            "SELECT * FROM yt_projects ORDER BY sort_order ASC, priority DESC, id DESC"
        ).fetchall()
    return [_hydrate_project(dict(r)) for r in rows]


def add_project(title: str, stage: str = "idea", priority: int = 2, summary: str = "",
                script_files: list = None, target_date: str = "", checklist: list = None,
                folder_rel: str = "", main_script: str = "") -> dict:
    t = (title or "").strip()
    if not t:
        raise ValueError("Введите название видеопроекта")
    st = stage if stage in VALID_STAGES else "idea"
    pr = max(1, min(3, int(priority or 2)))
    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    sfiles = list(dict.fromkeys(str(x).strip().lstrip("/") for x in (script_files or []) if str(x).strip()))
    chk = checklist if isinstance(checklist, list) else []
    ms = (main_script or "").strip().lstrip("/") or (sfiles[0] if sfiles else "")
    with get_db() as con:
        cur = con.execute(
            """INSERT INTO yt_projects
               (title, stage, priority, summary, checklist_json, script_files_json, obsidian_wiki, target_date, sort_order, folder_rel, main_script, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, '', ?, 0, ?, ?, ?, ?)""",
            (t, st, pr, (summary or "").strip(), json.dumps(chk, ensure_ascii=False),
             json.dumps(sfiles, ensure_ascii=False), (target_date or "").strip()[:10],
             (folder_rel or "").strip().strip("/"), ms, now_str, now_str),
        )
        pid = cur.lastrowid
        con.commit()
        row = con.execute("SELECT * FROM yt_projects WHERE id=?", (pid,)).fetchone()
    return _hydrate_project(dict(row))


def update_project(project_id: int, **fields):
    sets, vals = [], []
    if "title" in fields and fields["title"] is not None:
        t = str(fields["title"]).strip()
        if t:
            sets.append("title=?"); vals.append(t)
    if "stage" in fields and fields["stage"] in VALID_STAGES:
        sets.append("stage=?"); vals.append(fields["stage"])
    if "priority" in fields and fields["priority"] is not None:
        sets.append("priority=?"); vals.append(max(1, min(3, int(fields["priority"]))))
    if "summary" in fields and fields["summary"] is not None:
        sets.append("summary=?"); vals.append(str(fields["summary"]).strip())
    if "target_date" in fields and fields["target_date"] is not None:
        sets.append("target_date=?"); vals.append(str(fields["target_date"]).strip()[:10])
    if "sort_order" in fields and fields["sort_order"] is not None:
        sets.append("sort_order=?"); vals.append(int(fields["sort_order"]))
    if "folder_rel" in fields and fields["folder_rel"] is not None:
        sets.append("folder_rel=?"); vals.append(str(fields["folder_rel"]).strip().strip("/"))
    if "main_script" in fields and fields["main_script"] is not None:
        sets.append("main_script=?"); vals.append(str(fields["main_script"]).strip().lstrip("/"))
    if "prod_file" in fields and fields["prod_file"] is not None:
        sets.append("prod_file=?"); vals.append(str(fields["prod_file"]).strip().lstrip("/"))
    if "checklist" in fields and isinstance(fields["checklist"], list):
        clean_chk = [
            {"text": str(x.get("text") or "").strip(), "done": bool(x.get("done", False))}
            for x in fields["checklist"] if isinstance(x, dict) and str(x.get("text") or "").strip()
        ]
        sets.append("checklist_json=?"); vals.append(json.dumps(clean_chk, ensure_ascii=False))
    if "script_files" in fields and isinstance(fields["script_files"], list):
        clean_sf = list(dict.fromkeys(str(x).strip().lstrip("/") for x in fields["script_files"] if str(x).strip()))
        sets.append("script_files_json=?"); vals.append(json.dumps(clean_sf, ensure_ascii=False))
    if not sets:
        return None
    sets.append("updated_at=?")
    vals.append(dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M"))
    vals.append(int(project_id))
    with get_db() as con:
        con.execute(f"UPDATE yt_projects SET {', '.join(sets)} WHERE id=?", vals)
        con.commit()
        row = con.execute("SELECT * FROM yt_projects WHERE id=?", (int(project_id),)).fetchone()
    return _hydrate_project(dict(row)) if row else None


def delete_project(project_id: int):
    pid = int(project_id)
    with get_db() as con:
        for r in con.execute("SELECT id, project_id, project_ids_json FROM yt_materials").fetchall():
            try:
                arr = [int(x) for x in json.loads(r["project_ids_json"] or "[]") if str(x).isdigit()]
            except Exception:
                arr = []
            if pid in arr or r["project_id"] == pid:
                arr = [x for x in arr if x != pid]
                new_first = arr[0] if arr else None
                con.execute("UPDATE yt_materials SET project_id=?, project_ids_json=? WHERE id=?", (new_first, json.dumps(arr), r["id"]))
        con.execute("DELETE FROM yt_projects WHERE id=?", (pid,))
        con.commit()


def create_project_folder(project_id: int, folder_name: str = "", move_existing: bool = True) -> dict:
    """Создаёт папку videos/<Проект>/ (или videos/done/<Проект>/), переносит одиночный сценарий через git mv (сохраняя имя!) или создаёт новый."""
    with get_db() as con:
        row = con.execute("SELECT * FROM yt_projects WHERE id=?", (int(project_id),)).fetchone()
        if not row:
            raise ValueError("Проект не найден")
        proj = _hydrate_project(dict(row))

    base_dir = "videos/done" if proj["stage"] == "done" else "videos"
    folder_rel = proj["folder_rel"] or f"{base_dir}/{_safe_name(folder_name or proj['title'])}"
    fdir = _resolve_safe_vault_path(folder_rel, allow_dir=True)
    moved_files = []
    created_file = ""

    with _git_lock():
        _git_pull_safe()
        fdir.mkdir(parents=True, exist_ok=True)
        new_sfiles = []
        main_script = proj.get("main_script") or ""

        for sf in list(proj.get("script_files") or []):
            src_p = VAULT_DIR / sf
            par = pathlib.Path(sf).parent.as_posix()
            if move_existing and src_p.is_file() and par in {"videos", "videos/done"}:
                dst_rel = f"{folder_rel}/{src_p.name}"
                dst_p = VAULT_DIR / dst_rel
                if not dst_p.exists():
                    _git_run(["mv", sf, dst_rel])
                    moved_files.append((sf, dst_rel))
                    new_sfiles.append(dst_rel)
                    if main_script == sf or not main_script:
                        main_script = dst_rel
                    continue
            new_sfiles.append(sf)

        existing_in_folder = _list_md_in_folder(folder_rel)
        if not existing_in_folder:
            stem = _safe_name(f"Сценарий — {proj['title']}")
            created_file = f"{folder_rel}/{stem}.md"
            now_s = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
            template = (
                f"---\ncreated: \"{now_s}\"\ntags: [ютуб, сценарий]\n---\n\n"
                f"# {proj['title']}\n\n"
                + (f"> {proj['summary']}\n\n" if proj.get("summary") else "")
                + "## Хук / Вступление\n\n\n## Основная часть\n\n\n## Итоги и концовка\n\n"
            )
            (VAULT_DIR / created_file).write_text(template, encoding="utf-8")
            _git_run(["add", created_file])
            new_sfiles.insert(0, created_file)
            if not main_script:
                main_script = created_file
        elif not main_script:
            main_script = existing_in_folder[0]

        st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_DIR)
        pushed = False
        if st.returncode != 0:
            _git_run(["commit", "-m", f"YouTube project folder: {folder_rel}"])
            _git_push_safe()
            pushed = True

    proj_upd = update_project(project_id, folder_rel=folder_rel, main_script=main_script, script_files=new_sfiles)
    return {
        "ok": True, "folder_rel": folder_rel, "main_script": main_script,
        "moved": moved_files, "created": created_file, "pushed": pushed, "project": proj_upd,
    }


def create_note_in_project(project_id: int, note_title: str, is_main: bool = False) -> dict:
    """Создаёт новую заметку/сценарий с уникальным именем внутри папки проекта."""
    with get_db() as con:
        row = con.execute("SELECT * FROM yt_projects WHERE id=?", (int(project_id),)).fetchone()
        if not row:
            raise ValueError("Проект не найден")
        proj = _hydrate_project(dict(row))

    if not proj.get("folder_rel"):
        res_f = create_project_folder(project_id, move_existing=True)
        proj = res_f["project"]

    folder_rel = proj["folder_rel"]
    clean_nt = (note_title or "").strip() or f"Заметки — {proj['title']}"
    # Делаем имя уникальным, добавляя суффикс проекта, если короткое общее слово
    if clean_nt.lower() in {"сценарий", "заметки", "идеи", "инфографика", "тезисы", "превью", "за столом", "монтаж"}:
        stem = _safe_name(f"{clean_nt} — {proj['title']}")
    else:
        stem = _safe_name(clean_nt)
    rel = f"{folder_rel}/{stem}.md"
    fp = _resolve_safe_vault_path(rel)
    if not fp.exists():
        now_s = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
        body = f"---\ncreated: \"{now_s}\"\ntags: [ютуб, {'сценарий' if is_main else 'заметка'}]\n---\n\n# {clean_nt}\n\n"
        write_vault_file(rel, body, commit_msg=f"New YouTube note: {rel}")

    sfiles = list(proj.get("script_files") or [])
    if rel not in sfiles:
        sfiles.append(rel)
    upd = {"script_files": sfiles}
    if is_main or not proj.get("main_script"):
        upd["main_script"] = rel
    proj = update_project(project_id, **upd)
    return {"ok": True, "rel_path": rel, "project": proj}


def create_script_for_project(project_id: int, filename_stem: str = "") -> dict:
    return create_note_in_project(project_id, filename_stem or "Сценарий", is_main=True)


def organize_videos_plan(apply: bool = False) -> dict:
    """
    Анализирует ~/vault-git/videos/ и строит план приведения к структуре «1 проект = 1 папка»
    с сохранением оригинальных уникальных имён файлов (чтобы [[ссылки]] в Obsidian не сломались).
    """
    ensure_initial_import()
    projects = list_projects()
    vdir = VAULT_DIR / "videos"
    existing_subdirs = {}
    if vdir.is_dir():
        for d in sorted(vdir.rglob("*")):
            if d.is_dir() and not d.name.startswith("."):
                rel = d.relative_to(VAULT_DIR).as_posix()
                if rel not in {"videos", "videos/done"}:
                    existing_subdirs[_norm(d.name)] = rel

    # Считаем, сколько проектов ссылаются на каждый файл (чтобы не двигать общий файл)
    file_use_cnt = {}
    for pr in projects:
        for sf in pr.get("script_files") or []:
            file_use_cnt[sf] = file_use_cnt.get(sf, 0) + 1

    actions = []
    for pr in projects:
        if pr.get("folder_rel"):
            continue
        pnorm = _norm(pr["title"])
        # 1. Проверяем, есть ли уже готовая папка (например videos/done/Макос для «6.1 — обзор на macos»)
        matched_dir = ""
        for dnorm, drel in existing_subdirs.items():
            if len(dnorm) >= 4 and (dnorm in pnorm or pnorm in dnorm):
                matched_dir = drel
                break
        if not matched_dir and ("macos" in pnorm or "макос" in pnorm):
            for dnorm, drel in existing_subdirs.items():
                if "макос" in dnorm or "macos" in dnorm:
                    matched_dir = drel
                    break
        if matched_dir:
            ms_cand = ""
            m_files = _list_md_in_folder(matched_dir)
            for mf in m_files:
                if _norm(pathlib.Path(mf).stem) == pnorm:
                    ms_cand = mf
                    break
            actions.append({
                "action": "bind_existing_folder",
                "project_id": pr["id"],
                "project_title": pr["title"],
                "folder_rel": matched_dir,
                "main_script": ms_cand or (m_files[0] if m_files else ""),
                "files_count": len(m_files),
            })
            continue

        # 2. Если у проекта есть 1+ неразделённых файлов в корне videos/ или videos/done/ — складываем в папку проекта
        loose = [
            sf for sf in (pr.get("script_files") or [])
            if pathlib.Path(sf).parent.as_posix() in {"videos", "videos/done"} and file_use_cnt.get(sf, 0) == 1
        ]
        if loose:
            base_dir = "videos/done" if pr["stage"] == "done" else "videos"
            target_folder = f"{base_dir}/{_safe_name(pr['title'])}"
            moves = [(sf, f"{target_folder}/{pathlib.Path(sf).name}") for sf in loose]
            actions.append({
                "action": "move_into_folder",
                "project_id": pr["id"],
                "project_title": pr["title"],
                "folder_rel": target_folder,
                "moves": moves,
            })

    applied = 0
    if apply and actions:
        with _git_lock():
            _git_pull_safe()
            git_touched = False
            for act in actions:
                if act["action"] == "bind_existing_folder":
                    update_project(act["project_id"], folder_rel=act["folder_rel"], main_script=act["main_script"])
                    applied += 1
                elif act["action"] == "move_into_folder":
                    fdir = _resolve_safe_vault_path(act["folder_rel"], allow_dir=True)
                    fdir.mkdir(parents=True, exist_ok=True)
                    new_sfiles = []
                    for src, dst in act["moves"]:
                        if (VAULT_DIR / src).is_file() and not (VAULT_DIR / dst).exists():
                            _git_run(["mv", src, dst])
                            git_touched = True
                            new_sfiles.append(dst)
                    if new_sfiles:
                        update_project(act["project_id"], folder_rel=act["folder_rel"], main_script=new_sfiles[0], script_files=new_sfiles)
                        applied += 1
            if git_touched:
                st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_DIR)
                if st.returncode != 0:
                    _git_run(["commit", "-m", "Organize YouTube videos into per-project folders (plan.example.com)"])
                    _git_push_safe()

    return {"dry_run": not apply, "actions_count": len(actions), "applied": applied, "actions": actions}


# --- MATERIALS CRUD (с поддержкой нескольких проектов!) ---
def _hydrate_material(r: dict) -> dict:
    out = dict(r)
    try:
        pids = [int(x) for x in json.loads(out.pop("project_ids_json", "[]") or "[]") if str(x).isdigit()]
    except Exception:
        pids = []
    if out.get("project_id") is not None and int(out["project_id"]) not in pids:
        pids.insert(0, int(out["project_id"]))
    pids = list(dict.fromkeys(pids))
    out["project_ids"] = pids
    out["project_id"] = pids[0] if pids else None
    return out


def list_materials() -> list:
    with get_db() as con:
        rows = con.execute("SELECT * FROM yt_materials ORDER BY used ASC, id DESC").fetchall()
    return [_hydrate_material(dict(r)) for r in rows]


def list_material_urls() -> list:
    with get_db() as con:
        return [r[0] for r in con.execute("SELECT url FROM yt_materials WHERE url != ''").fetchall()]


def add_material(title: str, url: str = "", summary: str = "", notes: str = "",
                 source: str = "manual", vault_rel_path: str = "", tags: str = "",
                 project_id=None, project_ids: list = None):
    t = (title or "").strip()
    u = (url or "").strip()
    if not t and not u:
        raise ValueError("Введите название или ссылку")
    if not t:
        t = u[:120]
    pids = []
    if isinstance(project_ids, list):
        pids = [int(x) for x in project_ids if str(x).strip().isdigit() and int(x) > 0]
    if project_id is not None and str(project_id).strip().isdigit() and int(project_id) > 0:
        if int(project_id) not in pids:
            pids.insert(0, int(project_id))
    pids = list(dict.fromkeys(pids))
    first_pid = pids[0] if pids else None
    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")

    with get_db() as con:
        if u:
            ex = con.execute("SELECT * FROM yt_materials WHERE url=?", (u,)).fetchone()
            if ex:
                return _hydrate_material(dict(ex)), False
        if vault_rel_path:
            ex_p = con.execute("SELECT * FROM yt_materials WHERE vault_rel_path=?", (vault_rel_path,)).fetchone()
            if ex_p:
                return _hydrate_material(dict(ex_p)), False
        cur = con.execute(
            """INSERT INTO yt_materials
               (title, url, summary, notes, source, vault_rel_path, tags, project_id, project_ids_json, used, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)""",
            (t[:240], u, (summary or "").strip(), (notes or "").strip(), source or "manual",
             (vault_rel_path or "").strip().lstrip("/"), (tags or "").strip()[:160],
             first_pid, json.dumps(pids), now_str, now_str),
        )
        mid = cur.lastrowid
        con.commit()
        row = con.execute("SELECT * FROM yt_materials WHERE id=?", (mid,)).fetchone()
    return _hydrate_material(dict(row)), True


def attach_clip_to_material(url: str, orig_url: str = "", title: str = "", summary: str = "",
                            vault_rel_path: str = "", tags: str = ""):
    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    urls_check = [x for x in (orig_url, url) if x]
    with get_db() as con:
        hit = None
        for u in urls_check:
            hit = con.execute("SELECT * FROM yt_materials WHERE url=?", (u,)).fetchone()
            if hit:
                break
        if hit:
            new_sum = (summary or "").strip() or (hit["summary"] or "")
            new_tags = (tags or "").strip() or (hit["tags"] or "")
            con.execute(
                "UPDATE yt_materials SET vault_rel_path=?, summary=?, tags=?, updated_at=? WHERE id=?",
                (vault_rel_path.lstrip("/"), new_sum[:1600], new_tags[:160], now_str, hit["id"]),
            )
            con.commit()
            return hit["id"]
        cur = con.execute(
            """INSERT INTO yt_materials
               (title, url, summary, notes, source, vault_rel_path, tags, project_id, project_ids_json, used, created_at, updated_at)
               VALUES (?, ?, ?, '', 'clip', ?, ?, NULL, '[]', 0, ?, ?)""",
            ((title or url)[:240], (orig_url or url), (summary or "").strip()[:1600],
             vault_rel_path.lstrip("/"), (tags or "").strip()[:160], now_str, now_str),
        )
        con.commit()
        return cur.lastrowid


def update_material(mat_id: int, **fields):
    with get_db() as con:
        cur_row = con.execute("SELECT * FROM yt_materials WHERE id=?", (int(mat_id),)).fetchone()
        if not cur_row:
            return None
        cur = _hydrate_material(dict(cur_row))

    sets, vals = [], []
    if "title" in fields and fields["title"] is not None:
        t = str(fields["title"]).strip()
        if t:
            sets.append("title=?"); vals.append(t[:240])
    if "url" in fields and fields["url"] is not None:
        sets.append("url=?"); vals.append(str(fields["url"]).strip())
    if "summary" in fields and fields["summary"] is not None:
        sets.append("summary=?"); vals.append(str(fields["summary"]).strip())
    if "notes" in fields and fields["notes"] is not None:
        sets.append("notes=?"); vals.append(str(fields["notes"]).strip())
    if "tags" in fields and fields["tags"] is not None:
        sets.append("tags=?"); vals.append(str(fields["tags"]).strip()[:160])

    pids_changed = False
    new_pids = list(cur["project_ids"])
    if "project_ids" in fields and isinstance(fields["project_ids"], list):
        new_pids = list(dict.fromkeys(int(x) for x in fields["project_ids"] if str(x).strip().isdigit() and int(x) > 0))
        pids_changed = True
    elif "add_project_id" in fields and str(fields["add_project_id"]).strip().isdigit():
        apid = int(fields["add_project_id"])
        if apid > 0 and apid not in new_pids:
            new_pids.append(apid)
        pids_changed = True
    elif "remove_project_id" in fields and str(fields["remove_project_id"]).strip().isdigit():
        rpid = int(fields["remove_project_id"])
        new_pids = [x for x in new_pids if x != rpid]
        pids_changed = True
    elif "project_id" in fields:
        raw_p = fields["project_id"]
        if raw_p is None or str(raw_p).strip() == "" or str(raw_p).strip() == "0":
            new_pids = []
        elif str(raw_p).strip().isdigit():
            new_pids = [int(raw_p)]
        pids_changed = True

    if pids_changed:
        sets.append("project_id=?"); vals.append(new_pids[0] if new_pids else None)
        sets.append("project_ids_json=?"); vals.append(json.dumps(new_pids))

    if "used" in fields and fields["used"] is not None:
        sets.append("used=?"); vals.append(1 if bool(fields["used"]) else 0)
    if not sets:
        return cur
    sets.append("updated_at=?")
    vals.append(dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M"))
    vals.append(int(mat_id))
    with get_db() as con:
        con.execute(f"UPDATE yt_materials SET {', '.join(sets)} WHERE id=?", vals)
        con.commit()
        row = con.execute("SELECT * FROM yt_materials WHERE id=?", (int(mat_id),)).fetchone()
    return _hydrate_material(dict(row)) if row else None


def delete_material(mat_id: int):
    with get_db() as con:
        con.execute("DELETE FROM yt_materials WHERE id=?", (int(mat_id),))
        con.commit()


# --- OBSIDIAN VIDEOS/ & LIKED_NEWS/ BROWSER ---
def list_videos_vault_files() -> list:
    vdir = VAULT_DIR / "videos"
    if not vdir.is_dir():
        return []
    projects = list_projects()
    file_to_projs = {}
    for pr in projects:
        for sf in pr.get("script_files") or []:
            file_to_projs.setdefault(sf, []).append({"id": pr["id"], "title": pr["title"], "stage": pr["stage"], "is_main": (sf == pr.get("main_script"))})

    out = []
    for p in sorted(vdir.rglob("*.md")):
        rel = p.relative_to(VAULT_DIR).as_posix()
        if rel == KANBAN_REL or p.name.startswith("."):
            continue
        try:
            st = p.stat()
            txt = p.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        m = _script_metrics(txt)
        sub_folder = p.parent.relative_to(vdir).as_posix()
        if sub_folder == ".":
            sub_folder = ""
        out.append({
            "rel_path": rel,
            "name": p.stem,
            "folder": sub_folder,
            "size_kb": round(st.st_size / 1024.0, 1),
            "words": m["words"],
            "est_min": m["est_min"],
            "preview": m["preview"],
            "mtime": dt.datetime.fromtimestamp(st.st_mtime, TZ_MSK).strftime("%d.%m.%Y"),
            "projects": file_to_projs.get(rel) or [],
        })
    return out


def read_vault_file(rel_path: str) -> dict:
    fp = _resolve_safe_vault_path(rel_path)
    if not fp.is_file():
        raise FileNotFoundError(f"Файл не найден: {rel_path}")
    content = fp.read_text(encoding="utf-8", errors="ignore")
    m = _script_metrics(content)
    return {
        "rel_path": fp.relative_to(VAULT_DIR.resolve()).as_posix(),
        "name": fp.stem,
        "content": content,
        **m,
    }


def resolve_wiki_file(note_name: str, from_path: str = "") -> dict:
    raw = (note_name or "").strip()
    if not raw:
        raise FileNotFoundError("Пустое имя заметки")
    # 1. Сначала ищем рядом с текущим файлом
    if from_path:
        try:
            cur_dir = _resolve_safe_vault_path(from_path).parent
            cand_name = raw if raw.lower().endswith(".md") else f"{raw}.md"
            sib = cur_dir / cand_name
            if sib.is_file():
                return read_vault_file(sib.relative_to(VAULT_DIR.resolve()).as_posix())
        except Exception:
            pass
    # 2. Поиск по всему vault-git с приоритетом videos/
    all_md = [
        fp.relative_to(VAULT_DIR).as_posix()
        for fp in sorted(VAULT_DIR.rglob("*.md"))
        if not any(part.startswith(".") for part in fp.relative_to(VAULT_DIR).parts)
    ]
    found = _find_matching_vault_file(raw, all_md)
    if not found:
        raise FileNotFoundError(f"Заметка «{raw}» не найдена в vault-git")
    return read_vault_file(found)


_YT_DIRTY_FILES = set()
_YT_DIRTY_AT = 0.0


def write_vault_file_fast(rel_path: str, content: str) -> dict:
    """Мгновенно сохраняет правку разметки на диск и ставит файл в очередь отложенного git push."""
    global _YT_DIRTY_AT
    fp = _resolve_safe_vault_path(rel_path)
    rel = fp.relative_to(VAULT_DIR.resolve()).as_posix()
    with _git_lock():
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text(content, encoding="utf-8")
        _YT_DIRTY_FILES.add(rel)
        _YT_DIRTY_AT = time.time()
    m = _script_metrics(content)
    return {"ok": True, "rel_path": rel, "pushed": False, "queued_push": True, **m}


def flush_dirty_vault_files(min_idle_sec: float = 8.0) -> int:
    """Коммитит и пушит накопленные правки сценариев одним коммитом после паузы тишины."""
    global _YT_DIRTY_AT
    if not _YT_DIRTY_FILES or (time.time() - _YT_DIRTY_AT) < min_idle_sec:
        return 0
    with _git_lock():
        if not _YT_DIRTY_FILES or (time.time() - _YT_DIRTY_AT) < min_idle_sec:
            return 0
        files = sorted(_YT_DIRTY_FILES)
        _YT_DIRTY_FILES.clear()
        _YT_DIRTY_AT = 0.0
        try:
            _git_pull_safe()
            existing = [f for f in files if (VAULT_DIR / f).exists()]
            if existing:
                _git_run(["add", *existing])
                st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_DIR)
                if st.returncode != 0:
                    _git_run(["commit", "-m", f"YouTube script markup ({len(existing)} file(s))"])
                    _git_push_safe()
                    return len(existing)
        except Exception as e:
            print(f"[youtube_sync flush warning] {e}", file=sys.stderr, flush=True)
            _YT_DIRTY_FILES.update(files)
            _YT_DIRTY_AT = time.time()
    return 0


def write_vault_file(rel_path: str, content: str, commit_msg: str = "") -> dict:
    fp = _resolve_safe_vault_path(rel_path)
    rel = fp.relative_to(VAULT_DIR.resolve()).as_posix()
    with _git_lock():
        _git_pull_safe()
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text(content, encoding="utf-8")
        _git_run(["add", rel])
        st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_DIR)
        pushed = False
        if st.returncode != 0:
            _git_run(["commit", "-m", commit_msg or f"YouTube Studio edit: {rel}"])
            _git_push_safe()
            pushed = True
    m = _script_metrics(content)
    return {"ok": True, "rel_path": rel, "pushed": pushed, **m}


def list_liked_news_for_import() -> list:
    with get_db() as con:
        existing_paths = {
            r[0] for r in con.execute("SELECT vault_rel_path FROM yt_materials WHERE vault_rel_path != ''").fetchall()
        }
        existing_titles = {
            _norm(r[0]) for r in con.execute("SELECT title FROM yt_materials").fetchall()
        }
        try:
            rows = con.execute(
                "SELECT rel_path, title, sections, summary_ru, topics_ru, added_date FROM liked_news_pool ORDER BY added_date DESC, mtime DESC"
            ).fetchall()
        except sqlite3.OperationalError:
            rows = []

    out = []
    for r in rows:
        full_rel = f"liked_news/{r['rel_path']}"
        url = ""
        fp = VAULT_DIR / full_rel
        if fp.is_file():
            try:
                head = fp.read_text(encoding="utf-8", errors="ignore")[:900]
                m_u = re.search(r'^source_url:\s*"?([^"\n]+)"?', head, re.M)
                if not m_u:
                    m_u = re.search(r"https?://[^\s\)\]>\"']+", head)
                if m_u:
                    url = m_u.group(1) if m_u.lastindex else m_u.group(0)
            except Exception:
                pass
        in_yt = (full_rel in existing_paths) or (_norm(r["title"]) in existing_titles)
        out.append({
            "rel_path": full_rel,
            "title": r["title"],
            "sections": r["sections"] or "",
            "summary_ru": r["summary_ru"] or "",
            "topics_ru": r["topics_ru"] or "",
            "added_date": r["added_date"] or "",
            "url": url,
            "in_yt": in_yt,
        })
    return out


DEFAULT_YT_LOCATIONS = [
    {"name": "За столом",  "color": "accent"},
    {"name": "Стеллаж",    "color": "yt-partial"},
    {"name": "Кухня",      "color": "green"},
    {"name": "Улица",      "color": "blue"},
    {"name": "Войсовер",   "color": "red"},
    {"name": "Зелёнка",    "color": "aqua"},
    {"name": "Стена",      "color": "amber"},
    {"name": "Скринкаст",  "color": "purple"},
]
VALID_LOC_COLORS = {"accent", "yt-partial", "green", "blue", "red", "aqua", "amber", "purple"}


def load_yt_locations() -> list:
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='yt_locations'").fetchone()
    if row and row["v"]:
        try:
            raw = json.loads(row["v"])
            if isinstance(raw, list) and raw:
                out = []
                seen = set()
                for it in raw:
                    if not isinstance(it, dict):
                        continue
                    nm = re.sub(r"[|%\r\n]+", " ", str(it.get("name") or "")).strip()[:40]
                    col = str(it.get("color") or "accent").strip()
                    if col not in VALID_LOC_COLORS:
                        col = "accent"
                    if nm and nm.lower() not in seen:
                        seen.add(nm.lower())
                        out.append({"name": nm, "color": col})
                if out:
                    return out
        except Exception:
            pass
    return [dict(x) for x in DEFAULT_YT_LOCATIONS]


def save_yt_locations(items: list) -> list:
    cleaned = []
    seen = set()
    for it in (items or []):
        if not isinstance(it, dict):
            continue
        nm = re.sub(r"[|%\r\n]+", " ", str(it.get("name") or "")).strip()[:40]
        col = str(it.get("color") or "accent").strip()
        if col not in VALID_LOC_COLORS:
            col = "accent"
        if nm and nm.lower() not in seen:
            seen.add(nm.lower())
            cleaned.append({"name": nm, "color": col})
    if not cleaned:
        cleaned = [dict(x) for x in DEFAULT_YT_LOCATIONS]
    with get_db() as con:
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('yt_locations', ?)", (json.dumps(cleaned, ensure_ascii=False),))
        con.commit()
    return cleaned


def get_active_file() -> str:
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='yt_active_file'").fetchone()
    rel = (row["v"] if row and row["v"] else "").strip().lstrip("/")
    if not rel:
        return ""
    try:
        fp = _resolve_safe_vault_path(rel)
        return rel if fp.is_file() else ""
    except ValueError:
        return ""


def set_active_file(rel_path: str) -> str:
    rel = (rel_path or "").strip().lstrip("/")
    if rel:
        fp = _resolve_safe_vault_path(rel)
        if not fp.is_file():
            raise FileNotFoundError(f"Файл не найден: {rel}")
        rel = fp.relative_to(VAULT_DIR.resolve()).as_posix()
    with get_db() as con:
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('yt_active_file', ?)", (rel,))
        con.commit()
    return rel


# --- ПРОИЗВОДСТВЕННЫЙ ФАЙЛ (ДИНАМИЧЕСКИЕ H1 КАТЕГОРИИ, АВТОНУМЕРАЦИЯ H2 И ЧЕКБОКСЫ) ---
_CYR_TO_LAT_PREFIX = {
    "а": "A", "б": "B", "в": "V", "г": "G", "д": "D", "е": "E", "ё": "E", "ж": "J",
    "з": "S", "и": "I", "й": "I", "к": "K", "л": "L", "м": "M", "н": "N", "о": "O",
    "п": "P", "р": "R", "с": "S", "т": "T", "у": "U", "ф": "F", "х": "H", "ц": "C",
    "ч": "C", "ш": "S", "щ": "S", "э": "E", "ю": "U", "я": "Y",
}
_CB_LINE_RE = re.compile(r"^([ \t]*[-*][ \t]+)\[([ xX])\]([ \t]*)(.*)$")
_CB_DONE_DATE_RE = re.compile(r"[ \t]*✅[ \t]*(\d{4}-\d{2}-\d{2})[ \t]*$")
_NUM_CODE_RE = re.compile(r"^([A-Za-zА-Яа-яЁё]+)(\d+)$")


def _suggest_category_prefix(cat_name: str, existing_codes: list) -> tuple[str, int]:
    pref_counts = {}
    pref_max = {}
    last_pref = ""
    for c in existing_codes:
        m = _NUM_CODE_RE.match((c or "").strip())
        if not m:
            continue
        pr, num = m.group(1), int(m.group(2))
        pref_counts[pr] = pref_counts.get(pr, 0) + 1
        if num > pref_max.get(pr, 0):
            pref_max[pr] = num
        last_pref = pr
    if pref_counts:
        best_pr = max(pref_counts.keys(), key=lambda k: (pref_counts[k], k == last_pref, pref_max.get(k, 0)))
        return best_pr, pref_max.get(best_pr, 0) + 1

    clean = re.sub(r"[^A-Za-zА-Яа-яЁё]+", "", (cat_name or "").strip())
    if clean:
        ch = clean[0]
        if "A" <= ch.upper() <= "Z":
            return ch.upper(), 1
        return _CYR_TO_LAT_PREFIX.get(ch.lower(), "P"), 1
    return "P", 1


def _clean_cb_preview(raw: str, max_len: int = 120) -> str:
    s = _CB_DONE_DATE_RE.sub("", raw or "").strip()
    s = re.sub(r"\[\[[^\]|]+\|([^\]]+)\]\]", r"\1", s)
    s = re.sub(r"\[\[([^\]]+)\]\]", r"\1", s)
    s = re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", r"\1", s)
    s = re.sub(r"[*_`]+", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return (s[:max_len] + "…") if len(s) > max_len else s


def parse_prod_markdown(md_text: str) -> dict:
    lines = (md_text or "").splitlines()
    n = len(lines)
    start_i = 0
    if n >= 3 and lines[0].strip() == "---":
        for j in range(1, n):
            if lines[j].strip() == "---":
                start_i = j + 1
                break

    h1_spans = []
    in_code = False
    for i in range(start_i, n):
        s = lines[i]
        if s.lstrip().startswith("```"):
            in_code = not in_code
            continue
        if in_code:
            continue
        m1 = re.match(r"^#[ \t]+(.+?)[ \t]*$", s)
        if m1:
            if h1_spans:
                h1_spans[-1]["line_end"] = i
            h1_spans.append({"name": m1.group(1).strip(), "line_start": i, "line_end": n})

    categories = []
    total_items = 0
    done_items = 0

    for span in h1_spans:
        ls, le = span["line_start"], span["line_end"]
        h2_spans = []
        in_c = False
        for i in range(ls + 1, le):
            s = lines[i]
            if s.lstrip().startswith("```"):
                in_c = not in_c
                continue
            if in_c:
                continue
            m2 = re.match(r"^##[ \t]+(.+?)[ \t]*$", s)
            if m2:
                if h2_spans:
                    h2_spans[-1]["line_end"] = i
                h2_spans.append({"code": m2.group(1).strip(), "line_start": i, "line_end": le})

        items = []
        for hs in h2_spans:
            bs, be = hs["line_start"], hs["line_end"]
            body_lines = lines[bs + 1 : be]
            cbs = []
            first_text = ""
            for off, bl in enumerate(body_lines):
                abs_idx = bs + 1 + off
                mc = _CB_LINE_RE.match(bl)
                if mc:
                    checked = mc.group(2).lower() == "x"
                    rest = mc.group(4).strip()
                    md_dt = _CB_DONE_DATE_RE.search(rest)
                    done_dt = md_dt.group(1) if md_dt else ""
                    clean_t = _CB_DONE_DATE_RE.sub("", rest).strip()
                    if clean_t or checked:
                        cbs.append({
                            "line_idx": abs_idx,
                            "checked": checked,
                            "text": clean_t,
                            "done_date": done_dt,
                        })
                        if not first_text and clean_t:
                            first_text = _clean_cb_preview(clean_t)
                elif not first_text:
                    st_l = bl.strip()
                    if st_l and not st_l.startswith("|---") and st_l not in {"**", "*"}:
                        first_text = _clean_cb_preview(st_l)

            t_cnt = len(cbs)
            d_cnt = sum(1 for c in cbs if c["checked"])
            is_done = (t_cnt > 0 and d_cnt == t_cnt)
            items.append({
                "code": hs["code"],
                "line_start": bs,
                "line_end": be,
                "preview": first_text,
                "body": "\n".join(body_lines).strip(),
                "checkboxes": cbs,
                "done_cnt": d_cnt,
                "total_cnt": t_cnt,
                "done": is_done,
            })

        top_end = h2_spans[0]["line_start"] if h2_spans else le
        loose_cbs = []
        for i in range(ls + 1, top_end):
            mc = _CB_LINE_RE.match(lines[i])
            if mc:
                checked = mc.group(2).lower() == "x"
                rest = mc.group(4).strip()
                md_dt = _CB_DONE_DATE_RE.search(rest)
                done_dt = md_dt.group(1) if md_dt else ""
                clean_t = _CB_DONE_DATE_RE.sub("", rest).strip()
                if clean_t or checked:
                    loose_cbs.append({
                        "line_idx": i,
                        "checked": checked,
                        "text": clean_t,
                        "done_date": done_dt,
                    })

        codes = [it["code"] for it in items]
        pref, next_n = _suggest_category_prefix(span["name"], codes)
        has_num = any(_NUM_CODE_RE.match(c) for c in codes)
        cat_done = sum(1 for it in items if it["done"])
        cat_total = len(items)
        if cat_total > 0:
            total_items += cat_total
            done_items += cat_done
        elif loose_cbs:
            total_items += len(loose_cbs)
            done_items += sum(1 for c in loose_cbs if c["checked"])

        categories.append({
            "name": span["name"],
            "line_start": ls,
            "line_end": le,
            "prefix": pref,
            "next_num": next_n,
            "next_code": f"{pref}{next_n}",
            "has_numbered": has_num,
            "items": items,
            "items_done": cat_done,
            "items_total": cat_total,
            "loose_checkboxes": loose_cbs,
            "loose_done": sum(1 for c in loose_cbs if c["checked"]),
            "loose_total": len(loose_cbs),
        })

    return {
        "categories": categories,
        "total_items": total_items,
        "done_items": done_items,
    }


def get_prod_file_data(rel_path: str) -> dict:
    fp = _resolve_safe_vault_path(rel_path)
    if not fp.is_file():
        raise FileNotFoundError(f"Файл производства не найден: {rel_path}")
    content = fp.read_text(encoding="utf-8", errors="ignore")
    parsed = parse_prod_markdown(content)
    return {
        "rel_path": fp.relative_to(VAULT_DIR.resolve()).as_posix(),
        "name": fp.stem,
        **parsed,
    }


def read_prod_section(rel_path: str, heading: str) -> dict:
    fp = _resolve_safe_vault_path(rel_path)
    if not fp.is_file():
        raise FileNotFoundError(f"Файл не найден: {rel_path}")
    content = fp.read_text(encoding="utf-8", errors="ignore")
    parsed = parse_prod_markdown(content)
    target = (heading or "").strip().lower()
    for cat in parsed["categories"]:
        if cat["name"].strip().lower() == target:
            lines = content.splitlines()
            return {
                "found": True,
                "kind": "category",
                "rel_path": fp.relative_to(VAULT_DIR.resolve()).as_posix(),
                "name": fp.stem,
                "category": cat["name"],
                "heading": cat["name"],
                "body": "\n".join(lines[cat["line_start"] + 1 : cat["line_end"]]).strip()[:12000],
                "checkboxes": cat["loose_checkboxes"],
            }
        for it in cat["items"]:
            if it["code"].strip().lower() == target:
                return {
                    "found": True,
                    "kind": "item",
                    "rel_path": fp.relative_to(VAULT_DIR.resolve()).as_posix(),
                    "name": fp.stem,
                    "category": cat["name"],
                    "heading": it["code"],
                    "body": it["body"],
                    "checkboxes": it["checkboxes"],
                    "done": it["done"],
                }
    return {
        "found": False,
        "rel_path": fp.relative_to(VAULT_DIR.resolve()).as_posix(),
        "name": fp.stem,
        "heading": heading,
    }


def append_prod_item(rel_path: str, category: str, text: str, code: str = "",
                     checkbox_mode: str = "single", create_category: bool = False) -> dict:
    fp = _resolve_safe_vault_path(rel_path)
    if not fp.is_file():
        raise FileNotFoundError(f"Файл производства не найден: {rel_path}")
    rel = fp.relative_to(VAULT_DIR.resolve()).as_posix()
    content = fp.read_text(encoding="utf-8", errors="ignore")
    lines = content.splitlines()
    parsed = parse_prod_markdown(content)

    cat_q = (category or "").strip()
    if not cat_q:
        raise ValueError("Выберите категорию")

    cat_hit = None
    for c in parsed["categories"]:
        if c["name"] == cat_q:
            cat_hit = c
            break
    if not cat_hit:
        for c in parsed["categories"]:
            if c["name"].strip().lower() == cat_q.lower():
                cat_hit = c
                break

    if not cat_hit and not create_category:
        raise ValueError(f"Категория «{cat_q}» не найдена в файле производства")

    if cat_hit:
        existing_codes_low = {it["code"].strip().lower() for it in cat_hit["items"]}
        raw_code = re.sub(r"[#|\[\]\r\n]+", " ", (code or "")).strip()
        final_code = raw_code or cat_hit["next_code"]
        if final_code.lower() in existing_codes_low:
            m = _NUM_CODE_RE.match(final_code)
            if m:
                pr, num = m.group(1), int(m.group(2))
                while f"{pr}{num}".lower() in existing_codes_low:
                    num += 1
                final_code = f"{pr}{num}"
            else:
                suf = 2
                while f"{final_code}_{suf}".lower() in existing_codes_low:
                    suf += 1
                final_code = f"{final_code}_{suf}"
        cat_name = cat_hit["name"]
    else:
        cat_name = re.sub(r"[#\r\n]+", " ", cat_q).strip()
        pref, nxt = _suggest_category_prefix(cat_name, [])
        raw_code = re.sub(r"[#|\[\]\r\n]+", " ", (code or "")).strip()
        final_code = raw_code or f"{pref}{nxt}"

    raw_body_lines = [ln.rstrip() for ln in (text or "").splitlines() if ln.strip()]
    block_body = []
    mode = (checkbox_mode or "single").strip().lower()
    if not raw_body_lines:
        block_body = ["- [ ] "] if mode != "plain" else [""]
    elif mode == "plain":
        block_body = raw_body_lines
    elif mode == "each":
        for ln in raw_body_lines:
            if _CB_LINE_RE.match(ln):
                block_body.append(ln)
            else:
                block_body.append(f"- [ ] {ln.lstrip('-* ').strip()}")
    else:
        first_has_cb = any(_CB_LINE_RE.match(ln) for ln in raw_body_lines)
        if first_has_cb:
            block_body = raw_body_lines
        else:
            block_body.append(f"- [ ] {raw_body_lines[0].lstrip('-* ').strip()}")
            for ln in raw_body_lines[1:]:
                block_body.append(ln)

    new_block = [f"## {final_code}", *block_body]

    if cat_hit:
        ins_at = cat_hit["line_end"]
        while ins_at > cat_hit["line_start"] + 1 and not lines[ins_at - 1].strip():
            ins_at -= 1
        out_lines = lines[:ins_at] + new_block + ([""] if ins_at < len(lines) else []) + lines[ins_at:]
    else:
        if lines and lines[-1].strip():
            lines.append("")
        out_lines = lines + [f"# {cat_name}", *new_block]

    new_content = "\n".join(out_lines) + "\n"
    write_vault_file_fast(rel, new_content)
    return {
        "ok": True,
        "code": final_code,
        "category": cat_name,
        "prod_name": fp.stem,
        "wiki_link": f"[[{fp.stem}#{final_code}|{final_code}]]",
        "prod": get_prod_file_data(rel),
    }


def _flip_checkbox_line(ln: str, today_s: str, force_state=None) -> str:
    mc = _CB_LINE_RE.match(ln)
    if not mc:
        return ln
    pref, box, sp, rest = mc.group(1), mc.group(2), mc.group(3) or " ", mc.group(4)
    was_checked = (box.lower() == "x")
    want_checked = (not was_checked) if force_state is None else bool(force_state)
    clean_rest = _CB_DONE_DATE_RE.sub("", rest).rstrip()
    if want_checked:
        tail = f" ✅ {today_s}" if clean_rest else f"✅ {today_s}"
        return f"{pref}[x]{sp}{clean_rest}{tail}"
    return f"{pref}[ ]{sp}{clean_rest}"


def toggle_prod_checkbox(rel_path: str, line_idx: int = -1, category: str = "", code: str = "") -> dict:
    fp = _resolve_safe_vault_path(rel_path)
    if not fp.is_file():
        raise FileNotFoundError(f"Файл производства не найден: {rel_path}")
    rel = fp.relative_to(VAULT_DIR.resolve()).as_posix()
    content = fp.read_text(encoding="utf-8", errors="ignore")
    lines = content.splitlines()
    today_s = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d")

    if isinstance(line_idx, int) and 0 <= line_idx < len(lines) and _CB_LINE_RE.match(lines[line_idx]):
        lines[line_idx] = _flip_checkbox_line(lines[line_idx], today_s)
    elif category and code:
        parsed = parse_prod_markdown(content)
        target_item = None
        for c in parsed["categories"]:
            if c["name"].strip().lower() == category.strip().lower():
                for it in c["items"]:
                    if it["code"].strip().lower() == code.strip().lower():
                        target_item = it
                        break
        if not target_item:
            raise ValueError(f"Пункт {category} / {code} не найден")
        if target_item["checkboxes"]:
            want_checked = not target_item["done"]
            for cb in target_item["checkboxes"]:
                li = cb["line_idx"]
                if 0 <= li < len(lines):
                    lines[li] = _flip_checkbox_line(lines[li], today_s, force_state=want_checked)
        else:
            ins_at = target_item["line_start"] + 1
            lines.insert(ins_at, f"- [x] Готово ✅ {today_s}")
    else:
        raise ValueError("Укажите line_idx или category + code")

    new_content = "\n".join(lines) + "\n"
    write_vault_file_fast(rel, new_content)
    return {"ok": True, "prod": get_prod_file_data(rel)}


def create_prod_file(project_id=None, title: str = "", folder_rel: str = "", categories: list = None) -> dict:
    proj = None
    if project_id is not None and str(project_id).strip().isdigit():
        with get_db() as con:
            row = con.execute("SELECT * FROM yt_projects WHERE id=?", (int(project_id),)).fetchone()
        if row:
            proj = _hydrate_project(dict(row))

    if proj and not proj.get("folder_rel"):
        res_f = create_project_folder(proj["id"], move_existing=True)
        proj = res_f["project"]

    target_folder = (folder_rel or (proj.get("folder_rel") if proj else "") or "videos").strip().strip("/")
    clean_t = (title or "").strip()
    if not clean_t:
        clean_t = f"Производство — {proj['title']}" if proj else "Производство"
    stem = _safe_name(clean_t)
    rel = f"{target_folder}/{stem}.md"
    fp = _resolve_safe_vault_path(rel)

    if not fp.exists():
        cats = [str(x).strip() for x in (categories or []) if str(x).strip()]
        if not cats:
            cats = ["Видеовставки", "Записи экрана", "Вставки", "Источники"]
        body = "\n\n".join(f"# {c}" for c in cats) + "\n"
        write_vault_file(rel, body, commit_msg=f"New YouTube production file: {rel}")

    if proj:
        sfiles = list(proj.get("script_files") or [])
        if rel not in sfiles:
            sfiles.append(rel)
        proj = update_project(proj["id"], prod_file=rel, script_files=sfiles)

    return {"ok": True, "rel_path": rel, "project": proj, "prod": get_prod_file_data(rel)}


def get_youtube_studio_payload() -> dict:
    ensure_initial_import()
    projects = list_projects()
    materials = list_materials()
    with get_db() as con:
        yt_tasks = [dict(r) for r in con.execute(
            "SELECT * FROM tasks WHERE column_key='youtube' ORDER BY CASE status WHEN 'todo' THEN 0 ELSE 1 END, priority DESC, id DESC LIMIT 40"
        ).fetchall()]
    return {
        "stages": [{"key": k, "label": lbl} for k, lbl, _ in STAGES],
        "projects": projects,
        "materials": materials,
        "yt_tasks": yt_tasks,
        "locations": load_yt_locations(),
        "active_file": get_active_file(),
        "default_checklist": DEFAULT_CHECKLIST,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["status", "import", "organize"])
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()
    if args.cmd == "import":
        print(json.dumps(import_from_videoban(pull_first=False), ensure_ascii=False, indent=2))
    elif args.cmd == "organize":
        print(json.dumps(organize_videos_plan(apply=args.apply), ensure_ascii=False, indent=2))
    else:
        d = get_youtube_studio_payload()
        print(f"Projects: {len(d['projects'])}, Materials: {len(d['materials'])}, Vault videos/: {len(list_videos_vault_files())}")
