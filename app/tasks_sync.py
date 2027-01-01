#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
import datetime as dt, fcntl, hashlib, os, pathlib, re, sqlite3, subprocess, sys, time, zoneinfo

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
VAULT_DIR = pathlib.Path(os.environ.get("OBSIDIAN_VAULT_DIR", pathlib.Path.home() / "vault-git")).expanduser()
TODO_REL_PATH = os.environ.get("OBSIDIAN_TODO_FILE", "Задачи и покупки.md").strip("/")
GIT_LOCK_PATH = "/tmp/server_b_vault_git.lock"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))

PERSONAL_COLUMNS = [
    ("life",     "Бытовое",     "tasks"),
    ("science",  "Научное",     "tasks"),
    ("youtube",  "Ютубное",     "tasks"),
    ("shopping", "Покупковое",  "shopping"),
    ("wishlist", "Вишлистовое", "shopping"),
]
VALID_PERSONAL_KEYS = {k for k, _, _ in PERSONAL_COLUMNS}
COLUMN_LABELS = {k: lbl for k, lbl, _ in PERSONAL_COLUMNS}


def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    return con


def init_tasks_db():
    with get_db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
        con.execute("""CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            column_key TEXT NOT NULL DEFAULT 'life',
            title TEXT NOT NULL,
            notes TEXT DEFAULT '',
            person TEXT DEFAULT '',
            link TEXT DEFAULT '',
            priority INTEGER DEFAULT 2,
            est_minutes INTEGER DEFAULT 60,
            due_date TEXT DEFAULT '',
            status TEXT NOT NULL DEFAULT 'todo',
            sort_order INTEGER DEFAULT 0,
            created_at TEXT,
            updated_at TEXT
        )""")
        con.commit()


init_tasks_db()


def _git_run(args):
    r = subprocess.run(["git", *args], cwd=VAULT_DIR, capture_output=True, text=True, timeout=45)
    if r.returncode != 0:
        raise RuntimeError(f"Git error ({' '.join(args)}): {(r.stderr or r.stdout).strip()}")
    return r


def _git_pull_safe():
    try:
        _git_run(["pull", "--rebase", "-X", "theirs", "--autostash"])
    except Exception as e:
        print(f"[tasks_sync git pull warning] {e}", file=sys.stderr)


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


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _heading_to_column(heading: str) -> str:
    low = heading.lower()
    if "вишлист" in low or "подар" in low:
        return "wishlist"
    if "покуп" in low:
        return "shopping"
    if "ютуб" in low or "youtube" in low or "видео" in low:
        return "youtube"
    if "науч" in low or "препод" in low or "мат" in low:
        return "science"
    return "life"


def _render_todo_markdown(con) -> str:
    lines = [
        "---",
        "tags: [задачи, покупки, план, дайана]",
        "synced_by: plan.example.com",
        "---",
        "",
        "# Задачи и покупки",
        "",
    ]
    for col_key, col_label, _ in PERSONAL_COLUMNS:
        lines.append(f"## {col_label}")
        todo_rows = con.execute(
            "SELECT * FROM tasks WHERE column_key=? AND status='todo' ORDER BY priority DESC, sort_order ASC, id DESC",
            (col_key,),
        ).fetchall()
        done_rows = con.execute(
            "SELECT * FROM tasks WHERE column_key=? AND status='done' ORDER BY updated_at DESC, id DESC LIMIT 12",
            (col_key,),
        ).fetchall()
        for r in list(todo_rows) + list(done_rows):
            box = "x" if r["status"] == "done" else " "
            person_prefix = f"**[{r['person']}]** " if (col_key == "wishlist" and r["person"]) else ""
            link_part = f" ([ссылка]({r['link']}))" if r["link"] else ""
            prio_part = " `[высокий]`" if int(r["priority"] or 2) == 3 else ""
            dt_part = f" *({(r['created_at'] or '')[:10]})*" if r["created_at"] else ""
            lines.append(f"- [{box}] {person_prefix}{r['title']}{link_part}{prio_part}{dt_part} <!-- task:{r['id']} -->")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _parse_md_task_body(clean_body: str):
    person = ""
    link = ""
    is_high = False
    m_pers = re.match(r"^\*\*\[([^\]]+)\]\*\*\s*(.+)$", clean_body)
    if m_pers:
        person = m_pers.group(1).strip()
        clean_body = m_pers.group(2).strip()
    m_lnk = re.search(r"\(\[ссылка\]\((https?://[^)]+)\)\)", clean_body)
    if m_lnk:
        link = m_lnk.group(1).strip()
        clean_body = clean_body.replace(m_lnk.group(0), "").strip()
    clean_body = re.sub(r"\*\(\d{4}-\d{2}-\d{2}\)\*\s*$", "", clean_body).strip()
    if re.search(r"`\[высокий\]`", clean_body):
        is_high = True
        clean_body = re.sub(r"`\[высокий\]`", "", clean_body).strip()
    return clean_body.strip(), person, link, is_high


def _import_from_obsidian_md(con, md_text: str):
    """Импортирует ручные правки (галочки, текст, перенос между разделами и новые строки) из Задачи и покупки.md в SQLite."""
    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    cur_col = "life"
    existing_unchecked = {
        (r["column_key"], re.sub(r"[^a-zа-яё0-9]+", "", r["title"].lower()))
        for r in con.execute("SELECT column_key, title FROM tasks WHERE status='todo'").fetchall()
    }

    for ln in md_text.splitlines():
        s = ln.strip()
        if s.startswith("## "):
            cur_col = _heading_to_column(s[3:])
            continue
        m = re.match(r"^-\s*\[([ xX])\]\s+(.+)$", s)
        if not m:
            continue
        is_done = (m.group(1).lower() == "x")
        body = m.group(2).strip()
        m_id = re.search(r"<!--\s*task:(\d+)\s*-->", body)
        clean_body = re.sub(r"<!--\s*task:\d+\s*-->", "", body).strip()
        parsed_title, person, link, is_high = _parse_md_task_body(clean_body)

        if m_id:
            tid = int(m_id.group(1))
            row = con.execute("SELECT status, column_key, title, person, link, priority FROM tasks WHERE id=?", (tid,)).fetchone()
            if row:
                new_st = "done" if is_done else "todo"
                new_title = parsed_title or row["title"]
                new_person = person if cur_col == "wishlist" else (row["person"] or "")
                new_link = link if link else (row["link"] or "")
                new_prio = 3 if is_high else (2 if int(row["priority"] or 2) == 3 else int(row["priority"] or 2))
                if (
                    row["status"] != new_st
                    or row["column_key"] != cur_col
                    or row["title"] != new_title
                    or (row["person"] or "") != new_person
                    or (row["link"] or "") != new_link
                    or int(row["priority"] or 2) != new_prio
                ):
                    con.execute(
                        "UPDATE tasks SET status=?, column_key=?, title=?, person=?, link=?, priority=?, updated_at=? WHERE id=?",
                        (new_st, cur_col, new_title, new_person, new_link, new_prio, now_str, tid),
                    )
            continue

        if not parsed_title:
            continue
        norm_k = (cur_col, re.sub(r"[^a-zа-яё0-9]+", "", parsed_title.lower()))
        if not is_done and norm_k in existing_unchecked:
            continue
        con.execute(
            """INSERT INTO tasks (column_key, title, notes, person, link, priority, est_minutes, due_date, status, sort_order, created_at, updated_at)
               VALUES (?, ?, '', ?, ?, ?, 60, '', ?, 0, ?, ?)""",
            (cur_col, parsed_title, person, link, (3 if is_high else 2), ("done" if is_done else "todo"), now_str, now_str),
        )
        if not is_done:
            existing_unchecked.add(norm_k)


def sync_obsidian_todo(do_push: bool = True, pull_first: bool = True):
    """Безопасная двусторонняя синхронизация tasks <-> ~/vault-git/Задачи и покупки.md под ядерным замком."""
    if not VAULT_DIR.is_dir():
        return False
    lock_f = open(GIT_LOCK_PATH, "a")
    fcntl.flock(lock_f, fcntl.LOCK_EX)
    try:
        if pull_first:
            _git_pull_safe()

        fp = VAULT_DIR / TODO_REL_PATH
        fp.parent.mkdir(parents=True, exist_ok=True)
        disk_text = fp.read_text(encoding="utf-8") if fp.exists() else ""
        disk_hash = _sha256(disk_text) if disk_text else ""

        with get_db() as con:
            row = con.execute("SELECT v FROM state WHERE k='obsidian_todo_last_sha'").fetchone()
            last_sha = row["v"] if row else ""

            # Если файл в Obsidian был изменён извне (или это первый запуск миграции) — импортируем изменения
            if disk_text and disk_hash != last_sha:
                _import_from_obsidian_md(con, disk_text)
                con.commit()

            new_text = _render_todo_markdown(con)
            new_hash = _sha256(new_text)

            if new_hash != disk_hash:
                fp.write_text(new_text, encoding="utf-8")
                con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('obsidian_todo_last_sha', ?)", (new_hash,))
                con.commit()
                if do_push:
                    _git_run(["add", TODO_REL_PATH])
                    st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_DIR)
                    if st.returncode != 0:
                        _git_run(["commit", "-m", "Sync Задачи и покупки (plan.example.com)"])
                        _git_push_safe()
                return True
            else:
                if last_sha != new_hash:
                    con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('obsidian_todo_last_sha', ?)", (new_hash,))
                    con.commit()
                return False
    finally:
        try:
            fcntl.flock(lock_f, fcntl.LOCK_UN)
            lock_f.close()
        except Exception:
            pass


# --- CRUD ДЛЯ ЗАДАЧ (используется и plan_web.py, и Дайаной) ---
def list_tasks(include_done: bool = True):
    with get_db() as con:
        if include_done:
            rows = con.execute("SELECT * FROM tasks ORDER BY CASE status WHEN 'todo' THEN 0 ELSE 1 END, priority DESC, sort_order ASC, id DESC").fetchall()
        else:
            rows = con.execute("SELECT * FROM tasks WHERE status='todo' ORDER BY priority DESC, sort_order ASC, id DESC").fetchall()
    return [dict(r) for r in rows]


def add_task(title: str, column_key: str = "life", notes: str = "", person: str = "", link: str = "",
             priority: int = 2, est_minutes: int = 60, due_date: str = ""):
    col = column_key if column_key in VALID_PERSONAL_KEYS else "life"
    title = (title or "").strip()
    if not title:
        raise ValueError("Пустое название задачи")
    prio = max(1, min(3, int(priority or 2)))
    est = max(15, min(480, int(est_minutes or 60)))
    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")

    # Защита от точного дубля активной задачи в той же колонке
    norm_t = re.sub(r"[^a-zа-яё0-9]+", "", title.lower())
    with get_db() as con:
        for r in con.execute("SELECT * FROM tasks WHERE column_key=? AND status='todo'", (col,)).fetchall():
            if re.sub(r"[^a-zа-яё0-9]+", "", r["title"].lower()) == norm_t and (r["person"] or "").lower() == (person or "").strip().lower():
                return dict(r), False
        cur = con.execute(
            """INSERT INTO tasks (column_key, title, notes, person, link, priority, est_minutes, due_date, status, sort_order, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'todo', 0, ?, ?)""",
            (col, title, (notes or "").strip(), (person or "").strip(), (link or "").strip(), prio, est, (due_date or "").strip(), now_str, now_str),
        )
        tid = cur.lastrowid
        con.commit()
        row = con.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
    return dict(row), True


def update_task(task_id: int, **fields):
    allowed = {"column_key", "title", "notes", "person", "link", "priority", "est_minutes", "due_date", "status", "sort_order"}
    sets, vals = [], []
    for k, v in fields.items():
        if k not in allowed or v is None:
            continue
        if k == "column_key" and v not in VALID_PERSONAL_KEYS:
            continue
        if k == "priority":
            v = max(1, min(3, int(v)))
        if k == "est_minutes":
            v = max(15, min(480, int(v)))
        if k == "status" and v not in {"todo", "done"}:
            continue
        sets.append(f"{k}=?")
        vals.append(v)
    if not sets:
        return None
    sets.append("updated_at=?")
    vals.append(dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M"))
    vals.append(int(task_id))
    with get_db() as con:
        con.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id=?", vals)
        con.commit()
        row = con.execute("SELECT * FROM tasks WHERE id=?", (int(task_id),)).fetchone()
    return dict(row) if row else None


def mark_task_done_by_query(query: str):
    q_norm = re.sub(r"[^a-zа-яё0-9]+", " ", (query or "").lower()).strip()
    if len(q_norm) < 2:
        return None
    q_words = [w for w in q_norm.split() if len(w) >= 3]
    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    with get_db() as con:
        for r in con.execute("SELECT * FROM tasks WHERE status='todo' ORDER BY id DESC").fetchall():
            hay = re.sub(r"[^a-zа-яё0-9]+", " ", f"{r['title']} {r['person']}".lower())
            if (q_norm in hay) or (q_words and all(w in hay for w in q_words)):
                con.execute("UPDATE tasks SET status='done', updated_at=? WHERE id=?", (now_str, r["id"]))
                con.commit()
                return dict(r)
    return None


def delete_task(task_id: int):
    with get_db() as con:
        con.execute("DELETE FROM tasks WHERE id=?", (int(task_id),))
        con.commit()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "sync":
        changed = sync_obsidian_todo(do_push=True, pull_first=True)
        items = list_tasks(include_done=True)
        print(f"✅ tasks_sync OK (изменён файл в Obsidian: {changed}), всего задач в базе: {len(items)}")
        for it in items[:15]:
            print(f"  - [#{it['id']}] [{it['column_key']}] ({it['status']}) {it['title']}" + (f" [для: {it['person']}]" if it["person"] else ""))
