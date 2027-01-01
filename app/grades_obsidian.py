#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyyaml"]
# ///
import datetime as dt, fcntl, os, pathlib, re, subprocess, sys, time, zoneinfo
import yaml
import grades_engine as eng

VAULT_SCIENCE_DIR = pathlib.Path(
    os.environ.get("OBSIDIAN_SCIENCE_VAULT_DIR", pathlib.Path.home() / "vault_science")
).expanduser()
GIT_LOCK_PATH = "/tmp/server_b_vault_science_git.lock"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))

# Служебные / приватные поля, которые НЕ должны становиться публичными колонками баллов
META_SKIP_PROPS = {
    "file.name", "группа", "group", "числится?", "числится", "active",
    "почта", "email", "e-mail", "mail", "телефон", "phone", "telegram", "тг",
    "tags", "aliases", "created", "updated", "source", "vault",
}


def _git_run(args):
    r = subprocess.run(["git", *args], cwd=VAULT_SCIENCE_DIR, capture_output=True, text=True, timeout=45)
    if r.returncode != 0:
        raise RuntimeError(f"Git error ({' '.join(args)}): {(r.stderr or r.stdout).strip()}")
    return r


def _git_pull_safe():
    try:
        _git_run(["pull", "--rebase", "-X", "theirs", "--autostash"])
    except Exception as e:
        print(f"[grades_obsidian pull warning] {e}", file=sys.stderr)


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


def _slug_key(title: str, fallback: str = "col") -> str:
    trans = {
        "а": "a", "б": "b", "в": "v", "г": "g", "д": "d", "е": "e", "ё": "e", "ж": "zh", "з": "z",
        "и": "i", "й": "y", "к": "k", "л": "l", "м": "m", "н": "n", "о": "o", "п": "p", "р": "r",
        "с": "s", "т": "t", "у": "u", "ф": "f", "х": "h", "ц": "ts", "ч": "ch", "ш": "sh", "щ": "sch",
        "ъ": "", "ы": "y", "ь": "", "э": "e", "ю": "yu", "я": "ya",
    }
    out = "".join(trans.get(ch, ch) for ch in (title or "").lower())
    out = re.sub(r"[^a-z0-9]+", "_", out).strip("_")
    if not out or out[0].isdigit():
        out = f"{fallback}_{out}" if out else fallback
    return out[:28]


def split_frontmatter(md_text: str):
    """Разделяет YAML frontmatter и тело Markdown, не трогая тело."""
    m = re.match(r"^---\r?\n(.*?)\r?\n---(?:\r?\n|$)(.*)", md_text, re.S)
    if not m:
        return {}, md_text, False
    try:
        fm = yaml.safe_load(m.group(1)) or {}
        if not isinstance(fm, dict):
            fm = {}
    except Exception:
        fm = {}
    return fm, m.group(2), True


def format_frontmatter_md(fm: dict, body: str) -> str:
    dumped = yaml.safe_dump(fm, allow_unicode=True, sort_keys=False, default_flow_style=False).rstrip("\n")
    if body and not body.startswith("\n"):
        return f"---\n{dumped}\n---\n{body}"
    return f"---\n{dumped}\n---\n" + (body or "")


def _get_prop(fm: dict, prop_name: str):
    if prop_name in fm:
        return fm[prop_name]
    low = prop_name.lower()
    for k, v in fm.items():
        if str(k).lower() == low:
            return v
    return None


def _eval_filter_atom(expr: str, rel_posix: str, fm: dict, body: str) -> bool:
    s = (expr or "").strip()
    if not s:
        return True

    # file.inFolder("...")
    m = re.match(r'^file\.inFolder\(["\'](.+?)["\']\)$', s)
    if m:
        folder = m.group(1).strip("/")
        return rel_posix.startswith(folder + "/") or (folder == "" and "/" not in rel_posix)

    # file.hasTag("...")
    m = re.match(r'^file\.hasTag\(["\'](.+?)["\']\)$', s)
    if m:
        tag = m.group(1).lstrip("#").lower()
        fm_tags = fm.get("tags") or []
        if isinstance(fm_tags, str):
            fm_tags = [x.strip() for x in re.split(r"[,\s]+", fm_tags) if x.strip()]
        tags_low = {str(t).lstrip("#").lower() for t in fm_tags}
        return (tag in tags_low) or (f"#{tag}" in body.lower())

    # prop.containsAny("a", "b") / note["prop"].containsAny(...)
    m = re.match(r'^(?:note\[["\'](.+?)["\']\]|([A-Za-zА-Яа-яЁё0-9_? -]+?))\.(containsAny|contains)\((.+)\)$', s)
    if m:
        pname = (m.group(1) or m.group(2)).strip()
        args = re.findall(r'["\']([^"\']*)["\']', m.group(4))
        val = _get_prop(fm, pname)
        if val is None:
            return False
        hay = " ".join(str(x) for x in val) if isinstance(val, list) else str(val)
        hay_l = hay.lower()
        return any(a.lower() in hay_l for a in args)

    # note["prop"] == true / != false / == "str" / prop == ...
    m = re.match(r'^(?:note\[["\'](.+?)["\']\]|([A-Za-zА-Яа-яЁё0-9_? -]+?))\s*(==|!=)\s*(.+)$', s)
    if m:
        pname = (m.group(1) or m.group(2)).strip()
        op = m.group(3)
        rhs_raw = m.group(4).strip()
        val = _get_prop(fm, pname)
        if rhs_raw.lower() == "true":
            rhs = True
        elif rhs_raw.lower() == "false":
            rhs = False
        elif rhs_raw.lower() in {"null", "none"}:
            rhs = None
        else:
            rhs = rhs_raw.strip("\"'")
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                try:
                    rhs = float(rhs)
                    val = float(val)
                except ValueError:
                    val = str(val)
            elif val is not None:
                val = str(val)
        return (val == rhs) if op == "==" else (val != rhs)

    return True


def eval_base_filter(flt, rel_posix: str, fm: dict, body: str) -> bool:
    if not flt:
        return True
    if isinstance(flt, str):
        return _eval_filter_atom(flt, rel_posix, fm, body)
    if isinstance(flt, list):
        return all(eval_base_filter(x, rel_posix, fm, body) for x in flt)
    if isinstance(flt, dict):
        if "and" in flt:
            return all(eval_base_filter(x, rel_posix, fm, body) for x in (flt["and"] or []))
        if "or" in flt:
            return any(eval_base_filter(x, rel_posix, fm, body) for x in (flt["or"] or []))
        if "not" in flt:
            inner = flt["not"]
            return not (any(eval_base_filter(x, rel_posix, fm, body) for x in inner) if isinstance(inner, list) else eval_base_filter(inner, rel_posix, fm, body))
    return True


def list_vault_base_files(do_pull: bool = True):
    if not VAULT_SCIENCE_DIR.is_dir():
        return []
    lock_f = open(GIT_LOCK_PATH, "a")
    fcntl.flock(lock_f, fcntl.LOCK_EX)
    try:
        if do_pull:
            _git_pull_safe()
        out = []
        for p in sorted(VAULT_SCIENCE_DIR.rglob("*.base")):
            if any(part.startswith(".") for part in p.relative_to(VAULT_SCIENCE_DIR).parts):
                continue
            rel = p.relative_to(VAULT_SCIENCE_DIR).as_posix()
            views = []
            try:
                cfg = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
                views = [v.get("name") for v in (cfg.get("views") or []) if isinstance(v, dict) and v.get("name")]
            except Exception:
                pass
            out.append({"path": rel, "views": views})
        return out
    finally:
        fcntl.flock(lock_f, fcntl.LOCK_UN)
        lock_f.close()


def _extract_primary_folder(base_cfg: dict) -> str:
    txt = yaml.safe_dump(base_cfg, allow_unicode=True)
    m = re.search(r'file\.inFolder\(["\']([^"\']+)["\']\)', txt)
    return m.group(1).strip("/") if m else ""


def parse_base_preview(base_rel_path: str):
    """Разбирает .base файл и находит все подходящие .md файлы студентов + структуру view/колонок."""
    bp = (VAULT_SCIENCE_DIR / base_rel_path.lstrip("/")).resolve()
    if not str(bp).startswith(str(VAULT_SCIENCE_DIR.resolve())) or not bp.is_file():
        raise FileNotFoundError(f"Файл .base не найден в vault_science: {base_rel_path}")

    cfg = yaml.safe_load(bp.read_text(encoding="utf-8")) or {}
    props_meta = cfg.get("properties") or {}
    global_flt = cfg.get("filters")
    raw_views = [v for v in (cfg.get("views") or []) if isinstance(v, dict) and (v.get("type") or "table") == "table"]

    # Оптимизация: если в фильтре явно указана папка inFolder — сканируем сразу её!
    folder_hint = _extract_primary_folder(cfg)
    scan_root = (VAULT_SCIENCE_DIR / folder_hint) if (folder_hint and (VAULT_SCIENCE_DIR / folder_hint).is_dir()) else VAULT_SCIENCE_DIR

    matched_files = []
    for md_p in sorted(scan_root.rglob("*.md")):
        rel = md_p.relative_to(VAULT_SCIENCE_DIR).as_posix()
        if any(part.startswith(".") for part in md_p.relative_to(VAULT_SCIENCE_DIR).parts):
            continue
        raw = md_p.read_text(encoding="utf-8", errors="ignore")
        fm, body, _ = split_frontmatter(raw)

        if global_flt:
            ok = eval_base_filter(global_flt, rel, fm, body)
        elif raw_views and any(v.get("filters") for v in raw_views):
            ok = any(eval_base_filter(v.get("filters"), rel, fm, body) for v in raw_views if v.get("filters"))
        else:
            ok = True

        if ok:
            matched_files.append({"rel_path": rel, "name": md_p.stem, "fm": fm, "body": body})

    # Строим список view -> колонки (без формул и без мета-свойств)
    parsed_views = []
    for idx, v in enumerate(raw_views):
        vname = (v.get("name") or f"Раздел {idx+1}").strip()
        order = v.get("order") or []
        cols = []
        for raw_col in order:
            c = str(raw_col or "").strip()
            if not c or c.startswith("formula.") or c.startswith("file."):
                continue
            if c.startswith("note."):
                c = c[5:]
            if c.lower() in META_SKIP_PROPS:
                continue
            # Отображаемое имя из properties
            pinfo = props_meta.get(f"note.{c}") or props_meta.get(c) or {}
            disp = (pinfo.get("displayName") or c).strip() if isinstance(pinfo, dict) else c

            sample_vals = [_get_prop(f["fm"], c) for f in matched_files]
            non_null = [x for x in sample_vals if x is not None and x != ""]
            is_bool = bool(non_null) and all(isinstance(x, bool) for x in non_null)
            is_param_name = bool(re.match(r"^(вариант|variant|var|скат|skat)$", c, re.I))
            is_text = False
            if non_null and not is_bool:
                num_ok = 0
                for x in non_null:
                    if isinstance(x, (int, float)):
                        num_ok += 1
                    else:
                        try:
                            float(str(x).replace(",", "."))
                            num_ok += 1
                        except ValueError:
                            pass
                if num_ok == 0:
                    if is_param_name:
                        is_text = True
                    else:
                        continue

            cols.append({
                "obsidian_prop": c,
                "display_name": disp,
                "col_type": "param" if is_param_name else "input",
                "value_type": "text" if is_text else ("bool" if is_bool else "number"),
                "default_max": 1.0 if is_bool else 10.0,
            })

        # Осмысленное имя для дефолтных Table / View
        nice_name = vname
        if vname.lower() in {"table", "view"} and cols:
            if all(re.match(r"^[sс]\d+$", col["obsidian_prop"], re.I) for col in cols):
                nice_name = "Семинары"
            elif any(re.match(r"^(дз|hw)", col["obsidian_prop"], re.I) for col in cols):
                nice_name = "ДЗ"

        if cols:
            parsed_views.append({"raw_name": vname, "title": nice_name, "cols": cols})

    return {
        "base_path": base_rel_path,
        "folder": folder_hint,
        "views": parsed_views,
        "files": matched_files,
    }


def pull_group_from_base(group_id: int, do_pull: bool = True):
    """Подтягивает структуру работ/задач, студентов, их поле группы и чистые баллы из .base в grades.db."""
    with eng.get_db() as con:
        grp = con.execute("SELECT * FROM groups WHERE id=?", (group_id,)).fetchone()
        if not grp:
            raise ValueError("Группа не найдена")
        grp = dict(grp)
        base_path = (grp.get("obsidian_base_path") or "").strip()
        if not base_path:
            raise ValueError("У группы не указан путь к .base-файлу в vault_science")
        course_id = grp["course_id"]

    lock_f = open(GIT_LOCK_PATH, "a")
    fcntl.flock(lock_f, fcntl.LOCK_EX)
    try:
        if do_pull:
            _git_pull_safe()
        parsed = parse_base_preview(base_path)
    finally:
        fcntl.flock(lock_f, fcntl.LOCK_UN)
        lock_f.close()

    now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M:%S")
    stats = {"students_added": 0, "students_updated": 0, "assessments_created": 0, "tasks_created": 0, "scores_synced": 0}

    with eng.get_db() as con:
        # 1. Создаём/сопоставляем assessments (views) и tasks (obsidian_prop) на уровне курса
        prop_to_task_info = {}  # lower(obsidian_prop) -> (task_id, value_type)
        existing_tasks = con.execute("""
            SELECT t.id, t.assessment_id, t.obsidian_prop, t.value_type, a.title AS a_title
            FROM tasks t JOIN assessments a ON a.id = t.assessment_id
            WHERE a.course_id = ? AND COALESCE(t.obsidian_prop, '') != ''
        """, (course_id,)).fetchall()
        for r in existing_tasks:
            prop_to_task_info[r["obsidian_prop"].lower()] = (r["id"], r["value_type"] or "number")

        for v in parsed["views"]:
            # Ищем существующую работу, в которой уже есть хотя бы одна из этих колонок, или по названию
            aid = None
            for col in v["cols"]:
                hit = prop_to_task_info.get(col["obsidian_prop"].lower())
                if hit:
                    row_t = con.execute("SELECT assessment_id FROM tasks WHERE id=?", (hit[0],)).fetchone()
                    if row_t:
                        aid = row_t["assessment_id"]
                        break
            if aid is None:
                row_a = con.execute(
                    "SELECT id FROM assessments WHERE course_id=? AND lower(title)=lower(?)",
                    (course_id, v["title"]),
                ).fetchone()
                if row_a:
                    aid = row_a["id"]
            if aid is None:
                existing_keys = {r[0] for r in con.execute("SELECT key FROM assessments WHERE course_id=?", (course_id,)).fetchall()}
                akey = _slug_key(v["title"], fallback="work")
                base_k, sfx = akey, 2
                while akey in existing_keys:
                    akey = f"{base_k}_{sfx}"
                    sfx += 1
                mx = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM assessments WHERE course_id=? AND kind!='formula'", (course_id,)).fetchone()[0]
                cur = con.execute(
                    """INSERT INTO assessments (course_id, key, title, kind, max_score, formula_expr, visible, sort_order, description)
                       VALUES (?, ?, ?, 'multi', 0, '', 1, ?, ?)""",
                    (course_id, akey, v["title"], mx + 10, f"Синхронизировано из Obsidian ({base_path})"),
                )
                aid = cur.lastrowid
                stats["assessments_created"] += 1

            # Создаём недостающие задачи внутри этой работы
            t_keys = {r[0] for r in con.execute("SELECT key FROM tasks WHERE assessment_id=?", (aid,)).fetchall()}
            t_mx = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM tasks WHERE assessment_id=?", (aid,)).fetchone()[0]
            for col in v["cols"]:
                pl = col["obsidian_prop"].lower()
                if pl in prop_to_task_info:
                    tid, _ = prop_to_task_info[pl]
                    con.execute("UPDATE tasks SET value_type=? WHERE id=?", (col["value_type"], tid))
                    prop_to_task_info[pl] = (tid, col["value_type"])
                    continue
                # Если колонка уже создана из шаблона (без obsidian_prop), сопоставляем по названию или ключу
                slug_cand = _slug_key(col["display_name"] or col["obsidian_prop"], fallback="t")
                role_k = "variant" if re.match(r"^(вариант|variant)$", col["obsidian_prop"], re.I) else ("skat" if re.match(r"^(скат|skat)$", col["obsidian_prop"], re.I) else "")
                ex_tpl_t = con.execute(
                    """SELECT id FROM tasks
                       WHERE assessment_id=? AND COALESCE(obsidian_prop, '')=''
                         AND (lower(title)=lower(?) OR lower(key)=lower(?) OR (? != '' AND lower(key)=?))
                       LIMIT 1""",
                    (aid, col["display_name"], slug_cand, role_k, role_k),
                ).fetchone()
                if ex_tpl_t:
                    tid = ex_tpl_t["id"]
                    con.execute("UPDATE tasks SET obsidian_prop=?, value_type=? WHERE id=?", (col["obsidian_prop"], col["value_type"], tid))
                    prop_to_task_info[pl] = (tid, col["value_type"])
                    continue
                tk = _slug_key(col["display_name"] or col["obsidian_prop"], fallback="t")
                bk, sfx = tk, 2
                while tk in t_keys:
                    tk = f"{bk}_{sfx}"
                    sfx += 1
                t_keys.add(tk)
                t_mx += 10
                tk_final = "variant" if re.match(r"^(вариант|variant)$", col["obsidian_prop"], re.I) else ("skat" if re.match(r"^(скат|skat)$", col["obsidian_prop"], re.I) else tk)
                if tk_final in t_keys:
                    tk_final = tk
                t_keys.add(tk_final)
                cur = con.execute(
                    """INSERT INTO tasks (assessment_id, key, title, max_score, col_type, formula_expr, visible, sort_order, obsidian_prop, value_type)
                       VALUES (?, ?, ?, ?, ?, '', 1, ?, ?, ?)""",
                    (aid, tk_final, col["display_name"], col["default_max"], col.get("col_type", "input"), t_mx, col["obsidian_prop"], col["value_type"]),
                )
                prop_to_task_info[pl] = (cur.lastrowid, col["value_type"])
                stats["tasks_created"] += 1

        # 2. Синхронизируем студентов и их баллы
        s_mx = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM students WHERE group_id=?", (group_id,)).fetchone()[0]
        for fobj in parsed["files"]:
            rel = fobj["rel_path"]
            fname = fobj["name"]
            fm = fobj["fm"]

            g_val = _get_prop(fm, "группа")
            if g_val is None:
                g_val = _get_prop(fm, "group")
            group_label = ""
            if isinstance(g_val, list):
                group_label = ", ".join(str(x).strip() for x in g_val if x is not None)
            elif g_val is not None:
                group_label = str(g_val).strip()

            active_val = _get_prop(fm, "числится?")
            is_active = 0 if active_val is False else 1

            email_val = _get_prop(fm, "Почта") or _get_prop(fm, "email") or ""
            priv_note = f"Почта: {email_val}" if email_val else ""

            row_s = con.execute(
                "SELECT * FROM students WHERE group_id=? AND (obsidian_rel_path=? OR lower(full_name)=lower(?))",
                (group_id, rel, fname),
            ).fetchone()
            if row_s:
                sid = row_s["id"]
                new_note = row_s["student_note"] or priv_note
                con.execute(
                    "UPDATE students SET full_name=?, group_label=?, obsidian_rel_path=?, active=?, student_note=? WHERE id=?",
                    (fname, group_label, rel, is_active, new_note, sid),
                )
                stats["students_updated"] += 1
            else:
                s_mx += 10
                cur = con.execute(
                    """INSERT INTO students (group_id, full_name, group_label, obsidian_rel_path, student_note, active, sort_order)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (group_id, fname, group_label, rel, priv_note, is_active, s_mx),
                )
                sid = cur.lastrowid
                stats["students_added"] += 1

            # Загружаем значения свойств в scores (не затирая комментарии преподавателя!)
            for pl, (tid, vtype) in prop_to_task_info.items():
                raw_v = _get_prop(fm, pl)
                num_v, txt_v = None, ""
                if raw_v is None or raw_v == "":
                    num_v, txt_v = None, ""
                elif isinstance(raw_v, bool):
                    num_v = 1.0 if raw_v else 0.0
                elif isinstance(raw_v, (int, float)):
                    num_v = float(raw_v)
                else:
                    s_raw = str(raw_v).strip()
                    try:
                        num_v = float(s_raw.replace(",", "."))
                    except ValueError:
                        num_v, txt_v = None, s_raw

                ex_sc = con.execute("SELECT value, text_value, status, comment, private_comment FROM scores WHERE student_id=? AND task_id=?", (sid, tid)).fetchone()
                if ex_sc:
                    if ex_sc["value"] != num_v or (ex_sc["text_value"] or "") != txt_v:
                        con.execute("UPDATE scores SET value=?, text_value=?, updated_at=? WHERE student_id=? AND task_id=?", (num_v, txt_v, now_str, sid, tid))
                        stats["scores_synced"] += 1
                elif num_v is not None or txt_v:
                    con.execute(
                        "INSERT INTO scores (student_id, task_id, value, text_value, status, comment, private_comment, updated_at) VALUES (?, ?, ?, ?, 'ok', '', '', ?)",
                        (sid, tid, num_v, txt_v, now_str),
                    )
                    stats["scores_synced"] += 1

        con.execute("UPDATE groups SET obsidian_last_sync=? WHERE id=?", (now_str, group_id))
        con.commit()

    return stats


def push_group_to_obsidian(group_id: int):
    """
    Записывает ТОЛЬКО чистые численные/булевы баллы и поле группы обратно в YAML frontmatter
    студенческих .md файлов в ~/vault_science (без формул и не трогая тело заметок) и пушит в GitHub.
    """
    with eng.get_db() as con:
        grp = con.execute("SELECT * FROM groups WHERE id=?", (group_id,)).fetchone()
        if not grp:
            raise ValueError("Группа не найдена")
        grp = dict(grp)
        base_path = (grp.get("obsidian_base_path") or "").strip()
        if not base_path:
            raise ValueError("У группы не указан путь к .base-файлу")

        students = [dict(r) for r in con.execute("SELECT * FROM students WHERE group_id=?", (group_id,)).fetchall()]
        tasks = [dict(r) for r in con.execute("""
            SELECT t.id, t.title, t.obsidian_prop, t.value_type, t.col_type
            FROM tasks t JOIN assessments a ON a.id = t.assessment_id
            WHERE a.course_id = ? AND a.kind != 'formula' AND t.col_type IN ('input', 'param', 'select')
        """, (grp["course_id"],)).fetchall()]

        scores_map = {}
        if students and tasks:
            s_ph = ",".join("?" for _ in students)
            t_ph = ",".join("?" for _ in tasks)
            for r in con.execute(
                f"SELECT student_id, task_id, value, text_value, status FROM scores WHERE student_id IN ({s_ph}) AND task_id IN ({t_ph})",
                [s["id"] for s in students] + [t["id"] for t in tasks],
            ).fetchall():
                scores_map[(r["student_id"], r["task_id"])] = dict(r)

    lock_f = open(GIT_LOCK_PATH, "a")
    fcntl.flock(lock_f, fcntl.LOCK_EX)
    changed_files = []
    try:
        _git_pull_safe()
        bp = VAULT_SCIENCE_DIR / base_path.lstrip("/")
        folder_hint = ""
        if bp.is_file():
            cfg = yaml.safe_load(bp.read_text(encoding="utf-8")) or {}
            folder_hint = _extract_primary_folder(cfg)

        for s in students:
            rel = (s.get("obsidian_rel_path") or "").strip()
            if not rel:
                if not folder_hint:
                    continue
                safe_n = re.sub(r'[\\/*?:"<>|]', "", s["full_name"]).strip()
                if not safe_n:
                    continue
                rel = f"{folder_hint}/{safe_n}.md"
                with eng.get_db() as con:
                    con.execute("UPDATE students SET obsidian_rel_path=? WHERE id=?", (rel, s["id"]))
                    con.commit()

            fp = VAULT_SCIENCE_DIR / rel
            if fp.exists():
                orig_text = fp.read_text(encoding="utf-8", errors="ignore")
                fm, body, _ = split_frontmatter(orig_text)
            else:
                fp.parent.mkdir(parents=True, exist_ok=True)
                orig_text = ""
                fm, body = {"числится?": True}, ""

            modified = False
            # 0. Синхронизируем поле «числится?» (если уже было в файле или студент переведён в неактивные)
            ch_key = "числится?" if ("числится?" in fm or "active" not in fm) else "active"
            want_act = bool(int(s.get("active") if s.get("active") is not None else 1))
            if ch_key in fm or not want_act:
                if fm.get(ch_key) != want_act:
                    fm[ch_key] = want_act
                    modified = True

            # 1. Синхронизируем поле группы (при переводах)
            g_lbl = (s.get("group_label") or "").strip()
            if g_lbl:
                g_key = "группа" if ("группа" in fm or "group" not in fm) else "group"
                cur_g = fm.get(g_key)
                if str(cur_g or "").strip() != g_lbl:
                    fm[g_key] = g_lbl
                    modified = True

            # 2. Синхронизируем только чистые численные/булевы значения input-задач
            for t in tasks:
                prop_name = (t.get("obsidian_prop") or "").strip()
                if not prop_name:
                    continue
                sc = scores_map.get((s["id"], t["id"]))
                if not sc:
                    continue
                val = sc["value"]
                t_val = (sc.get("text_value") or "").strip()
                actual_key = prop_name
                for k in fm.keys():
                    if str(k).lower() == prop_name.lower():
                        actual_key = k
                        break

                if t_val:
                    out_val = t_val
                elif val is None:
                    out_val = False if (t.get("value_type") == "bool" and actual_key in fm) else None
                elif t.get("value_type") == "bool":
                    out_val = bool(val > 0)
                else:
                    out_val = int(val) if float(val).is_integer() else round(float(val), 4)

                if fm.get(actual_key) != out_val:
                    if out_val is None and actual_key not in fm:
                        continue
                    fm[actual_key] = out_val
                    modified = True

            if modified or not fp.exists():
                new_text = format_frontmatter_md(fm, body)
                if new_text != orig_text:
                    fp.write_text(new_text, encoding="utf-8")
                    changed_files.append(rel)

        if changed_files:
            _git_run(["add", *changed_files])
            st = subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=VAULT_SCIENCE_DIR)
            if st.returncode != 0:
                _git_run(["commit", "-m", f"Sync grades from dm.example.com ({grp['name']}: {len(changed_files)} files)"])
                _git_push_safe()

        now_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M:%S")
        with eng.get_db() as con:
            con.execute("UPDATE groups SET obsidian_last_sync=? WHERE id=?", (now_str, group_id))
            con.commit()
    finally:
        fcntl.flock(lock_f, fcntl.LOCK_UN)
        lock_f.close()

    return {"files_updated": len(changed_files)}


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "drytest":
        for item in list_vault_base_files(do_pull=False):
            p = item["path"]
            if "Diss/" in p:
                continue
            pr = parse_base_preview(p)
            grps = sorted({str(_get_prop(f["fm"], "группа") or _get_prop(f["fm"], "group") or "-") for f in pr["files"]})
            print(f"📄 {p}: студентов={len(pr['files'])}, подгруппы={grps}, разделов={[(v['title'], len(v['cols'])) for v in pr['views']]}")
