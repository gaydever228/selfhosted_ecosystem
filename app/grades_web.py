#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["fastapi", "uvicorn", "openpyxl", "qrcode", "pyyaml", "python-multipart", "pywebpush"]
# ///
import collections, datetime as dt, getpass, io, json, os, pathlib, re, secrets, sqlite3, sys, time, urllib.parse, zoneinfo
import uvicorn
from fastapi import Body, FastAPI, File, Form, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse

import threading
import grades_engine as eng, grades_obsidian as gobs, ui_fonts

_GB_JSON_LOCK = threading.Lock()
_GB_JSON_CACHE = {}


import gzip as _gz_mod, hashlib as _hl_mod

def _make_etag(raw_b: bytes) -> str:
    return '"' + _hl_mod.blake2b(raw_b, digest_size=10).hexdigest() + '"'

def _negotiate_bytes(req: Request, raw_b: bytes, gz_b: bytes, etag: str, media_type: str, cache_ctrl: str = "no-cache"):
    inm = req.headers.get("if-none-match") or ""
    if etag and inm == etag:
        return Response(status_code=304, headers={"ETag": etag, "Cache-Control": cache_ctrl, "Vary": "Accept-Encoding"})
    ae = (req.headers.get("accept-encoding") or "").lower()
    hdrs = {"ETag": etag, "Cache-Control": cache_ctrl, "Vary": "Accept-Encoding"}
    if "gzip" in ae and gz_b is not None:
        hdrs["Content-Encoding"] = "gzip"
        return Response(content=gz_b, media_type=media_type, headers=hdrs)
    return Response(content=raw_b, media_type=media_type, headers=hdrs)

_STATIC_ASSETS = {}

def _invalidate_caches():
    eng.invalidate_gradebook_cache()
    with _GB_JSON_LOCK:
        _GB_JSON_CACHE.clear()

_OBS_PUSH_LOCK = threading.Lock()
_OBS_DIRTY_GROUPS = {}

def mark_group_obs_dirty(group_id: int):
    with _OBS_PUSH_LOCK:
        _OBS_DIRTY_GROUPS[int(group_id)] = time.time()

def _obs_push_worker():
    while True:
        try:
            ready = []
            now = time.time()
            with _OBS_PUSH_LOCK:
                for gid, ts in list(_OBS_DIRTY_GROUPS.items()):
                    if now - ts >= 6.0:
                        ready.append(gid)
                        del _OBS_DIRTY_GROUPS[gid]
            for gid in ready:
                with eng.get_db() as con:
                    row = con.execute('SELECT obsidian_base_path, obsidian_auto_push FROM groups WHERE id=?', (gid,)).fetchone()
                if row and row['obsidian_base_path'] and int(row['obsidian_auto_push'] or 0) == 1:
                    gobs.push_group_to_obsidian(gid)
        except Exception as e:
            print(f'[grades obsidian auto-push warning] {e}', file=sys.stderr, flush=True)
        time.sleep(2.5)

FILES_DIR = pathlib.Path(os.environ.get('DIGEST_HOME', pathlib.Path.home() / 'digest')) / 'grades_files'
FILES_DIR.mkdir(parents=True, exist_ok=True)
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))

# Rate-limiting от перебора паролей и кодовых слов (по IP)
_RATE_BUCKETS = collections.defaultdict(list)


def _client_ip(req: Request) -> str:
    fwd = (req.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    return fwd or (req.client.host if req.client else "unknown")


def _assert_rate_limit(req: Request, bucket: str, max_hits: int = 12, window_sec: int = 300):
    key = f"{bucket}:{_client_ip(req)}"
    now = time.time()
    arr = [t for t in _RATE_BUCKETS[key] if now - t < window_sec]
    _RATE_BUCKETS[key] = arr
    if len(arr) >= max_hits:
        raise HTTPException(429, "Слишком много неудачных попыток. Подождите 5 минут.")


def _record_rate_fail(req: Request, bucket: str):
    key = f"{bucket}:{_client_ip(req)}"
    _RATE_BUCKETS[key].append(time.time())


def _is_https(req: Request) -> bool:
    return req.headers.get("x-forwarded-proto") == "https" or req.url.scheme == "https"


def _get_admin_session(req: Request):
    tok = req.cookies.get("dm_admin")
    data = eng.verify_session(tok)
    if data and data.get("role") == "admin":
        return data
    return None


def _get_student_session(req: Request):
    tok = req.cookies.get("dm_student")
    data = eng.verify_session(tok)
    if data and data.get("role") == "student":
        return data
    return None


def require_admin(req: Request):
    sess = _get_admin_session(req)
    if not sess:
        raise HTTPException(401, "Требуется авторизация преподавателя")
    return sess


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


class SecurityHeadersMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path") or ""
        hdrs_in = dict(scope.get("headers") or [])
        is_https = (hdrs_in.get(b"x-forwarded-proto") == b"https")
        is_mat = path.startswith("/api/materials/")

        async def send_wrapped(message):
            if message["type"] == "http.response.start":
                raw_hdrs = list(message.get("headers") or [])
                existing = {k.lower() for k, _ in raw_hdrs}
                extra = [
                    (b"x-content-type-options", b"nosniff"),
                    (b"referrer-policy", b"same-origin"),
                    (b"permissions-policy", b"camera=(), microphone=(), geolocation=(), payment=(), usb=()"),
                    (b"cross-origin-opener-policy", b"same-origin"),
                    (b"x-frame-options", b"SAMEORIGIN" if is_mat else b"DENY"),
                    (b"content-security-policy", b"frame-ancestors 'self'" if is_mat else b"frame-ancestors 'none'; base-uri 'self'; object-src 'none'"),
                ]
                if is_https:
                    extra.append((b"strict-transport-security", b"max-age=31536000"))
                for k, v in extra:
                    if k not in existing:
                        raw_hdrs.append((k, v))
                message = {**message, "headers": raw_hdrs}
            await send(message)

        await self.app(scope, receive, send_wrapped)


app = FastAPI(title="Ведомости и результаты (dm.example.com)")
app.add_middleware(SecurityHeadersMiddleware)


# =====================================================================
# АВТОРИЗАЦИЯ (Студент по кодовому слову / Преподаватель: пароль + TOTP)
# =====================================================================
@app.get("/api/ui_fonts")
def api_get_ui_fonts():
    return ui_fonts.get_payload()


@app.get("/api/me")
def api_me(req: Request):
    adm = _get_admin_session(req)
    stu = _get_student_session(req)
    auth_cfg = eng.load_auth_config()
    admin_ready = bool(auth_cfg.get("password_hash") and auth_cfg.get("totp_secret"))

    unlocked_groups = []
    active_gid = None
    if stu:
        gids = [int(x) for x in (stu.get("group_ids") or []) if str(x).isdigit()]
        if gids:
            with eng.get_db() as con:
                ph = ",".join("?" for _ in gids)
                rows = con.execute(
                    f"""SELECT g.id, g.name, c.title AS course_title
                        FROM groups g JOIN courses c ON c.id=g.course_id
                        WHERE g.id IN ({ph}) AND g.archived=0 AND c.archived=0""",
                    gids,
                ).fetchall()
                unlocked_groups = [dict(r) for r in rows]
            valid_ids = {g["id"] for g in unlocked_groups}
            if stu.get("active_group_id") in valid_ids:
                active_gid = int(stu["active_group_id"])
            elif unlocked_groups:
                active_gid = unlocked_groups[0]["id"]

    return {
        "is_admin": bool(adm),
        "admin_username": adm.get("u") if adm else "",
        "admin_configured": admin_ready,
        "student_groups": unlocked_groups,
        "active_group_id": active_gid,
    }


@app.post("/api/student/login")
def api_student_login(req: Request, resp: Response, payload: dict = Body(...)):
    _assert_rate_limit(req, "student_login", max_hits=15, window_sec=300)
    code = (payload.get("passcode") or "").strip()
    if not code:
        raise HTTPException(400, "Введите кодовое слово группы")

    with eng.get_db() as con:
        row = con.execute(
            """SELECT g.id, g.name, c.title AS course_title
               FROM groups g JOIN courses c ON c.id=g.course_id
               WHERE lower(g.passcode) = lower(?) AND g.archived=0 AND c.archived=0""",
            (code,),
        ).fetchone()
    if not row:
        _record_rate_fail(req, "student_login")
        raise HTTPException(401, "Неверное кодовое слово группы")

    gid = int(row["id"])
    cur_stu = _get_student_session(req) or {}
    gids = [int(x) for x in (cur_stu.get("group_ids") or []) if str(x).isdigit()]
    if gid not in gids:
        gids.append(gid)

    token = eng.sign_session({
        "role": "student",
        "group_ids": gids[-10:],
        "active_group_id": gid,
        "exp": int(time.time()) + 180 * 86400,
    })
    resp.set_cookie(
        "dm_student", token,
        max_age=180 * 86400, httponly=True, samesite="lax", secure=_is_https(req), path="/",
    )
    return {"ok": True, "group_id": gid, "group_name": row["name"], "course_title": row["course_title"]}


@app.post("/api/student/switch")
def api_student_switch(req: Request, resp: Response, payload: dict = Body(...)):
    stu = _get_student_session(req)
    if not stu:
        raise HTTPException(401, "Нет активной студенческой сессии")
    gid = int(payload.get("group_id") or 0)
    gids = [int(x) for x in (stu.get("group_ids") or []) if str(x).isdigit()]
    if gid not in gids:
        raise HTTPException(403, "Нет доступа к этой группе")
    token = eng.sign_session({
        "role": "student", "group_ids": gids, "active_group_id": gid,
        "exp": int(time.time()) + 180 * 86400,
    })
    resp.set_cookie("dm_student", token, max_age=180 * 86400, httponly=True, samesite="lax", secure=_is_https(req), path="/")
    return {"ok": True, "group_id": gid}


@app.post("/api/student/logout")
def api_student_logout(resp: Response):
    resp.delete_cookie("dm_student", path="/")
    return {"ok": True}


@app.post("/api/admin/login")
def api_admin_login(req: Request, resp: Response, payload: dict = Body(...)):
    _assert_rate_limit(req, "admin_login", max_hits=8, window_sec=300)
    cfg = eng.load_auth_config()
    if not cfg.get("password_hash") or not cfg.get("totp_secret"):
        raise HTTPException(503, "Профиль преподавателя ещё не инициализирован (выполните init-admin на сервере)")

    user = (payload.get("username") or "").strip()
    pwd = payload.get("password") or ""
    totp = payload.get("totp") or ""

    ok_u = (user.lower() == (cfg.get("username") or "admin").lower())
    ok_p = eng.verify_password(pwd, cfg["password_hash"])
    ok_t = eng.verify_totp(cfg["totp_secret"], totp, window=1)
    if not (ok_u and ok_p and ok_t):
        _record_rate_fail(req, "admin_login")
        raise HTTPException(401, "Неверный логин, пароль или код Google Authenticator")

    token = eng.sign_session({
        "role": "admin",
        "u": cfg.get("username") or "admin",
        "exp": int(time.time()) + 90 * 86400,
    })
    resp.set_cookie(
        "dm_admin", token,
        max_age=90 * 86400, httponly=True, samesite="lax", secure=_is_https(req), path="/",
    )
    return {"ok": True}


@app.post("/api/admin/logout")
def api_admin_logout(resp: Response):
    resp.delete_cookie("dm_admin", path="/")
    return {"ok": True}


# =====================================================================
# ЧТЕНИЕ ВЕДОМОСТИ (студент — только своя разблокированная группа; админ — любая)
# =====================================================================
@app.get("/api/gradebook/{group_id}")
def api_get_gradebook(group_id: int, req: Request, preview_student: int = Query(0)):
    is_admin = bool(_get_admin_session(req))
    if not is_admin:
        stu = _get_student_session(req)
        allowed = {int(x) for x in (stu.get("group_ids") or []) if str(x).isdigit()} if stu else set()
        if group_id not in allowed:
            raise HTTPException(403, "Введите кодовое слово этой группы")
        include_hidden = False
    else:
        include_hidden = (preview_student == 0)

    can_edit = bool(is_admin and preview_student == 0)
    ckey = (int(group_id), bool(include_hidden), can_edit)
    now = time.time()
    with _GB_JSON_LOCK:
        hit = _GB_JSON_CACHE.get(ckey)
        if hit and (now - hit[0]) < 300.0:
            return _negotiate_bytes(req, hit[1], hit[2], hit[3], "application/json")

    gb = eng.compute_group_gradebook(group_id, include_hidden=include_hidden)
    if not gb:
        raise HTTPException(404, "Группа не найдена")
    raw_bytes = json.dumps({**gb, "can_edit": can_edit}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz_bytes = _gz_mod.compress(raw_bytes, compresslevel=6)
    etag = _make_etag(raw_bytes)
    with _GB_JSON_LOCK:
        _GB_JSON_CACHE[ckey] = (time.time(), raw_bytes, gz_bytes, etag)
    return _negotiate_bytes(req, raw_bytes, gz_bytes, etag, "application/json")


# =====================================================================
# АДМИН-API: КУРСЫ, ГРУППЫ, СТУДЕНТЫ, РАБОТЫ, ЗАДАЧИ, БАЛЛЫ, ФОРМУЛЫ, ЭКСПОРТ
# =====================================================================
@app.get("/api/admin/courses")
def api_admin_courses(req: Request):
    require_admin(req)
    with eng.get_db() as con:
        courses = [dict(r) for r in con.execute("SELECT * FROM courses ORDER BY archived ASC, id DESC").fetchall()]
        groups = [dict(r) for r in con.execute("""
            SELECT g.*, (SELECT count(*) FROM students s WHERE s.group_id=g.id AND s.active=1) AS student_count
            FROM groups g ORDER BY g.archived ASC, g.name ASC
        """).fetchall()]
        a_counts = {}
        for r in con.execute("SELECT course_id, count(*) AS cnt, sum(CASE WHEN key!='total' OR kind!='formula' THEN 1 ELSE 0 END) AS custom_cnt FROM assessments GROUP BY course_id").fetchall():
            a_counts[r["course_id"]] = (int(r["cnt"] or 0), int(r["custom_cnt"] or 0))
    by_c = {}
    for g in groups:
        by_c.setdefault(g["course_id"], []).append(g)
    for c in courses:
        c["groups"] = by_c.get(c["id"], [])
        cnt, ccnt = a_counts.get(c["id"], (0, 0))
        c["assessments_count"] = cnt
        c["has_custom_structure"] = (ccnt > 0)
    return {"courses": courses}


@app.get("/api/admin/course_templates")
def api_admin_list_course_templates(req: Request):
    require_admin(req)
    return {"templates": eng.list_course_templates()}


@app.post("/api/admin/course_templates")
def api_admin_save_course_template(req: Request, payload: dict = Body(...)):
    require_admin(req)
    cid = int(payload.get("course_id") or 0)
    name = (payload.get("name") or "").strip()
    if not (cid and name):
        raise HTTPException(400, "Укажите курс и название шаблона")
    try:
        res = eng.save_course_as_template(cid, name)
        return {"ok": True, **res}
    except ValueError as ve:
        raise HTTPException(400, str(ve))


@app.delete("/api/admin/course_templates/{tpl_id}")
def api_admin_delete_course_template(tpl_id: int, req: Request):
    require_admin(req)
    eng.delete_course_template(tpl_id)
    return {"ok": True}


@app.post("/api/admin/courses/{course_id}/apply_template")
def api_admin_apply_course_template(course_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    src_cid = payload.get("source_course_id")
    tpl_id = payload.get("template_id")
    try:
        st = eng.apply_course_template(
            course_id,
            source_course_id=(int(src_cid) if src_cid else None),
            template_id=(int(tpl_id) if tpl_id else None),
        )
        _invalidate_caches()
        return {"ok": True, "stats": st}
    except ValueError as ve:
        raise HTTPException(400, str(ve))


@app.post("/api/admin/courses")
def api_admin_create_course(req: Request, payload: dict = Body(...)):
    require_admin(req)
    title = (payload.get("title") or "").strip()
    if not title:
        raise HTTPException(400, "Укажите название курса")
    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    with eng.get_db() as con:
        cur = con.execute(
            "INSERT INTO courses (title, subtitle, archived, created_at) VALUES (?, ?, 0, ?)",
            (title, (payload.get("subtitle") or "").strip(), now),
        )
        cid = cur.lastrowid
        con.execute(
            """INSERT INTO assessments (course_id, key, title, kind, max_score, formula_expr, visible, sort_order, description)
               VALUES (?, 'total', 'Итог', 'formula', 10, 'round(sum(vals), 2)', 1, 900, 'Итоговая сумма по курсу')""",
            (cid,),
        )
        con.commit()
    src_cid = payload.get("source_course_id")
    tpl_id = payload.get("template_id")
    if src_cid or tpl_id:
        eng.apply_course_template(
            cid,
            source_course_id=(int(src_cid) if src_cid else None),
            template_id=(int(tpl_id) if tpl_id else None),
        )
    _invalidate_caches()
    return {"ok": True, "id": cid}


@app.patch("/api/admin/courses/{course_id}")
def api_admin_update_course(course_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    sets, vals = [], []
    for k in ("title", "subtitle", "archived"):
        if k in payload and payload[k] is not None:
            sets.append(f"{k}=?")
            vals.append(int(payload[k]) if k in {"archived", "obsidian_auto_push"} else str(payload[k]).strip())
    if sets:
        vals.append(course_id)
        with eng.get_db() as con:
            con.execute(f"UPDATE courses SET {', '.join(sets)} WHERE id=?", vals)
            con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.patch("/api/admin/courses/{course_id}/functions")
def api_admin_save_course_funcs(course_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    code = (payload.get("custom_funcs") or "").strip()
    try:
        parsed = eng.parse_custom_funcs(code)
    except eng.FormulaError as fe:
        raise HTTPException(400, str(fe))
    with eng.get_db() as con:
        con.execute("UPDATE courses SET custom_funcs=? WHERE id=?", (code, course_id))
        con.commit()
    _invalidate_caches()
    return {"ok": True, "names": parsed.get("names", [])}


@app.delete("/api/admin/courses/{course_id}")
def api_admin_delete_course(course_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        con.execute("DELETE FROM courses WHERE id=?", (course_id,))
        con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/groups")
def api_admin_create_group(req: Request, payload: dict = Body(...)):
    require_admin(req)
    cid = int(payload.get("course_id") or 0)
    name = (payload.get("name") or "").strip()
    passcode = (payload.get("passcode") or "").strip()
    if not (cid and name and passcode):
        raise HTTPException(400, "Укажите курс, название группы и уникальное кодовое слово")
    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    obs_path = (payload.get("obsidian_base_path") or "").strip()
    obs_auto = 1 if payload.get("obsidian_auto_push") else 0
    try:
        with eng.get_db() as con:
            cur = con.execute(
                "INSERT INTO groups (course_id, name, passcode, notes, archived, created_at, obsidian_base_path, obsidian_auto_push) VALUES (?, ?, ?, ?, 0, ?, ?, ?)",
                (cid, name, passcode, (payload.get("notes") or "").strip(), now, obs_path, obs_auto),
            )
            gid = cur.lastrowid
            con.commit()
        tpl_stats = None
        src_cid = payload.get("source_course_id")
        tpl_id = payload.get("template_id")
        if src_cid or tpl_id:
            tpl_stats = eng.apply_course_template(
                cid,
                source_course_id=(int(src_cid) if src_cid else None),
                template_id=(int(tpl_id) if tpl_id else None),
            )
        pull_stats = None
        if obs_path:
            try:
                pull_stats = gobs.pull_group_from_base(gid, do_pull=True)
            except Exception as e:
                pull_stats = {"error": str(e)}
        _invalidate_caches()
        return {"ok": True, "id": gid, "pull_stats": pull_stats, "tpl_stats": tpl_stats}
    except sqlite3.IntegrityError:
        raise HTTPException(409, "Такое кодовое слово уже используется другой группой — выберите уникальное")


@app.patch("/api/admin/groups/{group_id}")
def api_admin_update_group(group_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    sets, vals = [], []
    for k in ("name", "passcode", "notes", "archived", "obsidian_base_path", "obsidian_auto_push"):
        if k in payload and payload[k] is not None:
            sets.append(f"{k}=?")
            if k in {"archived", "obsidian_auto_push"}:
                v_raw = payload[k]
                vals.append(int(bool(v_raw)) if isinstance(v_raw, bool) else int(v_raw))
            else:
                vals.append(str(payload[k]).strip())
    if sets:
        vals.append(group_id)
        try:
            with eng.get_db() as con:
                con.execute(f"UPDATE groups SET {', '.join(sets)} WHERE id=?", vals)
                con.commit()
        except sqlite3.IntegrityError:
            raise HTTPException(409, "Такое кодовое слово уже занято другой группой")
    _invalidate_caches()
    return {"ok": True}


@app.delete("/api/admin/groups/{group_id}")
def api_admin_delete_group(group_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        con.execute("DELETE FROM groups WHERE id=?", (group_id,))
        con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/groups/{group_id}/students/bulk")
def api_admin_bulk_students(group_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    raw = payload.get("names_text") or ""
    added = 0
    with eng.get_db() as con:
        mx = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM students WHERE group_id=?", (group_id,)).fetchone()[0]
        existing = {r[0].lower() for r in con.execute("SELECT full_name FROM students WHERE group_id=? AND active=1", (group_id,)).fetchall()}
        for ln in raw.splitlines():
            name = re.sub(r"^\s*(?:\d+[.)]\s*|[-•*]\s*)", "", ln).strip()
            if not name or name.lower() in existing:
                continue
            mx += 10
            con.execute("INSERT INTO students (group_id, full_name, sort_order) VALUES (?, ?, ?)", (group_id, name, mx))
            existing.add(name.lower())
            added += 1
        con.commit()
    _invalidate_caches()
    return {"ok": True, "added": added}


@app.patch("/api/admin/students/{student_id}")
def api_admin_update_student(student_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    sets, vals = [], []
    for k in ("full_name", "group_label", "student_note", "active", "sort_order"):
        if k in payload and payload[k] is not None:
            sets.append(f"{k}=?")
            vals.append(int(payload[k]) if k in {"active", "sort_order"} else str(payload[k]).strip())
    if sets:
        vals.append(student_id)
        with eng.get_db() as con:
            con.execute(f"UPDATE students SET {', '.join(sets)} WHERE id=?", vals)
            row_g = con.execute("SELECT group_id FROM students WHERE id=?", (student_id,)).fetchone()
            con.commit()
            if row_g:
                mark_group_obs_dirty(row_g["group_id"])
    _invalidate_caches()
    return {"ok": True}


@app.delete("/api/admin/students/{student_id}")
def api_admin_delete_student(student_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        con.execute("DELETE FROM students WHERE id=?", (student_id,))
        con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/courses/{course_id}/assessments")
def api_admin_create_assessment(course_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    title = (payload.get("title") or "").strip()
    raw_kind = (payload.get("kind") or "multi").strip()
    if not title or raw_kind not in {"multi", "kr", "single", "formula"}:
        raise HTTPException(400, "Укажите название и тип колонки (kr/multi/single/formula)")
    is_kr = (raw_kind == "kr")
    kind = "multi" if is_kr else raw_kind
    add_variant = bool(payload.get("add_variant", is_kr))
    add_skat = bool(payload.get("add_skat", is_kr))
    variant_opts_j = _normalize_options_json(payload.get("variant_options") or ["1", "2"])

    raw_key = (payload.get("key") or "").strip()
    key = _slug_key(raw_key or title, fallback="col")
    max_score = float(payload.get("max_score") if payload.get("max_score") is not None else 10)
    formula_expr = (payload.get("formula_expr") or "").strip()
    visible = 1 if payload.get("visible", True) else 0
    desc = (payload.get("description") or "").strip()
    num_tasks = max(0, min(30, int(payload.get("num_tasks") or 0)))
    task_max = float(payload.get("task_max_score") if payload.get("task_max_score") is not None else 10)

    with eng.get_db() as con:
        existing_keys = {r[0] for r in con.execute("SELECT key FROM assessments WHERE course_id=?", (course_id,)).fetchall()}
        base_k = key
        sfx = 2
        while key in existing_keys:
            key = f"{base_k}_{sfx}"
            sfx += 1

        # Ставим обычные работы перед итоговыми формулами (sort_order < 900)
        if kind == "formula":
            mx = con.execute("SELECT COALESCE(MAX(sort_order), 900) FROM assessments WHERE course_id=?", (course_id,)).fetchone()[0]
            sort_ord = max(900, mx + 10)
        else:
            mx = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM assessments WHERE course_id=? AND kind!='formula'", (course_id,)).fetchone()[0]
            sort_ord = mx + 10

        cur = con.execute(
            """INSERT INTO assessments (course_id, key, title, kind, max_score, formula_expr, visible, sort_order, description)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (course_id, key, title, kind, max_score, formula_expr, visible, sort_ord, desc),
        )
        aid = cur.lastrowid

        if kind == "single":
            con.execute(
                "INSERT INTO tasks (assessment_id, key, title, max_score, col_type, visible, sort_order) VALUES (?, 'val', ?, ?, 'input', 1, 10)",
                (aid, title, max_score),
            )
        elif kind == "multi":
            if add_variant:
                con.execute(
                    "INSERT INTO tasks (assessment_id, key, title, max_score, col_type, options_json, visible, sort_order) VALUES (?, 'variant', 'Вариант', 0, 'select', ?, 1, 5)",
                    (aid, variant_opts_j),
                )
            for i in range(1, num_tasks + 1):
                con.execute(
                    "INSERT INTO tasks (assessment_id, key, title, max_score, col_type, visible, sort_order) VALUES (?, ?, ?, ?, 'input', 1, ?)",
                    (aid, f"t{i}", f"Задача {i}", task_max, i * 10),
                )
            if add_skat:
                con.execute(
                    "INSERT INTO tasks (assessment_id, key, title, max_score, col_type, visible, sort_order) VALUES (?, 'skat', 'скат', 0, 'param', 0, 900)",
                    (aid,),
                )
        con.commit()

    src_aid = payload.get("source_assessment_id")
    tpl_id = payload.get("template_id")
    if src_aid or tpl_id:
        with eng.get_db() as con:
            con.execute("DELETE FROM tasks WHERE assessment_id=?", (aid,))
            con.commit()
        eng.apply_config_to_assessment(
            aid,
            source_assessment_id=(int(src_aid) if src_aid else None),
            template_id=(int(tpl_id) if tpl_id else None),
            add_missing=True,
            apply_funcs=bool(payload.get("apply_funcs", False)),
        )

    _invalidate_caches()
    return {"ok": True, "id": aid, "key": key}



@app.get("/api/admin/templates")
def api_admin_list_templates(req: Request):
    require_admin(req)
    return {"templates": eng.list_assessment_templates()}


@app.post("/api/admin/templates")
def api_admin_save_template(req: Request, payload: dict = Body(...)):
    require_admin(req)
    aid = int(payload.get("assessment_id") or 0)
    name = (payload.get("name") or "").strip()
    if not (aid and name):
        raise HTTPException(400, "Укажите работу и название шаблона")
    try:
        res = eng.save_assessment_as_template(aid, name, include_funcs=bool(payload.get("include_funcs", True)))
        return {"ok": True, **res}
    except ValueError as ve:
        raise HTTPException(400, str(ve))


@app.delete("/api/admin/templates/{tpl_id}")
def api_admin_delete_template(tpl_id: int, req: Request):
    require_admin(req)
    eng.delete_assessment_template(tpl_id)
    return {"ok": True}


@app.post("/api/admin/assessments/{assess_id}/apply_config")
def api_admin_apply_assessment_config(assess_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    src_aid = payload.get("source_assessment_id")
    tpl_id = payload.get("template_id")
    try:
        st = eng.apply_config_to_assessment(
            assess_id,
            source_assessment_id=(int(src_aid) if src_aid else None),
            template_id=(int(tpl_id) if tpl_id else None),
            add_missing=bool(payload.get("add_missing", True)),
            apply_funcs=bool(payload.get("apply_funcs", False)),
        )
        _invalidate_caches()
        return {"ok": True, "stats": st}
    except ValueError as ve:
        raise HTTPException(400, str(ve))


@app.patch("/api/admin/assessments/{assess_id}")
def api_admin_update_assessment(assess_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    allowed = {"title", "key", "max_score", "formula_expr", "draft_formula_expr", "visible", "show_total", "show_llm_flag", "draft_mode", "sort_order", "description"}
    sets, vals = [], []
    for k, v in payload.items():
        if k not in allowed or v is None:
            continue
        if k == "key":
            v = _slug_key(str(v), fallback="col")
        elif k == "max_score":
            v = float(v)
        elif k in {"visible", "show_total", "show_llm_flag", "draft_mode", "sort_order"}:
            v = int(v)
        else:
            v = str(v).strip()
        sets.append(f"{k}=?")
        vals.append(v)
    if sets:
        vals.append(assess_id)
        try:
            with eng.get_db() as con:
                con.execute(f"UPDATE assessments SET {', '.join(sets)} WHERE id=?", vals)
                # Если это single-работа и поменяли max_score/title — синхронизируем внутреннюю задачу
                a = con.execute("SELECT kind, title, max_score FROM assessments WHERE id=?", (assess_id,)).fetchone()
                if a and a["kind"] == "single":
                    con.execute("UPDATE tasks SET title=?, max_score=? WHERE assessment_id=?", (a["title"], a["max_score"], assess_id))
                con.commit()
        except sqlite3.IntegrityError:
            raise HTTPException(409, "Такой ключ колонки уже существует в этом курсе")
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/assessments/{assess_id}/move")
def api_admin_move_assessment(assess_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    direction = -1 if payload.get("dir") == "left" else 1
    with eng.get_db() as con:
        cur = con.execute("SELECT id, course_id FROM assessments WHERE id=?", (assess_id,)).fetchone()
        if not cur:
            raise HTTPException(404, "Не найдено")
        rows = con.execute("SELECT id FROM assessments WHERE course_id=? ORDER BY sort_order ASC, id ASC", (cur["course_id"],)).fetchall()
        ids = [r["id"] for r in rows]
        idx = ids.index(assess_id)
        nidx = idx + direction
        if 0 <= nidx < len(ids):
            ids[idx], ids[nidx] = ids[nidx], ids[idx]
            for pos, aid in enumerate(ids, start=1):
                con.execute("UPDATE assessments SET sort_order=? WHERE id=?", (pos * 10, aid))
            con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/assessments/{assess_id}/seminar_dates")
def api_admin_save_seminar_dates(assess_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    updates = payload.get("updates") or []
    if not isinstance(updates, list):
        raise HTTPException(400, "Некорректный список дат")
    updated = 0
    with eng.get_db() as con:
        for item in updates:
            tid = int(item.get("task_id") or 0)
            dstr = str(item.get("date_str") or "").strip()
            if tid:
                cur = con.execute("UPDATE tasks SET date_str=? WHERE id=? AND assessment_id=?", (dstr, tid, assess_id))
                updated += cur.rowcount
        con.commit()
    _invalidate_caches()
    return {"ok": True, "updated": updated}


@app.delete("/api/admin/assessments/{assess_id}")
def api_admin_delete_assessment(assess_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        con.execute("DELETE FROM assessments WHERE id=?", (assess_id,))
        con.commit()
    _invalidate_caches()
    return {"ok": True}


def _normalize_options_json(raw_opts) -> str:
    if isinstance(raw_opts, str):
        items = [x.strip() for x in re.split(r"[,;\n]+", raw_opts) if x.strip()]
    elif isinstance(raw_opts, list):
        items = [str(x).strip() for x in raw_opts if str(x).strip()]
    else:
        items = []
    seen = set()
    uniq = []
    for it in items:
        low = it.lower()
        if low not in seen:
            seen.add(low)
            uniq.append(it[:60])
    return json.dumps(uniq[:40], ensure_ascii=False)


@app.post("/api/admin/assessments/{assess_id}/tasks")
def api_admin_create_task(assess_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    title = (payload.get("title") or "").strip()
    if not title:
        raise HTTPException(400, "Укажите название задачи")
    col_type = payload.get("col_type") if payload.get("col_type") in {"input", "param", "select", "formula"} else "input"
    raw_key = (payload.get("key") or "").strip()
    key = _slug_key(raw_key or title, fallback="t")
    default_max = 0 if col_type in {"param", "select"} else 10
    max_score = float(payload.get("max_score") if payload.get("max_score") is not None else default_max)
    formula_expr = (payload.get("formula_expr") or "").strip()
    options_json = _normalize_options_json(payload.get("options") if "options" in payload else payload.get("options_json"))
    visible = 1 if payload.get("visible", True) else 0

    with eng.get_db() as con:
        existing_keys = {r[0] for r in con.execute("SELECT key FROM tasks WHERE assessment_id=?", (assess_id,)).fetchall()}
        base_k = key
        sfx = 2
        while key in existing_keys:
            key = f"{base_k}_{sfx}"
            sfx += 1
        mx = con.execute("SELECT COALESCE(MAX(sort_order), 0) FROM tasks WHERE assessment_id=?", (assess_id,)).fetchone()[0]
        cur = con.execute(
            """INSERT INTO tasks (assessment_id, key, title, max_score, col_type, formula_expr, options_json, visible, sort_order)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (assess_id, key, title, max_score, col_type, formula_expr, options_json, visible, mx + 10),
        )
        tid = cur.lastrowid
        con.commit()
    _invalidate_caches()
    return {"ok": True, "id": tid, "key": key}


@app.patch("/api/admin/tasks/{task_id}")
def api_admin_update_task(task_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    allowed = {"title", "key", "max_score", "col_type", "formula_expr", "options", "options_json", "visible", "sort_order", "date_str", "topic", "description"}
    sets, vals = [], []
    for k, v in payload.items():
        if k not in allowed or v is None:
            continue
        if k in {"options", "options_json"}:
            sets.append("options_json=?")
            vals.append(_normalize_options_json(v))
            continue
        if k == "col_type":
            sv = str(v).strip()
            if sv not in {"input", "param", "select", "formula"}:
                continue
            v = sv
        elif k == "key":
            v = _slug_key(str(v), fallback="t")
        elif k == "max_score":
            v = float(v)
        elif k in {"visible", "sort_order"}:
            v = int(v)
        else:
            v = str(v).strip()
        sets.append(f"{k}=?")
        vals.append(v)
    if sets:
        vals.append(task_id)
        try:
            with eng.get_db() as con:
                con.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id=?", vals)
                con.commit()
        except sqlite3.IntegrityError:
            raise HTTPException(409, "Такой ключ задачи уже есть в этой работе")
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/tasks/{task_id}/move")
def api_admin_move_task(task_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    direction = -1 if payload.get("dir") == "left" else 1
    with eng.get_db() as con:
        cur = con.execute("SELECT id, assessment_id FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not cur:
            raise HTTPException(404, "Не найдено")
        rows = con.execute("SELECT id FROM tasks WHERE assessment_id=? ORDER BY sort_order ASC, id ASC", (cur["assessment_id"],)).fetchall()
        ids = [r["id"] for r in rows]
        idx = ids.index(task_id)
        nidx = idx + direction
        if 0 <= nidx < len(ids):
            ids[idx], ids[nidx] = ids[nidx], ids[idx]
            for pos, tid in enumerate(ids, start=1):
                con.execute("UPDATE tasks SET sort_order=? WHERE id=?", (pos * 10, tid))
            con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.delete("/api/admin/tasks/{task_id}")
def api_admin_delete_task(task_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        con.execute("DELETE FROM tasks WHERE id=?", (task_id,))
        con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.patch("/api/admin/score")
def api_admin_set_score(req: Request, payload: dict = Body(...)):
    require_admin(req)
    sid = int(payload.get("student_id") or 0)
    tid = int(payload.get("task_id") or 0)
    if not (sid and tid):
        raise HTTPException(400, "Нужны student_id и task_id")

    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M:%S")
    with eng.get_db() as con:
        t_row = con.execute("SELECT col_type, options_json FROM tasks WHERE id=?", (tid,)).fetchone()
        is_select_col = bool(t_row and t_row["col_type"] == "select")
        is_param_col = bool(t_row and t_row["col_type"] in {"param", "select"})
        select_opts_low = set()
        if is_select_col and t_row["options_json"]:
            try:
                select_opts_low = {str(x).strip().lower() for x in json.loads(t_row["options_json"]) if str(x).strip()}
            except Exception:
                pass
        cur = con.execute("SELECT * FROM scores WHERE student_id=? AND task_id=?", (sid, tid)).fetchone()
        cur = dict(cur) if cur else {"value": None, "text_value": "", "status": "ok", "comment": "", "private_comment": "", "llm_flag": 0}

        if "raw_input" in payload:
            raw = str(payload["raw_input"] if payload["raw_input"] is not None else "").strip()
            keep_val = False
            if (not is_param_col) and raw.endswith("*"):
                cur["llm_flag"] = 1
                raw = raw[:-1].strip()
                if raw == "":
                    keep_val = True
            in_select_opts = is_select_col and (raw.lower() in select_opts_low)
            if keep_val:
                pass
            elif raw == "":
                cur["value"] = None
                cur["text_value"] = ""
                cur["status"] = "ok"
            elif (not in_select_opts) and raw.lower() in {"н", "n", "absent", "abs"}:
                cur["value"] = None
                cur["text_value"] = ""
                cur["status"] = "absent"
            elif (not in_select_opts) and raw.lower() in {"у", "u", "exc", "excused"}:
                cur["value"] = None
                cur["text_value"] = ""
                cur["status"] = "excused"
            else:
                try:
                    cur["value"] = float(raw.replace(",", "."))
                    cur["text_value"] = ""
                    cur["status"] = "ok"
                except ValueError:
                    if is_param_col:
                        cur["value"] = None
                        cur["text_value"] = raw
                        cur["status"] = "ok"
                    else:
                        raise HTTPException(400, "Введите число, «Н» (не явился), «У» (уважит.) или оставьте пустым")
        else:
            if "value" in payload:
                v = payload["value"]
                vs = "" if v is None else str(v).strip()
                if vs == "":
                    cur["value"] = None
                    cur["text_value"] = ""
                else:
                    try:
                        cur["value"] = float(vs.replace(",", "."))
                        cur["text_value"] = ""
                    except ValueError:
                        if is_param_col:
                            cur["value"] = None
                            cur["text_value"] = vs
                        else:
                            raise HTTPException(400, "Балл должен быть числом")
            if "status" in payload and payload["status"] in {"ok", "absent", "excused"}:
                cur["status"] = payload["status"]
                if cur["status"] != "ok" and "value" not in payload:
                    cur["value"] = None
                    cur["text_value"] = ""

        if "comment" in payload and payload["comment"] is not None:
            cur["comment"] = str(payload["comment"]).strip()
        if "private_comment" in payload and payload["private_comment"] is not None:
            cur["private_comment"] = str(payload["private_comment"]).strip()
        if "llm_flag" in payload and payload["llm_flag"] is not None:
            cur["llm_flag"] = 1 if int(bool(payload["llm_flag"])) else 0

        con.execute(
            """INSERT OR REPLACE INTO scores (student_id, task_id, value, text_value, status, comment, private_comment, llm_flag, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (sid, tid, cur["value"], cur.get("text_value") or "", cur["status"], cur["comment"], cur["private_comment"], int(cur.get("llm_flag") or 0), now),
        )
        row_g = con.execute("SELECT group_id FROM students WHERE id=?", (sid,)).fetchone()
        con.commit()
        gid_upd = row_g["group_id"] if row_g else None
    _invalidate_caches()
    if gid_upd:
        mark_group_obs_dirty(gid_upd)
        if payload.get("return_gb"):
            gb = eng.compute_group_gradebook(gid_upd, include_hidden=True)
            if gb:
                return {"ok": True, "gradebook": {**gb, "can_edit": True}}
    return {"ok": True}


@app.post("/api/admin/assessments/{assess_id}/zero")
def api_admin_toggle_assessment_zero(assess_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    sid = int(payload.get("student_id") or 0)
    zeroed = 1 if int(bool(payload.get("zeroed"))) else 0
    reason = str(payload.get("reason") or "").strip()
    if not sid:
        raise HTTPException(400, "Укажите student_id")
    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M:%S")
    with eng.get_db() as con:
        s_row = con.execute("SELECT group_id FROM students WHERE id=?", (sid,)).fetchone()
        if not s_row:
            raise HTTPException(404, "Студент не найден")
        if zeroed:
            con.execute(
                "INSERT OR REPLACE INTO assessment_zeroed (student_id, assessment_id, zeroed, reason, updated_at) VALUES (?, ?, 1, ?, ?)",
                (sid, assess_id, reason, now),
            )
        else:
            con.execute("DELETE FROM assessment_zeroed WHERE student_id=? AND assessment_id=?", (sid, assess_id))
        con.commit()
        gid = s_row["group_id"]
    _invalidate_caches()
    gb = eng.compute_group_gradebook(gid, include_hidden=True)
    return {"ok": True, "zeroed": bool(zeroed), "gradebook": ({**gb, "can_edit": True} if gb else None)}


@app.get("/api/admin/obsidian/bases")
def api_admin_obsidian_bases(req: Request):
    require_admin(req)
    return {"bases": gobs.list_vault_base_files(do_pull=True)}


@app.post("/api/admin/groups/{group_id}/obsidian/pull")
def api_admin_obsidian_pull(group_id: int, req: Request):
    require_admin(req)
    try:
        st = gobs.pull_group_from_base(group_id, do_pull=True)
        _invalidate_caches()
        return {"ok": True, "stats": st}
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/admin/groups/{group_id}/obsidian/push")
def api_admin_obsidian_push(group_id: int, req: Request):
    require_admin(req)
    try:
        res = gobs.push_group_to_obsidian(group_id)
        return {"ok": True, **res}
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/admin/formula/preview")
def api_admin_formula_preview(req: Request, payload: dict = Body(...)):
    require_admin(req)
    group_id = int(payload.get("group_id") or 0)
    scope = (payload.get("scope") or "overview").strip()  # 'overview' | 'assessment'
    assess_id = int(payload.get("assessment_id") or 0)
    expr = (payload.get("expr") or "").strip()
    if not group_id:
        raise HTTPException(400, "Укажите group_id")

    gb = eng.compute_group_gradebook(group_id, include_hidden=True)
    if not gb:
        raise HTTPException(404, "Группа не найдена")

    cf_raw = payload.get("custom_funcs") if ("custom_funcs" in payload) else (gb["group"].get("custom_funcs") or "")
    try:
        prev_cf = eng.parse_custom_funcs(cf_raw or "")
    except eng.FormulaError as fe:
        return {"ok": False, "error": f"Ошибка в функциях курса: {fe}", "previews": []}
    previews = []
    if scope == "assessment":
        a = next((x for x in gb["assessments"] if x["id"] == assess_id), None)
        if not a:
            raise HTTPException(404, "Работа не найдена")
        input_tasks = [t for t in a["tasks"] if t["col_type"] == "input"]
        keys = [t["key"] for t in input_tasks]
        max_m = {t["key"]: float(t["max_score"] or 0) for t in a["tasks"]}
        stats_m = {t["key"]: t["stats"] for t in a["tasks"]}
        pres_ks = [t["key"] for t in a["tasks"] if t["col_type"] in {"param", "select"} and t["key"].lower() not in {"skat", "cheat", "penalty"}]
        inp_ks_set = {t["key"] for t in a["tasks"] if t["col_type"] == "input"}
        all_rm = {}
        for st in gb["students"]:
            dmap_st = st["details"].get(assess_id, {})
            raw_d = {t["key"]: dmap_st.get(t["key"], {}).get("value") for t in a["tasks"]}
            p_pres = bool(pres_ks) and any(raw_d.get(pk) is not None for pk in pres_ks)
            eff_d = {}
            for t in a["tasks"]:
                tk = t["key"]
                rv = raw_d.get(tk)
                st_f = dmap_st.get(tk, {}).get("status") or "ok"
                eff_d[tk] = rv if rv is not None else (0.0 if (tk in inp_ks_set and p_pres and st_f not in {"absent", "excused"}) else None)
            all_rm[st["id"]] = eff_d
        for s in gb["students"][:8]:
            rm = all_rm[s["id"]]
            vm = {k: (v if isinstance(v, str) else (float(v) if v is not None else 0.0)) for k, v in rm.items()}
            env = eng._build_math_env(vm, rm, max_m, stats_m, keys, all_raw_by_student=all_rm, cur_student_id=s["id"])
            eng.bind_custom_funcs(prev_cf, env)
            try:
                val = eng.eval_safe_formula(expr, env) if expr else round(sum(vm.get(k, 0.0) for k in keys), 2)
                previews.append({"name": s["full_name"], "value": val})
            except eng.FormulaError as fe:
                return {"ok": False, "error": str(fe), "previews": []}
    else:
        non_f = [a["key"] for a in gb["assessments"] if a["kind"] != "formula"]
        max_m = {a["key"]: float(a.get("effective_max_score") or a.get("max_score") or 0) for a in gb["assessments"]}
        stats_m = {a["key"]: a["stats"] for a in gb["assessments"]}
        for s in gb["students"][:6]:
            rm = {a["key"]: s["overview"].get(a["key"], {}).get("value") for a in gb["assessments"]}
            vm = {k: (float(v) if isinstance(v, (int, float)) else 0.0) for k, v in rm.items()}
            sub_d = {
                a["key"]: {tk: (float(cd["value"]) if cd.get("value") is not None else 0.0) for tk, cd in s["details"].get(a["id"], {}).items()}
                for a in gb["assessments"] if a["kind"] == "multi"
            }
            env = eng._build_math_env(vm, rm, max_m, stats_m, non_f, extra={"sub": sub_d})
            eng.bind_custom_funcs(prev_cf, env)
            try:
                val = eng.eval_safe_formula(expr, env) if expr else 0.0
                previews.append({"name": s["full_name"], "value": val})
            except eng.FormulaError as fe:
                return {"ok": False, "error": str(fe), "previews": []}

    return {"ok": True, "error": "", "previews": previews}



# =====================================================================
# МАТЕРИАЛЫ КУРСА, ЛИТЕРАТУРА И ЗАДАЧИ СЕМИНАРОВ (PDF / TeX / ссылки)
# =====================================================================
@app.get("/api/admin/obsidian/pdfs")
def api_admin_obsidian_pdfs(req: Request):
    require_admin(req)
    vdir = gobs.VAULT_SCIENCE_DIR
    if not vdir.is_dir():
        return {"files": []}
    out = []
    for p in sorted(vdir.rglob("*")):
        if not p.is_file() or p.suffix.lower() not in {".pdf", ".tex"}:
            continue
        rel = p.relative_to(vdir)
        if any(part.startswith(".") for part in rel.parts):
            continue
        out.append({"path": rel.as_posix(), "size": p.stat().st_size})
    return {"files": out[:300]}


@app.post("/api/admin/materials")
async def api_admin_add_material(
    req: Request,
    course_id: int = Form(...),
    assessment_id: str = Form(""),
    task_id: str = Form(""),
    category: str = Form("material"),
    title: str = Form(""),
    description: str = Form(""),
    ext_url: str = Form(""),
    vault_rel_path: str = Form(""),
    visible: str = Form("1"),
    file: UploadFile = File(None),
):
    require_admin(req)
    aid = int(assessment_id) if str(assessment_id).strip().isdigit() else None
    tid = int(task_id) if str(task_id).strip().isdigit() else None
    cat = category if category in {"problems", "material", "literature", "general"} else "material"
    vis = 1 if str(visible).lower() not in {"0", "false"} else 0

    file_path = ""
    orig_fname = ""
    fsize = 0
    vrel = (vault_rel_path or "").strip().lstrip("/")
    url_s = (ext_url or "").strip()

    if file and file.filename:
        orig_fname = pathlib.Path(file.filename).name
        content = await file.read()
        if len(content) > 65 * 1024 * 1024:
            raise HTTPException(413, "Файл слишком большой (>65 МБ)")
        fsize = len(content)
        cdir = FILES_DIR / f"course_{course_id}"
        cdir.mkdir(parents=True, exist_ok=True)
        safe_fn = re.sub(r"[^A-Za-zА-Яа-яЁё0-9._-]+", "_", orig_fname)[:90]
        dest = cdir / f"{int(time.time())}_{secrets.token_hex(3)}_{safe_fn}"
        dest.write_bytes(content)
        file_path = str(dest)
    elif vrel:
        vp = (gobs.VAULT_SCIENCE_DIR / vrel).resolve()
        if not str(vp).startswith(str(gobs.VAULT_SCIENCE_DIR.resolve())) or not vp.is_file():
            raise HTTPException(404, "Файл в vault_science не найден")
        orig_fname = vp.name
        fsize = vp.stat().st_size
    elif not url_s:
        raise HTTPException(400, "Загрузите файл (PDF/TeX), выберите файл из vault_science или укажите ссылку")

    final_title = (title or "").strip() or (pathlib.Path(orig_fname).stem if orig_fname else url_s[:60])
    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    with eng.get_db() as con:
        cur = con.execute(
            """INSERT INTO materials (course_id, assessment_id, task_id, category, title, description,
                                      file_path, vault_rel_path, orig_filename, ext_url, file_size, visible, sort_order, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)""",
            (course_id, aid, tid, cat, final_title, (description or "").strip(),
             file_path, vrel, orig_fname, url_s, fsize, vis, now),
        )
        mid = cur.lastrowid
        con.commit()
    _invalidate_caches()
    return {"ok": True, "id": mid}


@app.patch("/api/admin/materials/{mat_id}")
def api_admin_update_material(mat_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    sets, vals = [], []
    for k in ("title", "description", "category", "visible", "ext_url", "sort_order"):
        if k in payload and payload[k] is not None:
            sets.append(f"{k}=?")
            vals.append(int(payload[k]) if k in {"visible", "sort_order"} else str(payload[k]).strip())
    if sets:
        vals.append(mat_id)
        with eng.get_db() as con:
            con.execute(f"UPDATE materials SET {', '.join(sets)} WHERE id=?", vals)
            con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.delete("/api/admin/materials/{mat_id}")
def api_admin_delete_material(mat_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        row = con.execute("SELECT file_path FROM materials WHERE id=?", (mat_id,)).fetchone()
        con.execute("DELETE FROM materials WHERE id=?", (mat_id,))
        con.commit()
    if row and row["file_path"]:
        try:
            fp = pathlib.Path(row["file_path"]).resolve()
            if str(fp).startswith(str(FILES_DIR.resolve())) and fp.is_file():
                fp.unlink()
        except Exception:
            pass
    _invalidate_caches()
    return {"ok": True}


@app.get("/api/materials/{mat_id}/file")
def api_get_material_file(mat_id: int, req: Request, download: int = Query(0)):
    is_admin = bool(_get_admin_session(req))
    with eng.get_db() as con:
        m = con.execute("SELECT * FROM materials WHERE id=?", (mat_id,)).fetchone()
        if not m:
            raise HTTPException(404, "Материал не найден")
        m = dict(m)
        if not is_admin:
            if not m.get("visible"):
                raise HTTPException(403, "Материал скрыт")
            stu = _get_student_session(req)
            gids = [int(x) for x in (stu.get("group_ids") or []) if str(x).isdigit()] if stu else []
            if not gids:
                raise HTTPException(401, "Требуется вход по кодовому слову группы")
            ph = ",".join("?" for _ in gids)
            ok = con.execute(
                f"SELECT 1 FROM groups WHERE id IN ({ph}) AND course_id=? AND archived=0",
                gids + [m["course_id"]],
            ).fetchone()
            if not ok:
                raise HTTPException(403, "Нет доступа к материалам этого курса")
            if m.get("task_id"):
                tv = con.execute("SELECT visible FROM tasks WHERE id=?", (m["task_id"],)).fetchone()
                if tv and not tv["visible"]:
                    raise HTTPException(403, "Семинар скрыт")
            if m.get("assessment_id"):
                av = con.execute("SELECT visible FROM assessments WHERE id=?", (m["assessment_id"],)).fetchone()
                if av and not av["visible"]:
                    raise HTTPException(403, "Раздел скрыт")

    target_p = None
    if m.get("file_path"):
        fp = pathlib.Path(m["file_path"]).resolve()
        if str(fp).startswith(str(FILES_DIR.resolve())) and fp.is_file():
            target_p = fp
    elif m.get("vault_rel_path"):
        vp = (gobs.VAULT_SCIENCE_DIR / m["vault_rel_path"].lstrip("/")).resolve()
        if str(vp).startswith(str(gobs.VAULT_SCIENCE_DIR.resolve())) and vp.is_file():
            target_p = vp

    if not target_p:
        raise HTTPException(404, "Файл не найден на диске")

    fname = m.get("orig_filename") or target_p.name
    suf = target_p.suffix.lower()
    mtype = "application/pdf" if suf == ".pdf" else ("text/plain; charset=utf-8" if suf == ".tex" else "application/octet-stream")
    disp = "attachment" if download else "inline"
    encoded_fn = urllib.parse.quote(fname)
    return FileResponse(
        path=str(target_p),
        media_type=mtype,
        headers={"Content-Disposition": f"{disp}; filename*=UTF-8''{encoded_fn}", "Cache-Control": "private, max-age=300"},
    )



# =====================================================================
# ЗАМОРОЗКА СНИМКА ДЛЯ СТУДЕНТОВ + WEB PUSH УВЕДОМЛЕНИЯ + SERVICE WORKER
# =====================================================================
SW_JS = r"""self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(self.clients.claim()));

self.addEventListener('push', (event) => {
  let data = { title: 'Обновление ведомости', body: 'Доступны новые результаты.', url: '/' };
  try {
    if (event.data) {
      const parsed = event.data.json();
      data = { ...data, ...parsed };
    }
  } catch (e) {}
  event.waitUntil(
    self.registration.showNotification(data.title, {
      body: data.body,
      tag: data.tag || 'dm-grade-update',
      icon: '/icon-192.png',
      badge: '/icon-192.png',
      renotify: true,
      data: { url: data.url || '/' },
    })
  );
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const targetUrl = (event.notification.data && event.notification.data.url) || '/';
  event.waitUntil(
    clients.matchAll({ type: 'window', includeUncontrolled: true }).then((list) => {
      for (const w of list) {
        if (w.url.indexOf(self.location.origin) === 0 && 'focus' in w) return w.focus();
      }
      if (clients.openWindow) return clients.openWindow(targetUrl);
    })
  );
});
"""


@app.get("/sw.js")
def service_worker():
    return Response(
        content=SW_JS,
        media_type="application/javascript; charset=utf-8",
        headers={"Service-Worker-Allowed": "/", "Cache-Control": "no-cache"},
    )




@app.get("/favicon.ico")
def favicon_ico():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "dm.ico"), media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})

@app.get("/favicon.svg")
def favicon_svg():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "dm.svg"), media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/apple-touch-icon.png")
def apple_touch_icon():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "dm-180.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-192.png")
def icon_192():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "dm-192.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-512.png")
def icon_512():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "dm-512.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})

@app.get("/manifest.webmanifest")
def web_manifest():
    manifest = {
        "name": "Ведомости и результаты",
        "short_name": "Ведомости",
        "start_url": "/",
        "display": "standalone",
        "background_color": "#1d2021",
        "theme_color": "#282828",
        "icons": [{"src": "/icon-192.png", "sizes": "192x192", "type": "image/png"}, {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png"}],
    }
    return Response(content=json.dumps(manifest, ensure_ascii=False), media_type="application/manifest+json")


@app.get("/api/push/vapid")
def api_push_vapid():
    _, pub_b64 = eng.ensure_vapid_keys()
    return {"public_key": pub_b64}


def _check_student_or_admin_group_access(req: Request, group_id: int):
    if _get_admin_session(req):
        return True
    stu = _get_student_session(req)
    allowed = {int(x) for x in (stu.get("group_ids") or []) if str(x).isdigit()} if stu else set()
    return group_id in allowed


@app.post("/api/push/status")
def api_push_status(req: Request, payload: dict = Body(...)):
    group_id = int(payload.get("group_id") or 0)
    endpoint = (payload.get("endpoint") or "").strip()
    if not group_id or not _check_student_or_admin_group_access(req, group_id):
        raise HTTPException(403, "Нет доступа к группе")
    if not endpoint:
        return {"enabled": False, "muted_scopes": []}
    with eng.get_db() as con:
        row = con.execute(
            "SELECT enabled, muted_scopes FROM push_subscriptions WHERE group_id=? AND endpoint=?",
            (group_id, endpoint),
        ).fetchone()
    if not row:
        return {"enabled": False, "muted_scopes": []}
    try:
        muted = json.loads(row["muted_scopes"] or "[]")
    except Exception:
        muted = []
    return {"enabled": bool(row["enabled"]), "muted_scopes": muted}


@app.post("/api/push/subscribe")
def api_push_subscribe(req: Request, payload: dict = Body(...)):
    group_id = int(payload.get("group_id") or 0)
    if not group_id or not _check_student_or_admin_group_access(req, group_id):
        raise HTTPException(403, "Нет доступа к группе")
    sub = payload.get("subscription") or {}
    endpoint = (sub.get("endpoint") or "").strip()
    keys = sub.get("keys") or {}
    p256dh = (keys.get("p256dh") or "").strip()
    auth = (keys.get("auth") or "").strip()
    scope = (payload.get("scope") or "all").strip()
    if not (endpoint and p256dh and auth):
        raise HTTPException(400, "Некорректная подписка PushManager")

    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M:%S")
    with eng.get_db() as con:
        ex = con.execute(
            "SELECT id, muted_scopes FROM push_subscriptions WHERE group_id=? AND endpoint=?",
            (group_id, endpoint),
        ).fetchone()
        if ex:
            try:
                muted = json.loads(ex["muted_scopes"] or "[]")
            except Exception:
                muted = []
            if scope != "all" and scope in muted:
                muted.remove(scope)
            con.execute(
                "UPDATE push_subscriptions SET p256dh=?, auth=?, enabled=1, muted_scopes=?, updated_at=? WHERE id=?",
                (p256dh, auth, json.dumps(muted), now, ex["id"]),
            )
        else:
            con.execute(
                """INSERT INTO push_subscriptions (group_id, endpoint, p256dh, auth, muted_scopes, enabled, created_at, updated_at)
                   VALUES (?, ?, ?, ?, '[]', 1, ?, ?)""",
                (group_id, endpoint, p256dh, auth, now, now),
            )
        con.commit()
    _invalidate_caches()
    return {"ok": True, "enabled": True}


@app.post("/api/push/toggle_scope")
def api_push_toggle_scope(req: Request, payload: dict = Body(...)):
    group_id = int(payload.get("group_id") or 0)
    endpoint = (payload.get("endpoint") or "").strip()
    scope = (payload.get("scope") or "all").strip()
    enable = bool(payload.get("enable"))
    if not group_id or not _check_student_or_admin_group_access(req, group_id):
        raise HTTPException(403, "Нет доступа к группе")
    if not endpoint:
        raise HTTPException(400, "Нет endpoint подписки")

    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M:%S")
    with eng.get_db() as con:
        ex = con.execute(
            "SELECT id, enabled, muted_scopes FROM push_subscriptions WHERE group_id=? AND endpoint=?",
            (group_id, endpoint),
        ).fetchone()
        if not ex:
            return {"ok": True, "enabled": False, "muted_scopes": []}
        try:
            muted = json.loads(ex["muted_scopes"] or "[]")
        except Exception:
            muted = []
        cur_en = bool(ex["enabled"])

        if scope == "all":
            cur_en = enable
        else:
            if enable:
                cur_en = True
                if scope in muted:
                    muted.remove(scope)
            else:
                if scope not in muted:
                    muted.append(scope)

        con.execute(
            "UPDATE push_subscriptions SET enabled=?, muted_scopes=?, updated_at=? WHERE id=?",
            (1 if cur_en else 0, json.dumps(muted), now, ex["id"]),
        )
        con.commit()
    _invalidate_caches()
    return {"ok": True, "enabled": cur_en, "muted_scopes": muted}


@app.post("/api/admin/groups/{group_id}/freeze")
def api_admin_freeze_group(group_id: int, req: Request):
    require_admin(req)
    snap = eng.compute_group_gradebook(group_id, include_hidden=False, use_cache=False, ignore_frozen=True)
    if not snap:
        raise HTTPException(404, "Группа не найдена")
    now = dt.datetime.now(TZ_MSK).strftime("%d.%m %H:%M")
    snap_json = json.dumps(snap, ensure_ascii=False, separators=(",", ":"))
    with eng.get_db() as con:
        con.execute(
            "UPDATE groups SET is_frozen=1, frozen_snapshot=?, frozen_at=? WHERE id=?",
            (snap_json, now, group_id),
        )
        con.commit()
    _invalidate_caches()
    return {"ok": True, "frozen_at": now}


@app.post("/api/admin/groups/{group_id}/unfreeze")
def api_admin_unfreeze_group(group_id: int, req: Request):
    require_admin(req)
    with eng.get_db() as con:
        con.execute("UPDATE groups SET is_frozen=0 WHERE id=?", (group_id,))
        con.commit()
    _invalidate_caches()
    return {"ok": True}


@app.post("/api/admin/groups/{group_id}/notify")
def api_admin_notify_group(group_id: int, req: Request, payload: dict = Body(...)):
    require_admin(req)
    import concurrent.futures, requests
    from pywebpush import webpush, WebPushException

    title = (payload.get("title") or "Ведомость обновлена").strip()
    body = (payload.get("body") or "Появились новые результаты.").strip()
    scope = (payload.get("scope") or "all").strip()
    unfreeze_first = bool(payload.get("unfreeze", False))

    if unfreeze_first:
        with eng.get_db() as con:
            con.execute("UPDATE groups SET is_frozen=0 WHERE id=?", (group_id,))
            con.commit()
        _invalidate_caches()

    pem_path, _ = eng.ensure_vapid_keys()
    with eng.get_db() as con:
        subs = [dict(r) for r in con.execute(
            "SELECT * FROM push_subscriptions WHERE group_id=? AND enabled=1",
            (group_id,),
        ).fetchall()]

    target_url = f"https://dm.example.com/#g/{group_id}"
    if scope.startswith("assess:") and scope.split(":", 1)[1].isdigit():
        target_url = f"https://dm.example.com/#g/{group_id}/work/{scope.split(':', 1)[1]}"

    msg_json = json.dumps({
        "title": title,
        "body": body,
        "tag": f"dm-grp-{group_id}-{scope}",
        "url": target_url,
    }, ensure_ascii=False)

    to_send = []
    skipped_muted = 0
    for s in subs:
        try:
            muted = json.loads(s.get("muted_scopes") or "[]")
        except Exception:
            muted = []
        if scope != "all" and scope in muted:
            skipped_muted += 1
            continue
        to_send.append(s)

    def _send_one(s):
        sub_info = {
            "endpoint": s["endpoint"],
            "keys": {"p256dh": s["p256dh"], "auth": s["auth"]},
        }
        last_err = None
        for use_proxy in (False, True):
            sess = requests.Session()
            if use_proxy:
                sess.proxies = {"http": "http://127.0.0.1:2080", "https": "http://127.0.0.1:2080"}
            try:
                webpush(
                    subscription_info=sub_info,
                    data=msg_json,
                    vapid_private_key=pem_path,
                    vapid_claims={"sub": "mailto:admin@example.com"},
                    ttl=86400,
                    timeout=8,
                    requests_session=sess,
                )
                return ("ok", s["id"])
            except WebPushException as wpe:
                st_code = getattr(getattr(wpe, "response", None), "status_code", 0)
                if st_code in (404, 410):
                    return ("dead", s["id"])
                if st_code >= 400:
                    return ("fail", f"HTTP {st_code}: {wpe}")
                last_err = wpe
            except Exception as e:
                last_err = e
            finally:
                try:
                    sess.close()
                except Exception:
                    pass
        return ("fail", str(last_err))

    sent = 0
    failed = 0
    dead_ids = []
    if to_send:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(to_send))) as pool:
            for status_k, info_v in pool.map(_send_one, to_send):
                if status_k == "ok":
                    sent += 1
                elif status_k == "dead":
                    dead_ids.append(info_v)
                else:
                    failed += 1
                    print(f"[WebPush warning] {info_v}", file=sys.stderr, flush=True)

    if dead_ids:
        with eng.get_db() as con:
            con.executemany("DELETE FROM push_subscriptions WHERE id=?", [(did,) for did in dead_ids])
            con.commit()
        _invalidate_caches()

    return {"ok": True, "sent": sent, "skipped_muted": skipped_muted, "failed": failed, "cleaned": len(dead_ids)}


@app.get("/api/admin/export/{group_id}/csv")
def api_admin_export_csv(group_id: int, req: Request, assessment_id: int = Query(0)):
    require_admin(req)
    data = eng.export_group_csv(group_id, assessment_id=(assessment_id or None))
    fname = f"group_{group_id}{f'_work_{assessment_id}' if assessment_id else ''}.csv"
    return StreamingResponse(
        io.BytesIO(data),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.get("/api/admin/export/{group_id}/xlsx")
def api_admin_export_xlsx(group_id: int, req: Request):
    require_admin(req)
    data = eng.export_group_xlsx(group_id)
    fname = f"gradebook_group_{group_id}.xlsx"
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.get("/api/admin/export/{group_id}/xlsx_report")
def api_admin_export_xlsx_report(
    group_id: int,
    req: Request,
    kr1: str = Query("__auto__"),
    kr2: str = Query("__auto__"),
    sem: str = Query("__auto__"),
    alpha: str = Query("__auto__"),
    group_label: str = Query(""),
    group_header: str = Query(""),
    empty_zero: int = Query(0),
    show_subgroup: int = Query(0),
):
    require_admin(req)
    try:
        data, eff_grp = eng.export_group_xlsx_report(
            group_id,
            kr1_key=kr1,
            kr2_key=kr2,
            sem_key=sem,
            alpha_key=alpha,
            group_label_filter=group_label,
            group_header=group_header,
            empty_as_zero=bool(empty_zero),
            include_subgroup_col=bool(show_subgroup),
        )
    except ValueError as ve:
        raise HTTPException(404, str(ve))
    safe_ascii = re.sub(r"[^A-Za-z0-9_-]+", "_", eff_grp).strip("_") or f"group_{group_id}"
    enc_utf8 = urllib.parse.quote(f"report_{eff_grp}.xlsx")
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename=\"report_{safe_ascii}.xlsx\"; filename*=UTF-8''{enc_utf8}"},
    )


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="ru" data-theme="gruvbox">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link id="dyn-fav" rel="icon" type="image/svg+xml" href="/favicon.svg?v=3">
<link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png?v=3">
<link rel="shortcut icon" href="/favicon.ico?v=3">
<link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png?v=3">
<title>Ведомость и результаты</title>
<link rel="manifest" href="/manifest.webmanifest">
<link rel="stylesheet" href="/static/katex/katex.min.css?v=0.16.11">
<script defer src="/static/katex/katex.min.js?v=0.16.11"></script>
<style>
  :root[data-theme="gruvbox"] {
    color-scheme: dark;
    --bg: #1d2021; --panel: #282828; --card: #32302f; --card-alt: #3c3836; --border: #504945;
    --text: #ebdbb2; --sub: #a89984; --muted: #d5c4a1;
    --accent: #d79921; --green: #98971a; --amber: #fe8019; --red: #fb4934;
    --purple: #d3869b; --blue: #83a598; --aqua: #8ec07c; --yt-partial: #7ca4c4;
    --on-accent: #1d2021; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="nord"] {
    color-scheme: dark;
    --bg: #242933; --panel: #2e3440; --card: #3b4252; --card-alt: #434c5e; --border: #4c566a;
    --text: #eceff4; --sub: #9aa5ce; --muted: #d8dee9;
    --accent: #88c0d0; --green: #a3be8c; --amber: #ebcb8b; --red: #bf616a;
    --purple: #b48ead; --blue: #81a1c1; --aqua: #8fbcbb; --yt-partial: #81a1c1;
    --on-accent: #242933; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="everforest"] {
    color-scheme: dark;
    --bg: #1e2326; --panel: #272e33; --card: #2e383c; --card-alt: #374145; --border: #414b50;
    --text: #d3c6aa; --sub: #859289; --muted: #9da9a0;
    --accent: #a7c080; --green: #83c092; --amber: #dbbc7f; --red: #e67e80;
    --purple: #d699b6; --blue: #7fbbb3; --aqua: #83c092; --yt-partial: #78a2c4;
    --on-accent: #1e2326; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="miasma"] {
    color-scheme: dark;
    --bg: #1c1c1c; --panel: #222222; --card: #2c2b2a; --card-alt: #353432; --border: #43493a;
    --text: #c2c2b0; --sub: #87875f; --muted: #a8a897;
    --accent: #d7af5f; --green: #5f875f; --amber: #c9a554; --red: #b36d43;
    --purple: #78824b; --blue: #6e857a; --aqua: #78824b; --yt-partial: #6b82a8;
    --on-accent: #1c1c1c; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="rose-pine"] {
    color-scheme: dark;
    --bg: #191724; --panel: #1f1d2e; --card: #26233a; --card-alt: #2e2b45; --border: #403d52;
    --text: #e0def4; --sub: #908caa; --muted: #c4bfe0;
    --accent: #ebbcba; --green: #6fb0a2; --amber: #f6c177; --red: #eb6f92;
    --purple: #c4a7e7; --blue: #9ccfd8; --aqua: #9ccfd8; --yt-partial: #c4a7e7;
    --on-accent: #191724; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="catppuccin-mocha"] {
    color-scheme: dark;
    --bg: #1e1e2e; --panel: #181825; --card: #313244; --card-alt: #45475a; --border: #585b70;
    --text: #cdd6f4; --sub: #a6adc8; --muted: #bac2de;
    --accent: #cba6f7; --green: #a6e3a1; --amber: #f9e2af; --red: #f38ba8;
    --purple: #f5c2e7; --blue: #89b4fa; --aqua: #94e2d5; --yt-partial: #89b4fa;
    --on-accent: #1e1e2e; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="tokyo-night"] {
    color-scheme: dark;
    --bg: #1a1b26; --panel: #16161e; --card: #24283b; --card-alt: #2f3549; --border: #414868;
    --text: #c0caf5; --sub: #9aa5ce; --muted: #a9b1d6;
    --accent: #7aa2f7; --green: #9ece6a; --amber: #e0af68; --red: #f7768e;
    --purple: #bb9af7; --blue: #7dcfff; --aqua: #73daca; --yt-partial: #7dcfff;
    --on-accent: #15161e; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="kanagawa"] {
    color-scheme: dark;
    --bg: #1f1f28; --panel: #16161d; --card: #2a2a37; --card-alt: #363646; --border: #54546d;
    --text: #dcd7ba; --sub: #938aa9; --muted: #c8c093;
    --accent: #e6c384; --green: #98bb6c; --amber: #ffa066; --red: #e46876;
    --purple: #957fb8; --blue: #7e9cd8; --aqua: #7aa89f; --yt-partial: #7e9cd8;
    --on-accent: #16161d; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }
  :root[data-theme="catppuccin-latte"] {
    color-scheme: light;
    --bg: #eff1f5; --panel: #e6e9ef; --card: #ffffff; --card-alt: #dce0e8; --border: #bcc0cc;
    --text: #4c4f69; --sub: #6c6f85; --muted: #5c5f77;
    --accent: #8839ef; --green: #40a02b; --amber: #df8e1d; --red: #d20f39;
    --purple: #ea76cb; --blue: #1e66f5; --aqua: #179299; --yt-partial: #1e66f5;
    --on-accent: #eff1f5; --hover-bg: rgba(0,0,0,0.045); --dim-bg: rgba(0,0,0,0.065); --other-day-bg: rgba(0,0,0,0.055); --subtle-line: rgba(0,0,0,0.10);
  }
  :root[data-theme="rose-pine-dawn"] {
    color-scheme: light;
    --bg: #faf4ed; --panel: #fffaf3; --card: #f2e9e1; --card-alt: #e9ded4; --border: #cecacd;
    --text: #575279; --sub: #797593; --muted: #6e6a86;
    --accent: #907aa9; --green: #286983; --amber: #ea9d34; --red: #b4637a;
    --purple: #6b5b8c; --blue: #56949f; --aqua: #56949f; --yt-partial: #56949f;
    --on-accent: #fffaf3; --hover-bg: rgba(0,0,0,0.045); --dim-bg: rgba(0,0,0,0.065); --other-day-bg: rgba(0,0,0,0.055); --subtle-line: rgba(0,0,0,0.10);
  }
  :root[data-theme="gruvbox-light"] {
    color-scheme: light;
    --bg: #fbf1c7; --panel: #f2e5bc; --card: #f9f5d7; --card-alt: #ebdbb2; --border: #bdae93;
    --text: #3c3836; --sub: #7c6f64; --muted: #504945;
    --accent: #b57614; --green: #79740e; --amber: #af3a03; --red: #9d0006;
    --purple: #8f3f71; --blue: #076678; --aqua: #427b58; --yt-partial: #076678;
    --on-accent: #fbf1c7; --hover-bg: rgba(0,0,0,0.045); --dim-bg: rgba(0,0,0,0.065); --other-day-bg: rgba(0,0,0,0.055); --subtle-line: rgba(0,0,0,0.10);
  }
  :root[data-theme="catppuccin-latte"] input[type="time"]::-webkit-calendar-picker-indicator,
  :root[data-theme="catppuccin-latte"] input[type="date"]::-webkit-calendar-picker-indicator,
  :root[data-theme="catppuccin-latte"] input[type="datetime-local"]::-webkit-calendar-picker-indicator,
  :root[data-theme="rose-pine-dawn"] input[type="time"]::-webkit-calendar-picker-indicator,
  :root[data-theme="rose-pine-dawn"] input[type="date"]::-webkit-calendar-picker-indicator,
  :root[data-theme="rose-pine-dawn"] input[type="datetime-local"]::-webkit-calendar-picker-indicator,
  :root[data-theme="gruvbox-light"] input[type="time"]::-webkit-calendar-picker-indicator,
  :root[data-theme="gruvbox-light"] input[type="date"]::-webkit-calendar-picker-indicator,
  :root[data-theme="gruvbox-light"] input[type="datetime-local"]::-webkit-calendar-picker-indicator {
    filter: none; opacity: 0.65;
  }
  * { box-sizing: border-box; }
  :root { --app-font: system-ui, -apple-system, "Segoe UI", sans-serif; }
  body { margin: 0; font-family: var(--app-font); background: var(--bg); color: var(--text); line-height: 1.5; min-height: 100vh; }
  button { font-family: inherit; }
  svg.ico { width: 15px; height: 15px; stroke: currentColor; fill: none; stroke-width: 1.9; stroke-linecap: round; stroke-linejoin: round; flex-shrink: 0; }
  svg.ico-sm { width: 13px; height: 13px; }

  header { background: var(--panel); border-bottom: 1px solid var(--border); padding: 10px 20px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; position: sticky; top: 0; z-index: 40; }
  .head-left, .head-right { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .brand { font-size: 1.04rem; font-weight: 650; display: inline-flex; align-items: center; gap: 8px; cursor: pointer; }

  button, .btn { background: var(--panel); color: var(--text); border: 1px solid var(--border); padding: 6px 11px; border-radius: 6px; cursor: pointer; font-size: 0.84rem; text-decoration: none; display: inline-flex; align-items: center; gap: 6px; transition: border-color .14s, color .14s, background .14s; }
  button:hover, .btn:hover { border-color: var(--accent); color: var(--accent); }
  button:active, .btn:active { transform: translateY(1px); }
  header button, header .btn { height: 31px; line-height: 1.25; }
  .btn-active { background: var(--accent); color: var(--on-accent) !important; border-color: var(--accent); font-weight: 650; }
  .btn-red { border-color: var(--red); color: var(--red); }
  .btn-green { border-color: var(--green); color: var(--green); }
  .btn-ghost { background: transparent; border-color: transparent; color: var(--sub); padding: 4px 6px; height: auto !important; }
  .btn-ghost:hover { color: var(--text); border-color: var(--border); }

  .theme-wrap { position: relative; display: inline-flex; align-items: center; }
  .theme-wrap select {
    appearance: none; -webkit-appearance: none; background: var(--panel); color: var(--text);
    border: 1px solid var(--border); border-radius: 6px; padding: 6px 30px 6px 11px;
    font-size: 0.84rem; line-height: 1.25; cursor: pointer; min-width: 122px; height: 31px;
  }
  .theme-wrap select:hover, .theme-wrap select:focus { border-color: var(--accent); color: var(--accent); outline: none; }
  .theme-wrap .theme-chev { position: absolute; right: 9px; pointer-events: none; color: var(--sub); width: 14px; height: 14px; stroke: currentColor; fill: none; stroke-width: 2; }

  input, select, textarea { background: var(--bg); color: var(--text); border: 1px solid var(--border); padding: 7px 10px; border-radius: 6px; font-size: 0.86rem; font-family: inherit; }
  input:focus, select:focus, textarea:focus { outline: none; border-color: var(--accent); }

  /* Smooth Stage Fade Transitions */
  #stage {
    max-width: 1380px; margin: 0 auto; padding: 20px 20px 56px;
    opacity: 1; transform: translateY(0);
    transition: opacity 0.22s cubic-bezier(0.22, 1, 0.36, 1),
                transform 0.24s cubic-bezier(0.22, 1, 0.36, 1),
                max-width 0.24s cubic-bezier(0.22, 1, 0.36, 1),
                padding 0.24s cubic-bezier(0.22, 1, 0.36, 1);
  }
  #stage.leaving { opacity: 0; transform: translateY(8px); pointer-events: none; }
  #stage.entering { opacity: 0; transform: translateY(-6px); }

  /* Centered Auth Cards */
  .auth-wrap { min-height: calc(100vh - 130px); display: flex; align-items: center; justify-content: center; }
  .auth-card { width: 410px; max-width: 100%; background: var(--panel); border: 1px solid var(--border); border-radius: 11px; padding: 28px 26px; box-shadow: 0 14px 36px rgba(0,0,0,0.32); }
  .auth-ico { width: 42px; height: 42px; border-radius: 9px; background: var(--card); border: 1px solid var(--border); display: flex; align-items: center; justify-content: center; color: var(--accent); margin-bottom: 14px; }
  .auth-card h2 { margin: 0 0 6px 0; font-size: 1.2rem; font-weight: 650; }
  .auth-sub { font-size: 0.86rem; color: var(--sub); margin: 0 0 18px 0; }
  .auth-card input { width: 100%; margin-bottom: 11px; padding: 9px 11px; font-size: 0.92rem; }
  .auth-card .btn-full { width: 100%; justify-content: center; padding: 9px; font-size: 0.92rem; }
  .auth-err { color: var(--red); font-size: 0.82rem; margin: 6px 0 10px; min-height: 18px; }
  .auth-foot { margin-top: 16px; padding-top: 12px; border-top: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; font-size: 0.8rem; color: var(--sub); }

  /* Breadcrumb & Toolbar */
  .crumb-bar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; margin-bottom: 16px; }
  .crumbs { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .crumb-title { font-size: 1.25rem; font-weight: 700; margin: 0; }
  .crumb-sub { font-size: 0.84rem; color: var(--sub); }
  .bar-actions { display: flex; flex-wrap: wrap; gap: 7px; align-items: center; }

  /* KPI & SVG Stats Panel */
  .kpi-row { display: grid; grid-template-columns: repeat(auto-fit, minmax(165px, 1fr)); gap: 10px; margin-bottom: 14px; }
  .kpi { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 11px 13px; display: flex; flex-direction: column; justify-content: space-between; min-width: 0; }
  .kpi-lbl { font-size: 0.75rem; color: var(--sub); text-transform: uppercase; letter-spacing: 0.04em; display: flex; justify-content: space-between; align-items: center; gap: 6px; }
  .kpi-val { font-size: 1.28rem; font-weight: 700; color: var(--text); margin-top: 2px; }
  .kpi-hint { font-size: 0.75rem; color: var(--sub); margin-top: 1px; }

  .charts-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(310px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .chart-box { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 12px 15px 10px; display: flex; flex-direction: column; justify-content: space-between; min-width: 0; }
  .chart-title { font-size: 0.84rem; font-weight: 650; color: var(--muted); margin-bottom: 10px; display: flex; justify-content: space-between; align-items: center; gap: 8px; }

  /* Внутриблочная Instagram-карусель (независимая для каждой карточки статистики) */
  .sc-vp { overflow: hidden; width: 100%; }
  .sc-track {
    display: flex; width: 100%; will-change: transform;
    transition: transform 0.28s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .sc-slide { flex: 0 0 100%; width: 100%; min-width: 0; }
  .sc-foot {
    display: flex; justify-content: space-between; align-items: center; gap: 8px;
    margin-top: 8px; padding-top: 6px; border-top: 1px solid var(--hover-bg);
  }
  .sc-dots { display: inline-flex; align-items: center; gap: 4px; flex-wrap: wrap; }
  .sc-dot {
    width: 6px; height: 6px; border-radius: 99px; background: var(--border);
    cursor: pointer; transition: width .2s cubic-bezier(0.22, 1, 0.36, 1), background .2s;
  }
  .sc-dot.active { width: 16px; background: var(--dot-c, var(--accent)); }
  .sc-arrows { display: inline-flex; align-items: center; gap: 4px; flex-shrink: 0; }
  .sc-arr-btn {
    width: 22px; height: 22px; padding: 0; justify-content: center; border-radius: 5px;
    font-size: 0.86rem; line-height: 1; color: var(--sub); background: var(--card); border: 1px solid var(--border);
  }
  .sc-arr-btn:hover { color: var(--accent); border-color: var(--accent); }

  /* Notion-like Gradebook Table */
  .tbl-wrap {
    background: var(--panel); border: 1px solid var(--border); border-radius: 9px;
    overflow: auto; max-height: calc(100vh - 135px); position: relative;
    scrollbar-width: thin; scrollbar-color: var(--border) transparent;
  }
  .tbl-wrap::-webkit-scrollbar { width: 7px; height: 7px; }
  .tbl-wrap::-webkit-scrollbar-track { background: transparent; }
  .tbl-wrap::-webkit-scrollbar-thumb { background: var(--border); border-radius: 99px; }
  .tbl-wrap::-webkit-scrollbar-thumb:hover { background: var(--sub); }
  table.gb { width: 100%; border-collapse: separate; border-spacing: 0; font-size: 0.85rem; }
  table.gb.gb-resizable { table-layout: fixed; }
  table.gb th, table.gb td { border-bottom: 1px solid var(--border); border-right: 1px solid var(--border); padding: 6px 8px; vertical-align: middle; }
  table.gb th:last-child, table.gb td:last-child { border-right: none; }
  table.gb tr:last-child td { border-bottom: none; }
  table.gb tbody.has-stat-open tr:last-child td { border-bottom: 1px solid var(--border); }
  table.gb tr.stat-row-var td { background: var(--dim-bg); }
  table.gb tr.stat-row-var td.col-sticky { background: var(--panel); }
  table.gb thead th { background: var(--card); font-weight: 650; color: var(--text); position: sticky; top: 0; z-index: 7; text-align: center; vertical-align: middle; }
  table.gb thead th.col-sticky { text-align: left; }
  table.gb th.col-sticky, table.gb td.col-sticky { position: sticky; left: 0; z-index: 8; background: var(--panel); }
  table.gb:not(.gb-resizable) th.col-sticky, table.gb:not(.gb-resizable) td.col-sticky { min-width: 175px; max-width: 240px; }
  @media (max-width: 680px) { table.gb:not(.gb-resizable) th.col-sticky, table.gb:not(.gb-resizable) td.col-sticky { min-width: 125px; max-width: 155px; } }
  table.gb thead th.col-sticky { z-index: 12; top: 0; left: 0; background: var(--card); }
  table.gb tbody tr { content-visibility: auto; contain-intrinsic-size: 0 34px; }
  table.gb tbody tr:hover td { background: var(--hover-bg); }
  table.gb tbody tr:hover td.col-sticky { background: var(--card); }
  table.gb tr.stat-row td { background: var(--card-alt); color: var(--sub); font-size: 0.79rem; font-weight: 600; }
  table.gb tr.stat-row td.col-sticky { background: var(--card); }
  table.gb td.sc-cell { scroll-margin-left: 190px; scroll-margin-top: 64px; }

  /* Только лёгкая тень при скролле без изменения геометрии (без рывков!) */
  .tbl-wrap.scrolled-x th.col-sticky, .tbl-wrap.scrolled-x td.col-sticky { box-shadow: 5px 0 12px var(--other-day-bg); }
  .tbl-wrap.scrolled-y thead th { box-shadow: 0 4px 12px var(--other-day-bg); }

  .th-inner { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 1px; min-width: 0; width: 100%; max-width: 100%; overflow: hidden; }
  th.col-sticky .th-inner { align-items: flex-start; }
  .th-title-wrap {
    display: inline-flex; align-items: center; justify-content: center; gap: 4px;
    max-width: 100%; line-height: 1.22; font-size: 0.83rem;
    white-space: normal; word-break: break-word;
  }
  .th-clickable { cursor: pointer; display: inline-flex; align-items: center; justify-content: center; gap: 4px; max-width: 100%; }
  .th-clickable:hover { color: var(--accent); }
  .th-meta { display: inline-flex; align-items: center; justify-content: center; gap: 4px; font-size: 0.71rem; font-weight: 450; color: var(--sub); line-height: 1.15; }
  .th-eye-off { color: var(--amber); display: inline-flex; align-items: center; }
  .th-eye-off svg { width: 11px; height: 11px; }

  table.gb thead th .th-gear {
    position: absolute; top: 3px; right: 5px; opacity: 0;
    background: var(--panel); border: 1px solid var(--border); border-radius: 4px;
    width: 20px; height: 20px; padding: 0; justify-content: center; z-index: 5;
    color: var(--sub); transition: opacity .12s, color .12s, border-color .12s;
  }
  table.gb thead th .th-gear svg { width: 12px; height: 12px; }
  table.gb thead th:hover .th-gear,
  table.gb thead th:focus-within .th-gear { opacity: 0.95; }
  table.gb thead th .th-gear:hover { color: var(--accent); border-color: var(--accent); }
  @media (hover: none) { table.gb thead th .th-gear { opacity: 0.7; } }

  .col-resizer {
    position: absolute; top: 0; right: -3px; bottom: 0; width: 7px;
    cursor: col-resize; z-index: 6; user-select: none; touch-action: none;
  }
  table.gb thead th:last-child .col-resizer { right: 0; width: 6px; }
  .col-resizer::after {
    content: ""; position: absolute; top: 4px; bottom: 4px; left: 3px; width: 2px;
    border-radius: 2px; background: transparent; transition: background .12s;
  }
  .col-resizer:hover::after, .col-resizer.dragging::after { background: var(--accent); }
  .th-hidden { opacity: 0.55; border-top: 2px dashed var(--amber) !important; }
  .th-formula { background: color-mix(in srgb, var(--accent) 8%, transparent) !important; }

  .stu-link { cursor: pointer; font-weight: 550; display: inline-flex; align-items: center; gap: 6px; color: var(--text); min-width: 0; max-width: 100%; overflow: hidden; }
  .stu-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .stu-link:hover { color: var(--accent); }

  .stu-cell-wrap { position: relative; display: flex; justify-content: space-between; align-items: center; gap: 4px; min-height: 22px; }
  td.col-sticky.name-expanded { z-index: 25 !important; }
  td.col-sticky.name-expanded .stu-link { overflow: visible; }
  td.col-sticky.name-expanded .stu-name {
    position: absolute; left: 0; top: 50%; transform: translateY(-50%);
    width: max-content; max-width: min(440px, 78vw);
    background: var(--card); border: 1px solid var(--accent);
    padding: 3px 9px; border-radius: 5px; z-index: 28;
    box-shadow: 6px 4px 16px rgba(0,0,0,0.45);
    color: var(--text);
  }

  .stu-num { font-size: 0.74rem; color: var(--sub); min-width: 20px; }

  td.sc-cell { text-align: center; position: relative; min-width: 0; font-variant-numeric: tabular-nums; transition: background .12s; }
  table.gb:not(.gb-resizable) td.sc-cell { min-width: 62px; }
  td.sc-cell.editable { cursor: cell; }
  td.sc-cell.editable:hover { background: var(--card-alt) !important; }
  td.sc-cell.has-comment::after {
    content: ""; position: absolute; top: 0; right: 0; width: 0; height: 0;
    border-style: solid; border-width: 0 9px 9px 0; border-color: transparent var(--accent) transparent transparent;
  }
  td.sc-cell.has-priv::before {
    content: ""; position: absolute; bottom: 0; right: 0; width: 0; height: 0;
    border-style: solid; border-width: 0 0 7px 7px; border-color: transparent transparent var(--purple) transparent;
  }
  .sc-cell .cell-cm-btn, .sc-cell .cell-ai-btn {
    position: absolute; top: 50%; transform: translateY(-50%);
    opacity: 0; padding: 0; width: 15px; height: 15px; z-index: 3;
    border-radius: 4px; background: var(--panel); border: 1px solid var(--border); color: var(--sub);
    display: inline-flex; align-items: center; justify-content: center; cursor: pointer;
    transition: opacity .12s, border-color .12s, color .12s;
  }
  .sc-cell .cell-cm-btn { left: 3px; }
  .sc-cell .cell-ai-btn { right: 3px; }
  .sc-cell .cell-cm-btn svg.ico, .sc-cell .cell-ai-btn svg.ico { width: 10px; height: 10px; }
  td.sc-cell:hover .cell-cm-btn, td.sc-cell:hover .cell-ai-btn { opacity: 0.88; }
  .sc-cell .cell-cm-btn:hover { color: var(--accent); border-color: var(--accent); opacity: 1; }
  .sc-cell .cell-ai-btn:hover { color: var(--purple); border-color: var(--purple); opacity: 1; }
  @media (hover: none) { .sc-cell .cell-cm-btn, .sc-cell .cell-ai-btn { opacity: 0.5; } }
  svg.ico.ico-ai { width: 14px; height: 14px; stroke: none; fill: url(#dm-ai-grad); vertical-align: -2px; }
  svg.ico.ico-ai .ai-star { fill: url(#dm-ai-grad); }
  svg.ico.ico-ai-off { width: 10px; height: 10px; stroke: currentColor; fill: none; stroke-width: 1.8; }
  .cell-val-wrap { display: inline-flex; align-items: center; justify-content: center; gap: 3px; max-width: 100%; }
  .ai-mark { display: inline-flex; align-items: center; gap: 1px; cursor: pointer; flex-shrink: 0; transition: transform .12s; }
  .ai-mark:hover { transform: scale(1.18); }
  td.sc-cell.has-llm { background: color-mix(in srgb, var(--purple) 7%, transparent); }
  .field label.ai-flag-toggle {
    display: flex; align-items: center; gap: 8px; padding: 7px 10px;
    background: var(--card); border: 1px solid var(--border); border-radius: 6px;
    cursor: pointer; font-size: 0.85rem; font-weight: 550; color: var(--text); margin-bottom: 0;
  }
  .field label.ai-flag-toggle.checked { border-color: var(--purple); background: color-mix(in srgb, var(--purple) 10%, var(--card)); }
  .ai-pill {
    display: inline-flex; align-items: center; gap: 6px; font-size: 0.81rem; font-weight: 550;
    padding: 4px 10px; border-radius: 5px; margin-bottom: 8px;
    background: color-mix(in srgb, var(--purple) 12%, var(--card));
    border: 1px solid color-mix(in srgb, var(--purple) 45%, var(--border));
    color: var(--text);
  }
  .ai-tip-row { display: flex; align-items: center; gap: 6px; font-size: 0.81rem; font-weight: 600; color: var(--text); margin-bottom: 4px; }
  .tot-tip-grid { display: grid; grid-template-columns: 1fr auto; gap: 4px 14px; align-items: baseline; font-size: 0.81rem; }
  .tot-tip-grid span { color: var(--sub); }
  .tot-tip-grid strong { color: var(--text); font-variant-numeric: tabular-nums; text-align: right; }
  .tot-tip-imp { margin-top: 7px; padding-top: 7px; border-top: 1px solid var(--border); font-size: 0.8rem; }
  .tot-tip-imp code { background: var(--bg); border: 1px solid var(--border); padding: 0 4px; border-radius: 3px; color: var(--muted); }
  .tot-tip-chips { margin-top: 5px; display: flex; flex-wrap: wrap; gap: 4px 9px; font-size: 0.74rem; color: var(--sub); font-variant-numeric: tabular-nums; }
  .zero-btn { opacity: 0; padding: 2px 4px; border-radius: 4px; flex-shrink: 0; color: var(--sub); transition: opacity .12s, color .12s, border-color .12s, background .12s; }
  table.gb tbody tr:hover .zero-btn { opacity: 0.82; }
  .zero-btn:hover { opacity: 1 !important; color: var(--red); border-color: var(--red); }
  .zero-btn.active { opacity: 1 !important; color: var(--red); border-color: color-mix(in srgb, var(--red) 45%, transparent); background: color-mix(in srgb, var(--red) 14%, transparent); }
  @media (hover: none) { .zero-btn { opacity: 0.55; } }
  table.gb tbody tr.row-zeroed td.col-sticky .stu-name { color: var(--red); text-decoration: line-through; text-decoration-color: color-mix(in srgb, var(--red) 55%, transparent); }
  table.gb tbody tr.row-zeroed td.sc-cell.has-zeroed,
  td.sc-cell.has-zeroed { background: color-mix(in srgb, var(--red) 7%, transparent); }
  .zero-mark { font-size: 0.7rem; color: var(--red); opacity: 0.85; margin-left: 2px; font-weight: 600; }
  .zero-tip-row {
    display: flex; align-items: center; gap: 6px; font-size: 0.81rem; font-weight: 600;
    color: var(--red); margin-bottom: 6px; padding: 4px 8px; border-radius: 5px;
    background: color-mix(in srgb, var(--red) 12%, var(--card));
    border: 1px solid color-mix(in srgb, var(--red) 40%, var(--border));
  }
  .sc-val-hi { color: var(--green); font-weight: 650; }
  .sc-val-mid { color: var(--text); font-weight: 550; }
  .sc-val-lo { color: var(--red); font-weight: 550; }
  .sc-val-abs { color: var(--sub); font-style: italic; font-size: 0.8rem; }
  .sc-val-f { color: var(--accent); font-weight: 700; }
  .inline-inp { width: 64px; padding: 3px 5px; text-align: center; font-size: 0.85rem; background: var(--bg); border: 1px solid var(--accent); border-radius: 4px; }

  /* Floating Comment Tooltip (Hover) */
  #hover-tip {
    position: fixed; z-index: 95; max-width: min(380px, calc(100vw - 24px)); pointer-events: none; display: none;
    background: var(--panel); border: 1px solid var(--accent); border-radius: 7px;
    padding: 9px 12px; font-size: 0.82rem; color: var(--text); box-shadow: 0 10px 26px rgba(0,0,0,0.48);
    overflow-wrap: break-word; word-break: normal;
  }
  #hover-tip .ht-head { font-size: 0.74rem; color: var(--sub); margin-bottom: 4px; font-weight: 600; }
  .comment-pill, #cm-prev { overflow-wrap: break-word; word-break: normal; max-width: 100%; }
  .comment-pill code, #hover-tip code, #cm-prev code {
    background: var(--bg); border: 1px solid var(--border); padding: 1px 5px;
    border-radius: 4px; font-size: 0.88em; color: var(--accent);
  }
  .comment-pill mark.md-hl, #hover-tip mark.md-hl, #cm-prev mark.md-hl {
    background: color-mix(in srgb, var(--accent) 28%, transparent);
    color: var(--text); padding: 0 3px; border-radius: 3px;
  }
  .comment-pill .katex, #hover-tip .katex, #cm-prev .katex, .mat-card .katex {
    white-space: normal; max-width: 100%; font-size: 1.06em;
  }
  .comment-pill .katex-html, #hover-tip .katex-html, #cm-prev .katex-html, .mat-card .katex-html {
    white-space: normal; max-width: 100%;
  }
  .comment-pill .katex .base:has(.mord.text),
  #hover-tip .katex .base:has(.mord.text),
  #cm-prev .katex .base:has(.mord.text),
  .mat-card .katex .base:has(.mord.text) {
    display: inline; white-space: normal; width: auto;
  }
  .comment-pill .katex .mord.text,
  #hover-tip .katex .mord.text,
  #cm-prev .katex .mord.text,
  .mat-card .katex .mord.text {
    white-space: normal;
  }

  /* Student Personal Card */
  .stu-grid { display: grid; grid-template-columns: minmax(0, 1fr); gap: 16px; }
  .card-panel { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; padding: 15px 18px; min-width: 0; }
  .card-panel h3 { margin: 0 0 10px 0; font-size: 0.98rem; display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .comment-pill { font-size: 0.83rem; color: var(--muted); background: var(--card); border-left: 3px solid var(--accent); padding: 6px 10px; border-radius: 4px; }

  /* Admin Courses/Groups Grid */
  .course-card { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; padding: 15px 18px; margin-bottom: 14px; }
  .grp-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 10px; margin-top: 12px; }
  .grp-tile { background: var(--card); border: 1px solid var(--border); border-radius: 7px; padding: 12px 14px; display: flex; flex-direction: column; gap: 8px; }
  .grp-tile:hover { border-color: var(--accent); }
  .code-pill { font-family: monospace; font-size: 0.82rem; background: var(--bg); padding: 2px 7px; border-radius: 4px; border: 1px solid var(--border); color: var(--accent); }

  /* Modals */
  .modal-bg { position: fixed; inset: 0; background: rgba(0,0,0,0.62); z-index: 85; display: none; align-items: center; justify-content: center; padding: 16px; }
  .modal-bg.show { display: flex; }
  .modal { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; width: 560px; max-width: 100%; max-height: 90vh; overflow-y: auto; padding: 17px 19px; }
  .modal-lg { width: 700px; }
  .modal-head { display: flex; justify-content: space-between; align-items: center; padding-bottom: 10px; margin-bottom: 12px; border-bottom: 1px solid var(--border); font-weight: 650; font-size: 1rem; }
  .field { margin-bottom: 11px; }
  .field label { display: block; font-size: 0.8rem; color: var(--sub); margin-bottom: 4px; }
  .field input, .field select, .field textarea { width: 100%; }
  .field-row { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  .modal-foot { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-top: 14px; padding-top: 12px; border-top: 1px solid var(--border); }
  .chips { display: flex; flex-wrap: wrap; gap: 5px; margin: 6px 0; }
  .chip { font-size: 0.74rem; font-family: monospace; padding: 2px 7px; border-radius: 4px; border: 1px solid var(--border); background: var(--card); color: var(--muted); cursor: pointer; }
  .chip:hover { border-color: var(--accent); color: var(--accent); }
  .preview-box { background: var(--bg); border: 1px solid var(--border); border-radius: 6px; padding: 9px 11px; font-size: 0.8rem; margin-top: 6px; }

  .mat-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 10px; margin-top: 10px; }
  .mat-card { min-width: 0; overflow: hidden; background: var(--card); border: 1px solid var(--border); border-radius: 7px; padding: 11px 13px; display: flex; flex-direction: column; gap: 6px; transition: border-color .14s; }
  .mat-card:hover { border-color: var(--accent); }
  .mat-top { display: flex; justify-content: space-between; align-items: flex-start; gap: 8px; min-width: 0; }
  .mat-title { font-weight: 600; font-size: 0.9rem; display: inline-flex; align-items: flex-start; gap: 6px; color: var(--text); text-decoration: none; min-width: 0; flex: 1; line-height: 1.3; }
  .mat-title svg.ico { margin-top: 2px; }
  .mat-title span { min-width: 0; overflow-wrap: anywhere; }
  .mat-title:hover { color: var(--accent); }
  .mat-badge { flex-shrink: 0; font-size: 0.72rem; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--border); background: var(--panel); color: var(--sub); display: inline-flex; align-items: center; gap: 4px; }
  .mat-foot { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-top: auto; padding-top: 4px; font-size: 0.75rem; color: var(--sub); min-width: 0; }
  .mat-meta { display: flex; align-items: center; gap: 4px; min-width: 0; flex: 1; overflow: hidden; }
  .mat-fname { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; min-width: 0; }
  .mat-fsize { flex-shrink: 0; white-space: nowrap; }
  .mat-acts { display: flex; gap: 2px; flex-shrink: 0; align-items: center; }
  .mat-badge.prob { border-color: var(--amber); color: var(--amber); }
  .mat-badge.lit { border-color: var(--purple); color: var(--purple); }
  .mat-badge.doc { border-color: var(--blue); color: var(--blue); }
  .clip-pill { display: inline-flex; align-items: center; gap: 2px; font-size: 0.7rem; color: var(--accent); margin-left: 3px; }
  .th-topic { display: block; width: 100%; max-width: 100%; font-size: 0.7rem; font-weight: 450; color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; line-height: 1.2; }
  .th-date { display: inline-block; font-size: 0.69rem; color: var(--sub); }


  #stage.side-open { max-width: none; padding-right: 452px; }
  @media (max-width: 980px) { #stage.side-open { padding-right: 20px; } }
  @media (min-width: 1540px) {
    #stage table.gb,
    #stage table.gb th,
    #stage table.gb td,
    #stage .th-title-wrap,
    #stage .th-meta,
    #stage .sel-pill,
    #stage .crumb-title {
      transition: padding 0.24s cubic-bezier(0.22, 1, 0.36, 1),
                  font-size 0.24s cubic-bezier(0.22, 1, 0.36, 1),
                  background 0.12s;
    }
    #stage:not(.side-open):not(.stats-open) { max-width: 1540px; padding: 24px 28px 56px; }
    #stage:not(.side-open):not(.stats-open) table.gb { font-size: 0.94rem; }
    #stage:not(.side-open):not(.stats-open) table.gb th,
    #stage:not(.side-open):not(.stats-open) table.gb td { padding: 9px 11px; }
    #stage:not(.side-open):not(.stats-open) .th-title-wrap { font-size: 0.91rem; }
    #stage:not(.side-open):not(.stats-open) .th-meta { font-size: 0.77rem; }
    #stage:not(.side-open):not(.stats-open) .sel-pill { font-size: 0.86rem; padding: 2px 11px; }
    #stage:not(.side-open):not(.stats-open) svg.ico.ico-ai { width: 15px; height: 15px; }
    #stage:not(.side-open):not(.stats-open) .crumb-title { font-size: 1.38rem; }
    #stage:not(.side-open):not(.stats-open) .crumb-sub { font-size: 0.89rem; }
    #stage:not(.side-open):not(.stats-open) .bar-actions button,
    #stage:not(.side-open):not(.stats-open) .bar-actions .btn,
    #stage:not(.side-open):not(.stats-open) .bar-actions input,
    #stage:not(.side-open):not(.stats-open) .bar-actions select { font-size: 0.88rem; }
  }
  @media (min-width: 1820px) {
    #stage:not(.side-open):not(.stats-open) { max-width: 1680px; }
  }
  .side-drawer {
    position: fixed; top: 53px; right: 0; bottom: 0; width: 432px; max-width: 96vw;
    background: var(--panel); border-left: 1px solid var(--accent); z-index: 75;
    display: flex; flex-direction: column; box-shadow: -10px 0 30px rgba(0,0,0,0.45);
    transform: translateX(102%); transition: transform 0.22s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .side-drawer.show { transform: translateX(0); }

  .sd-tabs { display: flex; gap: 6px; padding: 9px 16px; border-bottom: 1px solid var(--border); background: var(--panel); }
  .sd-tab { flex: 1; justify-content: center; font-size: 0.82rem; padding: 5px 8px; }

  .sd-head { padding: 13px 16px; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; background: var(--card); font-weight: 650; font-size: 0.96rem; }
  .sd-body { flex: 1; overflow-y: auto; padding: 14px 16px; }
  .sd-foot { padding: 11px 16px; border-top: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; gap: 8px; background: var(--card); }
  .th-param { background: color-mix(in srgb, var(--blue) 8%, transparent) !important; }
  .th-select { background: color-mix(in srgb, var(--purple) 8%, transparent) !important; }

  .sel-pill {
    display: inline-flex; align-items: center; gap: 5px;
    padding: 1px 9px; border-radius: 99px; font-size: 0.79rem; font-weight: 600;
    line-height: 1.4; max-width: 148px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
    color: var(--pill-c, var(--text));
    background: color-mix(in srgb, var(--pill-c, var(--accent)) 17%, transparent);
    border: 1px solid color-mix(in srgb, var(--pill-c, var(--accent)) 46%, transparent);
  }
  .sel-pill-sm { font-size: 0.74rem; padding: 1px 7px; }
  .sel-pill .sp-x { cursor: pointer; opacity: 0.7; font-size: 0.85rem; margin-left: 2px; line-height: 1; }
  .sel-pill .sp-x:hover { opacity: 1; color: var(--red); }

  #select-picker-pop {
    position: fixed; z-index: 96; min-width: 196px; max-width: 270px;
    background: var(--panel); border: 1px solid var(--accent); border-radius: 8px;
    padding: 7px; box-shadow: 0 12px 28px rgba(0,0,0,0.52); display: none;
    flex-direction: column; gap: 5px;
  }
  #select-picker-pop.show { display: flex; animation: slideUnrollY 0.15s cubic-bezier(0.22, 1, 0.36, 1) both; }
  .sp-inp { width: 100%; padding: 5px 8px; font-size: 0.82rem; background: var(--bg); border: 1px solid var(--border); border-radius: 5px; color: var(--text); }
  .sp-inp:focus { border-color: var(--accent); outline: none; }
  .sp-list { display: flex; flex-direction: column; gap: 3px; max-height: 225px; overflow-y: auto; }
  .sp-opt {
    display: flex; align-items: center; justify-content: space-between; gap: 6px;
    padding: 4px 6px; border-radius: 5px; cursor: pointer; font-size: 0.82rem;
  }
  .sp-opt:hover, .sp-opt.hi { background: var(--card-alt); }
  .sp-opt.cur::after { content: "✓"; color: var(--accent); font-weight: 700; font-size: 0.78rem; }
  .sp-add-opt { color: var(--accent); font-size: 0.8rem; padding: 5px 7px; border-radius: 5px; cursor: pointer; }
  .sp-add-opt:hover, .sp-add-opt.hi { background: var(--card-alt); }
  .sp-clear { color: var(--sub); font-size: 0.78rem; padding: 4px 6px; border-top: 1px solid var(--border); margin-top: 2px; cursor: pointer; border-radius: 4px; }
  .sp-clear:hover { background: var(--card); color: var(--red); }

  .opt-chips-box {
    display: flex; flex-wrap: wrap; gap: 6px; padding: 8px; min-height: 40px;
    background: var(--bg); border: 1px solid var(--border); border-radius: 6px; margin-bottom: 7px;
  }
  .opt-add-row { display: flex; gap: 6px; margin-bottom: 6px; }
  .opt-add-row input { flex: 1; padding: 5px 8px; font-size: 0.83rem; }


  td.sc-cell.active-cell { box-shadow: inset 0 0 0 2px var(--accent); }
  .kb-hint { font-size: 0.75rem; color: var(--sub); margin-top: 8px; display: flex; flex-wrap: wrap; gap: 12px; }
  .kb-hint code { background: var(--panel); border: 1px solid var(--border); padding: 1px 5px; border-radius: 4px; color: var(--muted); }


  .sort-group { display: inline-flex; align-items: center; gap: 4px; }
  .sort-group .theme-wrap select { height: 31px; padding: 5px 28px 5px 10px; font-size: 0.83rem; min-width: 145px; }
  .sort-dir-btn { height: 31px; padding: 0 9px; font-size: 0.83rem; justify-content: center; }


  .btn-ice { border-color: var(--blue); color: var(--blue); }
  .btn-ice.active { background: var(--blue); color: var(--on-accent); font-weight: 650; }
  .freeze-banner {
    background: color-mix(in srgb, var(--blue) 12%, transparent); border: 1px solid var(--blue); border-radius: 7px;
    padding: 8px 13px; margin-bottom: 12px; display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; font-size: 0.83rem; color: var(--muted);
  }
  .push-banner {
    background: var(--panel); border: 1px solid var(--border); border-left: 3px solid var(--accent); border-radius: 7px;
    padding: 9px 14px; margin-bottom: 12px; display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; font-size: 0.84rem;
  }

  /* Лёгкое вылезание без fade (чистый CSS Grid 0fr -> 1fr и GPU clip-path) */
  .slide-reveal {
    display: grid;
    grid-template-rows: 0fr;
    transition: grid-template-rows 0.24s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .slide-reveal.open { grid-template-rows: 1fr; }
  .slide-reveal > .slide-reveal-inner { overflow: hidden; min-height: 0; }

  @keyframes slideUnrollY {
    from { transform: translateY(-6px); clip-path: inset(0 0 100% 0 round 8px); }
    to   { transform: translateY(0); clip-path: inset(0 0 0 0 round 8px); }
  }
  @keyframes modalSlideDown {
    from { transform: translateY(-16px); }
    to   { transform: translateY(0); }
  }
  @keyframes toastSlideUp {
    from { transform: translateY(18px); }
    to   { transform: translateY(0); }
  }
  .modal-bg.show .modal { animation: modalSlideDown 0.17s cubic-bezier(0.22, 1, 0.36, 1) both; }
  @media (prefers-reduced-motion: reduce) {
    .slide-reveal { transition: none; }
    .modal-bg.show .modal, #select-picker-pop.show, .toast.show { animation: none !important; }
  }

  /* ---------------- МОБИЛЬНЫЙ / ПОРТРЕТНЫЙ ЛЭЙАУТ (<= 720px) ---------------- */
  .mob-only { display: none; }
  .mob-view-sw { display: none; gap: 4px; align-items: center; }
  .mob-works-bar { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 10px; }
  .mob-work-pill {
    background: var(--card); color: var(--text); border: 1px solid var(--border);
    padding: 5px 10px; border-radius: 6px; font-size: 0.82rem; font-weight: 600;
    display: inline-flex; align-items: center; gap: 4px; cursor: pointer;
  }
  .mob-work-pill:hover, .mob-work-pill:active { border-color: var(--accent); color: var(--accent); }
  .mob-list { display: flex; flex-direction: column; gap: 9px; }
  .mob-card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 9px;
    padding: 11px 12px; display: flex; flex-direction: column; gap: 9px;
  }
  .mob-card.mob-zeroed { border-color: color-mix(in srgb, var(--red) 45%, var(--border)); background: color-mix(in srgb, var(--red) 5%, var(--panel)); }
  .mob-card-top { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .mob-card-name {
    font-weight: 650; font-size: 0.94rem; color: var(--text); display: inline-flex;
    align-items: center; gap: 6px; min-width: 0; flex: 1; cursor: pointer;
  }
  .mob-card-name span.mn { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .mob-card.mob-zeroed .mob-card-name span.mn { color: var(--red); text-decoration: line-through; }
  .mob-grp-tag { font-size: 0.72rem; color: var(--sub); background: var(--card); border: 1px solid var(--border); padding: 1px 6px; border-radius: 4px; flex-shrink: 0; }
  .mob-tot-badge {
    display: inline-flex; align-items: center; gap: 4px; padding: 3px 9px; border-radius: 7px;
    background: color-mix(in srgb, var(--accent) 16%, var(--card));
    border: 1px solid color-mix(in srgb, var(--accent) 50%, var(--border));
    color: var(--accent); font-weight: 750; font-size: 0.92rem; font-variant-numeric: tabular-nums;
    flex-shrink: 0; cursor: pointer;
  }
  .mob-tot-badge.is-zero {
    background: color-mix(in srgb, var(--red) 14%, var(--card));
    border-color: color-mix(in srgb, var(--red) 50%, var(--border)); color: var(--red);
  }
  .mob-ov-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(92px, 1fr)); gap: 6px; }
  .mob-tile {
    background: var(--card); border: 1px solid var(--border); border-radius: 7px;
    padding: 6px 8px; display: flex; flex-direction: column; gap: 2px; min-width: 0;
    cursor: pointer; position: relative;
  }
  .mob-tile:active { border-color: var(--accent); }
  .mob-tile.has-comment::after {
    content: ""; position: absolute; top: 0; right: 0; width: 0; height: 0;
    border-style: solid; border-width: 0 8px 8px 0; border-color: transparent var(--accent) transparent transparent;
  }
  .mob-tile.has-llm { background: color-mix(in srgb, var(--purple) 9%, var(--card)); }
  .mob-tile.has-zeroed { background: color-mix(in srgb, var(--red) 9%, var(--card)); }
  .mob-tile-lbl { font-size: 0.72rem; color: var(--sub); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: flex; justify-content: space-between; align-items: center; gap: 3px; }
  .mob-tile-val { font-size: 0.92rem; font-weight: 650; font-variant-numeric: tabular-nums; display: inline-flex; align-items: center; gap: 3px; }
  .mob-task-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(56px, 1fr)); gap: 6px; }
  .mob-task-tile {
    background: var(--card); border: 1px solid var(--border); border-radius: 7px;
    padding: 6px 4px; text-align: center; cursor: pointer; position: relative;
  }
  .mob-task-tile.has-comment::after {
    content: ""; position: absolute; top: 0; right: 0; width: 0; height: 0;
    border-style: solid; border-width: 0 7px 7px 0; border-color: transparent var(--accent) transparent transparent;
  }
  .mob-task-tile.has-llm { background: color-mix(in srgb, var(--purple) 10%, var(--card)); }
  .mob-task-tile.has-zeroed { background: color-mix(in srgb, var(--red) 9%, var(--card)); }
  .mob-sem-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(46px, 1fr)); gap: 5px; }
  .mob-sem-chip {
    background: var(--card); border: 1px solid var(--border); border-radius: 6px;
    padding: 4px 3px; text-align: center; font-size: 0.76rem; cursor: pointer; color: var(--sub);
  }
  .mob-sem-chip.done {
    background: color-mix(in srgb, var(--green) 18%, var(--card));
    border-color: color-mix(in srgb, var(--green) 55%, var(--border));
    color: var(--green); font-weight: 700;
  }

  @media (max-width: 720px) {
    header { padding: 8px 12px; gap: 7px; position: static; }
    .head-left, .head-right { gap: 6px; }
    .brand { font-size: 0.96rem; }
    header button, header .btn, .theme-wrap select { height: 29px; font-size: 0.78rem; padding: 4px 8px; }
    .theme-wrap select { min-width: 98px; padding-right: 24px; }
    #stage { padding: 12px 10px 44px; }
    .crumb-bar { gap: 8px; margin-bottom: 11px; }
    .crumb-title { font-size: 1.06rem; }
    .crumb-sub { font-size: 0.78rem; }
    .bar-actions { width: 100%; gap: 6px; }
    #ov-search-inp { width: 100% !important; flex: 1 1 100%; }
    .mob-only { display: inline-flex; }
    .mob-view-sw { display: inline-flex; }
    .kb-hint { display: none !important; }
    .kpi-row { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 8px; }
    .charts-grid { grid-template-columns: 1fr; }
    .card-panel { padding: 12px 12px; }
    .modal { padding: 14px 14px; }
    .field-row { grid-template-columns: 1fr; }
    .side-drawer { top: 0; width: 100vw; max-width: 100vw; }
    .mob-hide-col { display: none; }
    table.gb th, table.gb td { padding: 5px 6px; font-size: 0.8rem; }
  }
  .toast { position: fixed; left: 20px; bottom: 20px; background: var(--card); border: 1px solid var(--accent); color: var(--text); padding: 8px 13px; border-radius: 6px; font-size: 0.83rem; z-index: 98; display: none; box-shadow: 0 6px 18px rgba(0,0,0,0.45); }
  .toast.show { display: block; animation: toastSlideUp 0.16s cubic-bezier(0.22, 1, 0.36, 1) both; }
</style>
</head>
<body>
<svg width="0" height="0" style="position:absolute;width:0;height:0;overflow:hidden;pointer-events:none;" aria-hidden="true">
  <defs>
    <linearGradient id="dm-ai-grad" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" style="stop-color:var(--blue)"/>
      <stop offset="36%" style="stop-color:var(--purple)"/>
      <stop offset="68%" style="stop-color:var(--red)"/>
      <stop offset="100%" style="stop-color:var(--accent)"/>
    </linearGradient>
  </defs>
</svg>
<header>
  <div class="head-left">
    <span class="brand" onclick="goHome()">
      <svg class="ico" style="width:18px;height:18px" viewBox="0 0 24 24"><path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20"/><path d="M6.5 2H20v20H6.5A2.5 2.5 0 0 1 4 19.5v-15A2.5 2.5 0 0 1 6.5 2z"/></svg>
      Ведомости
    </span>
    <div id="head-ctx" style="display:flex;align-items:center;gap:7px;flex-wrap:wrap;"></div>
  </div>
  <div class="head-right">
    <div id="head-auth-controls" style="display:flex;align-items:center;gap:7px;"></div>
    <div class="theme-wrap" title="Тема оформления">
      <select id="theme-sel" onchange="setTheme(this.value)">
        <optgroup label="Тёмные">
        <option value="gruvbox">Gruvbox Dark</option>
        <option value="nord">Nord</option>
        <option value="everforest">Everforest</option>
        <option value="miasma">Miasma</option>
        <option value="rose-pine">Rosé Pine</option>
        <option value="catppuccin-mocha">Catppuccin Mocha</option>
        <option value="tokyo-night">Tokyo Night</option>
        <option value="kanagawa">Kanagawa</option>
        </optgroup>
        <optgroup label="Светлые">
        <option value="catppuccin-latte">Catppuccin Latte</option>
        <option value="rose-pine-dawn">Rosé Pine Dawn</option>
        <option value="gruvbox-light">Gruvbox Light</option>
        </optgroup>
      </select>
      <svg class="theme-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>
    </div>
  </div>
</header>

<main id="stage"></main>

<div id="hover-tip"></div>
<div id="select-picker-pop"></div>
<div class="toast" id="toast"></div>

<!-- МОДАЛКА КОММЕНТАРИЯ ЯЧЕЙКИ (И ПРОСМОТРА ДЛЯ СТУДЕНТА) -->
<div class="modal-bg" id="comment-modal-bg" onclick="if(event.target===this)closeModal('comment-modal-bg')">
  <div class="modal">
    <div class="modal-head">
      <span id="cm-title">Комментарий к задаче</span>
      <button class="btn-ghost" onclick="closeModal('comment-modal-bg')"><svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg></button>
    </div>
    <div id="cm-body"></div>
  </div>
</div>

<!-- БОКОВАЯ ВЫДВИЖНАЯ ПАНЕЛЬ (НЕ ПЕРЕКРЫВАЕТ ТАБЛИЦУ!) -->
<aside class="side-drawer" id="side-drawer">
  <div class="sd-head">
    <span id="sd-title">Редактор</span>
    <button class="btn-ghost" onclick="closeSideDrawer()" title="Скрыть панель"><svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg></button>
  </div>
  <div class="sd-tabs" id="sd-tabs" style="display:none;">
    <button class="sd-tab btn-active" id="sdt-main" onclick="switchSdTab('main')">Формула и настройки</button>
    <button class="sd-tab" id="sdt-funcs" onclick="switchSdTab('funcs')">Функции курса (def)</button>
  </div>
  <div class="sd-body" id="sd-body"></div>
  <div class="sd-body" id="sd-funcs-body" style="display:none;"></div>
  <div class="sd-foot" id="sd-foot"></div>
  <div class="sd-foot" id="sd-funcs-foot" style="display:none;"></div>
</aside>

<!-- УНИВЕРСАЛЬНАЯ МОДАЛКА АДМИНА (Курсы, Группы, Колонки, Формулы, Студенты) -->
<div class="modal-bg" id="admin-modal-bg" onclick="if(event.target===this)closeModal('admin-modal-bg')">
  <div class="modal modal-lg">
    <div class="modal-head">
      <span id="am-title">Настройка</span>
      <button class="btn-ghost" onclick="closeModal('admin-modal-bg')"><svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg></button>
    </div>
    <div id="am-body"></div>
  </div>
</div>

<script>
const SVG = {
  lock: '<svg class="ico" viewBox="0 0 24 24"><rect x="3" y="11" width="18" height="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/></svg>',
  shield: '<svg class="ico" viewBox="0 0 24 24"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"/></svg>',
  back: '<svg class="ico" viewBox="0 0 24 24"><line x1="19" y1="12" x2="5" y2="12"/><polyline points="12 19 5 12 12 5"/></svg>',
  chevR: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="9 18 15 12 9 6"/></svg>',
  chevL: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="15 18 9 12 15 6"/></svg>',
  plus: '<svg class="ico ico-sm" viewBox="0 0 24 24"><line x1="12" y1="5" x2="12" y2="19"/><line x1="5" y1="12" x2="19" y2="12"/></svg>',
  gear: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>',
  eye: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"/><circle cx="12" cy="12" r="3"/></svg>',
  eyeOff: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19m-6.72-1.07a3 3 0 1 1-4.24-4.24"/><line x1="1" y1="1" x2="23" y2="23"/></svg>',
  msg: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>',
  down: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>',
  users: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M23 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/></svg>',
  user: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>',
  calc: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="4" y="2" width="16" height="20" rx="2"/><line x1="8" y1="6" x2="16" y2="6"/><line x1="8" y1="10" x2="10" y2="10"/><line x1="14" y1="10" x2="16" y2="10"/><line x1="8" y1="14" x2="10" y2="14"/><line x1="14" y1="14" x2="16" y2="14"/></svg>',
  logout: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><polyline points="16 17 21 12 16 7"/><line x1="21" y1="12" x2="9" y2="12"/></svg>',
  grid: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7"/><rect x="14" y="3" width="7" height="7"/><rect x="14" y="14" width="7" height="7"/><rect x="3" y="14" width="7" height="7"/></svg>',
  bar: '<svg class="ico ico-sm" viewBox="0 0 24 24"><line x1="18" y1="20" x2="18" y2="10"/><line x1="12" y1="20" x2="12" y2="4"/><line x1="6" y1="20" x2="6" y2="14"/></svg>',
  clip: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M21.44 11.05l-9.19 9.19a6 6 0 0 1-8.49-8.49l9.19-9.19a4 4 0 0 1 5.66 5.66l-9.2 9.19a2 2 0 0 1-2.83-2.83l8.49-8.48"/></svg>',
  fileText: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="16" y1="13" x2="8" y2="13"/><line x1="16" y1="17" x2="8" y2="17"/></svg>',
  bookOpen: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M2 3h6a4 4 0 0 1 4 4v14a3 3 0 0 0-3-3H2z"/><path d="M22 3h-6a4 4 0 0 0-4 4v14a3 3 0 0 1 3-3h7z"/></svg>',
  extLink: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>',
  sortAsc: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M11 5h10"/><path d="M11 9h7"/><path d="M11 13h4"/><path d="M3 17l3 3 3-3"/><path d="M6 18V4"/></svg>',
  sortDesc: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M11 5h4"/><path d="M11 9h7"/><path d="M11 13h10"/><path d="M3 7l3-3 3 3"/><path d="M6 4v14"/></svg>',
  bell: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9"/><path d="M13.73 21a2 2 0 0 1-3.46 0"/></svg>',
  bellOff: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M13.73 21a2 2 0 0 1-3.46 0"/><path d="M18.63 13A17.89 17.89 0 0 1 18 8"/><path d="M6.26 6.26A5.86 5.86 0 0 0 6 8c0 7-3 9-3 9h14"/><path d="M18 8a6 6 0 0 0-9.33-5"/><line x1="1" y1="1" x2="23" y2="23"/></svg>',
  snow: '<svg class="ico ico-sm" viewBox="0 0 24 24"><line x1="2" y1="12" x2="22" y2="12"/><line x1="12" y1="2" x2="12" y2="22"/><path d="m20 16-4-4 4-4"/><path d="m4 8 4 4-4 4"/><path d="m16 4-4 4-4-4"/><path d="m8 20 4-4 4 4"/></svg>',
  trash: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/><path d="M10 11v6"/><path d="M14 11v6"/></svg>',
  cal: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>',
  copy: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',
  ai: '<svg class="ico ico-sm ico-ai" viewBox="0 0 24 24" aria-hidden="true"><path class="ai-star" d="M10 4C10.6 9.5 13.5 12.4 19 13C13.5 13.6 10.6 16.5 10 22C9.4 16.5 6.5 13.6 1 13C6.5 12.4 9.4 9.5 10 4Z"/><path class="ai-star" d="M18.5 2C18.8 4.2 20 5.2 22 5.5C20 5.8 18.8 6.8 18.5 9C18.2 6.8 17 5.8 15 5.5C17 5.2 18.2 4.2 18.5 2Z"/></svg>',
  aiLine: '<svg class="ico ico-sm ico-ai-off" viewBox="0 0 24 24" aria-hidden="true"><path d="M10 4C10.6 9.5 13.5 12.4 19 13C13.5 13.6 10.6 16.5 10 22C9.4 16.5 6.5 13.6 1 13C6.5 12.4 9.4 9.5 10 4Z"/><path d="M18.5 2C18.8 4.2 20 5.2 22 5.5C20 5.8 18.8 6.8 18.5 9C18.2 6.8 17 5.8 15 5.5C17 5.2 18.2 4.2 18.5 2Z"/></svg>',
  slash: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><line x1="5.2" y1="5.2" x2="18.8" y2="18.8"/></svg>',
};

let ME = { is_admin: false, student_groups: [], active_group_id: null };
let COURSES = [];
let GB = null;             // Текущая ведомость группы
let VIEW = 'login';        // 'login' | 'admin_login' | 'admin_hub' | 'overview' | 'assessment' | 'student'
let CUR_GROUP_ID = null;
let CUR_ASSESS_ID = null;
let CUR_STUDENT_ID = null;
let PREV_VIEW_BEFORE_STUDENT = 'overview';
let PREVIEW_AS_STUDENT = false;
let SHOW_CHARTS_ADMIN = true;
let SHOW_CHARTS_STUDENT = false;
function isChartsVisible() { return GB?.can_edit ? SHOW_CHARTS_ADMIN : SHOW_CHARTS_STUDENT; }
let SHOW_INACTIVE = false;
let SEARCH_Q = '';
let GROUP_FILTER = '';
let SORT_BY = 'name';
let SORT_DIR = 'asc';
let OBS_BASES = [];

function updateDynamicFavicon(t) {
  const P = {
    'gruvbox': { bg: '#1d2021', brd: '#504945', acc: '#d79921', fg: '#ebdbb2' },
    'nord': { bg: '#242933', brd: '#4c566a', acc: '#88c0d0', fg: '#eceff4' },
    'everforest': { bg: '#1e2326', brd: '#414b50', acc: '#a7c080', fg: '#d3c6aa' },
    'miasma': { bg: '#1c1c1c', brd: '#43493a', acc: '#d7af5f', fg: '#c2c2b0' },
    'rose-pine': { bg: '#191724', brd: '#403d52', acc: '#ebbcba', fg: '#e0def4' },
    'catppuccin-mocha': { bg: '#1e1e2e', brd: '#585b70', acc: '#cba6f7', fg: '#cdd6f4' },
    'tokyo-night': { bg: '#1a1b26', brd: '#414868', acc: '#7aa2f7', fg: '#c0caf5' },
    'kanagawa': { bg: '#1f1f28', brd: '#54546d', acc: '#e6c384', fg: '#dcd7ba' },
    'catppuccin-latte': { bg: '#eff1f5', brd: '#bcc0cc', acc: '#8839ef', fg: '#4c4f69' },
    'rose-pine-dawn': { bg: '#faf4ed', brd: '#cecacd', acc: '#907aa9', fg: '#575279' },
    'gruvbox-light': { bg: '#fbf1c7', brd: '#bdae93', acc: '#b57614', fg: '#3c3836' },
  };
  const p = P[t] || P['nord'];
  const inner = `<path d="M44 17H20l15 15-15 15h24" fill="none" stroke="${p.acc}" stroke-width="5.5" stroke-linecap="round" stroke-linejoin="round"/><circle cx="46" cy="47" r="3.2" fill="${p.fg}"/>`;
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect x="2" y="2" width="60" height="60" rx="14" fill="${p.bg}" stroke="${p.brd}" stroke-width="2.5"/>${inner}</svg>`;
  const el = document.getElementById('dyn-fav');
  if (el) el.href = 'data:image/svg+xml,' + encodeURIComponent(svg);
}

function setTheme(t) {
  document.documentElement.setAttribute('data-theme', t);
  localStorage.setItem('papers_theme', t);
  const sel = document.getElementById('theme-sel');
  if (sel) sel.value = t;
  updateDynamicFavicon(t);
}
setTheme(localStorage.getItem('papers_theme') || 'nord');

function esc(s) {
  return (s == null ? '' : String(s))
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}
function jsArg(v) { return esc(JSON.stringify(v == null ? '' : v)); }
function closeModal(id) { document.getElementById(id).classList.remove('show'); }
function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg; el.classList.add('show');
  clearTimeout(el._tm); el._tm = setTimeout(() => el.classList.remove('show'), 2500);
}

function parseTexCmdAt(s, pos, cmds) {
  for (const cmd of cmds) {
    const prefix = '\\' + cmd + '{';
    if (s.startsWith(prefix, pos)) {
      let i = pos + prefix.length;
      let depth = 1;
      while (i < s.length && depth > 0) {
        if (s[i] === '\\' && i + 1 < s.length) { i += 2; continue; }
        if (s[i] === '{') depth++;
        else if (s[i] === '}') depth--;
        i++;
      }
      if (depth === 0) {
        return { cmd, inner: s.slice(pos + prefix.length, i - 1), end: i };
      }
    }
  }
  return null;
}

function replaceTexMacrosHtml(str) {
  const cmds = ['textit', 'emph', 'textbf', 'underline', 'texttt', 'text'];
  let out = '';
  let i = 0;
  while (i < str.length) {
    if (str[i] === '\\') {
      const m = parseTexCmdAt(str, i, cmds);
      if (m) {
        const body = replaceTexMacrosHtml(m.inner).replace(/\\\\/g, '<br>');
        if (m.cmd === 'textit' || m.cmd === 'emph') out += `<em>${body}</em>`;
        else if (m.cmd === 'textbf') out += `<strong>${body}</strong>`;
        else if (m.cmd === 'underline') out += `<u>${body}</u>`;
        else if (m.cmd === 'texttt') out += `<code>${body}</code>`;
        else out += body;
        i = m.end;
        continue;
      }
    }
    out += str[i++];
  }
  return out;
}

// Безопасный рендер текста, Markdown (*курсив*, **жирный**, ==выделение==, `код`) и LaTeX ($...$, \textit{...})
function renderMathText(str) {
  if (!str) return '';
  const mathBlocks = [];
  const codeBlocks = [];
  let s = String(str)
    .replace(/\$\$([\s\S]+?)\$\$/g, (_, tex) => { mathBlocks.push({ tex, display: true }); return '@@M' + (mathBlocks.length - 1) + '@@'; })
    .replace(/\$([^\$\n]+?)\$/g, (_, tex) => { mathBlocks.push({ tex, display: false }); return '@@M' + (mathBlocks.length - 1) + '@@'; })
    .replace(/`([^`\n]+?)`/g, (_, code) => { codeBlocks.push(code); return '@@C' + (codeBlocks.length - 1) + '@@'; });

  s = esc(s);
  s = replaceTexMacrosHtml(s);
  s = s
    .replace(/\*\*([^\n*]+?)\*\*/g, '<strong>$1</strong>')
    .replace(/(^|[^A-Za-zА-Яа-яЁё0-9_])__([^\s_](?:[^\n_]*?[^\s_])?)__(?=$|[^A-Za-zА-Яа-яЁё0-9_])/g, '$1<strong>$2</strong>')
    .replace(/==([^\s=](?:[^\n=]*?[^\s=])?)==/g, '<mark class="md-hl">$1</mark>')
    .replace(/~~([^\s~](?:[^\n~]*?[^\s~])?)~~/g, '<del>$1</del>')
    .replace(/\*([^\s*](?:[^\n*]*?[^\s*])?)\*/g, '<em>$1</em>')
    .replace(/(^|[^A-Za-zА-Яа-яЁё0-9_])_([^\s_](?:[^\n_]*?[^\s_])?)_(?=$|[^A-Za-zА-Яа-яЁё0-9_])/g, '$1<em>$2</em>')
    .replace(/\n/g, '<br>');

  s = s.replace(/@@C(\d+)@@/g, (_, i) => `<code>${esc(codeBlocks[Number(i)] || '')}</code>`);
  s = s.replace(/@@M(\d+)@@/g, (_, i) => {
    const b = mathBlocks[Number(i)];
    if (!b) return '';
    const trimmed = b.tex.trim();
    if (!b.display) {
      const pure = parseTexCmdAt(trimmed, 0, ['text', 'textit', 'emph', 'textbf', 'underline', 'texttt']);
      if (pure && pure.end === trimmed.length && !pure.inner.includes('\\(') && !pure.inner.includes('\\[')) {
        const tagMap = { textit: 'em', emph: 'em', textbf: 'strong', underline: 'u', texttt: 'code' };
        const innerHtml = replaceTexMacrosHtml(esc(pure.inner)).replace(/\\\\/g, '<br>').replace(/\n/g, '<br>');
        const tag = tagMap[pure.cmd];
        return tag ? `<${tag}>${innerHtml}</${tag}>` : `<span>${innerHtml}</span>`;
      }
    }
    if (window.katex) {
      try {
        let texSrc = b.tex;
        if (!b.display && texSrc.includes('\\\\') && !texSrc.includes('\\begin{')) {
          texSrc = `\\begin{array}{l}${texSrc}\\end{array}`;
        }
        return katex.renderToString(texSrc, { displayMode: b.display, throwOnError: false });
      } catch {}
    }
    return esc(b.display ? '$$' + b.tex + '$$' : '$' + b.tex + '$');
  });
  return s;
}

// Плавная анимация смены экрана (fade-out -> swap -> fade-in)
function buildRouteObj() {
  if (VIEW === 'admin_hub') return { hash: '#courses', state: { view: 'admin_hub' } };
  if (VIEW === 'admin_login') return { hash: '#admin-login', state: { view: 'admin_login' } };
  if (VIEW === 'login') return { hash: '#login', state: { view: 'login' } };
  if (VIEW === 'assessment' && CUR_GROUP_ID && CUR_ASSESS_ID) {
    return { hash: `#g/${CUR_GROUP_ID}/work/${CUR_ASSESS_ID}`, state: { view: 'assessment', gid: CUR_GROUP_ID, aid: CUR_ASSESS_ID } };
  }
  if (VIEW === 'student' && CUR_GROUP_ID && CUR_STUDENT_ID) {
    return { hash: `#g/${CUR_GROUP_ID}/student/${CUR_STUDENT_ID}`, state: { view: 'student', gid: CUR_GROUP_ID, sid: CUR_STUDENT_ID, prev: PREV_VIEW_BEFORE_STUDENT, aid: CUR_ASSESS_ID } };
  }
  if (VIEW === 'materials' && CUR_GROUP_ID) {
    return { hash: `#g/${CUR_GROUP_ID}/materials`, state: { view: 'materials', gid: CUR_GROUP_ID } };
  }
  if (CUR_GROUP_ID) {
    return { hash: `#g/${CUR_GROUP_ID}`, state: { view: 'overview', gid: CUR_GROUP_ID } };
  }
  return { hash: '#login', state: { view: 'login' } };
}

function parseHashRoute(hashStr) {
  const h = (hashStr || '').replace(/^#/, '').trim();
  if (!h) return null;
  if (h === 'courses') return { view: 'admin_hub' };
  if (h === 'admin-login') return { view: 'admin_login' };
  if (h === 'login') return { view: 'login' };
  let m = h.match(/^g\/(\d+)\/work\/(\d+)$/);
  if (m) return { view: 'assessment', gid: Number(m[1]), aid: Number(m[2]) };
  m = h.match(/^g\/(\d+)\/student\/(\d+)$/);
  if (m) return { view: 'student', gid: Number(m[1]), sid: Number(m[2]) };
  m = h.match(/^g\/(\d+)\/materials$/);
  if (m) return { view: 'materials', gid: Number(m[1]) };
  m = h.match(/^g\/(\d+)$/);
  if (m) return { view: 'overview', gid: Number(m[1]) };
  return null;
}

function syncBrowserHistory(mode = 'push') {
  const rt = buildRouteObj();
  if (mode === 'replace') {
    history.replaceState(rt.state, '', rt.hash);
  } else if (mode === 'push') {
    if (window.location.hash !== rt.hash) {
      history.pushState(rt.state, '', rt.hash);
    }
  }
}

let _transLock = 0;
function transitionStage(renderFn, histMode = 'push') {
  hideHoverTip();
  closeSideDrawer();
  closeModal('comment-modal-bg');
  closeModal('admin-modal-bg');
  if (histMode) syncBrowserHistory(histMode);

  const st = document.getElementById('stage');
  const myId = ++_transLock;
  st.classList.add('leaving');
  setTimeout(() => {
    if (myId !== _transLock) return;
    st.classList.remove('leaving');
    st.classList.add('entering');
    syncStageStatsClass(false);
    renderFn();
    renderHeader();
    bindStickyTables();
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        if (myId === _transLock) st.classList.remove('entering');
      });
    });
  }, 190);
}

async function applyRouteTarget(target, animate = true, histMode = false) {
  if (!target) return false;
  if (target.view === 'admin_hub' && ME.is_admin) {
    await loadAdminCourses();
    VIEW = 'admin_hub';
    if (animate) transitionStage(renderAdminHub, histMode);
    else { renderAdminHub(); renderHeader(); bindStickyTables(); if (histMode) syncBrowserHistory(histMode); }
    return true;
  }
  if (target.view === 'admin_login') {
    VIEW = 'admin_login';
    if (animate) transitionStage(renderAdminLogin, histMode);
    else { renderAdminLogin(); renderHeader(); if (histMode) syncBrowserHistory(histMode); }
    return true;
  }
  if (target.view === 'login') {
    VIEW = 'login';
    if (animate) transitionStage(renderStudentLogin, histMode);
    else { renderStudentLogin(); renderHeader(); if (histMode) syncBrowserHistory(histMode); }
    return true;
  }
  if (target.gid) {
    if (CUR_GROUP_ID !== target.gid || !GB) {
      const ok = await loadGroupDataOnly(target.gid);
      if (!ok) return false;
    }
    if (target.view === 'assessment' && target.aid && GB.assessments.some(a => a.id === target.aid)) {
      CUR_ASSESS_ID = target.aid;
      VIEW = 'assessment';
      if (animate) transitionStage(renderAssessmentDetail, histMode);
      else { renderAssessmentDetail(); renderHeader(); bindStickyTables(); if (histMode) syncBrowserHistory(histMode); }
      return true;
    }
    if (target.view === 'student' && target.sid && GB.students.some(s => s.id === target.sid)) {
      CUR_STUDENT_ID = target.sid;
      if (target.prev) PREV_VIEW_BEFORE_STUDENT = target.prev;
      if (target.aid) CUR_ASSESS_ID = target.aid;
      VIEW = 'student';
      if (animate) transitionStage(renderStudentDetail, histMode);
      else { renderStudentDetail(); renderHeader(); bindStickyTables(); if (histMode) syncBrowserHistory(histMode); }
      return true;
    }
    if (target.view === 'materials') {
      VIEW = 'materials';
      if (animate) transitionStage(renderCourseMaterials, histMode);
      else { renderCourseMaterials(); renderHeader(); bindStickyTables(); if (histMode) syncBrowserHistory(histMode); }
      return true;
    }
    VIEW = 'overview';
    CUR_ASSESS_ID = null;
    CUR_STUDENT_ID = null;
    if (animate) transitionStage(renderOverview, histMode);
    else { renderOverview(); renderHeader(); bindStickyTables(); if (histMode) syncBrowserHistory(histMode); }
    return true;
  }
  return false;
}

window.addEventListener('popstate', async (ev) => {
  const target = (ev.state && ev.state.view) ? ev.state : parseHashRoute(window.location.hash);
  if (target) {
    const ok = await applyRouteTarget(target, true, false);
    if (ok) return;
  }
  if (ME.is_admin) {
    VIEW = 'admin_hub';
    transitionStage(renderAdminHub, false);
  } else if (ME.active_group_id) {
    await applyRouteTarget({ view: 'overview', gid: ME.active_group_id }, true, false);
  } else {
    VIEW = 'login';
    transitionStage(renderStudentLogin, false);
  }
});

async function initApp() {
  try {
    const r = await fetch('/api/me');
    if (!r.ok) throw new Error('API /api/me вернул HTTP ' + r.status);
    ME = await r.json();
    const initialHash = parseHashRoute(window.location.hash);

    if (ME.is_admin) {
      await loadAdminCourses();
      if (initialHash && await applyRouteTarget(initialHash, false, 'replace')) return;
      const savedGid = Number(localStorage.getItem('dm_last_admin_gid') || 0);
      const allGids = COURSES.flatMap(c => (c.groups || []).map(g => g.id));
      if (savedGid && allGids.includes(savedGid)) {
        await openGroup(savedGid, false, 'replace');
      } else {
        VIEW = 'admin_hub';
        renderAdminHub(); renderHeader(); syncBrowserHistory('replace');
      }
    } else if (ME.active_group_id) {
      if (initialHash && initialHash.gid && await applyRouteTarget(initialHash, false, 'replace')) return;
      await openGroup(ME.active_group_id, false, 'replace');
    } else {
      VIEW = (initialHash && initialHash.view === 'admin_login') ? 'admin_login' : 'login';
      if (VIEW === 'admin_login') renderAdminLogin(); else renderStudentLogin();
      renderHeader();
      syncBrowserHistory('replace');
    }
  } catch (err) {
    console.error('initApp error:', err);
    try { renderHeader(); } catch {}
    const st = document.getElementById('stage');
    if (st) {
      st.innerHTML = `<div class="card-panel" style="border-color:var(--red);"><strong>Ошибка загрузки страницы:</strong> ${esc(err?.message || String(err))}</div>`;
    }
  }
}

async function loadAdminCourses() {
  const r = await fetch('/api/admin/courses');
  if (r.ok) COURSES = (await r.json()).courses || [];
}

async function loadGroupDataOnly(gid) {
  CUR_GROUP_ID = gid;
  if (ME.is_admin) localStorage.setItem('dm_last_admin_gid', String(gid));
  const r = await fetch(`/api/gradebook/${gid}?preview_student=${PREVIEW_AS_STUDENT ? 1 : 0}`);
  if (!r.ok) return false;
  GB = await r.json();
  await initPushStateForGroup(gid);
  return true;
}

async function openGroup(gid, animate = true, histMode = 'push') {
  const ok = await loadGroupDataOnly(gid);
  if (!ok) {
    VIEW = ME.is_admin ? 'admin_hub' : 'login';
    transitionStage(ME.is_admin ? renderAdminHub : renderStudentLogin, histMode);
    return;
  }
  VIEW = 'overview';
  CUR_ASSESS_ID = null;
  CUR_STUDENT_ID = null;
  if (animate) transitionStage(renderOverview, histMode);
  else { renderOverview(); renderHeader(); bindStickyTables(); if (histMode) syncBrowserHistory(histMode); }
}



function expandStuName(el) {
  const nm = el.querySelector('.stu-name');
  if (!nm || nm.scrollWidth <= nm.clientWidth + 1) return;
  const td = el.closest('td.col-sticky');
  if (td) td.classList.add('name-expanded');
}
function collapseStuName(el) {
  const td = el.closest('td.col-sticky');
  if (td) td.classList.remove('name-expanded');
}

function bindStickyTables() {
  ensureStageResizeObserver();
  refitCurrentTableCols();
  document.querySelectorAll('.tbl-wrap').forEach(tw => {
    const syncCls = () => {
      tw.classList.toggle('scrolled-x', tw.scrollLeft > 12);
      tw.classList.toggle('scrolled-y', tw.scrollTop > 8);
    };
    tw.removeEventListener('scroll', tw._stickyFn || (() => {}));
    tw._stickyFn = syncCls;
    tw.addEventListener('scroll', syncCls, { passive: true });
    syncCls();
  });
}

function rerenderKeepingScroll() {
  const tw = document.querySelector('.tbl-wrap');
  const sx = tw ? tw.scrollLeft : 0;
  const st = tw ? tw.scrollTop : 0;
  const sy = window.scrollY;
  if (VIEW === 'overview') renderOverview();
  else if (VIEW === 'assessment') renderAssessmentDetail();
  else if (VIEW === 'student') renderStudentDetail();
  else if (VIEW === 'materials') renderCourseMaterials();
  renderHeader();
  const tw2 = document.querySelector('.tbl-wrap');
  if (tw2) {
    if (sx) tw2.scrollLeft = sx;
    if (st) tw2.scrollTop = st;
  }
  bindStickyTables();
  window.scrollTo(0, sy);
}

async function reloadCurrentGradebook(staySilent = true) {
  if (!CUR_GROUP_ID) return;
  const r = await fetch(`/api/gradebook/${CUR_GROUP_ID}?preview_student=${PREVIEW_AS_STUDENT ? 1 : 0}`);
  if (!r.ok) return;
  GB = await r.json();
  rerenderKeepingScroll();
}

function goHome() {
  if (ME.is_admin) {
    VIEW = 'admin_hub';
    loadAdminCourses().then(() => transitionStage(renderAdminHub, 'push'));
  } else if (CUR_GROUP_ID) {
    VIEW = 'overview';
    CUR_ASSESS_ID = null;
    CUR_STUDENT_ID = null;
    transitionStage(renderOverview, 'push');
  } else {
    VIEW = 'login';
    transitionStage(renderStudentLogin, 'push');
  }
}


/* ======================== ЗАМОРОЗКА СНИМКА И WEB PUSH УВЕДОМЛЕНИЯ ======================== */
let PUSH_STATE = { supported: false, permission: 'default', endpoint: '', enabled: false, muted_scopes: [], swReg: null };

function urlBase64ToUint8Array(base64String) {
  const padding = '='.repeat((4 - base64String.length % 4) % 4);
  const base64 = (base64String + padding).replace(/-/g, '+').replace(/_/g, '/');
  const rawData = window.atob(base64);
  const outputArray = new Uint8Array(rawData.length);
  for (let i = 0; i < rawData.length; ++i) outputArray[i] = rawData.charCodeAt(i);
  return outputArray;
}

async function initPushStateForGroup(gid) {
  PUSH_STATE.supported = ('serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window);
  if (!PUSH_STATE.supported || !gid) return;
  PUSH_STATE.permission = Notification.permission;
  try {
    if (!PUSH_STATE.swReg) {
      PUSH_STATE.swReg = await navigator.serviceWorker.register('/sw.js');
    }
    const sub = await PUSH_STATE.swReg.pushManager.getSubscription();
    PUSH_STATE.endpoint = sub ? sub.endpoint : '';
    if (sub && Notification.permission === 'granted') {
      const r = await fetch('/api/push/status', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({ group_id: gid, endpoint: sub.endpoint }),
      });
      if (r.ok) {
        const d = await r.json();
        PUSH_STATE.enabled = !!d.enabled;
        PUSH_STATE.muted_scopes = d.muted_scopes || [];
      }
    } else {
      PUSH_STATE.enabled = false;
      PUSH_STATE.muted_scopes = [];
    }
  } catch (e) {
    console.warn('Push init warning:', e);
  }
}

function isScopeFollowed(scope) {
  if (!PUSH_STATE.enabled) return false;
  if (scope === 'all') return true;
  return !(PUSH_STATE.muted_scopes || []).includes(scope);
}

function buildStudentPushBtnHtml(scope, scopeLabel) {
  if (!PUSH_STATE.supported) return '';
  const followed = isScopeFollowed(scope);
  const tip = followed
    ? `Вы следите за обновлениями (${scopeLabel}). Нажмите, чтобы отключить уведомления.`
    : `Нажмите, чтобы получать уведомления об обновлении (${scopeLabel})`;
  return `<button class="${followed ? 'btn-active' : ''}" onclick="toggleStudentPush(${jsArg(scope)}, ${jsArg(scopeLabel)})" title="${esc(tip)}">
    ${followed ? SVG.bell : SVG.bellOff}
    <span>${followed ? 'Слежу за обновлениями' : 'Следить за обновлениями'}</span>
  </button>`;
}

function buildFreezeAndPushBannersHtml(scope) {
  let html = '';
  const g = GB?.group;
  if (g && g.is_frozen && GB.can_edit) {
    html += `<div class="freeze-banner">
      <span style="display:inline-flex;align-items:center;gap:7px;">${SVG.snow} <strong>Таблица заморожена для студентов</strong> (они видят снимок от ${esc(g.frozen_at || '—')}; ваши изменения пока скрыты)</span>
      <div style="display:flex;gap:6px;">
        <button class="btn-ice" onclick="freezeGroupNow()">Обновить снимок</button>
        <button class="btn-active" onclick="unfreezeGroupNow()">Разморозить для всех</button>
      </div>
    </div>`;
  }
  if (!GB?.can_edit && PUSH_STATE.supported && PUSH_STATE.permission === 'default' && !localStorage.getItem('dm_push_dismissed_' + g?.id)) {
    html += `<div class="push-banner">
      <span style="display:inline-flex;align-items:center;gap:8px;">${SVG.bell} Уведомление в браузере при обновлении таблицы</span>
      <div style="display:flex;gap:7px;">
        <button class="btn-active" onclick="toggleStudentPush(${jsArg(scope)}, 'таблицы')">Включить</button>
        <button class="btn-ghost" onclick="localStorage.setItem('dm_push_dismissed_${g?.id}','1');rerenderKeepingScroll()">Позже</button>
      </div>
    </div>`;
  }
  return html;
}

async function toggleStudentPush(scope, scopeLabel) {
  if (!('serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window)) {
    return alert('Ваш браузер не поддерживает Web Push уведомления (на iPhone добавьте сайт на экран «Домой» через Поделиться).');
  }
  const gid = GB?.group?.id;
  if (!gid) return;

  if (Notification.permission === 'denied') {
    return alert('Уведомления заблокированы в настройках браузера для dm.example.com — разрешите их возле адресной строки.');
  }

  let reg = PUSH_STATE.swReg || await navigator.serviceWorker.register('/sw.js');
  PUSH_STATE.swReg = reg;

  if (Notification.permission === 'default') {
    const perm = await Notification.requestPermission();
    PUSH_STATE.permission = perm;
    if (perm !== 'granted') {
      rerenderKeepingScroll();
      return showToast('Доступ к уведомлениям не выдан');
    }
  }

  let sub = await reg.pushManager.getSubscription();
  if (!sub) {
    const vr = await fetch('/api/push/vapid');
    const vd = await vr.json();
    sub = await reg.pushManager.subscribe({
      userVisibleOnly: true,
      applicationServerKey: urlBase64ToUint8Array(vd.public_key),
    });
  }
  PUSH_STATE.endpoint = sub.endpoint;

  const currentlyFollowed = isScopeFollowed(scope);
  if (!PUSH_STATE.enabled) {
    // Первая подписка или повторное включение
    const r = await fetch('/api/push/subscribe', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ group_id: gid, scope, subscription: sub.toJSON() }),
    });
    if (r.ok) {
      PUSH_STATE.enabled = true;
      PUSH_STATE.muted_scopes = (PUSH_STATE.muted_scopes || []).filter(x => x !== scope);
      showToast(`Уведомления включены (${scopeLabel})`);
    }
  } else {
    // Переключение тумблера (включить/отключить конкретную таблицу или всю группу)
    const r = await fetch('/api/push/toggle_scope', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ group_id: gid, endpoint: sub.endpoint, scope, enable: !currentlyFollowed }),
    });
    if (r.ok) {
      const d = await r.json();
      PUSH_STATE.enabled = !!d.enabled;
      PUSH_STATE.muted_scopes = d.muted_scopes || [];
      showToast(!currentlyFollowed ? `Уведомления включены (${scopeLabel})` : `Уведомления отключены (${scopeLabel})`);
    }
  }
  rerenderKeepingScroll();
}

function buildAdminFreezeBellHtml(g, scope, scopeLabel) {
  const isF = !!g.is_frozen;
  const subCnt = Number(g.push_subscribers || 0);
  return `
    ${isF
      ? `<button class="btn-ice active" onclick="unfreezeGroupNow()" title="Снять заморозку — студенты сразу увидят новые баллы">${SVG.snow} Разморозить</button>`
      : `<button class="btn-ice" onclick="freezeGroupNow()" title="Заморозить текущие баллы для студентов на время проверки">${SVG.snow} Заморозить</button>`}
    <button onclick="openNotifyModal(${jsArg(scope)}, ${jsArg(scopeLabel)})" title="Отправить уведомление подписанным студентам">${SVG.bell} Уведомить${subCnt ? ` (${subCnt})` : ''}</button>
  `;
}

async function freezeGroupNow() {
  const r = await fetch(`/api/admin/groups/${GB.group.id}/freeze`, { method: 'POST' });
  if (!r.ok) return showToast('Ошибка заморозки');
  await reloadCurrentGradebook();
  showToast('Таблица заморожена для студентов');
}

async function unfreezeGroupNow() {
  const r = await fetch(`/api/admin/groups/${GB.group.id}/unfreeze`, { method: 'POST' });
  if (!r.ok) return showToast('Ошибка разморозки');
  await reloadCurrentGradebook();
  showToast('Таблица разморожена — студенты видят актуальные данные');
}

function openNotifyModal(scope, scopeLabel) {
  const g = GB.group;
  const subCnt = Number(g.push_subscribers || 0);
  const defTitle = `${g.course_title} · ${g.name}`;
  const defBody = scope === 'all'
    ? 'Ведомость обновлена — доступны актуальные баллы.'
    : `Обновлены результаты по разделу «${scopeLabel}».`;

  document.getElementById('am-title').textContent = 'Отправить уведомление студентам';
  document.getElementById('am-body').innerHTML = `
    <div style="font-size:0.84rem;color:var(--sub);margin-bottom:12px;">
      Активных подписок в группе <strong>${esc(g.name)}</strong>: <strong style="color:var(--accent);">${subCnt}</strong>
      ${scope !== 'all' ? ` (получат те, кто не отключил уведомления для «${esc(scopeLabel)}»)` : ''}
    </div>
    <div class="field"><label>Заголовок уведомления</label><input type="text" id="nf-t" value="${esc(defTitle)}"></div>
    <div class="field"><label>Текст сообщения</label><textarea id="nf-b" rows="2">${esc(defBody)}</textarea></div>
    ${g.is_frozen ? `
      <div class="field">
        <label style="display:flex;align-items:center;gap:7px;color:var(--blue);cursor:pointer;">
          <input type="checkbox" id="nf-unf" checked style="width:auto;"> Сначала разморозить таблицу, а затем сразу отправить уведомление
        </label>
      </div>
    ` : ''}
    <div class="modal-foot">
      <button onclick="closeModal('admin-modal-bg')">Отмена</button>
      <button class="btn-active" onclick="sendGroupNotify(${jsArg(scope)}, this)">${SVG.bell} Отправить уведомление</button>
    </div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function sendGroupNotify(scope, btn) {
  btn.disabled = true;
  try {
    const unfEl = document.getElementById('nf-unf');
    const r = await fetch(`/api/admin/groups/${GB.group.id}/notify`, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        scope,
        title: document.getElementById('nf-t').value.trim(),
        body: document.getElementById('nf-b').value.trim(),
        unfreeze: unfEl ? unfEl.checked : false,
      }),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка отправки'); }
    const d = await r.json();
    closeModal('admin-modal-bg');
    await reloadCurrentGradebook();
    showToast(`Отправлено уведомлений: ${d.sent}` + (d.skipped_muted ? ` (откл. у ${d.skipped_muted})` : ''));
  } finally {
    btn.disabled = false;
  }
}

function renderHeader() {
  const ctx = document.getElementById('head-ctx');
  const auth = document.getElementById('head-auth-controls');

  if (ME.is_admin) {
    let grpSel = '';
    const opts = COURSES.flatMap(c => (c.groups || []).map(g =>
      `<option value="${g.id}" ${g.id === CUR_GROUP_ID ? 'selected' : ''}>${esc(c.title)} · ${esc(g.name)}</option>`
    )).join('');
    if (opts) {
      grpSel = `<div class="theme-wrap"><select style="min-width:170px;" onchange="openGroup(Number(this.value))">${opts}</select><svg class="theme-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg></div>`;
    }
    ctx.innerHTML = `
      <button class="${VIEW==='admin_hub'?'btn-active':''}" onclick="loadAdminCourses().then(()=>{VIEW='admin_hub';transitionStage(renderAdminHub);})">${SVG.grid} Курсы и группы</button>
      ${grpSel}
    `;
    auth.innerHTML = `
      ${CUR_GROUP_ID ? `<button class="${PREVIEW_AS_STUDENT?'btn-active':''}" onclick="PREVIEW_AS_STUDENT=!PREVIEW_AS_STUDENT;reloadCurrentGradebook()" title="Посмотреть глазами студента">${SVG.eye} ${PREVIEW_AS_STUDENT ? 'Режим студента' : 'Глазами студента'}</button>` : ''}
      <button onclick="adminLogout()" title="Выйти из профиля преподавателя">${SVG.logout} Выйти</button>
    `;
  } else {
    let sw = '';
    if ((ME.student_groups || []).length > 1) {
      sw = `<div class="theme-wrap"><select style="min-width:170px;" onchange="switchStudentGroup(Number(this.value))">
        ${ME.student_groups.map(g => `<option value="${g.id}" ${g.id===CUR_GROUP_ID?'selected':''}>${esc(g.course_title)} · ${esc(g.name)}</option>`).join('')}
      </select><svg class="theme-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg></div>`;
    }
    ctx.innerHTML = sw;
    auth.innerHTML = `
      ${CUR_GROUP_ID ? `<button onclick="VIEW='login';transitionStage(renderStudentLogin)">${SVG.lock} Другая группа</button>` : ''}
      <button onclick="VIEW='admin_login';transitionStage(renderAdminLogin)">${SVG.shield} Преподаватель</button>
    `;
  }
}

/* ======================== AUTH SCREENS ======================== */
function renderStudentLogin() {
  document.getElementById('stage').innerHTML = `
    <div class="auth-wrap">
      <div class="auth-card">
        <div class="auth-ico">${SVG.lock}</div>
        <h2>Доступ к ведомости</h2>
        <p class="auth-sub">Введите кодовое слово вашей учебной группы — оно сохранится в браузере.</p>
        <input type="text" id="stu-code" placeholder="Кодовое слово группы" autofocus onkeydown="if(event.key==='Enter')submitStudentLogin()">
        <div class="auth-err" id="stu-err"></div>
        <button class="btn-active btn-full" onclick="submitStudentLogin()">Открыть результаты</button>
        <div class="auth-foot">
          <span>Доступ только на просмотр</span>
          <a href="#" style="color:var(--sub);text-decoration:none;" onclick="event.preventDefault();VIEW='admin_login';transitionStage(renderAdminLogin)">Вход для преподавателя</a>
        </div>
      </div>
    </div>
  `;
}

async function submitStudentLogin() {
  const code = (document.getElementById('stu-code').value || '').trim();
  const errEl = document.getElementById('stu-err');
  errEl.textContent = '';
  const r = await fetch('/api/student/login', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ passcode: code }),
  });
  if (!r.ok) {
    const d = await r.json().catch(() => ({}));
    errEl.textContent = d.detail || 'Неверное кодовое слово';
    return;
  }
  const d = await r.json();
  const meR = await fetch('/api/me');
  ME = await meR.json();
  await openGroup(d.group_id, true);
}

async function switchStudentGroup(gid) {
  await fetch('/api/student/switch', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ group_id: gid }) });
  await openGroup(gid, true);
}

function renderAdminLogin() {
  document.getElementById('stage').innerHTML = `
    <div class="auth-wrap">
      <div class="auth-card">
        <div class="auth-ico">${SVG.shield}</div>
        <h2>Профиль преподавателя</h2>
        <p class="auth-sub">Вход защищён паролем и кодом Google Authenticator.</p>
        <input type="text" id="adm-u" autocomplete="username" placeholder="Логин">
        <input type="password" id="adm-p" placeholder="Пароль" autofocus onkeydown="if(event.key==='Enter')document.getElementById('adm-t').focus()">
        <input type="text" id="adm-t" inputmode="numeric" maxlength="6" placeholder="6-значный код Google Authenticator" onkeydown="if(event.key==='Enter')submitAdminLogin()">
        <div class="auth-err" id="adm-err"></div>
        <button class="btn-active btn-full" onclick="submitAdminLogin()">Войти в панель преподавателя</button>
        <div class="auth-foot">
          <a href="#" style="color:var(--sub);text-decoration:none;" onclick="event.preventDefault();goHome()">← Вернуться к входу по кодовому слову</a>
        </div>
      </div>
    </div>
  `;
}

async function submitAdminLogin() {
  const errEl = document.getElementById('adm-err');
  errEl.textContent = '';
  const r = await fetch('/api/admin/login', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      username: document.getElementById('adm-u').value.trim(),
      password: document.getElementById('adm-p').value,
      totp: document.getElementById('adm-t').value.trim(),
    }),
  });
  if (!r.ok) {
    const d = await r.json().catch(() => ({}));
    errEl.textContent = d.detail || 'Ошибка входа';
    return;
  }
  const meR = await fetch('/api/me');
  ME = await meR.json();
  await loadAdminCourses();
  VIEW = 'admin_hub';
  transitionStage(renderAdminHub);
}

async function adminLogout() {
  await fetch('/api/admin/logout', { method: 'POST' });
  PREVIEW_AS_STUDENT = false;
  CUR_GROUP_ID = null;
  const meR = await fetch('/api/me');
  ME = await meR.json();
  VIEW = 'login';
  transitionStage(renderStudentLogin);
}

/* ======================== SVG CHARTS ======================== */
function buildHistogramSvg(values, maxScore) {
  const vals = values.filter(v => typeof v === 'number' && !isNaN(v));
  if (!vals.length) return '<div style="font-size:0.8rem;color:var(--sub);padding:16px 0;">Пока нет выставленных баллов</div>';
  const hi = Math.max(maxScore || 0, ...vals, 1);
  const bins = 8;
  const counts = Array(bins).fill(0);
  vals.forEach(v => {
    const idx = Math.min(bins - 1, Math.max(0, Math.floor((v / (hi + 1e-6)) * bins)));
    counts[idx]++;
  });
  const maxC = Math.max(...counts, 1);
  const W = 380, H = 128, padB = 24, padT = 16, bw = (W - 20) / bins;
  let bars = '';
  for (let i = 0; i < bins; i++) {
    const bh = Math.round((counts[i] / maxC) * (H - padB - padT));
    const x = 10 + i * bw + 4;
    const y = H - padB - bh;
    const loL = ((i / bins) * hi).toFixed(hi >= 10 ? 0 : 1);
    const hiL = (((i + 1) / bins) * hi).toFixed(hi >= 10 ? 0 : 1);
    bars += `
      <rect x="${x}" y="${y}" width="${bw - 8}" height="${Math.max(2, bh)}" rx="3" fill="var(--accent)" opacity="${counts[i] ? 0.85 : 0.16}"></rect>
      ${counts[i] ? `<text x="${x + (bw - 8)/2}" y="${y - 4}" text-anchor="middle" font-size="10" fill="var(--muted)">${counts[i]}</text>` : ''}
      <text x="${x + (bw - 8)/2}" y="${H - 7}" text-anchor="middle" font-size="9" fill="var(--sub)">${loL}-${hiL}</text>
    `;
  }
  return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:128px;display:block;">${bars}</svg>`;
}

function buildSolveBarsSvg(items) {
  if (!items.length) return '<div style="font-size:0.8rem;color:var(--sub);padding:16px 0;">Нет колонок</div>';
  const rowH = 26, H = Math.max(70, items.length * rowH + 10), W = 400, lblW = 118, barMaxW = W - lblW - 56;
  let rows = '';
  items.forEach((it, idx) => {
    const pct = Math.max(0, Math.min(100, Math.round((it.rate || 0) * 100)));
    const bw = Math.round((pct / 100) * barMaxW);
    const y = 6 + idx * rowH;
    const col = pct >= 70 ? 'var(--green)' : (pct >= 40 ? 'var(--accent)' : 'var(--red)');
    rows += `
      <text x="${lblW - 8}" y="${y + 13}" text-anchor="end" font-size="11" fill="var(--muted)">${esc((it.label || '').slice(0, 16))}</text>
      <rect x="${lblW}" y="${y + 3}" width="${barMaxW}" height="13" rx="3" fill="var(--bg)"></rect>
      <rect x="${lblW}" y="${y + 3}" width="${Math.max(2, bw)}" height="13" rx="3" fill="${col}" opacity="0.88"></rect>
      <text x="${lblW + barMaxW + 8}" y="${y + 13}" font-size="11" fill="var(--text)">${pct}%</text>
    `;
  });
  return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:${H}px;display:block;">${rows}</svg>`;
}

/* ======================== VIEW 1: GROUP OVERVIEW ======================== */
/* --- Умные ширины колонок: 100% + % при вписывании (0 скролла в Zen/Firefox) + парный ресайз --- */
let COL_WIDTHS = JSON.parse(localStorage.getItem('dm_col_widths') || '{}');
let _LAST_COL_DEFS = null;

function saveColWidthsMap() {
  try { localStorage.setItem('dm_col_widths', JSON.stringify(COL_WIDTHS)); } catch {}
}

function getStageInnerWidth() {
  const stageEl = document.getElementById('stage');
  if (!stageEl) return Math.max(460, window.innerWidth - 44);
  const cs = getComputedStyle(stageEl);
  const padL = parseFloat(cs.paddingLeft) || 0;
  const padR = parseFloat(cs.paddingRight) || 0;
  return Math.max(420, Math.floor(stageEl.clientWidth - padL - padR - 2));
}

function getActiveWrapInnerWidth() {
  const wrap = document.querySelector('#stage .tbl-wrap');
  if (wrap && wrap.clientWidth > 100) return wrap.clientWidth;
  return getStageInnerWidth();
}

function computeTableColWidths(defs, explicitAvailW = null) {
  _LAST_COL_DEFS = defs;
  const availW = Math.max(360, Math.floor(explicitAvailW || getActiveWrapInnerWidth()));
  const base = defs.map(d => {
    const sw = Number(COL_WIDTHS[d.ckey] || 0);
    return (sw >= d.minW && sw <= 520) ? sw : d.defW;
  });
  const baseSum = base.reduce((a, b) => a + b, 0);
  const minSum = defs.reduce((a, d) => a + d.minW, 0);

  let widths = base.slice();
  let fitted = false;

  if (baseSum > 0 && baseSum <= availW) {
    fitted = true;
    const scale = availW / baseSum;
    widths = base.map((w, i) => Math.max(defs[i].minW, w * scale));
  } else if (minSum <= availW && !defs.some(d => COL_WIDTHS[d.ckey + ':wide'])) {
    // Если на более узком окне / при появлении вертикального скроллбара вписывается вплоть до minW — сжимаем без скролла!
    fitted = true;
    let rem = availW - minSum;
    const flex = base.map((w, i) => Math.max(0, w - defs[i].minW));
    const flexSum = flex.reduce((a, b) => a + b, 0);
    widths = defs.map((d, i) => d.minW + (flexSum > 0 ? (flex[i] / flexSum) * rem : (rem / defs.length)));
  }

  const totalPx = widths.reduce((a, b) => a + b, 0);
  const cssCols = fitted
    ? widths.map(w => ((w / totalPx) * 100).toFixed(4) + '%')
    : widths.map(w => Math.round(w) + 'px');
  const tableWidthCss = fitted ? '100%' : (Math.round(totalPx) + 'px');

  return { widths: widths.map(w => Math.round(w)), cssCols, tableWidthCss, fitted, totalW: Math.round(totalPx), availW };
}

function refitCurrentTableCols() {
  if (!_LAST_COL_DEFS) return;
  const table = document.querySelector('#stage table.gb.gb-resizable');
  if (!table) return;
  const wrap = table.closest('.tbl-wrap');
  const cols = [...table.querySelectorAll('colgroup col')];
  if (cols.length !== _LAST_COL_DEFS.length) return;
  const availW = wrap && wrap.clientWidth > 100 ? wrap.clientWidth : null;
  const lay = computeTableColWidths(_LAST_COL_DEFS, availW);
  lay.cssCols.forEach((cw, i) => { cols[i].style.width = cw; });
  table.style.width = lay.tableWidthCss;
}

function ensureStageResizeObserver() {
  const stageEl = document.getElementById('stage');
  if (stageEl && !stageEl._colRoBound && window.ResizeObserver) {
    stageEl._colRoBound = true;
    let rafId = 0;
    const ro = new ResizeObserver(() => {
      cancelAnimationFrame(rafId);
      rafId = requestAnimationFrame(refitCurrentTableCols);
    });
    ro.observe(stageEl);
  }
  const wrap = document.querySelector('#stage .tbl-wrap');
  if (wrap && !wrap._wrapRoBound && window.ResizeObserver) {
    wrap._wrapRoBound = true;
    let rafW = 0;
    const roW = new ResizeObserver(() => {
      cancelAnimationFrame(rafW);
      rafW = requestAnimationFrame(refitCurrentTableCols);
    });
    roW.observe(wrap);
  }
}

function colgroupHtml(lay) {
  const arr = lay.cssCols || lay;
  return '<colgroup>' + arr.map(w => `<col style="width:${typeof w === 'number' ? (w + 'px') : w};">`).join('') + '</colgroup>';
}

function colResizerHtml(ckey, minW = 46) {
  return `<span class="col-resizer" data-ckey="${esc(ckey)}" data-minw="${minW}" onmousedown="startColResize(event, this)" ondblclick="resetColWidth(event, ${jsArg(ckey)})" title="Потяните для изменения ширины · двойной клик — сбросить"></span>`;
}

function startColResize(ev, handleEl) {
  ev.preventDefault();
  ev.stopPropagation();
  const th = handleEl.closest('th');
  const table = handleEl.closest('table.gb');
  const wrap = table?.closest('.tbl-wrap');
  if (!th || !table) return;

  const ths = [...th.parentElement.children];
  const colIdx = ths.indexOf(th);
  const cols = [...table.querySelectorAll('colgroup col')];
  const colEl = cols[colIdx];
  if (!colEl) return;

  const nextIdx = (colIdx < cols.length - 1) ? (colIdx + 1) : -1;
  const nextColEl = nextIdx >= 0 ? cols[nextIdx] : null;
  const nextHandle = nextIdx >= 0 ? ths[nextIdx]?.querySelector('.col-resizer') : null;

  const minW = Number(handleEl.dataset.minw || 46);
  const nextMinW = Number(nextHandle?.dataset.minw || 46);

  const availW = wrap ? wrap.clientWidth : getStageInnerWidth();
  const startX = ev.clientX;
  const startWidths = ths.map(el => el.getBoundingClientRect().width || 80);
  const curWidths = startWidths.slice();
  const startSum = startWidths.reduce((a, b) => a + b, 0);
  const isFitted = (startSum <= availW + 2);
  let wentWide = !isFitted;

  curWidths.forEach((w, i) => { if (cols[i]) cols[i].style.width = w.toFixed(2) + 'px'; });
  table.style.width = (isFitted ? availW : Math.round(startSum)) + 'px';

  handleEl.classList.add('dragging');
  document.body.style.cursor = 'col-resize';
  document.body.style.userSelect = 'none';

  const onMove = (e) => {
    const rawDx = e.clientX - startX;
    const targetW = Math.max(minW, Math.min(520, startWidths[colIdx] + rawDx));
    const appliedDx = targetW - startWidths[colIdx];

    if (nextColEl && isFitted) {
      const nextRaw = startWidths[nextIdx] - appliedDx;
      const nextClamped = Math.max(nextMinW, Math.min(520, nextRaw));
      curWidths[colIdx] = targetW;
      curWidths[nextIdx] = nextClamped;
      const sum = curWidths.reduce((a, b) => a + b, 0);
      wentWide = (sum > availW + 2);
      if (!wentWide) {
        curWidths.forEach((w, i) => { if (cols[i]) cols[i].style.width = ((w / sum) * 100).toFixed(4) + '%'; });
        table.style.width = '100%';
      } else {
        colEl.style.width = Math.round(targetW) + 'px';
        nextColEl.style.width = Math.round(nextClamped) + 'px';
        table.style.width = Math.round(sum) + 'px';
      }
    } else if (nextColEl) {
      const otherSum = startSum - startWidths[colIdx];
      if (otherSum + targetW < availW) {
        const deficit = availW - (otherSum + targetW);
        curWidths[colIdx] = targetW;
        curWidths[nextIdx] = startWidths[nextIdx] + deficit;
      } else {
        curWidths[colIdx] = targetW;
        curWidths[nextIdx] = startWidths[nextIdx];
      }
      const sum = curWidths.reduce((a, b) => a + b, 0);
      wentWide = (sum > availW + 2);
      colEl.style.width = Math.round(curWidths[colIdx]) + 'px';
      nextColEl.style.width = Math.round(curWidths[nextIdx]) + 'px';
      table.style.width = Math.round(sum) + 'px';
    } else {
      const otherSum = startSum - startWidths[colIdx];
      const clampedLast = Math.max(minW, availW - otherSum, targetW);
      curWidths[colIdx] = clampedLast;
      const sum = otherSum + clampedLast;
      wentWide = (sum > availW + 2);
      colEl.style.width = Math.round(clampedLast) + 'px';
      table.style.width = wentWide ? (Math.round(sum) + 'px') : '100%';
    }
  };

  const onUp = () => {
    window.removeEventListener('mousemove', onMove);
    window.removeEventListener('mouseup', onUp);
    handleEl.classList.remove('dragging');
    document.body.style.cursor = '';
    document.body.style.userSelect = '';
    ths.forEach((el, i) => {
      const h = el.querySelector('.col-resizer');
      if (h && h.dataset.ckey) {
        COL_WIDTHS[h.dataset.ckey] = Math.round(curWidths[i]);
        if (wentWide) COL_WIDTHS[h.dataset.ckey + ':wide'] = 1;
        else delete COL_WIDTHS[h.dataset.ckey + ':wide'];
      }
    });
    saveColWidthsMap();
    refitCurrentTableCols();
  };

  window.addEventListener('mousemove', onMove);
  window.addEventListener('mouseup', onUp);
}

function resetColWidth(ev, ckey) {
  ev.preventDefault();
  ev.stopPropagation();
  if (_LAST_COL_DEFS) {
    _LAST_COL_DEFS.forEach(d => {
      delete COL_WIDTHS[d.ckey];
      delete COL_WIDTHS[d.ckey + ':wide'];
    });
  } else {
    delete COL_WIDTHS[ckey];
    delete COL_WIDTHS[ckey + ':wide'];
  }
  saveColWidthsMap();
  rerenderKeepingScroll();
  showToast('Ширины колонок сброшены к авто-пропорциям');
}

function fmtVal(v, status) {
  if (status === 'absent') return '<span class="sc-val-abs">Н</span>';
  if (status === 'excused') return '<span class="sc-val-abs">У</span>';
  if (v === null || v === undefined || v === '') return '<span style="color:var(--border);">—</span>';
  return esc(typeof v === 'number' ? Number(v.toFixed(2)) : v);
}

function valColorClass(v, maxSc, isFormula) {
  if (isFormula) return 'sc-val-f';
  if (typeof v !== 'number' || !maxSc) return 'sc-val-mid';
  const r = v / maxSc;
  if (r >= 0.78) return 'sc-val-hi';
  if (r < 0.4) return 'sc-val-lo';
  return 'sc-val-mid';
}


function getSortValue(s, mode) {
  if (mode === 'name') return s.full_name || '';
  if (mode === 'group') return s.group_label || '';
  if (mode.startsWith('assess:')) {
    const akey = mode.slice(7);
    const v = s.overview?.[akey]?.value;
    return (v === undefined) ? null : v;
  }
  if (mode.startsWith('task:')) {
    const parts = mode.split(':');
    const aid = Number(parts[1]);
    const tkey = parts.slice(2).join(':');
    const v = s.details?.[aid]?.[tkey]?.value;
    return (v === undefined) ? null : v;
  }
  return s.sort_order || 0;
}

function getSortedStudents(list, validKeysSet) {
  if (!GB?.can_edit) {
    return [...list].sort((a, b) => (a.full_name || '').localeCompare(b.full_name || '', 'ru', { sensitivity: 'base' }));
  }
  if (!validKeysSet.has(SORT_BY)) {
    SORT_BY = 'name';
    SORT_DIR = 'asc';
  }
  const mul = SORT_DIR === 'desc' ? -1 : 1;
  return [...list].sort((a, b) => {
    const va = getSortValue(a, SORT_BY);
    const vb = getSortValue(b, SORT_BY);
    const ea = (va === null || va === undefined || va === '');
    const eb = (vb === null || vb === undefined || vb === '');
    if (ea && eb) return (a.full_name || '').localeCompare(b.full_name || '', 'ru');
    if (ea) return 1;   // пустые значения всегда внизу
    if (eb) return -1;
    if (typeof va === 'number' && typeof vb === 'number') {
      if (va !== vb) return (va - vb) * mul;
      return (a.full_name || '').localeCompare(b.full_name || '', 'ru');
    }
    const cmp = String(va).localeCompare(String(vb), 'ru', { numeric: true, sensitivity: 'base' });
    if (cmp !== 0) return cmp * mul;
    return (a.full_name || '').localeCompare(b.full_name || '', 'ru');
  });
}

function setSortBy(val, rerenderFn) {
  SORT_BY = val;
  if (val.startsWith('assess:') || (val.startsWith('task:') && !/:(variant|var|v|вариант)$/i.test(val))) {
    SORT_DIR = 'desc';
  } else {
    SORT_DIR = 'asc';
  }
  rerenderFn();
}

function toggleSortDir(rerenderFn) {
  SORT_DIR = (SORT_DIR === 'asc') ? 'desc' : 'asc';
  rerenderFn();
}

function buildSortControlHtml(options, rerenderFnName) {
  const optsHtml = options.map(([val, lbl]) =>
    `<option value="${esc(val)}" ${SORT_BY === val ? 'selected' : ''}>${esc(lbl)}</option>`
  ).join('');
  const dirIcon = SORT_DIR === 'desc' ? SVG.sortDesc : SVG.sortAsc;
  const dirTip = SORT_DIR === 'desc' ? 'По убыванию (нажмите для возрастания)' : 'По возрастанию (нажмите для убывания)';
  return `<div class="sort-group" title="Сортировка студентов">
    <div class="theme-wrap">
      <select onchange="setSortBy(this.value, ${rerenderFnName})">${optsHtml}</select>
      <svg class="theme-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>
    </div>
    <button class="sort-dir-btn" onclick="toggleSortDir(${rerenderFnName})" title="${dirTip}">${dirIcon}</button>
  </div>`;
}

function buildOverviewStatsHtml() {
  if (!GB) return '';
  const asses = GB.assessments || [];
  const mainAssess = [...asses].reverse().find(a => a.kind === 'formula') || asses[asses.length - 1];
  const mainVals = mainAssess ? GB.students.map(s => s.overview[mainAssess.key]?.value) : [];
  const mainSt = mainAssess?.stats || {};
  const barItems = asses.filter(a => (a.effective_max_score || a.max_score) > 0).map(a => ({
    label: a.title, rate: a.stats?.solve_rate || 0,
  }));
  return `
    <div class="kpi-row">
      <div class="kpi"><div class="kpi-lbl">Студентов</div><div class="kpi-val">${GB.students.length}</div></div>
      <div class="kpi"><div class="kpi-lbl">Среднее (${esc(mainAssess?.title || '—')})</div><div class="kpi-val">${mainSt.avg ?? '—'}</div><div class="kpi-hint">из ${mainAssess?.effective_max_score || mainAssess?.max_score || '—'}</div></div>
      <div class="kpi"><div class="kpi-lbl">Медиана</div><div class="kpi-val">${mainSt.median ?? '—'}</div><div class="kpi-hint">Q25: ${mainSt.q25 ?? '—'} · Q75: ${mainSt.q75 ?? '—'}</div></div>
      <div class="kpi"><div class="kpi-lbl">Мин / Макс</div><div class="kpi-val">${mainSt.min ?? '—'} / ${mainSt.max ?? '—'}</div><div class="kpi-hint">σ = ${mainSt.std ?? '—'}</div></div>
    </div>
    <div class="charts-grid">
      <div class="chart-box">
        <div class="chart-title"><span>Распределение: ${esc(mainAssess?.title || 'Итог')}</span><span style="font-size:0.75rem;color:var(--sub);">${mainSt.present_cnt || 0} оценок</span></div>
        ${buildHistogramSvg(mainVals, mainAssess?.effective_max_score || mainAssess?.max_score || 10)}
      </div>
      <div class="chart-box">
        <div class="chart-title"><span>Средняя решаемость по работам</span></div>
        ${buildSolveBarsSvg(barItems)}
      </div>
    </div>`;
}

let STAT_CAROUSEL_IDX = {};

function goStatCarousel(key, nextIdx, count) {
  if (count <= 1) return;
  const idx = ((nextIdx % count) + count) % count;
  STAT_CAROUSEL_IDX[key] = idx;
  const box = document.querySelector(`[data-sc-key="${CSS.escape(key)}"]`);
  if (!box) return;
  const track = box.querySelector('.sc-track');
  if (track) track.style.transform = `translate3d(-${idx * 100}%, 0, 0)`;
  box.querySelectorAll('.sc-dot').forEach((d, i) => d.classList.toggle('active', i === idx));
}

function stepStatCarousel(key, dir, count) {
  const cur = Number(STAT_CAROUSEL_IDX[key] || 0);
  goStatCarousel(key, cur + dir, count);
}

function wrapStatCarousel(key, slides) {
  const count = slides.length;
  if (count <= 1) return slides[0]?.html || '';
  const curIdx = Math.max(0, Math.min(count - 1, Number(STAT_CAROUSEL_IDX[key] || 0)));
  return `
    <div class="sc-vp">
      <div class="sc-track" style="transform:translate3d(-${curIdx * 100}%, 0, 0);">
        ${slides.map(s => `<div class="sc-slide">${s.html}</div>`).join('')}
      </div>
    </div>
    <div class="sc-foot">
      <div class="sc-dots">
        ${slides.map((s, i) => `<span class="sc-dot ${i === curIdx ? 'active' : ''}" style="${s.color ? '--dot-c:' + s.color : ''}" title="${esc(s.label)}" onclick="goStatCarousel(${jsArg(key)}, ${i}, ${count})"></span>`).join('')}
      </div>
      <div class="sc-arrows">
        <button class="sc-arr-btn" title="Предыдущий вариант" onclick="stepStatCarousel(${jsArg(key)}, -1, ${count})">${SVG.chevL}</button>
        <button class="sc-arr-btn" title="Следующий вариант" onclick="stepStatCarousel(${jsArg(key)}, 1, ${count})">${SVG.chevR}</button>
      </div>
    </div>
  `;
}

function buildAssessmentStatsHtml(a) {
  if (!GB || !a) return '';
  const isDisc = isDiscreteAssessment(a);
  const tasks = a.tasks || [];
  const inputTasks = tasks.filter(t => t.col_type === 'input');
  const aVals = GB.students.map(s => s.overview[a.key]?.value);
  const st = a.stats || {};
  const maxSc = a.effective_max_score || a.max_score || 10;
  const maxScLbl = a.effective_max_score || a.max_score || '—';

  const vs = a.variant_stats;
  const hasVars = !isDisc && !!(vs && Array.isArray(vs.options) && vs.options.length >= 2);
  const vTask = hasVars ? tasks.find(t => t.key === vs.task_key) : null;
  const vOptsPool = vTask?.options?.length ? vTask.options : (vs?.options || []);

  const scopes = [{
    label: 'Все',
    color: '',
    badgeHtml: hasVars ? '<span class="sel-pill sel-pill-sm" style="--pill-c:var(--sub);">Все</span>' : '',
    total: st,
    values: aVals,
    totalStudents: GB.students.length,
    solveItems: inputTasks.map(t => ({ label: t.title, rate: t.stats?.solve_rate || 0 })),
  }];

  if (hasVars) {
    vs.options.forEach(opt => {
      const vg = vs.groups?.[opt];
      if (!vg) return;
      const pCol = getSelectColor(opt, vOptsPool);
      scopes.push({
        label: opt,
        color: pCol,
        badgeHtml: renderSelectPillHtml(opt, vOptsPool, true),
        total: vg.total || {},
        values: vg.values || [],
        totalStudents: vg.count || 0,
        solveItems: inputTasks.map(t => ({ label: t.title, rate: vg.tasks?.[t.key]?.solve_rate || 0 })),
      });
    });
  }

  const kpiCards = [
    {
      key: `as:${a.id}:avg`,
      render: (sc) => `
        <div class="kpi-lbl"><span>Средний балл</span>${sc.badgeHtml}</div>
        <div class="kpi-val">${sc.total.avg ?? '—'}</div>
        <div class="kpi-hint">из ${maxScLbl}</div>`,
    },
    {
      key: `as:${a.id}:median`,
      render: (sc) => `
        <div class="kpi-lbl"><span>Медиана</span>${sc.badgeHtml}</div>
        <div class="kpi-val">${sc.total.median ?? '—'}</div>
        <div class="kpi-hint">Q25: ${sc.total.q25 ?? '—'} · Q75: ${sc.total.q75 ?? '—'}</div>`,
    },
    {
      key: `as:${a.id}:minmax`,
      render: (sc) => `
        <div class="kpi-lbl"><span>Мин / Макс</span>${sc.badgeHtml}</div>
        <div class="kpi-val">${sc.total.min ?? '—'} / ${sc.total.max ?? '—'}</div>
        <div class="kpi-hint">σ = ${sc.total.std ?? '—'}</div>`,
    },
    ...(!isDisc ? [{
      key: `as:${a.id}:present`,
      singleOnly: true,
      render: (sc) => `
        <div class="kpi-lbl"><span>Писали работу</span></div>
        <div class="kpi-val">${sc.total.present_cnt || 0} / ${sc.totalStudents}</div>
        <div class="kpi-hint">по всей группе</div>`,
    }] : []),
  ];

  const kpiHtml = `<div class="kpi-row">${kpiCards.map(c => {
    const useScopes = c.singleOnly ? [scopes[0]] : scopes;
    const slides = useScopes.map(sc => ({ label: sc.label, color: sc.color, html: c.render(sc) }));
    return `<div class="kpi" data-sc-key="${esc(c.key)}">${wrapStatCarousel(c.key, slides)}</div>`;
  }).join('')}</div>`;

  const histKey = `as:${a.id}:hist`;
  const histSlides = scopes.map(sc => ({
    label: sc.label,
    color: sc.color,
    html: `
      <div class="chart-title">
        <span style="display:inline-flex;align-items:center;gap:6px;">Распределение баллов (${esc(a.title)}) ${sc.badgeHtml}</span>
        ${!isDisc ? `<span style="font-size:0.75rem;color:var(--sub);">${sc.total.present_cnt || 0} оценок</span>` : ''}
      </div>
      ${buildHistogramSvg(sc.values, maxSc)}`,
  }));

  if (isDisc) {
    return `
      ${kpiHtml}
      <div class="charts-grid">
        <div class="chart-box" data-sc-key="${esc(histKey)}">${wrapStatCarousel(histKey, histSlides)}</div>
      </div>`;
  }

  const solveKey = `as:${a.id}:solve`;
  const solveSlides = scopes.map(sc => ({
    label: sc.label,
    color: sc.color,
    html: `
      <div class="chart-title">
        <span style="display:inline-flex;align-items:center;gap:6px;">Решаемость по задачам (% от максимума) ${sc.badgeHtml}</span>
      </div>
      ${buildSolveBarsSvg(sc.solveItems)}`,
  }));

  if (!GB?.can_edit && a.show_total === 0) {
    return `
      <div class="charts-grid">
        <div class="chart-box" data-sc-key="${esc(solveKey)}">${wrapStatCarousel(solveKey, solveSlides)}</div>
      </div>`;
  }
  return `
    ${kpiHtml}
    <div class="charts-grid">
      <div class="chart-box" data-sc-key="${esc(histKey)}">${wrapStatCarousel(histKey, histSlides)}</div>
      <div class="chart-box" data-sc-key="${esc(solveKey)}">${wrapStatCarousel(solveKey, solveSlides)}</div>
    </div>`;
}

function syncStageStatsClass(isOpen) {
  document.getElementById('stage')?.classList.toggle('stats-open', !!isOpen);
}

function toggleChartsPanel(mode, assessId = 0) {
  const isEd = !!GB?.can_edit;
  const next = !isChartsVisible();
  if (isEd) SHOW_CHARTS_ADMIN = next; else SHOW_CHARTS_STUDENT = next;
  syncStageStatsClass(next);

  const wrap = document.getElementById('stats-reveal');
  const inner = document.getElementById('stats-reveal-inner');
  const btn = document.getElementById('btn-toggle-stats');
  if (btn) {
    btn.classList.toggle('btn-active', next);
    btn.innerHTML = `${SVG.bar} ${next ? 'Скрыть статистику' : 'Статистика'}`;
  }

  const statTbody = document.getElementById('gb-stat-tbody');
  const mainTbody = document.getElementById('gb-main-tbody');
  const hasStatRows = !!(statTbody && statTbody.children.length > 0);
  if (statTbody) statTbody.style.display = (next && hasStatRows) ? '' : 'none';
  if (mainTbody) mainTbody.classList.toggle('has-stat-open', next && hasStatRows);
  requestAnimationFrame(refitCurrentTableCols);

  if (!wrap || !inner) return;
  if (next) {
    if (!inner.dataset.filled) {
      inner.innerHTML = (mode === 'assessment')
        ? buildAssessmentStatsHtml(GB.assessments.find(x => x.id === assessId))
        : buildOverviewStatsHtml();
      inner.dataset.filled = '1';
      void wrap.offsetHeight;
    }
    wrap.classList.add('open');
  } else {
    wrap.classList.remove('open');
  }
}

function toggleInactivePanel() {
  SHOW_INACTIVE = !SHOW_INACTIVE;
  const wrap = document.getElementById('inactive-reveal');
  const lbl = document.getElementById('inactive-toggle-lbl');
  if (wrap) wrap.classList.toggle('open', SHOW_INACTIVE);
  if (lbl) lbl.textContent = SHOW_INACTIVE ? 'Скрыть' : 'Показать';
}

function getOverviewMeta() {
  const canEdit = !!GB.can_edit;
  const asses = GB.assessments || [];
  const subGroups = [...new Set(GB.students.map(s => (s.group_label || '').trim()).filter(Boolean))].sort();
  const hasSubGroups = subGroups.length > 0;
  if (GROUP_FILTER && !subGroups.includes(GROUP_FILTER)) GROUP_FILTER = '';
  const ovSortOpts = [
    ['name', 'Сортировка: ФИО'],
    ...(hasSubGroups ? [['group', 'Сортировка: Группа']] : []),
    ...asses.map(a => ['assess:' + a.key, 'По: ' + a.title]),
  ];
  const ovValid = new Set(ovSortOpts.map(o => o[0]));
  return { canEdit, asses, subGroups, hasSubGroups, ovSortOpts, ovValid };
}

function buildOverviewRowsHtml() {
  if (!GB) return '';
  const { canEdit, asses, hasSubGroups, ovValid } = getOverviewMeta();
  const q = (SEARCH_Q || '').trim().toLowerCase();
  const filteredStudents = getSortedStudents(
    GB.students.filter(s =>
      (!q || s.full_name.toLowerCase().includes(q) || (s.group_label||'').toLowerCase().includes(q)) &&
      (!GROUP_FILTER || (s.group_label || '').trim() === GROUP_FILTER)
    ),
    ovValid
  );
  const colSpan = asses.length + (hasSubGroups || canEdit ? 2 : 1);
  return filteredStudents.map((s, idx) => `
            <tr>
              <td class="col-sticky">
                <div class="stu-cell-wrap">
                  <span class="stu-link" title="${esc(s.full_name)}" onmouseenter="expandStuName(this)" onmouseleave="collapseStuName(this)" onclick="collapseStuName(this);openStudent(${s.id}, 'overview')">
                    <span class="stu-num">${idx + 1}.</span>
                    <span class="stu-name">${esc(s.full_name)}</span>
                  </span>
                  ${canEdit ? `<button class="btn-ghost" style="flex-shrink:0;" title="Изменить студента / группу" onclick="openEditStudentModal(${s.id})">${SVG.gear}</button>` : ''}
                </div>
              </td>
              ${hasSubGroups || canEdit ? `<td style="text-align:center;color:var(--sub);font-size:0.82rem;white-space:nowrap;">${esc(s.group_label || '—')}</td>` : ''}
              ${asses.map(a => {
                const cd = s.overview[a.key] || {};
                const v = cd.value;
                const vCls = valColorClass(v, a.effective_max_score || a.max_score, a.kind === 'formula');
                if (a.kind === 'single' && cd.task_id) {
                  const hasC = !!(cd.comment);
                  const hasP = !!(cd.private_comment);
                  const hasLlm = !!(cd.llm_flag);
                  const llmBadge = hasLlm ? `<span class="ai-mark" title="Следы использования LLM${canEdit ? ' (клик — снять)' : ''}" ${canEdit ? `onclick="event.stopPropagation();toggleCellLlmFlag(${s.id}, ${cd.task_id}, 0)"` : ''}>${SVG.ai}</span>` : '';
                  return `<td class="sc-cell ${canEdit?'editable':''} ${hasC?'has-comment':''} ${hasP?'has-priv':''} ${hasLlm?'has-llm':''}"
                    data-sid="${s.id}" data-tid="${cd.task_id}" data-coltype="input"
                    ${(hasC || hasLlm) ? `onmouseenter="showTaskCellTip(event, ${s.id}, ${cd.task_id}, ${jsArg(a.title)}, ${a.effective_max_score || a.max_score || 0})" onmouseleave="hideHoverTip()"` : ''}
                    ${canEdit
                      ? `onclick="startInlineScore(this, ${s.id}, ${cd.task_id}, ${jsArg(cd.status==='absent'?'Н':(cd.status==='excused'?'У':(v??'')))})" oncontextmenu="event.preventDefault();openCellCommentModal(${s.id}, ${cd.task_id}, ${jsArg(s.full_name + ' · ' + a.title)}, true)"`
                      : ((hasC || hasLlm) ? `onclick="openCellCommentModal(${s.id}, ${cd.task_id}, ${jsArg(s.full_name + ' · ' + a.title)}, false)"` : '')}>
                    ${canEdit ? `<span class="cell-cm-btn" title="Комментарий / Статус" onclick="event.stopPropagation();openCellCommentModal(${s.id}, ${cd.task_id}, ${jsArg(s.full_name + ' · ' + a.title)}, true)">${SVG.msg}</span>` : ''}
                    ${(canEdit && !hasLlm) ? `<span class="cell-ai-btn" title="Отметить следы LLM (Alt+I или *)" onclick="event.stopPropagation();toggleCellLlmFlag(${s.id}, ${cd.task_id}, 1)">${SVG.aiLine}</span>` : ''}
                    <span class="cell-val-wrap"><span class="${vCls}">${fmtVal(v, cd.status)}</span>${llmBadge}</span>
                  </td>`;
                }
                if (a.kind === 'multi') {
                  const llmMarkOv = cd.llm_count
                    ? `<span class="ai-mark" style="cursor:default;" title="Задач со следами LLM: ${cd.llm_count}">${SVG.ai}${cd.llm_count > 1 ? `<span style="font-size:0.68rem;color:var(--sub);">${cd.llm_count}</span>` : ''}</span>`
                    : '';
                  if (!canEdit && (cd.total_hidden || a.show_total === 0)) {
                    return `<td class="sc-cell" style="cursor:pointer;" title="Итог пока скрыт — нажмите, чтобы посмотреть задачи ${esc(a.title)}" onclick="openAssessment(${a.id})">
                      <span class="cell-val-wrap"><span style="color:var(--sub);">—</span>${llmMarkOv}</span>
                      ${cd.comments_count ? `<span style="font-size:0.68rem;color:var(--sub);margin-left:3px;" title="Комментариев: ${cd.comments_count}">(${cd.comments_count})</span>` : ''}
                    </td>`;
                  }
                  const isZeroOv = !!cd.zeroed;
                  const hasTotTip = (!isDiscreteAssessment(a) && (isZeroOv || (typeof v === 'number' && !isNaN(v))));
                  const zeroMarkOv = isZeroOv ? `<span class="zero-mark" title="Работа обнулена">⊘</span>` : '';
                  return `<td class="sc-cell ${isZeroOv?'has-zeroed':''}" style="cursor:pointer;" ${hasTotTip ? `onmouseenter="showTotalCellTip(event, ${s.id}, ${a.id})" onmouseleave="hideHoverTip()"` : `title="Открыть подробности ${esc(a.title)}"`} onclick="openAssessment(${a.id})">
                    <span class="cell-val-wrap"><span class="${isZeroOv ? 'sc-val-lo' : vCls}">${fmtVal(v, 'ok')}</span>${zeroMarkOv}${llmMarkOv}</span>
                    ${cd.comments_count ? `<span style="font-size:0.68rem;color:var(--sub);margin-left:3px;" title="Комментариев: ${cd.comments_count}">(${cd.comments_count})</span>` : ''}
                  </td>`;
                }
                const hasFormTip = (a.kind === 'formula' && typeof cd.unrounded === 'number' && !isNaN(cd.unrounded));
                return `<td class="sc-cell" ${hasFormTip ? `onmouseenter="showFormulaCellTip(event, ${s.id}, ${a.id})" onmouseleave="hideHoverTip()"` : ''}><span class="${vCls}">${fmtVal(v, 'ok')}</span></td>`;
              }).join('')}
            </tr>
          `).join('') || `<tr><td colspan="${colSpan}" style="text-align:center;color:var(--sub);padding:24px;">${q ? 'По запросу ничего не найдено.' : 'В группе пока нет студентов.'}</td></tr>`;
}

let MOBILE_LAYOUT_PREF = localStorage.getItem('dm_mobile_layout') || 'cards';
function isMobileViewport() { return window.innerWidth <= 720; }
function useMobileCards() { return isMobileViewport() && MOBILE_LAYOUT_PREF !== 'table'; }
function setMobileLayout(mode) {
  MOBILE_LAYOUT_PREF = mode;
  localStorage.setItem('dm_mobile_layout', mode);
  rerenderKeepingScroll();
}
function mobileLayoutSwitchHtml() {
  return `<div class="mob-view-sw">
    <button class="${MOBILE_LAYOUT_PREF !== 'table' ? 'btn-active' : ''}" onclick="setMobileLayout('cards')">Карточки</button>
    <button class="${MOBILE_LAYOUT_PREF === 'table' ? 'btn-active' : ''}" onclick="setMobileLayout('table')">Таблица</button>
  </div>`;
}

(() => {
  if (window.matchMedia) {
    const mq = window.matchMedia('(max-width: 720px)');
    const onMq = () => { if (GB && (VIEW === 'overview' || VIEW === 'assessment')) rerenderKeepingScroll(); };
    if (mq.addEventListener) mq.addEventListener('change', onMq);
  }
})();

function openFormulaDetailModal(sid, aid) {
  const s = (GB?.students || []).find(x => x.id === sid);
  const a = (GB?.assessments || []).find(x => x.id === aid);
  if (!s || !a) return;
  const cd = s.overview?.[a.key] || {};
  const val = cd.value;
  const unr = cd.unrounded;
  if (typeof val !== 'number') return;
  const effMax = Number(a.effective_max_score || a.max_score || 0);
  const rk = cd.round_kind || 'round_py';
  const intVal = Math.round(val);
  const nextInt = intVal + 1;

  let bodyHtml = `<div class="tot-tip-grid">
    <span>Итог:</span><strong style="color:var(--accent);">${fmtTipNum(val)}${effMax > 0 ? ' / ' + fmtTipNum(effMax) : ''}</strong>`;
  if (typeof unr === 'number' && !isNaN(unr)) {
    bodyHtml += `<span>Точное значение:</span><strong>${fmtTipNum(unr, 3)}</strong>`;
  }
  bodyHtml += `</div>`;

  if (typeof unr === 'number' && !isNaN(unr) && (effMax <= 0 || intVal < effMax) && rk !== 'custom') {
    let thresh = intVal + 0.5, strict = (Math.abs(intVal % 2) === 0);
    if (rk === 'ceil') { thresh = intVal; strict = true; }
    else if (rk === 'floor') { thresh = nextInt; strict = false; }
    const need = Math.max(0, thresh - unr);
    const needStr = need < 1e-4 ? (strict ? `нужно >0 (ровно ${fmtTipNum(thresh, 2)})` : '0') : `не хватает ${strict ? '>' : ''}${fmtTipNum(need, 3)}`;
    bodyHtml += `<div class="tot-tip-imp">До <strong>${nextInt}</strong> (порог ${strict ? '>' : ''}${fmtTipNum(thresh, 2)}): <strong style="color:var(--amber);">${esc(needStr)}</strong></div>`;
  }
  document.getElementById('cm-title').textContent = `${s.full_name} · ${a.title}`;
  document.getElementById('cm-body').innerHTML = bodyHtml + `<div class="modal-foot"><span></span><button class="btn-active" onclick="closeModal('comment-modal-bg')">Закрыть</button></div>`;
  document.getElementById('comment-modal-bg').classList.add('show');
}

function openTotalDetailModal(sid, aid) {
  const s = (GB?.students || []).find(x => x.id === sid);
  const a = (GB?.assessments || []).find(x => x.id === aid);
  if (!s || !a) return;
  const ov = s.overview?.[a.key] || {};
  let bodyHtml = '';
  if (ov.zeroed) {
    const rawMax = (a.tasks || []).filter(t => t.col_type === 'input').reduce((acc, t) => acc + Number(t.max_score || 0), 0);
    const effMax = Number(a.effective_max_score || a.max_score || 0) || rawMax;
    bodyHtml = `<div class="zero-tip-row">⊘ Работа обнулена (в зачёт и среднее идёт 0)</div><div class="tot-tip-grid">
      ${typeof ov.pre_zero_raw_sum === 'number' ? `<span>Сумма баллов до обнуления:</span><strong>${fmtTipNum(ov.pre_zero_raw_sum)} / ${fmtTipNum(rawMax)}</strong>` : ''}
      ${typeof ov.pre_zero_total === 'number' ? `<span>Итог до обнуления:</span><strong style="color:var(--amber);">${fmtTipNum(ov.pre_zero_total)} / ${fmtTipNum(effMax)}</strong>` : ''}
      <span>Текущий итог:</span><strong style="color:var(--red);">0 / ${fmtTipNum(effMax)}</strong>
    </div>`;
  } else {
    const d = buildTotalDetailsTipData(s, a);
    if (!d) return;
    const diffNorm = d.weightedSum - d.normSum;
    const diffClr = diffNorm > 0.005 ? 'var(--green)' : (diffNorm < -0.005 ? 'var(--red)' : 'var(--sub)');
    bodyHtml = `<div class="tot-tip-grid">
      <span>Сумма баллов:</span><strong>${fmtTipNum(d.rawSum)} / ${fmtTipNum(d.rawMax)}</strong>
      ${(d.hasWeights || Math.abs(d.baseWeight - 1) > 1e-4) ? `<span>Норм. сумма (без весов):</span><strong>${fmtTipNum(d.normSum)} / ${fmtTipNum(d.effMax)} (×${fmtTipNum(d.baseWeight, 3)})</strong>` : ''}
      ${d.hasWeights ? `<span>Взвешенная сумма:</span><strong>${fmtTipNum(d.weightedSum)} <span style="color:${diffClr};">(${fmtTipSigned(diffNorm)})</span></strong>` : ''}
      <span>Итог:</span><strong style="color:var(--accent);">${fmtTipNum(d.finalVal)} / ${fmtTipNum(d.effMax)}</strong>
    </div>`;
    if (d.hasWeights && d.topTask && Math.abs(d.topTask.delta) > 0.004) {
      const nonZero = d.rows.filter(r => r.val > 0 && Math.abs(r.delta) > 0.004).sort((x, y) => Math.abs(y.delta) - Math.abs(x.delta));
      bodyHtml += `<div class="tot-tip-imp">
        <div>Больше всего повлияла: <strong>${esc(d.topTask.title)}</strong></div>
        <div style="color:var(--sub);margin-top:2px;">балл ${fmtTipNum(d.topTask.val)} · вес <code>×${fmtTipNum(d.topTask.weight, 3)}</code> вместо <code>×${fmtTipNum(d.baseWeight, 3)}</code> → <strong style="color:${d.topTask.delta>=0?'var(--green)':'var(--red)'};">${fmtTipSigned(d.topTask.delta)}</strong></div>
        ${nonZero.length > 1 ? `<div class="tot-tip-chips">${nonZero.map(r => `<span>${esc(r.title)}: <span style="color:${r.delta>=0?'var(--green)':'var(--red)'};">${fmtTipSigned(r.delta)}</span></span>`).join('')}</div>` : ''}
      </div>`;
    }
  }
  document.getElementById('cm-title').textContent = `${s.full_name} · ${a.title}`;
  document.getElementById('cm-body').innerHTML = bodyHtml + `<div class="modal-foot"><span></span><button class="btn-active" onclick="closeModal('comment-modal-bg')">Закрыть</button></div>`;
  document.getElementById('comment-modal-bg').classList.add('show');
}

function buildOverviewMobileCardsHtml() {
  if (!GB) return '';
  const { canEdit, asses, ovValid } = getOverviewMeta();
  const q = (SEARCH_Q || '').trim().toLowerCase();
  const filtered = getSortedStudents(
    GB.students.filter(s =>
      (!q || s.full_name.toLowerCase().includes(q) || (s.group_label||'').toLowerCase().includes(q)) &&
      (!GROUP_FILTER || (s.group_label || '').trim() === GROUP_FILTER)
    ),
    ovValid
  );
  const mainF = [...asses].reverse().find(a => a.kind === 'formula');
  const otherAsses = asses.filter(a => !mainF || a.id !== mainF.id);

  return filtered.map((s, idx) => {
    const mainCd = mainF ? (s.overview[mainF.key] || {}) : null;
    const mainBadge = mainF ? `
      <span class="mob-tot-badge" onclick="${typeof mainCd.unrounded === 'number' ? `openFormulaDetailModal(${s.id}, ${mainF.id})` : `openStudent(${s.id}, 'overview')`}">
        <span style="font-size:0.7rem;font-weight:500;opacity:0.85;">${esc(mainF.title)}</span>
        <span>${fmtVal(mainCd.value, 'ok')}</span>
      </span>` : '';

    const tiles = otherAsses.map(a => {
      const cd = s.overview[a.key] || {};
      const v = cd.value;
      const vCls = cd.zeroed ? 'sc-val-lo' : valColorClass(v, a.effective_max_score || a.max_score, a.kind === 'formula');
      const hiddenTot = (!canEdit && a.kind === 'multi' && (cd.total_hidden || a.show_total === 0));
      let clickJs = '';
      if (a.kind === 'multi') clickJs = `openAssessment(${a.id})`;
      else if (a.kind === 'single' && cd.task_id) clickJs = `openCellCommentModal(${s.id}, ${cd.task_id}, ${jsArg(s.full_name + ' · ' + a.title)}, ${canEdit ? 'true' : 'false'})`;
      else if (a.kind === 'formula' && typeof cd.unrounded === 'number') clickJs = `openFormulaDetailModal(${s.id}, ${a.id})`;

      return `<div class="mob-tile ${cd.comment?'has-comment':''} ${cd.llm_flag||cd.llm_count?'has-llm':''} ${cd.zeroed?'has-zeroed':''}" ${clickJs ? `onclick="${clickJs}"` : ''}>
        <div class="mob-tile-lbl"><span>${esc(a.title)}</span>${a.kind==='multi' ? '<span>›</span>' : ''}</div>
        <div class="mob-tile-val">
          <span class="${hiddenTot ? '' : vCls}">${hiddenTot ? '—' : fmtVal(v, cd.status || 'ok')}</span>
          ${cd.zeroed ? '<span class="zero-mark">⊘</span>' : ''}
          ${(cd.llm_flag || cd.llm_count) ? `<span class="ai-mark" style="cursor:default;">${SVG.ai}</span>` : ''}
          ${cd.comments_count ? `<span style="font-size:0.68rem;color:var(--sub);">(${cd.comments_count})</span>` : ''}
        </div>
      </div>`;
    }).join('');

    return `<div class="mob-card">
      <div class="mob-card-top">
        <span class="mob-card-name" onclick="openStudent(${s.id}, 'overview')">
          <span class="stu-num">${idx + 1}.</span>
          <span class="mn">${esc(s.full_name)}</span>
          ${s.group_label ? `<span class="mob-grp-tag">${esc(s.group_label)}</span>` : ''}
        </span>
        ${canEdit ? `<button class="btn-ghost" onclick="openEditStudentModal(${s.id})">${SVG.gear}</button>` : ''}
        ${mainBadge}
      </div>
      <div class="mob-ov-grid">${tiles}</div>
    </div>`;
  }).join('') || `<div class="card-panel" style="text-align:center;color:var(--sub);">${q ? 'По запросу ничего не найдено.' : 'В группе пока нет студентов.'}</div>`;
}

function buildAssessmentMobileHtml(a, sortedStudents, isDisc, canEdit, hideTotalCol) {
  const tasks = a.tasks || [];
  const varTask = tasks.find(t => t.col_type === 'select');
  const displayTasks = tasks.filter(t => t.col_type !== 'select' && (canEdit || t.col_type !== 'param'));

  const topPills = isDisc
    ? `<div class="mob-works-bar">${tasks.filter(t => canEdit || (t.materials||[]).length > 0 || (t.topic||'').trim()).map(t =>
        `<span class="mob-work-pill" onclick="openTaskMaterialsModal(${a.id}, ${t.id})">${esc(t.title)}${t.date_str ? ` <span style="font-weight:400;color:var(--sub);">${esc(t.date_str.replace(/\.20\d{2}$/,''))}</span>` : ''}${(t.materials||[]).length ? `<span class="clip-pill">${SVG.clip}${t.materials.length}</span>` : ''}</span>`
      ).join('')}</div>`
    : '';

  const cards = sortedStudents.map((s, idx) => {
    const dmap = s.details[a.id] || {};
    const ov = s.overview[a.key] || {};
    const isRowZero = !isDisc && !!ov.zeroed;
    const varCd = varTask ? (dmap[varTask.key] || {}) : null;
    const varPill = varTask && (varCd.value !== null && varCd.value !== undefined && varCd.value !== '')
      ? `<span ${canEdit ? `onclick="event.stopPropagation();openSelectPicker(this, ${s.id}, ${varTask.id}, ${a.id})"` : ''}>${renderSelectPillHtml(varCd.value, varTask.options || [], true)}</span>`
      : (varTask && canEdit ? `<span class="mob-grp-tag" onclick="event.stopPropagation();openSelectPicker(this, ${s.id}, ${varTask.id}, ${a.id})">+ вар</span>` : '');

    const totBadge = !hideTotalCol ? `
      <span class="mob-tot-badge ${isRowZero?'is-zero':''}" ${(!isDisc && (isRowZero || typeof ov.value === 'number')) ? `onclick="openTotalDetailModal(${s.id}, ${a.id})"` : ''}>
        <span>${fmtVal(ov.value, 'ok')}</span>${isRowZero ? '<span>⊘</span>' : ''}
      </span>` : '';

    let bodyHtml = '';
    if (isDisc) {
      bodyHtml = `<div class="mob-sem-grid">${displayTasks.map(t => {
        const cd = dmap[t.key] || { task_id: t.id, value: null, status: 'ok' };
        const isDone = typeof cd.value === 'number' && cd.value > 0;
        const clickJs = canEdit
          ? `openCellCommentModal(${s.id}, ${t.id}, ${jsArg(s.full_name + ' · ' + a.title + ' · ' + t.title)}, true)`
          : (((t.materials||[]).length > 0 || (t.topic||'').trim()) ? `openTaskMaterialsModal(${a.id}, ${t.id})` : '');
        return `<div class="mob-sem-chip ${isDone?'done':''}" ${clickJs ? `onclick="${clickJs}"` : ''}>
          <div>${esc(t.title)}</div>
          <div style="font-size:0.72rem;">${isDone ? fmtVal(cd.value, cd.status) : '—'}</div>
        </div>`;
      }).join('')}</div>`;
    } else {
      bodyHtml = `<div class="mob-task-grid">${displayTasks.map(t => {
        const cd = dmap[t.key] || { task_id: t.id, value: null, status: 'ok', comment: '', llm_flag: 0 };
        const isCellZero = isRowZero && !!cd.zeroed;
        const isEd = canEdit && (t.col_type === 'input' || t.col_type === 'param');
        const vCls = isCellZero ? 'sc-val-lo' : (t.col_type === 'param' ? 'sc-val-mid' : valColorClass(cd.value, t.max_score, t.col_type === 'formula'));
        const shortT = (t.title || '').replace(/^Задача\s+/i, 'З');
        return `<div class="mob-task-tile ${cd.comment?'has-comment':''} ${cd.llm_flag?'has-llm':''} ${isCellZero?'has-zeroed':''}"
                     onclick="openCellCommentModal(${s.id}, ${t.id}, ${jsArg(s.full_name + ' · ' + a.title + ' · ' + t.title)}, ${isEd ? 'true' : 'false'})">
          <div style="font-size:0.7rem;color:var(--sub);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(shortT)}</div>
          <div style="font-size:0.88rem;margin-top:2px;" class="cell-val-wrap">
            <span class="${vCls}">${fmtVal(cd.value, cd.status)}</span>
            ${cd.llm_flag ? `<span class="ai-mark" style="cursor:default;">${SVG.ai}</span>` : ''}
          </div>
        </div>`;
      }).join('')}</div>`;
    }

    return `<div class="mob-card ${isRowZero?'mob-zeroed':''}">
      <div class="mob-card-top">
        <span class="mob-card-name" onclick="openStudent(${s.id}, 'assessment')">
          <span class="stu-num">${idx + 1}.</span>
          <span class="mn">${esc(s.full_name)}</span>
        </span>
        ${varPill}
        ${canEdit && !isDisc ? `<button class="btn-ghost zero-btn ${isRowZero ? 'active' : ''}" style="opacity:0.9;" onclick="event.stopPropagation();toggleAssessmentZeroed(${s.id}, ${a.id}, ${isRowZero ? 0 : 1})">${SVG.slash}</button>` : ''}
        ${totBadge}
      </div>
      ${bodyHtml}
    </div>`;
  }).join('');

  return topPills + `<div class="mob-list">${cards}</div>`;
}

function onOverviewSearch(val) {
  SEARCH_Q = val;
  const tb = document.getElementById('gb-main-tbody');
  const ml = document.getElementById('gb-mob-list');
  if (ml) {
    ml.innerHTML = buildOverviewMobileCardsHtml();
  } else if (tb) {
    tb.innerHTML = buildOverviewRowsHtml();
    requestAnimationFrame(refitCurrentTableCols);
  } else {
    renderOverview();
  }
}

function renderOverview() {
  if (!GB) return;
  const g = GB.group;
  const chartsOpen = isChartsVisible();
  syncStageStatsClass(chartsOpen);
  const { canEdit, asses, subGroups, hasSubGroups, ovSortOpts } = getOverviewMeta();


  document.getElementById('stage').innerHTML = `
    <div class="crumb-bar">
      <div>
        <h2 class="crumb-title">${esc(g.course_title)} · ${esc(g.name)}</h2>
        <div class="crumb-sub">Нажмите на заголовок работы (например, КР) для таблицы задач или на фамилию студента для личной сводки.</div>
      </div>
      <div class="bar-actions">
        <input type="text" id="ov-search-inp" value="${esc(SEARCH_Q)}" placeholder="Поиск по фамилии..." style="width:190px;" oninput="onOverviewSearch(this.value)" onkeydown="if(event.key==='Escape'&&this.value){this.value='';onOverviewSearch('');}">
        ${mobileLayoutSwitchHtml()}
        ${canEdit ? buildSortControlHtml(ovSortOpts, "renderOverview") : ""}
        <button onclick="openCourseMaterials()">${SVG.bookOpen} Материалы и литература${(GB.course_materials||[]).length ? ` (${GB.course_materials.length})` : ''}</button>
        <button id="btn-toggle-stats" class="${chartsOpen ? 'btn-active' : ''}" onclick="toggleChartsPanel('overview')">${SVG.bar} ${chartsOpen ? 'Скрыть статистику' : 'Статистика'}</button>
        ${subGroups.length > 1 ? `
          <div style="display:inline-flex;gap:4px;align-items:center;">
            <button class="${!GROUP_FILTER?'btn-active':''}" onclick="GROUP_FILTER='';renderOverview()">Все</button>
            ${subGroups.map(sg => `<button class="${GROUP_FILTER===sg?'btn-active':''}" onclick="GROUP_FILTER=${jsArg(sg)};renderOverview()">${esc(sg)}</button>`).join('')}
          </div>
        ` : ''}
        ${canEdit ? `
          ${g.obsidian_base_path ? `
            <button onclick="syncObsidianPull(this)" title="Загрузить структуру, студентов и баллы из ${esc(g.obsidian_base_path)}">${SVG.down} Из Obsidian</button>
            <button onclick="syncObsidianPush(this)" title="Выгрузить чистые баллы и группы обратно в vault_science">В Obsidian</button>
          ` : ''}
          <button onclick="openBulkStudentsModal()">${SVG.users} + Студенты</button>
          <button onclick="openCourseFuncsDrawer()">${SVG.calc} Функции (def)</button>
          <button class="btn-active" onclick="openNewAssessmentModal()">${SVG.plus} Столбец / КР</button>
          <a class="btn" href="/api/admin/export/${g.id}/csv">${SVG.down} CSV</a>
          <a class="btn" href="/api/admin/export/${g.id}/xlsx">${SVG.down} Excel</a>
          <button onclick="openReportExcelModal()" title="Чистая общая таблица (кр1, кр2, семестр, целое alpha) без формул и доп. листов">${SVG.down} Excel (отчёт)</button>
          ${buildAdminFreezeBellHtml(g, 'all', 'Общая ведомость')}
        ` : buildStudentPushBtnHtml('all', 'ведомость')}
      </div>
    </div>

    ${buildFreezeAndPushBannersHtml('all')}
    <div id="stats-reveal" class="slide-reveal ${chartsOpen ? 'open' : ''}">
      <div id="stats-reveal-inner" class="slide-reveal-inner" ${chartsOpen ? 'data-filled="1"' : ''}>
        ${chartsOpen ? buildOverviewStatsHtml() : ''}
      </div>
    </div>

    ${(() => {
      const ovDefs = [
        { ckey: `ov:${g.course_id}:student`, defW: 205, maxAutoW: 295, minW: 110 },
        ...(hasSubGroups || canEdit ? [{ ckey: `ov:${g.course_id}:group`, defW: 82, maxAutoW: 96, minW: 54 }] : []),
        ...asses.map(a => {
          const baseW = Math.max(76, Math.min(132, (a.title || '').length * 7.5 + 34));
          return { ckey: `ov:${g.course_id}:a:${a.id}`, defW: baseW, maxAutoW: Math.max(baseW + 34, 138), minW: 54 };
        }),
      ];
      window._OV_LAY = computeTableColWidths(ovDefs);
      return '';
    })()}
    ${useMobileCards() ? `
      <div class="mob-works-bar">
        ${asses.filter(a => a.kind === 'multi').map(a => `<span class="mob-work-pill" onclick="openAssessment(${a.id})">${esc(a.title)} ›</span>`).join('')}
      </div>
      <div class="mob-list" id="gb-mob-list">${buildOverviewMobileCardsHtml()}</div>
    ` : `<div class="tbl-wrap">
      <table class="gb gb-resizable" style="width:${window._OV_LAY.tableWidthCss};">
        ${colgroupHtml(window._OV_LAY)}
        <thead>
          <tr>
            <th class="col-sticky">
              <div class="th-inner"><span>Студент</span></div>
              ${colResizerHtml(`ov:${g.course_id}:student`, 110)}
            </th>
            ${hasSubGroups || canEdit ? `<th>
              <div class="th-inner"><span>Группа</span></div>
              ${colResizerHtml(`ov:${g.course_id}:group`, 54)}
            </th>` : ``}
            ${asses.map(a => {
              const tipParts = [a.title];
              if (canEdit) tipParts.push(`ключ: ${a.key}`);
              if (a.effective_max_score) tipParts.push(`макс. ${a.effective_max_score}`);
              if (canEdit && !a.visible) tipParts.push('скрыто от студентов');
              if (canEdit && a.formula_error) tipParts.push('ошибка формулы: ' + a.formula_error);
              return `
              <th class="${!a.visible ? 'th-hidden' : ''} ${a.kind==='formula' ? 'th-formula' : ''}" title="${esc(tipParts.join(' · '))}">
                <div class="th-inner">
                  <div class="th-title-wrap">
                    ${a.kind === 'multi'
                      ? `<span class="th-clickable" onclick="openAssessment(${a.id})">${esc(a.title)} ${SVG.chevR}</span>`
                      : `<span style="display:inline-flex;align-items:center;gap:4px;">${a.kind==='formula'?SVG.calc:''}${esc(a.title)}</span>`}
                    ${!a.visible ? `<span class="th-eye-off" title="Скрыто от студентов">${SVG.eyeOff}</span>` : ''}
                    ${(canEdit && a.visible && a.kind === 'multi' && a.show_total === 0) ? `<span class="th-eye-off" title="Колонка Итог скрыта от студентов">${SVG.eyeOff}</span>` : ''}
                  </div>
                  ${(a.effective_max_score || (canEdit && (a.formula_error || a.draft_mode))) ? `<span class="th-meta">${a.effective_max_score ? '/' + a.effective_max_score : ''}${canEdit && a.draft_mode ? ' <span style="color:var(--amber);" title="Черновая сумма">черн.</span>' : ''}${canEdit && a.formula_error ? ' <span style="color:var(--red);">!</span>' : ''}</span>` : ''}
                </div>
                ${canEdit ? `<button class="btn-ghost th-gear" title="Настроить столбец (${esc(a.key)})" onclick="openEditAssessmentModal(${a.id})">${SVG.gear}</button>` : ''}
                ${colResizerHtml(`ov:${g.course_id}:a:${a.id}`, 54)}
              </th>`;
            }).join('')}
          </tr>
        </thead>
        <tbody id="gb-main-tbody" class="${chartsOpen ? 'has-stat-open' : ''}">
          ${buildOverviewRowsHtml()}
        </tbody>
        <tbody id="gb-stat-tbody" style="${chartsOpen ? '' : 'display:none;'}">
          <tr class="stat-row">
            <td class="col-sticky">Среднее по группе</td>
            ${hasSubGroups || canEdit ? `<td></td>` : ``}
            ${asses.map(a => `<td style="text-align:center;">${a.stats?.present_cnt ? a.stats.avg : '—'}</td>`).join('')}
          </tr>
          <tr class="stat-row">
            <td class="col-sticky">Медиана</td>
            ${hasSubGroups || canEdit ? `<td></td>` : ``}
            ${asses.map(a => `<td style="text-align:center;">${a.stats?.present_cnt ? a.stats.median : '—'}</td>`).join('')}
          </tr>
        </tbody>
      </table>
    </div>`}
    ${canEdit ? `<div class="kb-hint">
      <span>Навигация: <code>↑</code> <code>↓</code> <code>←</code> <code>→</code> или <code>Tab</code></span>
      <span>Сохранить в ячейке: <code>Enter</code></span>
      <span>Комментарий: <code>Shift+Enter</code> или <code>Cmd/Ctrl+/</code></span>
      <span>Закрыть: <code>Esc</code></span>
    </div>` : ''}
    ${canEdit && (GB.inactive_students || []).length ? `
      <div class="card-panel" style="margin-top:14px;padding:10px 14px;">
        <div style="display:flex;justify-content:space-between;align-items:center;cursor:pointer;user-select:none;" onclick="toggleInactivePanel()">
          <span style="font-size:0.84rem;color:var(--sub);display:inline-flex;align-items:center;gap:6px;">
            ${SVG.eyeOff} Не числятся на курсе (${GB.inactive_students.length}) — скрыты из таблиц, расчётов и от студентов
          </span>
          <span id="inactive-toggle-lbl" style="font-size:0.8rem;color:var(--sub);">${SHOW_INACTIVE ? 'Скрыть' : 'Показать'}</span>
        </div>
        <div id="inactive-reveal" class="slide-reveal ${SHOW_INACTIVE ? 'open' : ''}">
          <div class="slide-reveal-inner">
            <div style="display:flex;flex-direction:column;gap:6px;margin-top:10px;padding-top:10px;border-top:1px solid var(--border);">
              ${GB.inactive_students.map(st => `
                <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;font-size:0.84rem;padding:4px 6px;background:var(--card);border-radius:5px;">
                  <span>${esc(st.full_name)}${st.group_label ? ` <span style="color:var(--sub);">(${esc(st.group_label)})</span>` : ''}</span>
                  <div style="display:flex;gap:6px;">
                    <button onclick="setStudentActive(${st.id}, 1)">Вернуть в курс</button>
                    <button class="btn-red" onclick="deleteStudent(${st.id}, ${jsArg(st.full_name)})" title="Удалить навсегда">${SVG.trash}</button>
                  </div>
                </div>
              `).join('')}
            </div>
          </div>
        </div>
      </div>
    ` : ''}
  `;
}

/* ======================== VIEW 2: ASSESSMENT DETAIL (КР-1) ======================== */
function openAssessment(aid) {
  CUR_ASSESS_ID = aid;
  CUR_STUDENT_ID = null;
  VIEW = 'assessment';
  transitionStage(renderAssessmentDetail, 'push');
}

function isDiscreteAssessment(a) {
  const title = (a?.title || '').trim();
  const key = (a?.key || '').trim();
  if (/кр|контрольн|exam|экзам|тест|дз|hw|домаш/i.test(title)) return false;
  if (/семинар|seminar|посещ|активност|практик/i.test(title + ' ' + key)) return true;
  const ts = (a?.tasks || []).filter(t => t.col_type === 'input');
  return ts.length > 0 && ts.every(t => t.value_type === 'bool');
}

async function quickToggleAssessFlag(aid, field, nextVal) {
  const r = await fetch(`/api/admin/assessments/${aid}`, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ [field]: nextVal }),
  });
  if (!r.ok) return showToast('Ошибка обновления');
  await reloadCurrentGradebook();
  if (field === 'show_total') showToast(nextVal ? 'Колонка «Итог» теперь видна студентам' : 'Колонка «Итог» скрыта от студентов');
  else if (field === 'draft_mode') showToast(nextVal ? 'Включён черновой итог (сумма)' : 'Включена финальная формула');
}

function renderAssessmentDetail() {
  if (!GB) return;
  const a = GB.assessments.find(x => x.id === CUR_ASSESS_ID);
  if (!a) { VIEW = 'overview'; renderOverview(); return; }
  const isDisc = isDiscreteAssessment(a);
  const canEdit = !!GB.can_edit;
  const hideTotalCol = (!canEdit && a.show_total === 0);
  const tasks = a.tasks || [];
  const asSortOpts = [
    ['name', 'Сортировка: ФИО'],
    ['group', 'Сортировка: Группа'],
    ['assess:' + a.key, 'По: Итог (' + a.title + ')'],
    ...tasks.map(t => [`task:${a.id}:${t.key}`, 'По: ' + t.title]),
  ];
  const asValid = new Set(asSortOpts.map(o => o[0]));
  const sortedStudents = getSortedStudents(GB.students, asValid);
  const st = a.stats || {};
  const chartsOpen = isChartsVisible();
  syncStageStatsClass(chartsOpen);

  document.getElementById('stage').innerHTML = `
    <div class="crumb-bar">
      <div class="crumbs">
        <button onclick="VIEW='overview';CUR_ASSESS_ID=null;CUR_STUDENT_ID=null;transitionStage(renderOverview,'push')">${SVG.back} Общая таблица</button>
        <div>
          <h2 class="crumb-title">${esc(a.title)} <span style="font-weight:400;color:var(--sub);font-size:0.95rem;">· ${esc(GB.group.name)}</span></h2>
          ${(() => {
            const rawD = (a.description || '').trim();
            const cleanD = canEdit ? rawD : (rawD.startsWith('Синхронизировано из Obsidian') ? '' : rawD);
            const activeF = a.draft_mode ? (a.draft_formula_expr || 'round(sum(vals), 2) [черновая сумма]') : (a.formula_expr || '');
            const fPart = canEdit ? (activeF ? `Формула итога: <code>${esc(activeF)}</code>` : 'Итог: сумма задач') : '';
            const subHtml = [fPart, cleanD ? esc(cleanD) : ''].filter(Boolean).join(' · ');
            const chipsHtml = (canEdit && a.kind === 'multi') ? `
              <div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:5px;">
                <span class="chip" style="display:inline-flex;align-items:center;gap:5px;font-family:inherit;${a.show_total===0?'border-color:var(--amber);color:var(--amber);background:color-mix(in srgb, var(--amber) 12%, transparent);':''}" onclick="quickToggleAssessFlag(${a.id}, 'show_total', ${a.show_total===0?1:0})" title="Скрыть/показать только столбец Итог студентам (баллы по задачам при этом видны)">
                  ${a.show_total===0 ? SVG.eyeOff + ' Итог скрыт от студентов' : SVG.eye + ' Итог виден студентам'}
                </span>
                ${(a.formula_expr || a.draft_mode) ? `
                  <span class="chip" style="display:inline-flex;align-items:center;gap:5px;font-family:inherit;${a.draft_mode?'border-color:var(--amber);color:var(--amber);background:color-mix(in srgb, var(--amber) 12%, transparent);':''}" onclick="quickToggleAssessFlag(${a.id}, 'draft_mode', ${a.draft_mode?0:1})" title="Переключить между черновой суммой (на время проверки) и финальной нормированной формулой">
                    ${SVG.calc} ${a.draft_mode ? 'Режим: Черновая сумма ⇄ Финальная' : 'Режим: Финальная формула ⇄ Черновая'}
                  </span>
                ` : ''}
              </div>
            ` : '';
            return (subHtml ? `<div class="crumb-sub">${subHtml}</div>` : '') + chipsHtml;
          })()}
        </div>
      </div>
      <div class="bar-actions">
        ${mobileLayoutSwitchHtml()}
        ${canEdit ? buildSortControlHtml(asSortOpts, "renderAssessmentDetail") : ''}
        <button onclick="openCourseMaterials()">${SVG.bookOpen} Материалы курса</button>
        <button id="btn-toggle-stats" class="${chartsOpen ? 'btn-active' : ''}" onclick="toggleChartsPanel('assessment', ${a.id})">${SVG.bar} ${chartsOpen ? 'Скрыть статистику' : 'Статистика'}</button>
        ${canEdit ? `
          ${(isDisc || /семинар|seminar|практик/i.test(a.title || '')) ? `<button onclick="openSeminarDatesModal(${a.id})" title="Автоматическое распределение дат с пропуском праздников и дней КР">${SVG.cal} Даты семинаров</button>` : ''}
          <button onclick="openCourseFuncsDrawer()">${SVG.calc} Функции (def)</button>
          <button onclick="openEditAssessmentModal(${a.id})">${SVG.gear} Итог / настройки</button>
          <button class="btn-active" onclick="openNewTaskModal(${a.id})">${SVG.plus} Задача</button>
          <a class="btn" href="/api/admin/export/${GB.group.id}/csv?assessment_id=${a.id}">${SVG.down} CSV (${esc(a.title)})</a>
          ${buildAdminFreezeBellHtml(GB.group, 'assess:' + a.id, a.title)}
        ` : buildStudentPushBtnHtml('assess:' + a.id, a.title)}
      </div>
    </div>

    ${buildFreezeAndPushBannersHtml('assess:' + a.id)}
    <div id="stats-reveal" class="slide-reveal ${chartsOpen ? 'open' : ''}">
      <div id="stats-reveal-inner" class="slide-reveal-inner" ${chartsOpen ? 'data-filled="1"' : ''}>
        ${chartsOpen ? buildAssessmentStatsHtml(a) : ''}
      </div>
    </div>

    ${(() => {
      const asDefs = [
        { ckey: `as:${a.id}:student`, defW: 205, maxAutoW: 295, minW: 110 },
        ...tasks.map(t => {
          if (t.col_type === 'select') {
            const maxOpt = Math.max((t.title || '').length, ...(t.options || []).map(o => String(o).length), 5);
            const dw = Math.max(82, Math.min(126, maxOpt * 8 + 38));
            return { ckey: `as:${a.id}:t:${t.id}`, defW: dw, maxAutoW: dw + 22, minW: 56 };
          }
          if (t.col_type === 'param') {
            const dw = Math.max(54, Math.min(82, (t.title || '').length * 8 + 22));
            return { ckey: `as:${a.id}:t:${t.id}`, defW: dw, maxAutoW: Math.max(dw + 14, 72), minW: 46 };
          }
          if (t.col_type === 'formula') {
            const dw = Math.max(76, Math.min(122, (t.title || '').length * 7.5 + 24));
            return { ckey: `as:${a.id}:t:${t.id}`, defW: dw, maxAutoW: dw + 26, minW: 54 };
          }
          const dw = Math.max(66, Math.min(104, (t.title || '').length * 7.5 + 20));
          return { ckey: `as:${a.id}:t:${t.id}`, defW: dw, maxAutoW: Math.max(dw + 34, 122), minW: 48 };
        }),
        ...(hideTotalCol ? [] : [{ ckey: `as:${a.id}:total`, defW: 76, maxAutoW: 105, minW: 58 }]),
      ];
      window._AS_LAY = computeTableColWidths(asDefs);
      return '';
    })()}
    ${useMobileCards() ? buildAssessmentMobileHtml(a, sortedStudents, isDisc, canEdit, hideTotalCol) : `<div class="tbl-wrap">
      <table class="gb gb-resizable" style="width:${window._AS_LAY.tableWidthCss};">
        ${colgroupHtml(window._AS_LAY)}
        <thead>
          <tr>
            <th class="col-sticky">
              <div class="th-inner"><span>Студент</span></div>
              ${colResizerHtml(`as:${a.id}:student`, 110)}
            </th>
            ${tasks.map((t, tIdx) => {
              const tipParts = [t.title + (t.topic ? ' — ' + t.topic : '') + (t.date_str ? ' (' + t.date_str + ')' : '')];
              if (canEdit) {
                const typeHint = t.col_type === 'select'
                  ? `Выбор из вариантов (${(t.options||[]).join(', ') || 'пусто'})`
                  : (t.col_type === 'param' ? 'Параметр' : (t.col_type === 'formula' ? 'Формула' : `Макс. ${t.max_score}`));
                tipParts.push(typeHint, `ключ: ${t.key}`);
                if (!t.visible) tipParts.push('скрыто от студентов');
              } else if ((t.col_type === 'input' || t.col_type === 'formula') && t.max_score > 0) {
                tipParts.push(`Макс. ${t.max_score}`);
              }
              const showMeta = (t.col_type !== 'param' && t.col_type !== 'select' && t.max_score > 0);
              const colW = window._AS_LAY?.widths?.[tIdx + 1] || 80;
              const shortDate = (t.date_str || '').replace(/\.20\d{2}$/, '').trim();
              const showTopicInHdr = (colW >= 120) && !!t.topic;
              return `
              <th class="${!t.visible ? 'th-hidden' : ''} ${t.col_type==='formula' ? 'th-formula' : (t.col_type==='select' ? 'th-select' : (t.col_type==='param' ? 'th-param' : ''))}" title="${esc(tipParts.join(' · '))}">
                <div class="th-inner">
                  ${(() => {
                    const hasMats = (t.materials || []).length > 0;
                    const canOpenMat = isDisc
                      ? (canEdit || hasMats || !!(t.topic || '').trim() || !!(t.description || '').trim())
                      : hasMats;
                    return `<div class="th-title-wrap">
                      ${canOpenMat
                        ? `<span class="th-clickable" onclick="openTaskMaterialsModal(${a.id}, ${t.id})">${t.col_type==='formula'?SVG.calc:''}<span>${esc(t.title)}</span>${hasMats ? `<span class="clip-pill">${SVG.clip}${t.materials.length}</span>` : ''}</span>`
                        : `<span style="display:inline-flex;align-items:center;gap:4px;">${t.col_type==='formula'?SVG.calc:''}<span>${esc(t.title)}</span></span>`}
                      ${!t.visible ? `<span class="th-eye-off" title="Скрыто от студентов">${SVG.eyeOff}</span>` : ''}
                    </div>`;
                  })()}
                  ${(shortDate || showTopicInHdr) ? `<span class="th-topic">${shortDate ? `<span class="th-date">${esc(shortDate)}</span>` : ''}${showTopicInHdr ? `${shortDate ? ' · ' : ''}${esc(t.topic)}` : ''}</span>` : ''}
                  ${showMeta ? `<span class="th-meta">/${t.max_score}</span>` : ''}
                </div>
                ${canEdit ? `<button class="btn-ghost th-gear" title="Настроить (${esc(t.key)})" onclick="openEditTaskModal(${a.id}, ${t.id})">${SVG.gear}</button>` : ''}
                ${colResizerHtml(`as:${a.id}:t:${t.id}`, t.col_type==='param' ? 46 : 48)}
              </th>`;
            }).join('')}
            ${!hideTotalCol ? `<th class="th-formula ${a.show_total===0?'th-hidden':''}" title="${esc('Итог (' + a.title + ') · макс. ' + (a.effective_max_score || a.max_score || '—') + (canEdit && a.show_total===0 ? ' · скрыт от студентов' : '') + (canEdit && a.draft_mode ? ' · черновая сумма' : '') + (canEdit && a.formula_error ? ' · Ошибка: ' + a.formula_error : ''))}">
              <div class="th-inner">
                <div class="th-title-wrap">
                  <span>Итог</span>
                  ${(canEdit && a.show_total===0) ? `<span class="th-eye-off" title="Скрыт от студентов">${SVG.eyeOff}</span>` : ''}
                </div>
                <span class="th-meta">/${a.effective_max_score || a.max_score || '—'}${canEdit && a.draft_mode ? ' <span style="color:var(--amber);">черн.</span>' : ''}${canEdit && a.formula_error ? ' <span style="color:var(--red);">!</span>' : ''}</span>
              </div>
              ${canEdit ? `<button class="btn-ghost th-gear" title="Формула и настройки итога ${esc(a.title)}" onclick="openEditAssessmentModal(${a.id})">${SVG.gear}</button>` : ''}
              ${colResizerHtml(`as:${a.id}:total`, 64)}
            </th>` : ''}
          </tr>
        </thead>
        <tbody id="gb-main-tbody" class="${chartsOpen && !isDisc ? 'has-stat-open' : ''}">
          ${sortedStudents.map((s, idx) => {
            const dmap = s.details[a.id] || {};
            const ov = s.overview[a.key] || {};
            const isRowZero = !isDisc && !!ov.zeroed;
            return `<tr class="${isRowZero ? 'row-zeroed' : ''}">
              <td class="col-sticky">
                <div class="stu-cell-wrap">
                  <span class="stu-link" title="${esc(s.full_name)}${isRowZero ? ' · Работа обнулена' : ''}" onmouseenter="expandStuName(this)" onmouseleave="collapseStuName(this)" onclick="collapseStuName(this);openStudent(${s.id}, 'assessment')">
                    <span class="stu-num">${idx + 1}.</span>
                    <span class="stu-name">${esc(s.full_name)}</span>
                  </span>
                  ${canEdit && !isDisc ? `<button class="btn-ghost zero-btn ${isRowZero ? 'active' : ''}" title="${isRowZero ? 'Работа обнулена — нажмите, чтобы восстановить баллы' : 'Обнулить работу (засчитать 0, сохранив баллы в истории)'}" onclick="event.stopPropagation();toggleAssessmentZeroed(${s.id}, ${a.id}, ${isRowZero ? 0 : 1})">${SVG.slash}</button>` : ''}
                </div>
              </td>
              ${tasks.map(t => {
                const cd = dmap[t.key] || { task_id: t.id, value: null, status: 'ok', comment: '', llm_flag: 0 };
                const v = cd.value;
                const hasC = !!cd.comment;
                const hasP = !!cd.private_comment;
                const hasLlm = !!cd.llm_flag;
                const isCellZero = isRowZero && !!cd.zeroed;
                const isSel = (t.col_type === 'select');
                const isInp = (t.col_type === 'input');
                const isEd = canEdit && (isInp || t.col_type === 'param' || isSel);
                const vCls = isCellZero ? 'sc-val-lo' : ((t.col_type === 'param' || isSel) ? 'sc-val-mid' : valColorClass(v, t.max_score, t.col_type === 'formula'));
                const initValNum = (isCellZero && cd.pre_zero_value !== undefined && cd.pre_zero_value !== null) ? cd.pre_zero_value : v;
                const rawInit = cd.status === 'absent' ? 'Н' : (cd.status === 'excused' ? 'У' : (initValNum ?? ''));
                const llmBadge = (hasLlm && isInp)
                  ? `<span class="ai-mark" title="Следы использования LLM${isEd ? ' (клик — снять)' : ''}" ${isEd ? `onclick="event.stopPropagation();toggleCellLlmFlag(${s.id}, ${t.id}, 0)"` : ''}>${SVG.ai}</span>`
                  : '';
                const cellDispHtml = isSel
                  ? renderSelectCellHtml(v, cd.status, t.options || [])
                  : `<span class="cell-val-wrap"><span class="${vCls}">${fmtVal(v, cd.status)}</span>${llmBadge}</span>`;
                const clickAttr = isEd
                  ? (isSel
                      ? `onclick="openSelectPicker(this, ${s.id}, ${t.id}, ${a.id})" oncontextmenu="event.preventDefault();openCellCommentModal(${s.id}, ${t.id}, ${jsArg(s.full_name + ' · ' + a.title + ' · ' + t.title)}, true)"`
                      : `onclick="startInlineScore(this, ${s.id}, ${t.id}, ${jsArg(String(rawInit))})" oncontextmenu="event.preventDefault();openCellCommentModal(${s.id}, ${t.id}, ${jsArg(s.full_name + ' · ' + a.title + ' · ' + t.title)}, true)"`)
                  : ((hasC || hasLlm || isCellZero) ? `onclick="openCellCommentModal(${s.id}, ${t.id}, ${jsArg(s.full_name + ' · ' + a.title + ' · ' + t.title)}, false)"` : '');
                return `<td class="sc-cell ${isEd?'editable':''} ${isSel?'is-select-cell':''} ${hasC?'has-comment':''} ${hasP?'has-priv':''} ${hasLlm?'has-llm':''} ${isCellZero?'has-zeroed':''}"
                  data-sid="${s.id}" data-tid="${t.id}" data-aid="${a.id}" data-coltype="${t.col_type}"
                  ${(hasC || hasLlm || isCellZero || (cd.weighted_value !== null && cd.weighted_value !== undefined && cd.weight !== null && Math.abs(Number(cd.weight) - 1) > 1e-4))
                    ? `onmouseenter="showTaskCellTip(event, ${s.id}, ${t.id}, ${jsArg(t.title)}, ${t.max_score})" onmouseleave="hideHoverTip()"`
                    : ''}
                  ${clickAttr}>
                  ${isEd ? `<span class="cell-cm-btn" title="Комментарий / Статус (ПКМ)" onclick="event.stopPropagation();openCellCommentModal(${s.id}, ${t.id}, ${jsArg(s.full_name + ' · ' + a.title + ' · ' + t.title)}, true)">${SVG.msg}</span>` : ''}
                  ${(isEd && isInp && !hasLlm) ? `<span class="cell-ai-btn" title="Отметить следы LLM (Alt+I или *)" onclick="event.stopPropagation();toggleCellLlmFlag(${s.id}, ${t.id}, 1)">${SVG.aiLine}</span>` : ''}
                  ${cellDispHtml}
                </td>`;
              }).join('')}
              ${!hideTotalCol ? `<td class="sc-cell ${isRowZero?'has-zeroed':''}" ${(!isDisc && (isRowZero || typeof ov.value === 'number')) ? `onmouseenter="showTotalCellTip(event, ${s.id}, ${a.id})" onmouseleave="hideHoverTip()"` : ''}><span class="${isRowZero ? 'sc-val-lo' : 'sc-val-f'}">${fmtVal(ov.value, 'ok')}${isRowZero ? '<span class="zero-mark">⊘</span>' : ''}</span></td>` : ''}
            </tr>`;
          }).join('')}
        </tbody>
        ${!isDisc ? `<tbody id="gb-stat-tbody" style="${chartsOpen ? '' : 'display:none;'}">
          <tr class="stat-row">
            <td class="col-sticky">Средний балл</td>
            ${tasks.map(t => `<td style="text-align:center;">${(t.col_type==='param'||t.col_type==='select') ? '—' : (t.stats?.present_cnt ? t.stats.avg : '—')}</td>`).join('')}
            ${!hideTotalCol ? `<td style="text-align:center;">${st.present_cnt ? st.avg : '—'}</td>` : ''}
          </tr>
          <tr class="stat-row">
            <td class="col-sticky">Медиана</td>
            ${tasks.map(t => `<td style="text-align:center;">${(t.col_type==='param'||t.col_type==='select') ? '—' : (t.stats?.present_cnt ? t.stats.median : '—')}</td>`).join('')}
            ${!hideTotalCol ? `<td style="text-align:center;">${st.present_cnt ? st.median : '—'}</td>` : ''}
          </tr>
          ${(a.variant_stats && (a.variant_stats.options || []).length >= 2) ? (() => {
            const vs = a.variant_stats;
            const vTask = tasks.find(t => t.key === vs.task_key);
            const vPool = vTask?.options?.length ? vTask.options : vs.options;
            return vs.options.map(opt => {
              const vg = vs.groups?.[opt];
              if (!vg) return '';
              const pill = renderSelectPillHtml(opt, vPool, true);
              const cellFor = (t, field) => {
                if (t.key === vs.task_key) return `<span style="font-size:0.74rem;color:var(--sub);">${vg.count} ст.</span>`;
                if (t.col_type === 'param' || t.col_type === 'select') return '—';
                const ts = vg.tasks?.[t.key];
                return ts?.present_cnt ? ts[field] : '—';
              };
              const totAvg = vg.total?.present_cnt ? vg.total.avg : '—';
              const totMed = vg.total?.present_cnt ? vg.total.median : '—';
              return `
                <tr class="stat-row stat-row-var">
                  <td class="col-sticky"><div style="display:flex;align-items:center;justify-content:space-between;gap:6px;"><span>Среднее</span>${pill}</div></td>
                  ${tasks.map(t => `<td style="text-align:center;">${cellFor(t, 'avg')}</td>`).join('')}
                  ${!hideTotalCol ? `<td style="text-align:center;">${totAvg}</td>` : ''}
                </tr>
                <tr class="stat-row stat-row-var">
                  <td class="col-sticky"><div style="display:flex;align-items:center;justify-content:space-between;gap:6px;"><span>Медиана</span>${pill}</div></td>
                  ${tasks.map(t => `<td style="text-align:center;">${cellFor(t, 'median')}</td>`).join('')}
                  ${!hideTotalCol ? `<td style="text-align:center;">${totMed}</td>` : ''}
                </tr>`;
            }).join('');
          })() : ''}
        </tbody>` : ''}
      </table>
    </div>`}
    ${canEdit ? `<div class="kb-hint">
      <span>Навигация: <code>↑</code> <code>↓</code> <code>←</code> <code>→</code> или <code>Tab</code></span>
      <span>Сохранить в ячейке: <code>Enter</code></span>
      <span>Следы LLM: <code>Alt+I</code> или <code>*</code> после балла</span>
      <span>Комментарий: <code>Shift+Enter</code> или <code>Cmd/Ctrl+/</code></span>
      <span>Закрыть: <code>Esc</code></span>
    </div>` : ''}
  `;
}

/* ======================== VIEW 3: STUDENT PERSONAL CARD ======================== */
function openStudent(sid, fromView) {
  CUR_STUDENT_ID = sid;
  PREV_VIEW_BEFORE_STUDENT = fromView || 'overview';
  VIEW = 'student';
  transitionStage(renderStudentDetail);
}

function renderStudentDetail() {
  if (!GB) return;
  const s = GB.students.find(x => x.id === CUR_STUDENT_ID);
  if (!s) { VIEW = 'overview'; renderOverview(); return; }
  const asses = GB.assessments || [];
  const mainAssess = [...asses].reverse().find(a => a.kind === 'formula') || asses[asses.length - 1];
  const myMain = mainAssess ? s.overview[mainAssess.key]?.value : null;
  const mainMax = mainAssess ? (mainAssess.effective_max_score || mainAssess.max_score || 0) : 0;

  const backLabel = PREV_VIEW_BEFORE_STUDENT === 'assessment' ? 'К работе' : 'К общей таблице';
  const backAction = PREV_VIEW_BEFORE_STUDENT === 'assessment'
    ? "VIEW='assessment';CUR_STUDENT_ID=null;transitionStage(renderAssessmentDetail,'push')"
    : "VIEW='overview';CUR_ASSESS_ID=null;CUR_STUDENT_ID=null;transitionStage(renderOverview,'push')";

  const multiAssessments = asses.filter(a => a.kind === 'multi' && (a.tasks || []).length > 0);

  document.getElementById('stage').innerHTML = `
    <div class="crumb-bar">
      <div class="crumbs">
        <button onclick="${backAction}">${SVG.back} ${backLabel}</button>
        <div>
          <h2 class="crumb-title">${esc(s.full_name)}</h2>
          <div class="crumb-sub">${esc(GB.group.course_title)} · ${esc(s.group_label || GB.group.name)}</div>
        </div>
      </div>
    </div>

    <div class="card-panel" style="margin-bottom:16px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:14px;">
      <div>
        <div class="kpi-lbl">${esc(mainAssess?.title || 'Итоговый балл')}</div>
        <div style="display:flex;align-items:baseline;gap:8px;margin-top:4px;cursor:pointer;" ${mainAssess?.kind === 'formula' && typeof s.overview[mainAssess.key]?.unrounded === 'number' ? `onmouseenter="showFormulaCellTip(event, ${s.id}, ${mainAssess.id})" onmouseleave="hideHoverTip()" onclick="openFormulaDetailModal(${s.id}, ${mainAssess.id})"` : ''}>
          <span style="font-size:2.25rem;font-weight:750;line-height:1.1;color:var(--accent);font-variant-numeric:tabular-nums;">${myMain ?? '—'}</span>
          ${mainMax ? `<span style="font-size:1.05rem;color:var(--sub);">/ ${mainMax}</span>` : ''}
        </div>
      </div>
      ${mainAssess?.stats?.present_cnt ? `
        <div style="display:flex;gap:18px;font-size:0.84rem;color:var(--sub);">
          <div>Среднее группы: <strong style="color:var(--text);">${mainAssess.stats.avg}</strong></div>
          <div>Медиана: <strong style="color:var(--text);">${mainAssess.stats.median}</strong></div>
        </div>
      ` : ''}
    </div>

    <div class="stu-grid">
      <div class="card-panel">
        <h3><span>Сводка за семестр</span></h3>
        <div class="tbl-wrap">
          <table class="gb">
            <thead><tr><th>Работа</th><th style="text-align:center;">Балл</th><th class="mob-hide-col" style="text-align:center;">Макс.</th><th style="text-align:center;">Среднее</th><th class="mob-hide-col" style="text-align:center;">Медиана</th></tr></thead>
            <tbody>
              ${asses.map(a => {
                const cd = s.overview[a.key] || {};
                const vCls = valColorClass(cd.value, a.effective_max_score || a.max_score, a.kind === 'formula');
                const stuLlmMark = cd.llm_flag
                  ? ` <span class="ai-mark" style="cursor:default;" title="Обнаружены следы использования LLM">${SVG.ai}</span>`
                  : (cd.llm_count ? ` <span class="ai-mark" style="cursor:default;" title="Задач со следами LLM: ${cd.llm_count}">${SVG.ai}${cd.llm_count > 1 ? `<span style="font-size:0.7rem;color:var(--sub);">${cd.llm_count}</span>` : ''}</span>` : '');
                return `<tr>
                  <td><strong>${esc(a.title)}</strong></td>
                  <td style="text-align:center;" ${a.kind === 'multi' && !isDiscreteAssessment(a) && (cd.zeroed || typeof cd.value === 'number') ? `onmouseenter="showTotalCellTip(event, ${s.id}, ${a.id})" onmouseleave="hideHoverTip()"` : ((a.kind === 'formula' && typeof cd.unrounded === 'number') ? `onmouseenter="showFormulaCellTip(event, ${s.id}, ${a.id})" onmouseleave="hideHoverTip()"` : '')}><span class="cell-val-wrap"><span class="${cd.zeroed ? 'sc-val-lo' : vCls}">${fmtVal(cd.value, cd.status)}</span>${cd.zeroed ? '<span class="zero-mark" title="Работа обнулена">⊘</span>' : ''}${stuLlmMark}</span></td>
                  <td class="mob-hide-col" style="text-align:center;color:var(--sub);">${a.effective_max_score || a.max_score || '—'}</td>
                  <td style="text-align:center;color:var(--sub);">${a.stats?.present_cnt ? a.stats.avg : '—'}</td>
                  <td class="mob-hide-col" style="text-align:center;color:var(--sub);">${a.stats?.present_cnt ? a.stats.median : '—'}</td>
                </tr>`;
              }).join('')}
            </tbody>
          </table>
        </div>
      </div>

      ${multiAssessments.map(a => {
        const dmap = s.details[a.id] || {};
        const ovVal = s.overview[a.key]?.value;
        const isDisc = isDiscreteAssessment(a);
        if (isDisc) {
          return `<div class="card-panel">
            <h3>
              <span>${esc(a.title)}</span>
              <span style="font-size:0.86rem;color:var(--accent);">Итог: ${ovVal ?? '—'} / ${a.effective_max_score || a.max_score || '—'}</span>
            </h3>
            <div class="tbl-wrap">
              <table class="gb">
                <thead><tr><th style="width:95px;">Занятие</th><th style="width:105px;">Дата</th><th>Тема</th><th style="width:90px;text-align:center;">Балл</th></tr></thead>
                <tbody>
                  ${a.tasks.filter(t => t.col_type !== 'param' && t.col_type !== 'select').map(t => {
                    const cd = dmap[t.key] || {};
                    const vCls = valColorClass(cd.value, t.max_score, t.col_type === 'formula');
                    const hasMats = (t.materials || []).length > 0;
                    const canOpenStu = !!GB.can_edit || hasMats || !!(t.topic || '').trim() || !!(t.description || '').trim();
                    return `<tr>
                      <td>${canOpenStu ? `<span class="th-clickable" onclick="openTaskMaterialsModal(${a.id}, ${t.id}, 'problems')"><strong>${esc(t.title)}</strong>${hasMats ? `<span class="clip-pill">${SVG.clip}${t.materials.length}</span>` : ''}</span>` : `<strong>${esc(t.title)}</strong>`}</td>
                      <td style="color:var(--sub);white-space:nowrap;">${esc(t.date_str || '—')}</td>
                      <td style="color:var(--muted);">${esc(t.topic || '—')}</td>
                      <td style="text-align:center;"><span class="${vCls}">${fmtVal(cd.value, cd.status)}</span></td>
                    </tr>`;
                  }).join('')}
                </tbody>
              </table>
            </div>
          </div>`;
        }
        const selBadges = a.tasks.filter(t => t.col_type === 'select').map(t => {
          const val = dmap[t.key]?.value;
          if (val === null || val === undefined || val === '') return '';
          return `<span style="font-size:0.78rem;color:var(--sub);margin-left:8px;font-weight:450;">${esc(t.title)}: ${renderSelectPillHtml(val, t.options || [], true)}</span>`;
        }).join('');
        const showTotHere = !!GB.can_edit || a.show_total !== 0;
        const isZeroCard = !!s.overview[a.key]?.zeroed;
        return `<div class="card-panel">
          <h3>
            <span style="display:inline-flex;align-items:center;flex-wrap:wrap;gap:6px;">${esc(a.title)}${selBadges}${isZeroCard ? `<span class="zero-tip-row" style="margin:0;padding:1px 7px;font-size:0.75rem;">⊘ Работа обнулена</span>` : ''}</span>
            <span style="font-size:0.86rem;cursor:pointer;color:${isZeroCard ? 'var(--red)' : (showTotHere ? 'var(--accent)' : 'var(--sub)')};" ${showTotHere && (isZeroCard || typeof ovVal === 'number') ? `onmouseenter="showTotalCellTip(event, ${s.id}, ${a.id})" onmouseleave="hideHoverTip()" onclick="openTotalDetailModal(${s.id}, ${a.id})"` : ''}>${showTotHere ? ('Итог: ' + (ovVal ?? '—') + ' / ' + (a.effective_max_score || a.max_score || '—')) : 'Итог пока скрыт'}</span>
          </h3>
          <div class="tbl-wrap">
            <table class="gb">
              <thead><tr><th>Задача</th><th style="text-align:center;">Балл</th><th style="text-align:center;">Макс.</th><th style="text-align:center;">Среднее группы</th><th>Комментарий</th></tr></thead>
              <tbody>
                ${a.tasks.filter(t => t.col_type !== 'param' && t.col_type !== 'select').map(t => {
                  const cd = dmap[t.key] || {};
                  const vCls = valColorClass(cd.value, t.max_score, t.col_type === 'formula');
                  return `<tr>
                    <td>${esc(t.title)}</td>
                    <td style="text-align:center;">
                      <span class="cell-val-wrap"><span class="${cd.zeroed ? 'sc-val-lo' : vCls}">${fmtVal(cd.value, cd.status)}</span>${cd.llm_flag ? `<span class="ai-mark" style="cursor:default;" title="Обнаружены следы использования LLM">${SVG.ai}</span>` : ''}</span>
                      ${(cd.zeroed && cd.pre_zero_value !== undefined && cd.pre_zero_value !== null)
                        ? `<div style="font-size:0.72rem;color:var(--sub);">до обнул.: ${fmtTipNum(cd.pre_zero_value)}</div>`
                        : ''}
                      ${(cd.weighted_value !== null && cd.weighted_value !== undefined && cd.weight !== null && Math.abs(Number(cd.weight) - 1) > 1e-4)
                        ? `<div style="font-size:0.72rem;color:var(--accent);" title="Фактический балл с учётом веса ×${Number(cd.weight.toFixed(2))}">факт. ${esc(cd.weighted_value)} (×${Number(cd.weight.toFixed(2))})</div>`
                        : ''}
                    </td>
                    <td style="text-align:center;color:var(--sub);">${t.max_score}</td>
                    <td style="text-align:center;color:var(--sub);">${t.stats?.present_cnt ? `${t.stats.avg} (${Math.round(t.stats.solve_rate*100)}%)` : '—'}</td>
                    <td>
                      ${cd.llm_flag ? `<div class="ai-pill" style="${cd.comment ? '' : 'margin-bottom:0;'}">${SVG.ai} Обнаружены следы использования LLM</div>` : ''}
                      ${cd.comment ? `<div class="comment-pill">${renderMathText(cd.comment)}</div>` : (cd.llm_flag ? '' : '<span style="color:var(--border);">—</span>')}
                    </td>
                  </tr>`;
                }).join('')}
              </tbody>
            </table>
          </div>
        </div>`;
      }).join('')}
    </div>
  `;
}

/* ======================== SELECT COLUMN (ЦВЕТНЫЕ ПИЛЮЛИ + NOTION-ПИКЕР) ======================== */
const SELECT_COLORS = [
  'var(--blue)', 'var(--purple)', 'var(--green)', 'var(--amber)',
  'var(--accent)', 'var(--red)', 'var(--aqua)', 'var(--muted)',
];

function fmtOptDisplay(v) {
  if (v === null || v === undefined) return '';
  if (typeof v === 'number') return Number.isInteger(v) ? String(v) : String(Number(v.toFixed(2)));
  return String(v).trim();
}

function getSelectColor(val, options) {
  const s = fmtOptDisplay(val);
  const low = s.toLowerCase();
  const idx = (options || []).findIndex(o => String(o).trim().toLowerCase() === low);
  if (idx >= 0) return SELECT_COLORS[idx % SELECT_COLORS.length];
  let h = 0;
  for (let i = 0; i < low.length; i++) h = (h * 31 + low.charCodeAt(i)) >>> 0;
  return SELECT_COLORS[h % SELECT_COLORS.length];
}

function renderSelectPillHtml(val, options, small = false) {
  const txt = fmtOptDisplay(val);
  if (!txt) return '<span style="color:var(--border);">—</span>';
  const col = getSelectColor(txt, options);
  return `<span class="sel-pill ${small ? 'sel-pill-sm' : ''}" style="--pill-c:${col}">${esc(txt)}</span>`;
}

function renderSelectCellHtml(val, status, options) {
  if (status === 'absent') return '<span class="sc-val-abs">Н</span>';
  if (status === 'excused') return '<span class="sc-val-abs">У</span>';
  return renderSelectPillHtml(val, options, false);
}

let _SP_CTX = null; // { sid, tid, aid, options, curVal, hiIdx }

function closeSelectPicker() {
  _SP_CTX = null;
  const pop = document.getElementById('select-picker-pop');
  if (pop) pop.classList.remove('show');
}

function openSelectPicker(td, sid, tid, aid) {
  hideHoverTip();
  PENDING_CELL = null;
  ACTIVE_CELL = { sid, tid };
  document.querySelectorAll('td.sc-cell.active-cell').forEach(el => el.classList.remove('active-cell'));
  td.classList.add('active-cell');

  const a = (GB?.assessments || []).find(x => x.id === aid);
  const t = a?.tasks?.find(x => x.id === tid);
  if (!t) return;
  const cd = findCellData(sid, tid);
  const curVal = cd.status === 'ok' ? fmtOptDisplay(cd.value) : '';

  _SP_CTX = { sid, tid, aid, options: [...(t.options || [])], curVal, hiIdx: 0 };
  const pop = document.getElementById('select-picker-pop');
  pop.innerHTML = `
    <input type="text" class="sp-inp" id="sp-filter-inp" placeholder="Выбрать или ввести..." autocomplete="off">
    <div class="sp-list" id="sp-opt-list"></div>
    ${curVal ? `<div class="sp-clear" onclick="commitSelectValue(${sid}, ${tid}, '')">— Очистить ячейку</div>` : ''}
  `;

  const rect = td.getBoundingClientRect();
  pop.classList.add('show');
  renderSelectPickerList('');

  const popW = pop.offsetWidth || 210;
  const popH = pop.offsetHeight || 190;
  let left = rect.left;
  let top = rect.bottom + 4;
  if (left + popW > window.innerWidth - 10) left = window.innerWidth - popW - 10;
  if (top + popH > window.innerHeight - 10) top = Math.max(10, rect.top - popH - 4);
  pop.style.left = Math.max(8, left) + 'px';
  pop.style.top = top + 'px';

  const inp = document.getElementById('sp-filter-inp');
  inp.focus();
  inp.addEventListener('input', () => {
    if (!_SP_CTX) return;
    _SP_CTX.hiIdx = 0;
    renderSelectPickerList(inp.value.trim());
  });
  inp.addEventListener('keydown', (e) => {
    if (!_SP_CTX) return;
    const isCmdSlash = (e.ctrlKey || e.metaKey) && (e.code === 'Slash' || e.key === '/');
    if (e.key === 'Escape') {
      e.preventDefault();
      closeSelectPicker();
      return;
    }
    if ((e.key === 'Enter' && e.shiftKey) || isCmdSlash) {
      e.preventDefault();
      closeSelectPicker();
      openCellCommentModal(sid, tid, getCellDisplayLabel(sid, tid), true);
      return;
    }
    if (e.key === 'Tab') {
      e.preventDefault();
      closeSelectPicker();
      const nb = getNeighborCellCoords(sid, tid, e.shiftKey ? -1 : 1, 0);
      if (nb) focusTableCell(nb.sid, nb.tid);
      return;
    }
    if ((e.key === 'ArrowLeft' || e.key === 'ArrowRight') && inp.value === '') {
      e.preventDefault();
      closeSelectPicker();
      const nb = getNeighborCellCoords(sid, tid, e.key === 'ArrowLeft' ? -1 : 1, 0);
      if (nb) focusTableCell(nb.sid, nb.tid);
      return;
    }
    if ((e.key === 'ArrowUp' || e.key === 'ArrowDown') && inp.value === '') {
      e.preventDefault();
      closeSelectPicker();
      const nb = getNeighborCellCoords(sid, tid, 0, e.key === 'ArrowUp' ? -1 : 1);
      if (nb) focusTableCell(nb.sid, nb.tid);
      return;
    }
    if (e.key === 'Enter') {
      e.preventDefault();
      const firstEl = pop.querySelector('.sp-opt, .sp-add-opt');
      if (firstEl) firstEl.click();
      return;
    }
    if ((e.key === 'Backspace' || e.key === 'Delete') && inp.value === '' && _SP_CTX.curVal) {
      e.preventDefault();
      commitSelectValue(sid, tid, '');
    }
  });
}

function renderSelectPickerList(qRaw) {
  if (!_SP_CTX) return;
  const listEl = document.getElementById('sp-opt-list');
  if (!listEl) return;
  const q = (qRaw || '').trim();
  const ql = q.toLowerCase();
  const opts = _SP_CTX.options || [];
  const filtered = ql
    ? opts.filter(o => String(o).toLowerCase().includes(ql))
        .sort((a, b) => {
          const al = a.toLowerCase(), bl = b.toLowerCase();
          if (al === ql) return -1;
          if (bl === ql) return 1;
          return (al.startsWith(ql) ? 0 : 1) - (bl.startsWith(ql) ? 0 : 1);
        })
    : opts;

  let html = filtered.map((opt, idx) => {
    const isCur = _SP_CTX.curVal && _SP_CTX.curVal.toLowerCase() === String(opt).toLowerCase();
    const isHi = idx === 0 && ql.length > 0;
    return `<div class="sp-opt ${isCur ? 'cur' : ''} ${isHi ? 'hi' : ''}" data-val="${esc(opt)}" onclick="commitSelectValue(${_SP_CTX.sid}, ${_SP_CTX.tid}, this.dataset.val)">
      ${renderSelectPillHtml(opt, opts, false)}
    </div>`;
  }).join('');

  const exactExists = opts.some(o => String(o).toLowerCase() === ql);
  if (q && !exactExists) {
    html += `<div class="sp-add-opt ${!filtered.length ? 'hi' : ''}" data-val="${esc(q)}" onclick="addSelectOptionAndPick(${_SP_CTX.sid}, ${_SP_CTX.tid}, this.dataset.val)">
      + Добавить вариант «<strong>${esc(q)}</strong>»
    </div>`;
  }
  if (!html) {
    html = `<div style="font-size:0.78rem;color:var(--sub);padding:6px;">Варианты не заданы — введите новый выше или настройте колонку</div>`;
  }
  listEl.innerHTML = html;
}

async function commitSelectValue(sid, tid, val) {
  closeSelectPicker();
  const r = await fetch('/api/admin/score', {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ student_id: sid, task_id: tid, raw_input: val, return_gb: true }),
  });
  if (!r.ok) {
    const d = await r.json().catch(() => ({}));
    return showToast(d.detail || 'Ошибка сохранения');
  }
  const respD = await r.json().catch(() => ({}));
  if (respD.gradebook) {
    GB = respD.gradebook;
    rerenderKeepingScroll();
  } else {
    await reloadCurrentGradebook();
  }
  ACTIVE_CELL = { sid, tid };
  const td = document.querySelector(`td.sc-cell.editable[data-sid="${sid}"][data-tid="${tid}"]`);
  if (td) td.classList.add('active-cell');
  showToast(val ? `Выбрано: ${val}` : 'Очищено');
}

async function addSelectOptionAndPick(sid, tid, newOpt) {
  const clean = (newOpt || '').trim();
  if (!clean || !_SP_CTX) return;
  const newOpts = [...(_SP_CTX.options || []), clean];
  await fetch('/api/admin/tasks/' + tid, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ options: newOpts }),
  });
  await commitSelectValue(sid, tid, clean);
}

// Закрытие пикера при клике снаружи + стрелки после выбора варианта (когда фокус на ячейке без инпута)
document.addEventListener('mousedown', (e) => {
  if (_SP_CTX && !e.target.closest('#select-picker-pop') && !e.target.closest('td.is-select-cell')) {
    closeSelectPicker();
  }
});

document.addEventListener('keydown', (e) => {
  if (!ACTIVE_CELL || _SP_CTX) return;
  const tag = (document.activeElement?.tagName || '').toLowerCase();
  if (tag === 'input' || tag === 'textarea' || tag === 'select') return;
  if (document.querySelector('.modal-bg.show')) return;
  const td = document.querySelector(`td.sc-cell.editable.active-cell[data-sid="${ACTIVE_CELL.sid}"][data-tid="${ACTIVE_CELL.tid}"]`);
  if (!td) return;
  const isCmdSlash = (e.ctrlKey || e.metaKey) && (e.code === 'Slash' || e.key === '/');
  if (e.altKey && !e.ctrlKey && !e.metaKey && e.code === 'KeyI') {
    if ((td.dataset.coltype || 'input') === 'input') {
      e.preventDefault();
      const curLlm = findCellData(ACTIVE_CELL.sid, ACTIVE_CELL.tid).llm_flag ? 1 : 0;
      toggleCellLlmFlag(ACTIVE_CELL.sid, ACTIVE_CELL.tid, curLlm ? 0 : 1, true);
    }
  } else if ((e.key === 'Enter' && e.shiftKey) || isCmdSlash) {
    e.preventDefault();
    openCellCommentModal(ACTIVE_CELL.sid, ACTIVE_CELL.tid, getCellDisplayLabel(ACTIVE_CELL.sid, ACTIVE_CELL.tid), true);
  } else if (e.key === 'ArrowUp' || e.key === 'ArrowDown' || e.key === 'ArrowLeft' || e.key === 'ArrowRight' || e.key === 'Tab') {
    e.preventDefault();
    const dx = e.key === 'ArrowLeft' || (e.key === 'Tab' && e.shiftKey) ? -1 : (e.key === 'ArrowRight' || e.key === 'Tab' ? 1 : 0);
    const dy = e.key === 'ArrowUp' ? -1 : (e.key === 'ArrowDown' ? 1 : 0);
    const nb = getNeighborCellCoords(ACTIVE_CELL.sid, ACTIVE_CELL.tid, dx, dy);
    if (nb) focusTableCell(nb.sid, nb.tid);
  } else if (e.key === 'Enter' || e.key === ' ') {
    e.preventDefault();
    td.click();
  }
});

/* --- Редактор списка вариантов в боковой панели --- */
let DRAFT_TASK_OPTS = [];

function renderDraftOptsBox(boxId) {
  const box = document.getElementById(boxId);
  if (!box) return;
  if (!DRAFT_TASK_OPTS.length) {
    box.innerHTML = '<span style="font-size:0.78rem;color:var(--sub);">Пока нет вариантов — добавьте ниже (напр. 1, 2 или егор, максим)</span>';
    return;
  }
  box.innerHTML = DRAFT_TASK_OPTS.map((opt, idx) => {
    const col = SELECT_COLORS[idx % SELECT_COLORS.length];
    return `<span class="sel-pill" style="--pill-c:${col}">${esc(opt)}<span class="sp-x" title="Удалить" onclick="DRAFT_TASK_OPTS.splice(${idx},1);renderDraftOptsBox('${boxId}')">×</span></span>`;
  }).join('');
}

function addDraftOptsFromInput(inpId, boxId) {
  const inp = document.getElementById(inpId);
  if (!inp) return;
  const parts = inp.value.split(/[,;\n]+/).map(x => x.trim()).filter(Boolean);
  parts.forEach(p => {
    if (!DRAFT_TASK_OPTS.some(x => x.toLowerCase() === p.toLowerCase())) {
      DRAFT_TASK_OPTS.push(p.slice(0, 60));
    }
  });
  inp.value = '';
  renderDraftOptsBox(boxId);
  inp.focus();
}

function setDraftOptsPreset(list, boxId) {
  list.forEach(p => {
    if (!DRAFT_TASK_OPTS.some(x => x.toLowerCase() === p.toLowerCase())) DRAFT_TASK_OPTS.push(p);
  });
  renderDraftOptsBox(boxId);
}

function pullDraftOptsFromTable(aid, tkey, boxId) {
  (GB?.students || []).forEach(s => {
    const v = fmtOptDisplay(s.details?.[aid]?.[tkey]?.value);
    if (v && !DRAFT_TASK_OPTS.some(x => x.toLowerCase() === v.toLowerCase())) {
      DRAFT_TASK_OPTS.push(v);
    }
  });
  renderDraftOptsBox(boxId);
  showToast(`Найдено вариантов в таблице: ${DRAFT_TASK_OPTS.length}`);
}

function selectOptionsEditorHtml(prefix, aid = 0, tkey = '') {
  return `
    <div id="${prefix}-sel-wrap" class="slide-reveal">
      <div class="slide-reveal-inner">
        <div class="field">
          <label>Доступные варианты выбора</label>
          <div class="opt-chips-box" id="${prefix}-opts-box"></div>
          <div class="opt-add-row">
            <input type="text" id="${prefix}-opt-inp" placeholder="Например: егор, максим (Enter — добавить)" onkeydown="if(event.key==='Enter'){event.preventDefault();addDraftOptsFromInput('${prefix}-opt-inp','${prefix}-opts-box');}">
            <button onclick="addDraftOptsFromInput('${prefix}-opt-inp','${prefix}-opts-box')">+ Добавить</button>
          </div>
          <div class="chips">
            <span class="chip" onclick="setDraftOptsPreset(['1','2'], '${prefix}-opts-box')">+ 1, 2</span>
            <span class="chip" onclick="setDraftOptsPreset(['1','2','3','4'], '${prefix}-opts-box')">+ 1, 2, 3, 4</span>
            <span class="chip" onclick="setDraftOptsPreset(['А','Б'], '${prefix}-opts-box')">+ А, Б</span>
            ${tkey ? `<span class="chip" onclick="pullDraftOptsFromTable(${aid}, ${jsArg(tkey)}, '${prefix}-opts-box')">Подтянуть из таблицы</span>` : ''}
          </div>
        </div>
      </div>
    </div>
  `;
}

function syncTaskTypeDrawerUi(prefix) {
  const ct = document.getElementById(prefix + '-ct')?.value || 'input';
  const fw = document.getElementById(prefix + '-fw');
  const sw = document.getElementById(prefix + '-sel-wrap');
  if (fw) fw.classList.toggle('open', ct === 'formula');
  if (sw) {
    if (ct === 'select') renderDraftOptsBox(prefix + '-opts-box');
    sw.classList.toggle('open', ct === 'select');
  }
}

/* ======================== INLINE CELL EDITING & COMMENTS ======================== */
let PENDING_CELL = null; // { sid, tid, asText }
let ACTIVE_CELL = null;  // { sid, tid }

// Запоминаем целевую ячейку при mousedown до срабатывания blur на текущем инпуте
document.addEventListener('mousedown', (e) => {
  const td = e.target.closest('td.sc-cell.editable');
  if (td && !e.target.closest('.cell-cm-btn') && !e.target.closest('.cell-ai-btn') && !e.target.closest('.ai-mark') && !e.target.closest('input')) {
    PENDING_CELL = { sid: Number(td.dataset.sid), tid: Number(td.dataset.tid) };
  } else if (!e.target.closest('td.sc-cell.editable')) {
    PENDING_CELL = null;
  }
});

function focusTableCell(sid, tid) {
  const td = document.querySelector(`td.sc-cell.editable[data-sid="${sid}"][data-tid="${tid}"]`);
  if (!td) return;
  td.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  td.click();
}

function getNeighborCellCoords(sid, tid, dx, dy) {
  const rows = [...document.querySelectorAll('table.gb tbody tr')]
    .map(tr => [...tr.querySelectorAll('td.sc-cell.editable')])
    .filter(arr => arr.length > 0);
  for (let r = 0; r < rows.length; r++) {
    const c = rows[r].findIndex(td => Number(td.dataset.sid) === sid && Number(td.dataset.tid) === tid);
    if (c !== -1) {
      const nr = r + dy;
      const nc = c + dx;
      if (nr >= 0 && nr < rows.length && nc >= 0 && nc < rows[nr].length) {
        const target = rows[nr][nc];
        return { sid: Number(target.dataset.sid), tid: Number(target.dataset.tid) };
      }
      return null;
    }
  }
  return null;
}

function getCellDisplayLabel(sid, tid) {
  const s = (GB?.students || []).find(x => x.id === sid);
  const sName = s ? s.full_name : '';
  for (const a of (GB?.assessments || [])) {
    if (a.kind === 'single' && s?.overview?.[a.key]?.task_id === tid) {
      return `${sName} · ${a.title}`;
    }
    if (a.kind === 'multi') {
      const t = (a.tasks || []).find(x => x.id === tid);
      if (t) return `${sName} · ${a.title} · ${t.title}`;
    }
  }
  return sName || 'Комментарий';
}

function startInlineScore(td, sid, tid, initVal) {
  if (td.querySelector('input')) return;
  PENDING_CELL = null;
  ACTIVE_CELL = { sid, tid };
  document.querySelectorAll('td.sc-cell.active-cell').forEach(el => el.classList.remove('active-cell'));
  td.classList.add('active-cell');

  const origHtml = td.innerHTML;
  td.innerHTML = `<input class="inline-inp" type="text" value="${esc(initVal)}">`;
  const inp = td.querySelector('input');
  inp.dataset.fresh = '1';
  inp.focus();
  inp.select();
  let committed = false;

  const finish = async (save, nextStep = null) => {
    if (committed) return;
    committed = true;
    const raw = inp.value.trim();
    const changed = save && (raw !== String(initVal).trim());
    const hasLlmToggle = !!(nextStep && nextStep.type === 'toggle_llm');

    if (!changed && !hasLlmToggle) {
      td.innerHTML = origHtml;
      td.classList.remove('active-cell');
      if (nextStep && nextStep.type === 'open_comment') {
        openCellCommentModal(sid, tid, getCellDisplayLabel(sid, tid), true);
      } else if (nextStep && nextStep.type === 'stay') {
        focusTableCell(sid, tid);
      } else if (nextStep && nextStep.type === 'move') {
        focusTableCell(nextStep.sid, nextStep.tid);
      }
      return;
    }

    const reqBody = { student_id: sid, task_id: tid, return_gb: true };
    if (changed) reqBody.raw_input = raw;
    if (hasLlmToggle) reqBody.llm_flag = nextStep.nextFlag;

    const r = await fetch('/api/admin/score', {
      method: 'PATCH', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(reqBody),
    });
    if (!r.ok) {
      const d = await r.json().catch(() => ({}));
      showToast(d.detail || 'Ошибка сохранения');
      td.innerHTML = origHtml;
      return;
    }
    const respD = await r.json().catch(() => ({}));
    if (respD.gradebook) {
      GB = respD.gradebook;
      rerenderKeepingScroll();
    } else {
      await reloadCurrentGradebook();
    }
    showToast(hasLlmToggle ? (nextStep.nextFlag ? 'Отмечено: следы LLM' : 'Отметка LLM снята') : 'Сохранено');

    if (nextStep && nextStep.type === 'open_comment') {
      openCellCommentModal(sid, tid, getCellDisplayLabel(sid, tid), true);
    } else if (nextStep && (nextStep.type === 'stay' || nextStep.type === 'toggle_llm')) {
      focusTableCell(sid, tid);
    } else if (nextStep && nextStep.type === 'move') {
      focusTableCell(nextStep.sid, nextStep.tid);
    } else if (PENDING_CELL) {
      const pc = PENDING_CELL;
      PENDING_CELL = null;
      focusTableCell(pc.sid, pc.tid);
    }
  };

  inp.addEventListener('blur', () => finish(true, null));

  inp.addEventListener('keydown', (e) => {
    const isCmdSlash = (e.ctrlKey || e.metaKey) && (e.code === 'Slash' || e.key === '/');
    if (e.altKey && !e.ctrlKey && !e.metaKey && e.code === 'KeyI') {
      if ((td.dataset.coltype || 'input') === 'input') {
        e.preventDefault();
        const curLlm = findCellData(sid, tid).llm_flag ? 1 : 0;
        finish(true, { type: 'toggle_llm', nextFlag: curLlm ? 0 : 1 });
      }
      return;
    }
    if (e.key === 'Escape') {
      e.preventDefault();
      finish(false, null);
      return;
    }
    if ((e.key === 'Enter' && e.shiftKey) || isCmdSlash) {
      e.preventDefault();
      finish(true, { type: 'open_comment' });
      return;
    }
    if (e.key === 'Enter') {
      e.preventDefault();
      finish(true, { type: 'stay' });
      return;
    }
    if (e.key === 'Tab') {
      e.preventDefault();
      const nb = getNeighborCellCoords(sid, tid, e.shiftKey ? -1 : 1, 0);
      finish(true, nb ? { type: 'move', ...nb } : { type: 'stay' });
      return;
    }
    if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
      e.preventDefault();
      const nb = getNeighborCellCoords(sid, tid, 0, e.key === 'ArrowUp' ? -1 : 1);
      if (nb) finish(true, { type: 'move', ...nb });
      return;
    }
    if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
      const isFresh = inp.dataset.fresh === '1';
      const atLeft = (inp.selectionStart === 0 && inp.selectionEnd === 0);
      const atRight = (inp.selectionStart === inp.value.length && inp.selectionEnd === inp.value.length);
      if (isFresh || (e.key === 'ArrowLeft' && atLeft) || (e.key === 'ArrowRight' && atRight)) {
        e.preventDefault();
        const nb = getNeighborCellCoords(sid, tid, e.key === 'ArrowLeft' ? -1 : 1, 0);
        if (nb) finish(true, { type: 'move', ...nb });
        return;
      }
      inp.dataset.fresh = '0';
      return;
    }
    if (e.key.length === 1 || e.key === 'Backspace' || e.key === 'Delete') {
      inp.dataset.fresh = '0';
    }
  });
}

async function toggleCellLlmFlag(sid, tid, nextFlag, keepFocus = false) {
  hideHoverTip();
  const r = await fetch('/api/admin/score', {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ student_id: sid, task_id: tid, llm_flag: nextFlag ? 1 : 0, return_gb: true }),
  });
  if (!r.ok) {
    const d = await r.json().catch(() => ({}));
    return showToast(d.detail || 'Ошибка сохранения');
  }
  const respD = await r.json().catch(() => ({}));
  if (respD.gradebook) {
    GB = respD.gradebook;
    rerenderKeepingScroll();
  } else {
    await reloadCurrentGradebook();
  }
  showToast(nextFlag ? 'Отмечено: следы LLM' : 'Отметка LLM снята');
  if (keepFocus) {
    ACTIVE_CELL = { sid, tid };
    const td = document.querySelector(`td.sc-cell.editable[data-sid="${sid}"][data-tid="${tid}"]`);
    if (td) td.classList.add('active-cell');
  }
}

function findTaskMeta(tid) {
  for (const a of (GB?.assessments || [])) {
    const t = (a.tasks || []).find(x => x.id === tid);
    if (t) return t;
  }
  return null;
}

async function toggleAssessmentZeroed(sid, aid, zeroed) {
  hideHoverTip();
  const r = await fetch(`/api/admin/assessments/${aid}/zero`, {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ student_id: sid, zeroed: zeroed ? 1 : 0 }),
  });
  if (!r.ok) {
    const d = await r.json().catch(() => ({}));
    return showToast(d.detail || 'Ошибка');
  }
  const respD = await r.json().catch(() => ({}));
  if (respD.gradebook) {
    GB = respD.gradebook;
    rerenderKeepingScroll();
  } else {
    await reloadCurrentGradebook();
  }
  showToast(zeroed ? 'Работа обнулена (баллы сохранены в истории)' : 'Баллы работы восстановлены');
}

function showTaskCellTip(ev, sid, tid, title, maxScore) {
  const cd = findCellData(sid, tid);
  const parts = [];
  if (cd.zeroed) {
    parts.push(`<div class="zero-tip-row">⊘ Работа обнулена (в расчёте учитывается как 0)</div>`);
    if (cd.pre_zero_value !== undefined && cd.pre_zero_value !== null) {
      const wTxt = (cd.pre_zero_weighted !== undefined && cd.pre_zero_weighted !== null && cd.pre_zero_weight !== null && Math.abs(Number(cd.pre_zero_weight) - 1) > 1e-4)
        ? ` · вес <code>×${fmtTipNum(cd.pre_zero_weight, 2)}</code> → факт. <strong>${fmtTipNum(cd.pre_zero_weighted)}</strong>`
        : '';
      parts.push(`<div style="margin-bottom:${(cd.llm_flag || cd.comment) ? '6px' : '0'};font-size:0.81rem;">Балл до обнуления: <strong style="color:var(--amber);">${fmtTipNum(cd.pre_zero_value)}</strong>${maxScore ? '/' + fmtTipNum(maxScore) : ''}${wTxt}</div>`);
    }
  }
  if (cd.llm_flag) {
    parts.push(`<div class="ai-tip-row">${SVG.ai} <span>Обнаружены следы использования LLM</span></div>`);
  }
  if (cd.weighted_value !== null && cd.weighted_value !== undefined && cd.weight !== null && Math.abs(Number(cd.weight) - 1) > 1e-4) {
    parts.push(
      `<div style="display:flex;justify-content:space-between;gap:14px;align-items:baseline;margin-bottom:${cd.comment ? '6px' : '0'};">` +
      `<span>Балл: <strong>${esc(cd.value)}</strong>${maxScore ? '/' + esc(maxScore) : ''} · вес <code>×${Number(cd.weight.toFixed(2))}</code></span>` +
      `<span>Факт: <strong style="color:var(--accent);font-size:0.95rem;">${esc(cd.weighted_value)}</strong></span>` +
      `</div>`
    );
  }
  if (cd.comment) {
    parts.push(`<div style="${parts.length ? 'padding-top:6px;border-top:1px solid var(--border);' : ''}">${renderMathText(cd.comment)}</div>`);
  }
  if (!parts.length) return;
  const tip = document.getElementById('hover-tip');
  tip.innerHTML = `<div class="ht-head">${esc(title)}</div>${parts.join('')}`;
  placeHoverTip(ev);
}

function showHoverTip(ev, title, commentText) {
  const tip = document.getElementById('hover-tip');
  tip.innerHTML = `<div class="ht-head">${esc(title)}</div><div>${renderMathText(commentText)}</div>`;
  placeHoverTip(ev);
}

function placeHoverTip(ev) {
  const tip = document.getElementById('hover-tip');
  tip.style.display = 'block';
  const tw = tip.offsetWidth || 340;
  const th = tip.offsetHeight || 160;
  let x = ev.clientX + 14;
  let y = ev.clientY + 14;
  if (x + tw > window.innerWidth - 12) x = ev.clientX - tw - 14;
  if (y + th > window.innerHeight - 12) y = window.innerHeight - th - 12;
  tip.style.left = Math.max(10, x) + 'px';
  tip.style.top = Math.max(10, y) + 'px';
}

function fmtTipNum(n, dec = 2) {
  if (n === null || n === undefined || isNaN(n)) return '—';
  const v = Number(Number(n).toFixed(dec)) || 0;
  return String(v);
}

function fmtTipSigned(n, dec = 2) {
  if (n === null || n === undefined || isNaN(n)) return '0';
  const v = Number(Number(n).toFixed(dec)) || 0;
  return v > 0 ? ('+' + v) : String(v);
}

function buildTotalDetailsTipData(s, a) {
  const ov = s?.overview?.[a.key] || {};
  const finalVal = ov.value;
  if (typeof finalVal !== 'number' || isNaN(finalVal)) return null;
  const dmap = s.details?.[a.id] || {};
  const inputTasks = (a.tasks || []).filter(t => t.col_type === 'input');
  if (!inputTasks.length) return null;

  let rawSum = 0, rawMax = 0, weightedSum = 0, hasWeights = false;
  const rows = [];
  for (const t of inputTasks) {
    const cd = dmap[t.key] || {};
    const ms = Number(t.max_score || 0);
    rawMax += ms;
    const v = (typeof cd.value === 'number' && !isNaN(cd.value)) ? cd.value : 0;
    rawSum += v;
    if (cd.weight !== null && cd.weight !== undefined && !isNaN(Number(cd.weight))) {
      hasWeights = true;
      const w = Number(cd.weight);
      const wv = (cd.weighted_value !== null && cd.weighted_value !== undefined) ? Number(cd.weighted_value) : (v * w);
      weightedSum += wv;
      rows.push({ title: t.title, val: v, max: ms, weight: w, weightedVal: wv });
    } else {
      weightedSum += v;
      rows.push({ title: t.title, val: v, max: ms, weight: 1, weightedVal: v });
    }
  }

  const effMax = Number(a.effective_max_score || a.max_score || 0);
  const scaleMax = effMax > 0 ? effMax : rawMax;
  const baseWeight = (rawMax > 0 && scaleMax > 0) ? (scaleMax / rawMax) : 1;
  const normSum = rawSum * baseWeight;

  let topTask = null, maxAbsDelta = 0;
  for (const r of rows) {
    r.delta = r.weightedVal - r.val * baseWeight;
    if (r.val > 0 && Math.abs(r.delta) > maxAbsDelta + 1e-6) {
      maxAbsDelta = Math.abs(r.delta);
      topTask = r;
    }
  }
  return { finalVal, effMax: scaleMax, rawSum, rawMax, baseWeight, normSum, weightedSum, hasWeights, topTask, rows };
}

function showTotalCellTip(ev, sid, aid) {
  const s = (GB?.students || []).find(x => x.id === sid);
  const a = (GB?.assessments || []).find(x => x.id === aid);
  if (!s || !a) return;
  const ov = s.overview?.[a.key] || {};
  if (ov.zeroed) {
    const rawMax = (a.tasks || []).filter(t => t.col_type === 'input').reduce((acc, t) => acc + Number(t.max_score || 0), 0);
    const effMax = Number(a.effective_max_score || a.max_score || 0) || rawMax;
    const zRows = [];
    if (typeof ov.pre_zero_raw_sum === 'number') {
      zRows.push(`<span>Сумма баллов до обнуления:</span><strong>${fmtTipNum(ov.pre_zero_raw_sum)} / ${fmtTipNum(rawMax)}</strong>`);
    }
    if (typeof ov.pre_zero_total === 'number') {
      zRows.push(`<span>Итог до обнуления:</span><strong style="color:var(--amber);">${fmtTipNum(ov.pre_zero_total)}${effMax ? ' / ' + fmtTipNum(effMax) : ''}</strong>`);
    }
    zRows.push(`<span>Текущий итог:</span><strong style="color:var(--red);">0${effMax ? ' / ' + fmtTipNum(effMax) : ''}</strong>`);
    const tip = document.getElementById('hover-tip');
    tip.innerHTML = `<div class="ht-head">${esc(a.title)} · Работа обнулена</div><div class="zero-tip-row">⊘ В зачёт и среднее по группе идёт 0</div><div class="tot-tip-grid">${zRows.join('')}</div>`;
    placeHoverTip(ev);
    return;
  }
  const d = buildTotalDetailsTipData(s, a);
  if (!d) return;

  const gridRows = [`<span>Сумма баллов:</span><strong>${fmtTipNum(d.rawSum)} / ${fmtTipNum(d.rawMax)}</strong>`];
  if (d.hasWeights || Math.abs(d.baseWeight - 1) > 1e-4) {
    const bwStr = Math.abs(d.baseWeight - 1) > 1e-4 ? ` <span style="font-weight:400;font-size:0.75rem;">(×${fmtTipNum(d.baseWeight, 3)})</span>` : '';
    gridRows.push(`<span>Норм. сумма (без весов):</span><strong>${fmtTipNum(d.normSum)} / ${fmtTipNum(d.effMax)}${bwStr}</strong>`);
  }

  if (d.hasWeights) {
    const diffNorm = d.weightedSum - d.normSum;
    const diffClr = diffNorm > 0.005 ? 'var(--green)' : (diffNorm < -0.005 ? 'var(--red)' : 'var(--sub)');
    const diffBadge = `<span style="color:${diffClr};font-size:0.76rem;font-weight:550;">(${fmtTipSigned(diffNorm)})</span>`;
    const sameExact = Math.abs(d.finalVal - d.weightedSum) <= 0.005;
    const onlyRounding = !sameExact && Math.abs(d.finalVal - d.weightedSum) <= 0.11;

    if (sameExact) {
      gridRows.push(`<span>Взвешенный итог:</span><strong style="color:var(--accent);">${fmtTipNum(d.finalVal)} / ${fmtTipNum(d.effMax)} ${diffBadge}</strong>`);
    } else {
      gridRows.push(`<span>Взвешенная сумма:</span><strong>${fmtTipNum(d.weightedSum)} ${diffBadge}</strong>`);
      const finLbl = onlyRounding ? 'Итог (с округл.):' : 'Итог (порог / коэф.):';
      gridRows.push(`<span>${finLbl}</span><strong style="color:var(--accent);">${fmtTipNum(d.finalVal)} / ${fmtTipNum(d.effMax)}</strong>`);
    }
  } else if (Math.abs(d.baseWeight - 1) > 1e-4 || Math.abs(d.finalVal - d.normSum) > 0.01) {
    gridRows.push(`<span>Итог:</span><strong style="color:var(--accent);">${fmtTipNum(d.finalVal)} / ${fmtTipNum(d.effMax)}</strong>`);
  }

  let impHtml = '';
  if (d.hasWeights) {
    const nonZero = d.rows.filter(r => r.val > 0 && Math.abs(r.delta) > 0.004)
      .sort((x, y) => Math.abs(y.delta) - Math.abs(x.delta));
    if (d.topTask && Math.abs(d.topTask.delta) > 0.004) {
      const dc = d.topTask.delta >= 0 ? 'var(--green)' : 'var(--red)';
      impHtml += `<div class="tot-tip-imp">
        <div>Больше всего повлияла: <strong>${esc(d.topTask.title)}</strong></div>
        <div style="color:var(--sub);font-size:0.77rem;margin-top:2px;">
          балл ${fmtTipNum(d.topTask.val)} · вес <code>×${fmtTipNum(d.topTask.weight, 3)}</code> вместо <code>×${fmtTipNum(d.baseWeight, 3)}</code> → <strong style="color:${dc};">${fmtTipSigned(d.topTask.delta)}</strong>
        </div>
        ${nonZero.length > 1 ? `<div class="tot-tip-chips">${nonZero.map(r => `<span>${esc(r.title)}: <span style="color:${r.delta >= 0 ? 'var(--green)' : 'var(--red)'};">${fmtTipSigned(r.delta)}</span></span>`).join('')}</div>` : ''}
      </div>`;
    } else if (d.rawSum > 0) {
      impHtml += `<div class="tot-tip-imp" style="color:var(--sub);">Веса решённых задач совпали с базовой нормой (×${fmtTipNum(d.baseWeight, 3)}).</div>`;
    }
  }

  const tip = document.getElementById('hover-tip');
  tip.innerHTML = `<div class="ht-head">${esc(a.title)} · Детализация итога</div><div class="tot-tip-grid">${gridRows.join('')}</div>${impHtml}`;
  placeHoverTip(ev);
}

function showFormulaCellTip(ev, sid, aid) {
  const s = (GB?.students || []).find(x => x.id === sid);
  const a = (GB?.assessments || []).find(x => x.id === aid);
  if (!s || !a) return;
  const cd = s.overview?.[a.key] || {};
  const val = cd.value;
  const unr = cd.unrounded;
  if (typeof val !== 'number' || typeof unr !== 'number' || isNaN(unr)) return;

  const effMax = Number(a.effective_max_score || a.max_score || 0);
  const rk = cd.round_kind || 'round_py';
  const intVal = Math.round(val);
  const nextInt = intVal + 1;

  let unrNote = '';
  if (cd.capped && effMax > 0) {
    unrNote = ` <span style="font-weight:400;color:var(--sub);font-size:0.75rem;">(ограничено макс. ${fmtTipNum(effMax)})</span>`;
  } else if (unr < val - 1e-4) {
    unrNote = ` <span style="font-weight:400;color:var(--green);font-size:0.75rem;">(округлено ↑)</span>`;
  } else if (unr > val + 1e-4) {
    unrNote = ` <span style="font-weight:400;color:var(--sub);font-size:0.75rem;">(округлено ↓)</span>`;
  }

  const gridRows = [
    `<span>Точное значение:</span><strong>${fmtTipNum(unr, 3)}${unrNote}</strong>`,
    `<span>Итог (округлённый):</span><strong style="color:var(--accent);">${fmtTipNum(val)}${effMax > 0 ? ' / ' + fmtTipNum(effMax) : ''}</strong>`,
  ];

  let nextHtml = '';
  if ((effMax <= 0 || intVal < effMax) && rk !== 'custom') {
    let thresh = intVal + 0.5;
    let strict = false;
    if (rk === 'round_py') {
      thresh = intVal + 0.5;
      strict = (Math.abs(intVal % 2) === 0); // В Python round(8.5) == 8 (чётное) -> нужно >8.5 для 9
    } else if (rk === 'ceil') {
      thresh = intVal;
      strict = true;
    } else if (rk === 'floor') {
      thresh = nextInt;
      strict = false;
    }
    const need = Math.max(0, thresh - unr);
    const needStr = need < 1e-4
      ? (strict ? `нужно &gt;0 (ровно на пороге ${fmtTipNum(thresh, 2)})` : '0')
      : `не хватает ${strict ? '&gt;' : ''}${fmtTipNum(need, 3)}`;
    const threshLbl = `${strict ? '&gt;' : ''}${fmtTipNum(thresh, 2)}`;
    nextHtml = `<div class="tot-tip-imp">
      <div>До <strong>${nextInt}</strong> <span style="color:var(--sub);">(порог ${threshLbl})</span>: <strong style="color:var(--amber);">${needStr}</strong></div>
    </div>`;
  }

  const tip = document.getElementById('hover-tip');
  tip.innerHTML = `<div class="ht-head">${esc(a.title)} · Детализация округления</div><div class="tot-tip-grid">${gridRows.join('')}</div>${nextHtml}`;
  placeHoverTip(ev);
}

function hideHoverTip() { document.getElementById('hover-tip').style.display = 'none'; }

function findCellData(sid, tid) {
  const s = (GB?.students || []).find(x => x.id === sid);
  if (!s) return {};
  for (const a of (GB?.assessments || [])) {
    if (a.kind === 'single' && s.overview[a.key]?.task_id === tid) return s.overview[a.key];
    if (a.kind === 'multi') {
      const dm = s.details[a.id] || {};
      for (const k of Object.keys(dm)) {
        if (dm[k].task_id === tid) return dm[k];
      }
    }
  }
  return {};
}

function openCellCommentModal(sid, tid, title, editable) {
  hideHoverTip();
  ACTIVE_CELL = { sid, tid };
  const cd = findCellData(sid, tid);
  const tMeta = findTaskMeta(tid);
  const canLlmFlag = !tMeta || tMeta.col_type === 'input';
  document.getElementById('cm-title').textContent = title;
  if (!editable) {
    document.getElementById('cm-body').innerHTML = `
      ${cd.zeroed ? `<div class="zero-tip-row">⊘ Работа обнулена (балл до обнуления: ${cd.pre_zero_value !== undefined && cd.pre_zero_value !== null ? fmtTipNum(cd.pre_zero_value) : '—'})</div>` : ''}
      <div style="margin-bottom:10px;font-size:0.9rem;display:flex;align-items:center;gap:10px;flex-wrap:wrap;">
        <span>Балл: <strong>${fmtVal(cd.value, cd.status)}</strong>${tMeta?.max_score ? ' / ' + fmtTipNum(tMeta.max_score) : ''}</span>
        ${(cd.weighted_value !== null && cd.weighted_value !== undefined && cd.weight !== null && Math.abs(Number(cd.weight) - 1) > 1e-4) ? `<span style="font-size:0.82rem;color:var(--accent);">вес ×${fmtTipNum(cd.weight, 2)} → факт. <strong>${fmtTipNum(cd.weighted_value)}</strong></span>` : ''}
        ${cd.llm_flag ? `<span class="ai-pill" style="margin-bottom:0;">${SVG.ai} Обнаружены следы использования LLM</span>` : ''}
      </div>
      <div class="comment-pill">${renderMathText(cd.comment || 'Комментария нет')}</div>
      <div class="modal-foot"><span></span><button class="btn-active" onclick="closeModal('comment-modal-bg')">Закрыть</button></div>
    `;
  } else {
    const cmInitVal = (cd.zeroed && cd.pre_zero_value !== undefined && cd.pre_zero_value !== null) ? cd.pre_zero_value : cd.value;
    document.getElementById('cm-body').innerHTML = `
      ${cd.zeroed ? `<div class="zero-tip-row">⊘ Работа обнулена — в таблицу идёт 0 (восстанавливается кнопкой ⊘ у фамилии)</div>` : ''}
      <div class="field-row">
        <div class="field"><label>Балл (пусто = нет оценки)</label><input type="text" id="cm-val" value="${esc(cmInitVal ?? '')}"></div>
        <div class="field"><label>Статус</label>
          <select id="cm-st">
            <option value="ok" ${(cd.status||'ok')==='ok'?'selected':''}>Обычный</option>
            <option value="absent" ${cd.status==='absent'?'selected':''}>Не явился (Н)</option>
            <option value="excused" ${cd.status==='excused'?'selected':''}>Уважительная (У)</option>
          </select>
        </div>
      </div>
      ${canLlmFlag ? `
        <div class="field">
          <label class="ai-flag-toggle ${cd.llm_flag ? 'checked' : ''}" id="cm-llm-lbl">
            <input type="checkbox" id="cm-llm" ${cd.llm_flag ? 'checked' : ''} style="width:auto;" onchange="document.getElementById('cm-llm-lbl').classList.toggle('checked', this.checked)">
            ${SVG.ai}
            <span>Обнаружены следы использования LLM</span>
          </label>
        </div>
      ` : ''}
      <div class="field">
        <label>Публичный комментарий студенту (<code>*курсив*</code>, <code>**жирный**</code>, <code>==выделение==</code>, LaTeX <code>$...$</code> · Cmd/Ctrl+Enter)</label>
        <textarea id="cm-pub" rows="3" oninput="document.getElementById('cm-prev').innerHTML=renderMathText(this.value)" onkeydown="if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();saveCellComment(${sid},${tid});}">${esc(cd.comment || '')}</textarea>
        <div class="preview-box" id="cm-prev">${renderMathText(cd.comment || '') || '<span style="color:var(--sub);">Предпросмотр LaTeX</span>'}</div>
      </div>
      <div class="field">
        <label>Приватная заметка (видна только вам)</label>
        <textarea id="cm-priv" rows="2" onkeydown="if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();saveCellComment(${sid},${tid});}">${esc(cd.private_comment || '')}</textarea>
      </div>
      <div class="modal-foot">
        <button onclick="closeModal('comment-modal-bg');focusTableCell(${sid},${tid})">Отмена</button>
        <button class="btn-active" onclick="saveCellComment(${sid}, ${tid})">Сохранить</button>
      </div>
    `;
    setTimeout(() => { const el = document.getElementById('cm-pub'); if (el) el.focus(); }, 30);
  }
  document.getElementById('comment-modal-bg').classList.add('show');
}

async function saveCellComment(sid, tid) {
  const valRaw = document.getElementById('cm-val').value.trim();
  const llmEl = document.getElementById('cm-llm');
  const payload = {
    student_id: sid, task_id: tid,
    value: valRaw === '' ? null : valRaw,
    status: document.getElementById('cm-st').value,
    comment: document.getElementById('cm-pub').value,
    private_comment: document.getElementById('cm-priv').value,
    ...(llmEl ? { llm_flag: llmEl.checked ? 1 : 0 } : {}),
  };
  const r = await fetch('/api/admin/score', { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  closeModal('comment-modal-bg');
  await reloadCurrentGradebook();
  showToast('Балл и комментарий сохранены');
  focusTableCell(sid, tid);
}

/* ======================== ADMIN HUB & NOTION-STYLE MODALS ======================== */
let COURSE_TEMPLATES = [];
async function loadCourseTemplates() {
  try {
    const r = await fetch('/api/admin/course_templates');
    if (r.ok) COURSE_TEMPLATES = (await r.json()).templates || [];
  } catch {}
}

function buildCourseTemplateSelectHtml(excludeCourseId = 0) {
  let html = '<option value="">— Пустой курс (с чистого листа) —</option>';
  if (COURSE_TEMPLATES.length) {
    html += '<optgroup label="Сохранённые общие шаблоны">' +
      COURSE_TEMPLATES.map(t => `<option value="tpl:${t.id}">${esc(t.name)} (${t.assessments_count} разд., ${t.tasks_count} кол.)</option>`).join('') +
      '</optgroup>';
  }
  const copyable = COURSES.filter(c => c.id !== excludeCourseId && c.has_custom_structure);
  if (copyable.length) {
    html += '<optgroup label="Скопировать структуру существующего курса">' +
      copyable.map(c => `<option value="course:${c.id}">${esc(c.title)}${c.groups?.length ? ' (' + esc(c.groups.map(g=>g.name).join(', ')) + ')' : ''} · ${c.assessments_count} разд.</option>`).join('') +
      '</optgroup>';
  }
  return html;
}

function renderAdminHub() {
  document.getElementById('stage').innerHTML = `
    <div class="crumb-bar">
      <div>
        <h2 class="crumb-title">Курсы и учебные группы</h2>
        <div class="crumb-sub">Создавайте курсы и группы, сохраняйте общие шаблоны с КР, формулами и семинарами для быстрого запуска новых групп.</div>
      </div>
      <div class="bar-actions">
        <button onclick="openCourseTemplatesModal()">${SVG.copy} Шаблоны курсов</button>
        <button class="btn-active" onclick="openNewCourseModal()">${SVG.plus} Новый курс</button>
      </div>
    </div>

    ${COURSES.map(c => `
      <div class="course-card">
        <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;">
          <div>
            <strong style="font-size:1.05rem;">${esc(c.title)}</strong>
            ${c.subtitle ? `<span style="color:var(--sub);font-size:0.84rem;margin-left:8px;">${esc(c.subtitle)}</span>` : ''}
          </div>
          <div style="display:flex;gap:7px;flex-wrap:wrap;">
            <button onclick="openNewGroupModal(${c.id}, ${jsArg(c.title)})">${SVG.plus} Группа</button>
            <button onclick="saveCourseAsTemplatePrompt(${c.id}, ${jsArg(c.title)})" title="Сохранить все КР, формулы, семинары и def-функции в общий шаблон по всем курсам">${SVG.copy} В шаблон</button>
            <button class="btn-red" onclick="deleteCourse(${c.id}, ${jsArg(c.title)})">Удалить курс</button>
          </div>
        </div>
        <div class="grp-grid">
          ${(c.groups || []).map(g => `
            <div class="grp-tile">
              <div style="display:flex;justify-content:space-between;align-items:center;">
                <strong>${esc(g.name)}</strong>
                <span style="font-size:0.78rem;color:var(--sub);">${g.student_count} студ.</span>
              </div>
              <div style="font-size:0.8rem;color:var(--sub);display:flex;align-items:center;gap:6px;">
                Кодовое слово: <span class="code-pill">${esc(g.passcode)}</span>
              </div>
              ${g.obsidian_base_path ? `<div style="font-size:0.75rem;color:var(--sub);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${esc(g.obsidian_base_path)}">Obsidian: <code>${esc(g.obsidian_base_path)}</code>${g.obsidian_auto_push ? ' (автосинк)' : ''}</div>` : ''}
              <div style="display:flex;gap:6px;margin-top:4px;">
                <button class="btn-active" style="flex:1;justify-content:center;" onclick="openGroup(${g.id})">Открыть ведомость</button>
                <button onclick="saveCourseAsTemplatePrompt(${c.id}, ${jsArg(c.title + ' · ' + g.name)})" title="Сохранить структуру в общий шаблон">${SVG.copy}</button>
                <button onclick="openEditGroupModal(${g.id}, ${jsArg(g.name)}, ${jsArg(g.passcode)}, ${jsArg(g.obsidian_base_path||'')}, ${g.obsidian_auto_push?1:0})" title="Изменить группу / привязку .base">${SVG.gear}</button>
              </div>
            </div>
          `).join('') || '<div style="font-size:0.84rem;color:var(--sub);">В этом курсе пока нет групп — нажмите «+ Группа».</div>'}
        </div>
      </div>
    `).join('') || '<div class="card-panel">Пока нет ни одного курса. Нажмите «+ Новый курс», чтобы начать.</div>'}
  `;
}

async function saveCourseAsTemplatePrompt(courseId, defaultLabel) {
  const name = (prompt('Название общего шаблона (будет доступен при создании любых групп и курсов):', defaultLabel) || '').trim();
  if (!name) return;
  const r = await fetch('/api/admin/course_templates', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ course_id: courseId, name }),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка сохранения'); }
  const d = await r.json();
  await loadCourseTemplates();
  showToast(`Шаблон «${name}» сохранён (${d.assessments_count} разд.)`);
}

async function openCourseTemplatesModal() {
  await loadCourseTemplates();
  document.getElementById('am-title').textContent = 'Общие шаблоны курсов и групп';
  document.getElementById('am-body').innerHTML = `
    <div style="font-size:0.84rem;color:var(--sub);margin-bottom:12px;">
      Шаблон хранит полный набор разделов (КР с формулами/вариантами/скатом, семинары и их количество, Итог и def-функции). Вы можете выбрать шаблон при создании нового курса или группы.
    </div>
    ${COURSE_TEMPLATES.length ? COURSE_TEMPLATES.map(t => `
      <div class="grp-tile" style="margin-bottom:8px;">
        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
          <div>
            <strong>${esc(t.name)}</strong>
            <div style="font-size:0.78rem;color:var(--sub);margin-top:2px;">
              Разделы: ${esc((t.assessments || []).map(a => a.title).join(', ') || '—')}
            </div>
          </div>
          <button class="btn-red" onclick="deleteCourseTemplate(${t.id})" title="Удалить шаблон">${SVG.trash}</button>
        </div>
      </div>
    `).join('') : '<div style="font-size:0.84rem;color:var(--sub);padding:12px 0;">Пока нет сохранённых общих шаблонов. Нажмите значок копирования на карточке любого курса или группы.</div>'}
    <div class="modal-foot"><span></span><button class="btn-active" onclick="closeModal('admin-modal-bg')">Закрыть</button></div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function deleteCourseTemplate(tid) {
  if (!confirm('Удалить этот общий шаблон?')) return;
  await fetch('/api/admin/course_templates/' + tid, { method: 'DELETE' });
  await openCourseTemplatesModal();
  showToast('Шаблон удалён');
}

async function openNewCourseModal() {
  await loadCourseTemplates();
  const tplOpts = buildCourseTemplateSelectHtml(0);
  document.getElementById('am-title').textContent = 'Новый курс';
  document.getElementById('am-body').innerHTML = `
    <div class="field"><label>Название курса</label><input type="text" id="nc-t" placeholder="Например: Дискретная математика"></div>
    <div class="field"><label>Семестр / описание (необяз.)</label><input type="text" id="nc-s" placeholder="Весна 2027 · 2 курс"></div>
    <div class="field">
      <label>Создать на основе общего шаблона (КР, формулы, семинары)</label>
      <select id="nc-tpl">${tplOpts}</select>
    </div>
    <div class="modal-foot"><button onclick="closeModal('admin-modal-bg')">Отмена</button><button class="btn-active" onclick="createCourse()">Создать</button></div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function createCourse() {
  const title = document.getElementById('nc-t').value.trim();
  const subtitle = document.getElementById('nc-s').value.trim();
  const tplVal = document.getElementById('nc-tpl')?.value || '';
  if (!title) return alert('Введите название курса');
  const payload = { title, subtitle };
  if (tplVal.startsWith('tpl:')) payload.template_id = Number(tplVal.slice(4));
  else if (tplVal.startsWith('course:')) payload.source_course_id = Number(tplVal.slice(7));
  await fetch('/api/admin/courses', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  closeModal('admin-modal-bg');
  await loadAdminCourses();
  renderAdminHub();
  renderHeader();
  if (tplVal) showToast('Курс создан по шаблону');
}

async function deleteCourse(cid, title) {
  if (!confirm(`Удалить курс «${title}» со всеми группами и оценками?`)) return;
  await fetch('/api/admin/courses/' + cid, { method: 'DELETE' });
  await loadAdminCourses();
  renderAdminHub();
  renderHeader();
}

function genPasscode() {
  const words = ['euler','nash','gauss','graph','comb','prime','bayes','ring','field','group','axiom','lemma','proof','hyper'];
  return words[Math.floor(Math.random()*words.length)] + '-' + (100 + Math.floor(Math.random()*899));
}

async function loadObsidianBases() {
  try {
    const r = await fetch('/api/admin/obsidian/bases');
    if (r.ok) OBS_BASES = (await r.json()).bases || [];
  } catch {}
}

function baseSelectOptions(selectedPath) {
  const opts = ['<option value="">— Не привязывать к Obsidian —</option>'];
  OBS_BASES.forEach(b => {
    const vinfo = (b.views || []).length ? ` (${b.views.join(', ')})` : '';
    opts.push(`<option value="${esc(b.path)}" ${b.path === selectedPath ? 'selected' : ''}>${esc(b.path)}${esc(vinfo)}</option>`);
  });
  if (selectedPath && !OBS_BASES.some(b => b.path === selectedPath)) {
    opts.push(`<option value="${esc(selectedPath)}" selected>${esc(selectedPath)}</option>`);
  }
  return opts.join('');
}

async function openNewGroupModal(cid, cTitle) {
  await Promise.all([loadObsidianBases(), loadCourseTemplates()]);
  const curCourse = COURSES.find(c => c.id === cid);
  const tplOpts = buildCourseTemplateSelectHtml(cid);
  const hasStruct = !!(curCourse && curCourse.has_custom_structure);
  document.getElementById('am-title').textContent = `Новая группа · ${cTitle}`;
  document.getElementById('am-body').innerHTML = `
    <div class="field"><label>Название группы</label><input type="text" id="ng-n" placeholder="Например: Б05-424"></div>
    <div class="field">
      <label>Кодовое слово для входа студентов (уникальное среди всех курсов)</label>
      <div style="display:flex;gap:7px;">
        <input type="text" id="ng-c" value="${genPasscode()}">
        <button onclick="document.getElementById('ng-c').value=genPasscode()">Сгенерировать</button>
      </div>
    </div>
    <div class="field">
      <label>Разметить работы курса по общему шаблону (КР, формулы, семинары)</label>
      <select id="ng-tpl" onchange="const w=document.getElementById('ng-tpl-warn');if(w)w.style.display=(this.value&&${hasStruct})?'block':'none';">${tplOpts}</select>
      <div id="ng-tpl-warn" style="display:none;font-size:0.77rem;color:var(--amber);margin-top:4px;">
        В курсе «${esc(cTitle)}» уже есть работы — шаблон обновит формулы и добавит недостающие колонки (оценки не пропадут).
      </div>
    </div>
    <div class="field">
      <label>Привязать к Obsidian .base в vault_science (сразу подтянет студентов, разделы и баллы)</label>
      <select id="ng-base">${baseSelectOptions('')}</select>
    </div>
    <div class="field">
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="ng-auto" checked style="width:auto;"> Автоматически выгружать изменённые числа и группы обратно в Obsidian (без формул)
      </label>
    </div>
    <div class="modal-foot"><button onclick="closeModal('admin-modal-bg')">Отмена</button><button class="btn-active" onclick="createGroup(${cid})">Создать</button></div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function createGroup(cid) {
  const name = document.getElementById('ng-n').value.trim();
  const passcode = document.getElementById('ng-c').value.trim();
  const obsidian_base_path = document.getElementById('ng-base').value;
  const obsidian_auto_push = document.getElementById('ng-auto').checked ? 1 : 0;
  const tplVal = document.getElementById('ng-tpl')?.value || '';
  const payload = { course_id: cid, name, passcode, obsidian_base_path, obsidian_auto_push };
  if (tplVal.startsWith('tpl:')) payload.template_id = Number(tplVal.slice(4));
  else if (tplVal.startsWith('course:')) payload.source_course_id = Number(tplVal.slice(7));
  const r = await fetch('/api/admin/groups', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(payload),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  const d = await r.json();
  closeModal('admin-modal-bg');
  await loadAdminCourses();
  renderAdminHub();
  renderHeader();
  if (d.pull_stats && !d.pull_stats.error) {
    showToast(`Загружено из Obsidian: студентов +${d.pull_stats.students_added}, работ +${d.pull_stats.assessments_created}, баллов: ${d.pull_stats.scores_synced}`);
  } else if (d.pull_stats && d.pull_stats.error) {
    alert('Группа создана, но импорт .base выдал ошибку: ' + d.pull_stats.error);
  }
}

async function openEditGroupModal(gid, name, passcode, basePath = '', autoPush = 0) {
  await loadObsidianBases();
  document.getElementById('am-title').textContent = `Настройки группы · ${name}`;
  document.getElementById('am-body').innerHTML = `
    <div class="field"><label>Название группы</label><input type="text" id="eg-n" value="${esc(name)}"></div>
    <div class="field"><label>Кодовое слово</label><input type="text" id="eg-c" value="${esc(passcode)}"></div>
    <div class="field">
      <label>Путь к .base в vault_science</label>
      <select id="eg-base">${baseSelectOptions(basePath)}</select>
    </div>
    <div class="field">
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="eg-auto" ${autoPush ? 'checked' : ''} style="width:auto;"> Автоматически выгружать изменённые числа и группы обратно в Obsidian (без формул)
      </label>
    </div>
    <div class="modal-foot">
      <button class="btn-red" onclick="deleteGroup(${gid}, ${jsArg(name)})">Удалить группу</button>
      <div style="display:flex;gap:8px;"><button onclick="closeModal('admin-modal-bg')">Отмена</button><button class="btn-active" onclick="saveGroup(${gid})">Сохранить</button></div>
    </div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function saveGroup(gid) {
  const basePath = document.getElementById('eg-base').value;
  const r = await fetch('/api/admin/groups/' + gid, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      name: document.getElementById('eg-n').value.trim(),
      passcode: document.getElementById('eg-c').value.trim(),
      obsidian_base_path: basePath,
      obsidian_auto_push: document.getElementById('eg-auto').checked ? 1 : 0,
    }),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  closeModal('admin-modal-bg');
  await loadAdminCourses();
  renderAdminHub();
  renderHeader();
  if (basePath && confirm('Подтянуть студентов, колонки и баллы из выбранного .base прямо сейчас?')) {
    const pr = await fetch(`/api/admin/groups/${gid}/obsidian/pull`, { method: 'POST' });
    if (pr.ok) {
      const pd = await pr.json();
      showToast(`Синхронизировано: студ. +${pd.stats.students_added}/${pd.stats.students_updated}, баллов ${pd.stats.scores_synced}`);
      await loadAdminCourses();
      renderAdminHub();
    } else {
      const e = await pr.json().catch(()=>({}));
      alert('Ошибка импорта .base: ' + (e.detail || pr.status));
    }
  }
}

async function syncObsidianPull(btn) {
  btn.disabled = true;
  try {
    const r = await fetch(`/api/admin/groups/${GB.group.id}/obsidian/pull`, { method: 'POST' });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка загрузки из Obsidian'); }
    const d = await r.json();
    await reloadCurrentGradebook();
    showToast(`Из Obsidian: студ. +${d.stats.students_added} (обн. ${d.stats.students_updated}), баллов: ${d.stats.scores_synced}`);
  } finally { btn.disabled = false; }
}

async function syncObsidianPush(btn) {
  btn.disabled = true;
  try {
    const r = await fetch(`/api/admin/groups/${GB.group.id}/obsidian/push`, { method: 'POST' });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка выгрузки в Obsidian'); }
    const d = await r.json();
    showToast(`Выгружено в Obsidian (обновлено файлов: ${d.files_updated})`);
  } finally { btn.disabled = false; }
}

function openEditStudentModal(sid) {
  const s = GB.students.find(x => x.id === sid);
  if (!s) return;
  document.getElementById('am-title').textContent = `Студент: ${s.full_name}`;
  document.getElementById('am-body').innerHTML = `
    <div class="field"><label>ФИО студента</label><input type="text" id="es-n" value="${esc(s.full_name)}"></div>
    <div class="field"><label>Группа (при переводе между группами)</label><input type="text" id="es-g" value="${esc(s.group_label || '')}" placeholder="Например: Б05-424"></div>
    <div class="field"><label>Приватная заметка преподавателя (почта / пометки)</label><textarea id="es-nt" rows="3">${esc(s.student_note || '')}</textarea></div>
    <div class="field">
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="es-act" ${s.active !== 0 ? 'checked' : ''} style="width:auto;"> Числится на курсе (если снять — скроется из таблиц и статистики без удаления баллов)
      </label>
    </div>
    <div class="modal-foot">
      <button class="btn-red" onclick="deleteStudent(${sid}, ${jsArg(s.full_name)})">Удалить из ведомости</button>
      <div style="display:flex;gap:8px;"><button onclick="closeModal('admin-modal-bg')">Отмена</button><button class="btn-active" onclick="saveStudent(${sid})">Сохранить</button></div>
    </div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}


async function setStudentActive(sid, activeVal) {
  await fetch('/api/admin/students/' + sid, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ active: activeVal }),
  });
  await reloadCurrentGradebook();
  showToast(activeVal ? 'Студент возвращён в таблицы' : 'Студент скрыт (не числится)');
}

async function saveStudent(sid) {
  await fetch('/api/admin/students/' + sid, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      full_name: document.getElementById('es-n').value.trim(),
      group_label: document.getElementById('es-g').value.trim(),
      student_note: document.getElementById('es-nt').value.trim(),
      active: document.getElementById('es-act').checked ? 1 : 0,
    }),
  });
  closeModal('admin-modal-bg');
  await reloadCurrentGradebook();
  showToast('Данные студента сохранены');
}

async function deleteStudent(sid, name) {
  if (!confirm(`Удалить «${name}» из ведомости?`)) return;
  await fetch('/api/admin/students/' + sid, { method: 'DELETE' });
  closeModal('admin-modal-bg');
  await reloadCurrentGradebook();
}

async function deleteGroup(gid, name) {
  if (!confirm(`Удалить группу «${name}» со всеми оценками?`)) return;
  await fetch('/api/admin/groups/' + gid, { method: 'DELETE' });
  closeModal('admin-modal-bg');
  await loadAdminCourses();
  renderAdminHub();
  renderHeader();
}

function openBulkStudentsModal() {
  document.getElementById('am-title').textContent = `Добавить студентов в ${GB.group.name}`;
  document.getElementById('am-body').innerHTML = `
    <div class="field">
      <label>Вставьте список фамилий (по одному студенту на строку; нумерация вроде «1. Иванов» очистится автоматически)</label>
      <textarea id="bs-txt" rows="10" placeholder="Иванов Иван&#10;Петрова Анна&#10;Сидоров Пётр"></textarea>
    </div>
    <div class="modal-foot"><button onclick="closeModal('admin-modal-bg')">Отмена</button><button class="btn-active" onclick="saveBulkStudents()">Добавить список</button></div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function saveBulkStudents() {
  const r = await fetch(`/api/admin/groups/${GB.group.id}/students/bulk`, {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ names_text: document.getElementById('bs-txt').value }),
  });
  const d = await r.json();
  closeModal('admin-modal-bg');
  await reloadCurrentGradebook();
  showToast(`Добавлено студентов: ${d.added}`);
}

/* Assessment & Formula Modals */
function formulaHelperHtml(scope, assessId, inputId) {
  const customFnChips = (GB?.group?.custom_func_names || []).map(fn => fn + '(');
  let varChips = [...customFnChips, 'keys', 'vals', 'val', 'max_of', 'avg_of', 'med_of', 'solve_rate', "solve_rate_by(k, 'variant')", 'roundup(x, 1)', 'switch(x, {...}, 0)', 'top_k(vals, 4)'];
  if (scope === 'assessment') {
    const a = GB.assessments.find(x => x.id === assessId);
    if (a) varChips = [...a.tasks.map(t => t.key), ...varChips];
  } else {
    varChips = [...GB.assessments.map(a => a.key), ...varChips];
  }
  const presets = scope === 'assessment' ? [
    ['Сумма задач', 'round(sum(vals), 2)'],
    ['Функция norm_kr(keys, variant)', "norm_kr(keys, variant)"],
    ['Явный LET (вариант + скат)', "min(4, roundup(sum(val[k] * clamp(solve_rate_by(k, 'variant') + switch(variant, {1:0.1, 2:0.2, 3:0.2, 4:0.2}, 0.2), 0.01, 1.0) ** (skat if is_present('skat') else -1) for k in keys), 1))"],
    ['Автовеса по решаемости (до 10)', 'round(auto_weighted(keys, target=10, eps=0.15), 2)'],
    ['Лучшие 4 задачи', 'round(top_k(vals, 4), 2)'],
  ] : [
    ['Сумма работ', 'round(sum(vals), 2)'],
    ['Автовеса по работам (до 10)', 'round(auto_weighted(keys, target=10, eps=0.15), 2)'],
    ['10-балльная шкала', '10 if total >= 90 else (8 if total >= 75 else (6 if total >= 60 else (4 if total >= 45 else 2)))'],
  ];
  return `
    <div style="font-size:0.75rem;color:var(--sub);margin-top:4px;">Переменные (клик — вставить):</div>
    <div class="chips">${varChips.map(v => `<span class="chip" onclick="insertAtCursor('${inputId}', ${jsArg(v)})">${esc(v)}</span>`).join('')}</div>
    <div style="font-size:0.75rem;color:var(--sub);margin-top:4px;">Готовые пресеты:</div>
    <div class="chips">${presets.map(([lbl, ex]) => `<span class="chip" onclick="document.getElementById('${inputId}').value=${jsArg(ex)};runFormulaPreview('${scope}', ${assessId||0}, '${inputId}')">${esc(lbl)}</span>`).join('')}</div>
    <div style="margin-top:6px;display:flex;justify-content:flex-end;">
      <button onclick="runFormulaPreview('${scope}', ${assessId||0}, '${inputId}')">${SVG.calc} Проверить на студентах</button>
    </div>
    <div class="preview-box" id="f-preview-out"><span style="color:var(--sub);">Нажмите «Проверить на студентах», чтобы увидеть живой расчёт формулы.</span></div>
  `;
}

function insertAtCursor(id, txt) {
  const el = document.getElementById(id);
  const st = el.selectionStart || el.value.length;
  el.value = el.value.slice(0, st) + txt + el.value.slice(el.selectionEnd || st);
  el.focus();
}

async function runFormulaPreview(scope, assessId, inputId) {
  const expr = document.getElementById(inputId).value.trim();
  const out = document.getElementById('f-preview-out');
  out.innerHTML = 'Считаю...';
  const r = await fetch('/api/admin/formula/preview', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ group_id: GB.group.id, scope, assessment_id: assessId, expr }),
  });
  const d = await r.json();
  if (!d.ok) {
    out.innerHTML = `<span style="color:var(--red);">Ошибка: ${esc(d.error)}</span>`;
    return;
  }
  out.innerHTML = d.previews.length
    ? d.previews.map(p => `<div>${esc(p.name)}: <strong style="color:var(--accent);">${esc(p.value)}</strong></div>`).join('')
    : '<span style="color:var(--sub);">Нет студентов для предпросмотра (формула синтаксически корректна).</span>';
}

let ADMIN_TEMPLATES = [];
async function loadAdminTemplates() {
  try {
    const r = await fetch('/api/admin/templates');
    if (r.ok) ADMIN_TEMPLATES = (await r.json()).templates || [];
  } catch {}
}

function buildConfigSourceOptionsHtml(excludeAssessId = 0) {
  const peers = (GB?.assessments || []).filter(x => x.id !== excludeAssessId);
  let html = '<option value="">— Выберите работу или шаблон —</option>';
  if (peers.length) {
    html += '<optgroup label="Работы этого курса">' +
      peers.map(x => `<option value="assess:${x.id}">${esc(x.title)} (${x.kind === 'multi' ? (x.tasks?.length || 0) + ' кол.' : x.kind})</option>`).join('') +
      '</optgroup>';
  }
  if (ADMIN_TEMPLATES.length) {
    html += '<optgroup label="Сохранённые шаблоны">' +
      ADMIN_TEMPLATES.map(t => `<option value="tpl:${t.id}">${esc(t.name)} (${t.tasks?.length || 0} кол.)</option>`).join('') +
      '</optgroup>';
  }
  return html;
}

function detectDefaultVariantOpts() {
  for (const a of (GB?.assessments || [])) {
    for (const t of (a.tasks || [])) {
      if (t.col_type === 'select' && (t.options || []).length > 0) {
        return t.options.join(', ');
      }
    }
  }
  return '1, 2';
}

async function openNewAssessmentModal() {
  await loadAdminTemplates();
  const srcOpts = buildConfigSourceOptionsHtml(0);
  const hasAnySrc = ((GB?.assessments || []).length > 0 || ADMIN_TEMPLATES.length > 0);
  const defVarOpts = detectDefaultVariantOpts();
  const hasNormKr = (GB?.group?.custom_func_names || []).includes('norm_kr');
  document.getElementById('am-title').textContent = 'Новый столбец / контрольная работа';
  document.getElementById('am-body').innerHTML = `
    <div class="field-row">
      <div class="field"><label>Название столбца</label><input type="text" id="na-t" placeholder="Например: КР-2, Семинары, ДЗ"></div>
      <div class="field"><label>Тип столбца</label>
        <select id="na-k" onchange="toggleNaFields()">
          <option value="kr">Контрольная работа (задачи + Вариант + скрытый скат)</option>
          <option value="multi">Работа с задачами / Семинары (открывается по клику)</option>
          <option value="single">Одиночный столбец (прямой ввод балла)</option>
          <option value="formula">Расчётный столбец (Python-формула)</option>
        </select>
      </div>
    </div>
    ${hasAnySrc ? `
      <div class="field">
        <label>Взять задачи, варианты и формулы от (необяз.)</label>
        <select id="na-src" onchange="toggleNaFields()">${srcOpts}</select>
      </div>
    ` : ''}
    <div id="na-custom-opts">
      <div class="field-row">
        <div class="field"><label>Ключ для формул (англ., необяз.)</label><input type="text" id="na-key" placeholder="Авто (напр. kr_2)"></div>
        <div class="field"><label>Максимум баллов (работы)</label><input type="number" id="na-max" value="3" step="0.5"></div>
      </div>
      <div class="field-row" id="na-multi-opts">
        <div class="field"><label>Создать сразу N задач внутри</label><input type="number" id="na-nt" value="5" min="0" max="30"></div>
        <div class="field"><label>Макс. балл на каждую задачу</label><input type="number" id="na-tmax" value="1" step="0.5"></div>
      </div>
      <div id="na-kr-opts" style="padding:9px 11px;background:var(--card);border:1px solid var(--border);border-radius:6px;margin-bottom:10px;">
        <div class="field" style="margin-bottom:7px;">
          <label>Варианты выбора (через запятую)</label>
          <input type="text" id="na-var-opts" value="${esc(defVarOpts)}" placeholder="1, 2 или Максим, Егор">
        </div>
        <div style="display:flex;flex-wrap:wrap;gap:14px;font-size:0.82rem;margin-bottom:6px;">
          <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;"><input type="checkbox" id="na-add-var" checked style="width:auto;"> Столбец «Вариант»</label>
          <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;"><input type="checkbox" id="na-add-skat" checked style="width:auto;"> Скрытый столбец «скат»</label>
        </div>
        <div class="field" style="margin-bottom:0;">
          <label>Формула итога КР (необяз., пусто = сумма)</label>
          <input type="text" id="na-kr-expr" style="font-family:monospace;font-size:0.81rem;" value="${hasNormKr ? 'norm_kr(keys, variant)' : ''}" placeholder="norm_kr(keys, variant)">
        </div>
      </div>
      <div class="field" id="na-formula-opts" style="display:none;">
        <label>Python-формула</label>
        <textarea id="na-expr" rows="2" placeholder="round(0.4 * kr_1 + 0.6 * dz, 2)"></textarea>
        ${formulaHelperHtml('overview', 0, 'na-expr')}
      </div>
    </div>
    <div id="na-src-note" style="display:none;font-size:0.8rem;color:var(--sub);padding:7px 10px;background:var(--card);border-radius:6px;margin-bottom:10px;">
      Будут скопированы все задачи, варианты, параметры, макс. баллы и формула итога из выбранного источника.
    </div>
    <div class="field">
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="na-vis" checked style="width:auto;"> Видно студентам сразу (можно снять, пока проверяете работы)
      </label>
    </div>
    <div class="modal-foot"><button onclick="closeModal('admin-modal-bg')">Отмена</button><button class="btn-active" onclick="createAssessment()">Создать</button></div>
  `;
  toggleNaFields();
  document.getElementById('admin-modal-bg').classList.add('show');
}

function toggleNaFields() {
  const k = document.getElementById('na-k').value;
  const srcVal = document.getElementById('na-src')?.value || '';
  const hasSrc = !!srcVal;
  document.getElementById('na-custom-opts').style.display = hasSrc ? 'none' : 'block';
  document.getElementById('na-src-note').style.display = hasSrc ? 'block' : 'none';
  document.getElementById('na-multi-opts').style.display = (k === 'multi' || k === 'kr') ? 'grid' : 'none';
  document.getElementById('na-kr-opts').style.display = (k === 'kr') ? 'block' : 'none';
  document.getElementById('na-formula-opts').style.display = (k === 'formula') ? 'block' : 'none';
  if (!hasSrc) {
    const maxEl = document.getElementById('na-max');
    const tmaxEl = document.getElementById('na-tmax');
    if (k === 'multi' && maxEl.value === '3' && tmaxEl.value === '1') {
      maxEl.value = '10';
    }
  }
}

async function createAssessment() {
  const srcVal = document.getElementById('na-src')?.value || '';
  const kVal = document.getElementById('na-k').value;
  const payload = {
    title: document.getElementById('na-t').value.trim(),
    kind: kVal,
    key: (document.getElementById('na-key')?.value || '').trim(),
    max_score: Number(document.getElementById('na-max')?.value || 10),
    num_tasks: Number(document.getElementById('na-nt')?.value || 0),
    task_max_score: Number(document.getElementById('na-tmax')?.value || 10),
    formula_expr: (kVal === 'kr' ? (document.getElementById('na-kr-expr')?.value || '') : (document.getElementById('na-expr')?.value || '')).trim(),
    visible: document.getElementById('na-vis').checked,
    add_variant: !!document.getElementById('na-add-var')?.checked,
    add_skat: !!document.getElementById('na-add-skat')?.checked,
    variant_options: (document.getElementById('na-var-opts')?.value || ''),
  };
  if (srcVal.startsWith('assess:')) {
    payload.source_assessment_id = Number(srcVal.slice(7));
    const srcA = (GB?.assessments || []).find(x => x.id === payload.source_assessment_id);
    if (srcA) payload.kind = srcA.kind;
  } else if (srcVal.startsWith('tpl:')) {
    payload.template_id = Number(srcVal.slice(4));
    const srcT = ADMIN_TEMPLATES.find(x => x.id === payload.template_id);
    if (srcT) payload.kind = srcT.kind;
  }
  if (!payload.title) return alert('Введите название');
  const r = await fetch(`/api/admin/courses/${GB.group.course_id}/assessments`, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  closeModal('admin-modal-bg');
  await reloadCurrentGradebook();
  showToast('Столбец создан');
}

const FUNC_TEMPLATE_KR = `def mult(k, variant, skat=-1):
    comp = switch(variant, {1: 0.1, 2: 0.2, 3: 0.2, 4: 0.2}, 0.2)
    sr = solve_rate_by(k, 'variant')
    return clamp(sr + comp, 0.01, 1.0) ** skat

def norm_kr(keys, variant):
    if not variant:
        return 0.0
    sk = skat if is_present('skat') else -1
    s = 0.0
    for k in keys:
        s += val[k] * mult(k, variant, sk)
    return min(4.0, roundup(s, 1))`;

let SD_TAB = 'main';
function switchSdTab(tab) {
  SD_TAB = tab;
  const isF = (tab === 'funcs');
  document.getElementById('sdt-main').classList.toggle('btn-active', !isF);
  document.getElementById('sdt-funcs').classList.toggle('btn-active', isF);
  document.getElementById('sd-body').style.display = isF ? 'none' : 'block';
  document.getElementById('sd-foot').style.display = isF ? 'none' : 'flex';
  document.getElementById('sd-funcs-body').style.display = isF ? 'block' : 'none';
  document.getElementById('sd-funcs-foot').style.display = isF ? 'flex' : 'none';
}

function renderCourseFuncsPanel() {
  const curCode = GB?.group?.custom_funcs || '';
  const cfErr = GB?.formula_errors?.custom_funcs || '';
  document.getElementById('sd-funcs-body').innerHTML = `
    <div style="font-size:0.8rem;color:var(--sub);margin-bottom:8px;">
      Определи свои функции на Python для курса <strong>${esc(GB?.group?.course_title || '')}</strong>.
      Их можно вызывать в любой формуле этого курса (например: <code>norm_kr(keys, variant)</code>).
    </div>
    <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px;">
      <button onclick="insertFuncTemplate()">Вставить шаблон (вариант + скат)</button>
    </div>
    <div class="field">
      <textarea id="cf-editor" rows="15" spellcheck="false" style="font-family:monospace;font-size:0.81rem;line-height:1.45;tab-size:4;"
        placeholder="def norm_kr(keys, variant):&#10;    ..."
        onkeydown="if(event.key==='Tab'){event.preventDefault();insertAtCursor('cf-editor','    ');} else if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();saveCourseFuncs(false);}">${esc(curCode)}</textarea>
    </div>
    <div id="cf-err" style="font-size:0.8rem;color:var(--red);min-height:18px;">${esc(cfErr)}</div>
    <div style="font-size:0.74rem;color:var(--sub);margin-top:6px;">
      Доступны: <code>val[k]</code>, <code>raw[k]</code>, <code>max_of[k]</code>, <code>avg_of[k]</code>, <code>solve_rate[k]</code>,
      <code>solve_rate_by(k, 'variant')</code>, <code>is_present(k)</code>, <code>switch(...)</code>, <code>clamp(...)</code>, <code>roundup(x, d)</code>,
      <code>if/elif/else</code>, циклы <code>for</code>, <code>+=</code>.
    </div>
  `;
  document.getElementById('sd-funcs-foot').innerHTML = `
    <button onclick="switchSdTab('main')">← К формуле</button>
    <div style="display:flex;gap:7px;">
      <button class="btn-active" onclick="saveCourseFuncs(false)">Сохранить и пересчитать</button>
    </div>
  `;
}

function insertFuncTemplate() {
  const el = document.getElementById('cf-editor');
  if (el.value.trim() && !confirm('Добавить шаблон в конец ваших функций?')) return;
  el.value = el.value.trim() ? (el.value.trim() + '\n\n' + FUNC_TEMPLATE_KR) : FUNC_TEMPLATE_KR;
  el.focus();
}

async function saveCourseFuncs(closeAfter = false) {
  const code = document.getElementById('cf-editor').value;
  const errEl = document.getElementById('cf-err');
  errEl.textContent = '';
  const r = await fetch(`/api/admin/courses/${GB.group.course_id}/functions`, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ custom_funcs: code }),
  });
  if (!r.ok) {
    const d = await r.json().catch(() => ({}));
    errEl.textContent = d.detail || 'Ошибка синтаксиса';
    return;
  }
  await reloadCurrentGradebook();
  showToast('Функции курса сохранены, таблица пересчитана');
  if (closeAfter) closeSideDrawer();
}

function openCourseFuncsDrawer() {
  openSideDrawer(`Функции курса: ${GB?.group?.course_title || ''}`, '', '', true);
  switchSdTab('funcs');
  document.getElementById('sd-tabs').style.display = 'none';
}

function openSideDrawer(title, bodyHtml, footHtml, withFuncTab = true) {
  document.getElementById('sd-title').textContent = title;
  document.getElementById('sd-body').innerHTML = bodyHtml;
  document.getElementById('sd-foot').innerHTML = footHtml;
  document.getElementById('sd-tabs').style.display = withFuncTab ? 'flex' : 'none';
  if (withFuncTab) renderCourseFuncsPanel();
  switchSdTab('main');
  document.getElementById('side-drawer').classList.add('show');
  document.getElementById('stage').classList.add('side-open');
  requestAnimationFrame(refitCurrentTableCols);
}

function closeSideDrawer() {
  document.getElementById('side-drawer').classList.remove('show');
  document.getElementById('stage').classList.remove('side-open');
  requestAnimationFrame(refitCurrentTableCols);
}

function onEaCfgSrcChange() {
  const sel = document.getElementById('ea-cfg-src');
  const delBtn = document.getElementById('ea-tpl-del-btn');
  const fnRow = document.getElementById('ea-cfg-fn-row');
  if (!sel) return;
  const v = sel.value || '';
  if (delBtn) delBtn.style.display = v.startsWith('tpl:') ? 'inline-flex' : 'none';
  if (fnRow) {
    let showFn = false;
    if (v.startsWith('tpl:')) {
      const tpl = ADMIN_TEMPLATES.find(x => x.id === Number(v.slice(4)));
      if (tpl && (tpl.custom_funcs || '').trim() && (tpl.custom_funcs || '').trim() !== (GB?.group?.custom_funcs || '').trim()) {
        showFn = true;
      }
    }
    fnRow.style.display = showFn ? 'flex' : 'none';
  }
}

async function applyAssessmentConfig(aid) {
  const v = document.getElementById('ea-cfg-src')?.value || '';
  if (!v) return alert('Выберите работу (например, КР1) или сохранённый шаблон');
  const payload = {
    add_missing: !!document.getElementById('ea-cfg-addmiss')?.checked,
    apply_funcs: !!document.getElementById('ea-cfg-funcs')?.checked,
  };
  if (v.startsWith('assess:')) payload.source_assessment_id = Number(v.slice(7));
  else if (v.startsWith('tpl:')) payload.template_id = Number(v.slice(4));
  const r = await fetch(`/api/admin/assessments/${aid}/apply_config`, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка применения'); }
  const d = await r.json();
  await reloadCurrentGradebook();
  openEditAssessmentModal(aid);
  const st = d.stats || {};
  showToast(`Настройки перенесены (обновлено колонок: ${st.updated || 0}, добавлено: ${st.added || 0})`);
}

async function saveAssessmentTemplateNow(aid) {
  const a = GB.assessments.find(x => x.id === aid);
  const defName = (a?.title || 'Шаблон КР') + ' (шаблон)';
  const name = (prompt('Название шаблона (будет доступен во всех курсах):', defName) || '').trim();
  if (!name) return;
  const r = await fetch('/api/admin/templates', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ assessment_id: aid, name, include_funcs: true }),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка сохранения шаблона'); }
  await loadAdminTemplates();
  openEditAssessmentModal(aid);
  showToast(`Шаблон «${name}» сохранён`);
}

async function deleteSelectedTemplate(aid) {
  const v = document.getElementById('ea-cfg-src')?.value || '';
  if (!v.startsWith('tpl:')) return;
  const tid = Number(v.slice(4));
  if (!confirm('Удалить этот сохранённый шаблон?')) return;
  await fetch('/api/admin/templates/' + tid, { method: 'DELETE' });
  await loadAdminTemplates();
  openEditAssessmentModal(aid);
  showToast('Шаблон удалён');
}

async function openEditAssessmentModal(aid) {
  await loadAdminTemplates();
  const a = GB.assessments.find(x => x.id === aid);
  if (!a) return;
  const scope = a.kind === 'multi' ? 'assessment' : 'overview';
  const cfgOptsHtml = buildConfigSourceOptionsHtml(aid);
  const body = `
    <div class="field-row">
      <div class="field"><label>Название</label><input type="text" id="ea-t" value="${esc(a.title)}"></div>
      <div class="field"><label>Ключ Python</label><input type="text" id="ea-key" value="${esc(a.key)}"></div>
    </div>
    <div class="field-row">
      <div class="field"><label>Макс. балл (0 = автосумма задач)</label><input type="number" id="ea-max" value="${a.max_score}" step="0.5"></div>
      <div class="field"><label>Порядок столбца</label>
        <div style="display:flex;gap:6px;">
          <button onclick="moveAssessment(${a.id}, 'left')">${SVG.chevL} Влево</button>
          <button onclick="moveAssessment(${a.id}, 'right')">Вправо ${SVG.chevR}</button>
        </div>
      </div>
    </div>
    <div class="field"><label>Описание (видно студентам)</label><input type="text" id="ea-desc" value="${esc(a.description || '')}"></div>
    ${a.kind !== 'single' ? `
      <div class="field">
        <label>${a.kind === 'multi' ? 'Python-формула итога работы (пусто = сумма задач)' : 'Python-формула расчётного столбца'}</label>
        <textarea id="ea-expr" rows="4" style="font-family:monospace;font-size:0.82rem;" placeholder="Например: norm_weighted(keys, 'variant', 'skat', {1:0.1, 2:0.2, 3:0.2, 4:0.2}, -1, cap=4, ndigits=1)" onkeydown="if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();saveAssessment(${a.id}, false);}">${esc(a.formula_expr || '')}</textarea>
        ${formulaHelperHtml(scope, a.id, 'ea-expr')}
      </div>
    ` : ''}
    <div class="field" style="display:flex;flex-direction:column;gap:7px;">
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="ea-vis" ${a.visible ? 'checked' : ''} style="width:auto;"> Видно студентам (вся работа)
      </label>
      ${a.kind !== 'formula' ? `
        <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
          <input type="checkbox" id="ea-show-llm" ${a.show_llm_flag !== 0 ? 'checked' : ''} style="width:auto;"> Показывать отметку LLM (${SVG.ai}) студентам
        </label>
      ` : ''}
      ${a.kind === 'multi' ? `
        <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
          <input type="checkbox" id="ea-show-tot" ${a.show_total !== 0 ? 'checked' : ''} style="width:auto;"> Показывать колонку «Итог» студентам
        </label>
        <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
          <input type="checkbox" id="ea-draft-mode" ${a.draft_mode ? 'checked' : ''} onchange="document.getElementById('ea-draft-wrap').classList.toggle('open', this.checked)" style="width:auto;"> Черновой режим итога (сумма во время проверки)
        </label>
        <div id="ea-draft-wrap" class="slide-reveal ${a.draft_mode ? 'open' : ''}">
          <div class="slide-reveal-inner">
            <div class="field" style="margin-top:4px;margin-bottom:2px;">
              <label>Черновая формула (пусто = обычная сумма задач)</label>
              <input type="text" id="ea-draft-expr" style="font-family:monospace;font-size:0.81rem;" value="${esc(a.draft_formula_expr || '')}" placeholder="round(sum(vals), 2)">
            </div>
          </div>
        </div>
      ` : ''}
    </div>
    <div class="field" style="margin-top:12px;padding:10px 11px;background:var(--card);border:1px solid var(--border);border-radius:7px;">
      <label style="color:var(--text);font-weight:600;margin-bottom:6px;">Шаблоны и перенос настроек (как в КР1)</label>
      <div style="display:flex;gap:6px;align-items:center;margin-bottom:7px;">
        <select id="ea-cfg-src" style="flex:1;min-width:0;" onchange="onEaCfgSrcChange()">${cfgOptsHtml}</select>
        <button onclick="applyAssessmentConfig(${a.id})" title="Перенести формулу, макс. баллы, типы колонок и варианты выбора (оценки не удаляются)">Применить</button>
        <button id="ea-tpl-del-btn" class="btn-red" style="display:none;padding:6px 8px;" onclick="deleteSelectedTemplate(${a.id})" title="Удалить шаблон">${SVG.trash}</button>
      </div>
      <label style="display:flex;align-items:center;gap:6px;font-size:0.77rem;color:var(--sub);cursor:pointer;margin-bottom:5px;">
        <input type="checkbox" id="ea-cfg-addmiss" checked style="width:auto;"> Добавлять недостающие колонки (подформулы / параметры)
      </label>
      <label id="ea-cfg-fn-row" style="display:none;align-items:center;gap:6px;font-size:0.77rem;color:var(--accent);cursor:pointer;margin-bottom:6px;">
        <input type="checkbox" id="ea-cfg-funcs" checked style="width:auto;"> Также подтянуть def-функции курса из шаблона
      </label>
      <div style="display:flex;justify-content:flex-start;margin-top:6px;">
        <button onclick="saveAssessmentTemplateNow(${a.id})" title="Сохранить формулу, задачи, варианты и def-функции этой работы как шаблон">Сохранить «${esc(a.title)}» как шаблон</button>
      </div>
    </div>
  `;
  const foot = `
    <button class="btn-red" onclick="deleteAssessment(${a.id}, ${jsArg(a.title)})">Удалить</button>
    <div style="display:flex;gap:7px;">
      <button onclick="saveAssessment(${a.id}, false)" title="Применить в таблице, оставив редактор открытым (Cmd+Enter)">Применить</button>
      <button class="btn-active" onclick="saveAssessment(${a.id}, true)">Готово</button>
    </div>
  `;
  openSideDrawer(`Итог и настройки: ${a.title}`, body, foot);
}

async function moveAssessment(aid, dir) {
  await fetch(`/api/admin/assessments/${aid}/move`, { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ dir }) });
  await reloadCurrentGradebook();
}

async function saveAssessment(aid, closeAfter = true) {
  const payload = {
    title: document.getElementById('ea-t').value.trim(),
    key: document.getElementById('ea-key').value.trim(),
    max_score: Number(document.getElementById('ea-max').value || 0),
    description: document.getElementById('ea-desc').value.trim(),
    visible: document.getElementById('ea-vis').checked ? 1 : 0,
  };
  const exprEl = document.getElementById('ea-expr');
  if (exprEl) payload.formula_expr = exprEl.value.trim();
  const stEl = document.getElementById('ea-show-tot');
  if (stEl) payload.show_total = stEl.checked ? 1 : 0;
  const slEl = document.getElementById('ea-show-llm');
  if (slEl) payload.show_llm_flag = slEl.checked ? 1 : 0;
  const dmEl = document.getElementById('ea-draft-mode');
  if (dmEl) payload.draft_mode = dmEl.checked ? 1 : 0;
  const deEl = document.getElementById('ea-draft-expr');
  if (deEl) payload.draft_formula_expr = deEl.value.trim();
  const r = await fetch(`/api/admin/assessments/${aid}`, { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  if (closeAfter) closeSideDrawer();
  await reloadCurrentGradebook();
  showToast('Таблица пересчитана');
}

async function deleteAssessment(aid, title) {
  if (!confirm(`Удалить «${title}» и все её оценки?`)) return;
  await fetch(`/api/admin/assessments/${aid}`, { method: 'DELETE' });
  closeSideDrawer();
  if (VIEW === 'assessment' && CUR_ASSESS_ID === aid) VIEW = 'overview';
  await reloadCurrentGradebook();
}

function openNewTaskModal(aid) {
  DRAFT_TASK_OPTS = [];
  const body = `
    <div class="field-row">
      <div class="field"><label>Название</label><input type="text" id="nt-t" placeholder="Например: Вариант / Задача 1"></div>
      <div class="field"><label>Тип колонки</label>
        <select id="nt-ct" onchange="syncTaskTypeDrawerUi('nt')">
          <option value="input">Задача (входит в сумму)</option>
          <option value="select">Выбор из вариантов (Вариант: 1/2, егор/максим)</option>
          <option value="param">Свободный параметр (напр. скат)</option>
          <option value="formula">Расчётная подколонка (формула)</option>
        </select>
      </div>
    </div>
    <div class="field-row">
      <div class="field"><label>Ключ Python (напр. variant, skat)</label><input type="text" id="nt-k" placeholder="Авто или variant / skat"></div>
      <div class="field"><label>Макс. балл (для задач/формул)</label><input type="number" id="nt-m" value="10" step="0.5"></div>
    </div>
    ${selectOptionsEditorHtml('nt', aid, '')}
    <div id="nt-fw" class="slide-reveal">
      <div class="slide-reveal-inner">
        <div class="field">
          <label>Python-формула</label>
          <textarea id="nt-ex" rows="4" style="font-family:monospace;font-size:0.82rem;"></textarea>
          ${formulaHelperHtml('assessment', aid, 'nt-ex')}
        </div>
      </div>
    </div>
  `;
  const foot = `<button onclick="closeSideDrawer()">Отмена</button><button class="btn-active" onclick="createTask(${aid})">Добавить</button>`;
  openSideDrawer('Новая задача / варианты / формула', body, foot);
  syncTaskTypeDrawerUi('nt');
}

async function createTask(aid) {
  const ct = document.getElementById('nt-ct').value;
  if (ct === 'select') {
    const pendingInp = document.getElementById('nt-opt-inp');
    if (pendingInp && pendingInp.value.trim()) addDraftOptsFromInput('nt-opt-inp', 'nt-opts-box');
  }
  const payload = {
    title: document.getElementById('nt-t').value.trim(),
    col_type: ct,
    key: document.getElementById('nt-k').value.trim(),
    max_score: (ct === 'param' || ct === 'select') ? 0 : Number(document.getElementById('nt-m').value || 10),
    formula_expr: (document.getElementById('nt-ex')?.value || '').trim(),
    options: ct === 'select' ? DRAFT_TASK_OPTS : [],
  };
  if (!payload.title) return alert('Введите название');
  const r = await fetch(`/api/admin/assessments/${aid}/tasks`, { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  closeSideDrawer();
  await reloadCurrentGradebook();
  showToast('Колонка добавлена');
}

function openEditTaskModal(aid, tid) {
  const a = GB.assessments.find(x => x.id === aid);
  const t = a?.tasks.find(x => x.id === tid);
  if (!t) return;
  DRAFT_TASK_OPTS = [...(t.options || [])];
  const typeLbl = t.col_type === 'formula' ? 'Расчётная формула' : (t.col_type === 'select' ? 'Выбор вариантов' : (t.col_type === 'param' ? 'Параметр' : 'Задача'));
  const body = `
    <div class="field-row">
      <div class="field"><label>Название</label><input type="text" id="et-t" value="${esc(t.title)}"></div>
      <div class="field"><label>Тип колонки</label>
        <select id="et-ct" onchange="syncTaskTypeDrawerUi('et')">
          <option value="input" ${t.col_type==='input'?'selected':''}>Задача (входит в сумму)</option>
          <option value="select" ${t.col_type==='select'?'selected':''}>Выбор из вариантов</option>
          <option value="param" ${t.col_type==='param'?'selected':''}>Свободный параметр</option>
          <option value="formula" ${t.col_type==='formula'?'selected':''}>Расчётная формула</option>
        </select>
      </div>
    </div>
    <div class="field-row">
      <div class="field"><label>Ключ Python</label><input type="text" id="et-k" value="${esc(t.key)}"></div>
      <div class="field"><label>Макс. балл</label><input type="number" id="et-m" value="${t.max_score}" step="0.5"></div>
    </div>
    ${selectOptionsEditorHtml('et', aid, t.key)}
    <div id="et-fw" class="slide-reveal ${t.col_type==='formula'?'open':''}">
      <div class="slide-reveal-inner">
        <div class="field">
          <label>Python-формула</label>
          <textarea id="et-ex" rows="4" style="font-family:monospace;font-size:0.82rem;" onkeydown="if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();saveTask(${tid}, false);}">${esc(t.formula_expr || '')}</textarea>
          ${formulaHelperHtml('assessment', aid, 'et-ex')}
        </div>
      </div>
    </div>
    <div class="field-row">
      <div class="field"><label>Дата (напр. 09.09)</label><input type="text" id="et-dt" value="${esc(t.date_str || '')}"></div>
      <div class="field"><label>Тема</label><input type="text" id="et-tp" value="${esc(t.topic || '')}"></div>
    </div>
    <div class="field"><label>Пояснение (LaTeX $...$)</label><textarea id="et-ds" rows="2">${esc(t.description || '')}</textarea></div>
    <div class="field"><label>Порядок и файлы</label>
      <div style="display:flex;gap:6px;flex-wrap:wrap;">
        <button onclick="moveTask(${tid}, 'left')">${SVG.chevL} Влево</button>
        <button onclick="moveTask(${tid}, 'right')">Вправо ${SVG.chevR}</button>
        <button onclick="openTaskMaterialsModal(${aid}, ${tid}, 'material')">${SVG.clip} Материалы${(t.materials||[]).length ? ` (${t.materials.length})` : ''}</button>
      </div>
    </div>
    <div class="field">
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="et-vis" ${t.visible ? 'checked' : ''} style="width:auto;"> Видно студентам
      </label>
    </div>
  `;
  const foot = `
    <button class="btn-red" onclick="deleteTask(${tid}, ${jsArg(t.title)})">Удалить</button>
    <div style="display:flex;gap:7px;">
      <button onclick="saveTask(${tid}, false)" title="Применить в таблице, оставив редактор открытым">Применить</button>
      <button class="btn-active" onclick="saveTask(${tid}, true)">Готово</button>
    </div>
  `;
  openSideDrawer(`${typeLbl}: ${t.title}`, body, foot);
  syncTaskTypeDrawerUi('et');
}

async function moveTask(tid, dir) {
  await fetch(`/api/admin/tasks/${tid}/move`, { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ dir }) });
  await reloadCurrentGradebook();
}

async function saveTask(tid, closeAfter = true) {
  const ct = document.getElementById('et-ct').value;
  if (ct === 'select') {
    const pendingInp = document.getElementById('et-opt-inp');
    if (pendingInp && pendingInp.value.trim()) addDraftOptsFromInput('et-opt-inp', 'et-opts-box');
  }
  const payload = {
    title: document.getElementById('et-t').value.trim(),
    col_type: ct,
    key: document.getElementById('et-k').value.trim(),
    date_str: document.getElementById('et-dt').value.trim(),
    topic: document.getElementById('et-tp').value.trim(),
    description: document.getElementById('et-ds').value.trim(),
    max_score: Number(document.getElementById('et-m').value || 0),
    visible: document.getElementById('et-vis').checked ? 1 : 0,
  };
  if (ct === 'select') payload.options = DRAFT_TASK_OPTS;
  const ex = document.getElementById('et-ex');
  if (ex && ct === 'formula') payload.formula_expr = ex.value.trim();
  const r = await fetch(`/api/admin/tasks/${tid}`, { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка'); }
  if (closeAfter) closeSideDrawer();
  await reloadCurrentGradebook();
  showToast('Таблица обновлена');
}

async function deleteTask(tid, title) {
  if (!confirm(`Удалить колонку «${title}»?`)) return;
  await fetch(`/api/admin/tasks/${tid}`, { method: 'DELETE' });
  closeSideDrawer();
  await reloadCurrentGradebook();
}


/* ======================== СЕМИНАРСКИЕ МАТЕРИАЛЫ И ЛИТЕРАТУРА КУРСА ======================== */
let OBS_PDFS = [];
async function loadObsidianPdfs() {
  try {
    const r = await fetch('/api/admin/obsidian/pdfs');
    if (r.ok) OBS_PDFS = (await r.json()).files || [];
  } catch {}
}

function fmtBytes(n) {
  if (!n) return '';
  if (n < 1024) return n + ' Б';
  if (n < 1048576) return (n / 1024).toFixed(0) + ' КБ';
  return (n / 1048576).toFixed(1) + ' МБ';
}

function renderMaterialCard(m, canEdit) {
  const catLbl = { problems: 'Задачи', material: 'Материал', literature: 'Литература', general: 'Общее' }[m.category] || 'Файл';
  const catCls = m.category === 'problems' ? 'prob' : (m.category === 'literature' ? 'lit' : 'doc');
  const openUrl = m.has_file ? `/api/materials/${m.id}/file` : m.ext_url;
  const dlUrl = m.has_file ? `/api/materials/${m.id}/file?download=1` : '';
  const fname = m.orig_filename || (m.ext_url ? 'Внешняя ссылка' : '');
  return `
    <div class="mat-card" style="${!m.visible ? 'opacity:0.6;border-style:dashed;' : ''}">
      <div class="mat-top">
        <a class="mat-title" href="${esc(openUrl)}" target="_blank" rel="noopener">
          ${m.has_file ? SVG.fileText : SVG.extLink}
          <span>${esc(m.title)}</span>
        </a>
        <span class="mat-badge ${catCls}">${catLbl}</span>
      </div>
      ${m.description ? `<div style="font-size:0.8rem;color:var(--sub);overflow-wrap:anywhere;">${renderMathText(m.description)}</div>` : ''}
      <div class="mat-foot">
        <div class="mat-meta" title="${esc(fname)}">
          ${fname ? `<span class="mat-fname">${esc(fname)}</span>` : ''}
          ${m.file_size ? `<span class="mat-fsize">${fname ? '· ' : ''}${fmtBytes(m.file_size)}</span>` : ''}
          ${!m.visible ? `<span class="mat-fsize">· скрыто</span>` : ''}
        </div>
        <div class="mat-acts">
          ${m.has_file ? `<a class="btn-ghost" href="${esc(openUrl)}" target="_blank" title="Открыть PDF в браузере">${SVG.extLink}</a>` : ''}
          ${dlUrl ? `<a class="btn-ghost" href="${esc(dlUrl)}" title="Скачать файл">${SVG.down}</a>` : ''}
          ${canEdit ? `<button class="btn-ghost" title="Удалить материал" onclick="deleteMaterial(${m.id})">${SVG.trash}</button>` : ''}
        </div>
      </div>
    </div>
  `;
}

function uploadMaterialFormHtml(courseId, assessId, taskId, defaultCat) {
  const pdfOpts = ['<option value="">— Или выбрать PDF/TeX из vault_science —</option>']
    .concat(OBS_PDFS.map(f => `<option value="${esc(f.path)}">${esc(f.path)} (${fmtBytes(f.size)})</option>`))
    .join('');
  const cats = taskId
    ? `<option value="problems" ${defaultCat==='problems'?'selected':''}>Список задач (PDF)</option><option value="material" ${defaultCat==='material'?'selected':''}>Материалы к семинару</option>`
    : `<option value="literature" ${defaultCat==='literature'?'selected':''}>Литература курса (PDF)</option><option value="general" ${defaultCat==='general'?'selected':''}>Общие материалы / программа</option>`;
  return `
    <div style="margin-top:14px;padding-top:12px;border-top:1px solid var(--border);">
      <div style="font-weight:650;font-size:0.88rem;margin-bottom:8px;">Прикрепить PDF / материал / ссылку</div>
      <div class="field-row">
        <div class="field"><label>Тип</label><select id="um-cat">${cats}</select></div>
        <div class="field"><label>Название (пусто = имя файла)</label><input type="text" id="um-title" placeholder="Например: Листок 1 — Условные ожидания"></div>
      </div>
      <div class="field"><label>Загрузить файл с устройства (PDF / TeX)</label><input type="file" id="um-file" accept=".pdf,.tex"></div>
      <div class="field"><label>Или выбрать готовый файл из vault_science</label><select id="um-vpath">${pdfOpts}</select></div>
      <div class="field"><label>Или внешняя ссылка (необяз.)</label><input type="text" id="um-url" placeholder="https://..."></div>
      <div class="field"><label>Комментарий к файлу (LaTeX $...$ поддерживается)</label><input type="text" id="um-desc" placeholder="Необязательно"></div>
      <div style="display:flex;justify-content:space-between;align-items:center;">
        <label style="display:flex;align-items:center;gap:6px;font-size:0.82rem;cursor:pointer;">
          <input type="checkbox" id="um-vis" checked style="width:auto;"> Видно студентам
        </label>
        <button class="btn-active" onclick="submitUploadMaterial(${courseId}, ${assessId||'null'}, ${taskId||'null'}, this)">${SVG.plus} Добавить материал</button>
      </div>
    </div>
  `;
}

async function submitUploadMaterial(courseId, assessId, taskId, btn) {
  const f = document.getElementById('um-file').files[0];
  const vp = document.getElementById('um-vpath').value;
  const url = document.getElementById('um-url').value.trim();
  if (!f && !vp && !url) return alert('Выберите PDF-файл, файл из vault_science или вставьте ссылку');
  btn.disabled = true;
  try {
    const fd = new FormData();
    fd.append('course_id', String(courseId));
    if (assessId) fd.append('assessment_id', String(assessId));
    if (taskId) fd.append('task_id', String(taskId));
    fd.append('category', document.getElementById('um-cat').value);
    fd.append('title', document.getElementById('um-title').value.trim());
    fd.append('description', document.getElementById('um-desc').value.trim());
    fd.append('ext_url', url);
    fd.append('vault_rel_path', vp);
    fd.append('visible', document.getElementById('um-vis').checked ? '1' : '0');
    if (f) fd.append('file', f);
    const r = await fetch('/api/admin/materials', { method: 'POST', body: fd });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка загрузки'); }
    showToast('Материал добавлен');
    await reloadCurrentGradebook();
    if (taskId) {
      await openTaskMaterialsModal(assessId, taskId);
    } else {
      closeModal('admin-modal-bg');
    }
  } finally { btn.disabled = false; }
}

async function deleteMaterial(mid) {
  if (!confirm('Удалить этот материал?')) return;
  await fetch('/api/admin/materials/' + mid, { method: 'DELETE' });
  showToast('Материал удалён');
  const wasTaskId = window._CUR_MAT_TASK_ID;
  const wasAssessId = window._CUR_MAT_ASSESS_ID;
  await reloadCurrentGradebook();
  if (document.getElementById('admin-modal-bg').classList.contains('show') && wasTaskId) {
    await openTaskMaterialsModal(wasAssessId, wasTaskId);
  }
}

async function openTaskMaterialsModal(aid, tid, defaultCat = 'problems') {
  const a = GB.assessments.find(x => x.id === aid);
  const t = a?.tasks.find(x => x.id === tid);
  if (!t) return;
  const isDisc = isDiscreteAssessment(a);
  window._CUR_MAT_ASSESS_ID = aid;
  window._CUR_MAT_TASK_ID = tid;
  const canEdit = !!GB.can_edit;
  if (canEdit) await loadObsidianPdfs();

  const mats = t.materials || [];
  const probs = mats.filter(m => m.category === 'problems');
  const others = mats.filter(m => m.category !== 'problems');

  document.getElementById('am-title').textContent = `${a.title} · ${t.title}${t.date_str ? ' (' + t.date_str + ')' : ''}`;
  document.getElementById('am-body').innerHTML = `
    ${t.topic ? `<div style="font-size:1.02rem;font-weight:650;margin-bottom:6px;">${esc(t.topic)}</div>` : ''}
    ${t.description ? `<div class="comment-pill" style="margin-bottom:12px;">${renderMathText(t.description)}</div>` : ''}

    ${probs.length ? `
      <div style="margin-bottom:12px;">
        <div style="font-size:0.82rem;font-weight:650;color:var(--amber);margin-bottom:6px;text-transform:uppercase;letter-spacing:0.04em;">Список задач</div>
        <div class="mat-grid">${probs.map(m => renderMaterialCard(m, canEdit)).join('')}</div>
      </div>
    ` : ''}

    ${others.length ? `
      <div style="margin-bottom:10px;">
        <div style="font-size:0.82rem;font-weight:650;color:var(--blue);margin-bottom:6px;text-transform:uppercase;letter-spacing:0.04em;">${isDisc ? 'Материалы к семинару' : 'Прикреплённые материалы'}</div>
        <div class="mat-grid">${others.map(m => renderMaterialCard(m, canEdit)).join('')}</div>
      </div>
    ` : ''}

    ${(canEdit && isDisc) ? `
      <div style="margin-top:12px;padding-top:10px;border-top:1px solid var(--border);">
        <div style="font-weight:650;font-size:0.86rem;margin-bottom:6px;">Дата и тема семинара</div>
        <div class="field-row">
          <div class="field"><label>Дата</label><input type="text" id="qm-dt" value="${esc(t.date_str || '')}" placeholder="09.09.2026"></div>
          <div class="field"><label>Тема</label><input type="text" id="qm-tp" value="${esc(t.topic || '')}" placeholder="Тема занятия"></div>
        </div>
        <div class="field"><label>Описание (LaTeX $...$)</label><textarea id="qm-ds" rows="2">${esc(t.description || '')}</textarea></div>
        <div style="display:flex;justify-content:flex-end;">
          <button onclick="saveQuickTaskMeta(${aid}, ${tid})">Сохранить дату и тему</button>
        </div>
      </div>
    ` : ''}
    ${canEdit ? uploadMaterialFormHtml(GB.group.course_id, aid, tid, defaultCat) : ''}

    <div class="modal-foot"><span></span><button class="btn-active" onclick="closeModal('admin-modal-bg')">Закрыть</button></div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

async function saveQuickTaskMeta(aid, tid) {
  await fetch(`/api/admin/tasks/${tid}`, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      date_str: document.getElementById('qm-dt').value.trim(),
      topic: document.getElementById('qm-tp').value.trim(),
      description: document.getElementById('qm-ds').value.trim(),
    }),
  });
  showToast('Дата и тема сохранены');
  await reloadCurrentGradebook();
  await openTaskMaterialsModal(aid, tid);
}


function startInlineTaskMeta(td, tid, field, initVal) {
  if (td.querySelector('input')) return;
  const origHtml = td.innerHTML;
  const ph = field === 'date_str' ? '09.09' : 'Тема занятия...';
  td.innerHTML = `<input class="inline-inp" type="text" style="width:100%;min-width:85px;text-align:left;" placeholder="${ph}" value="${esc(initVal)}">`;
  const inp = td.querySelector('input');
  inp.focus();
  inp.select();
  let done = false;

  const commit = async (save, nextAction = null) => {
    if (done) return;
    done = true;
    const val = inp.value.trim();
    if (!save || val === String(initVal).trim()) {
      td.innerHTML = origHtml;
      if (nextAction) moveNext(nextAction);
      return;
    }
    const r = await fetch('/api/admin/tasks/' + tid, {
      method: 'PATCH', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ [field]: val }),
    });
    if (!r.ok) { td.innerHTML = origHtml; return showToast('Ошибка сохранения'); }
    await reloadCurrentGradebook();
    showToast('Сохранено');
    if (nextAction) moveNext(nextAction);
  };

  const moveNext = (act) => {
    if (act === 'down') {
      const cells = [...document.querySelectorAll(`td[data-meta-field="${field}"]`)];
      const idx = cells.findIndex(c => Number(c.dataset.tid) === tid);
      if (idx >= 0 && cells[idx + 1]) cells[idx + 1].click();
    } else if (act === 'tab' && field === 'date_str') {
      const topicTd = document.querySelector(`td[data-meta-field="topic"][data-tid="${tid}"]`);
      if (topicTd) topicTd.click();
    }
  };

  inp.addEventListener('blur', () => commit(true));
  inp.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { e.preventDefault(); commit(false); }
    else if (e.key === 'Enter') { e.preventDefault(); commit(true, 'down'); }
    else if (e.key === 'Tab') { e.preventDefault(); commit(true, 'tab'); }
  });
}

function openCourseMaterials() {
  VIEW = 'materials';
  transitionStage(renderCourseMaterials);
}

async function openAddCourseMaterialModal() {
  window._CUR_MAT_TASK_ID = null;
  window._CUR_MAT_ASSESS_ID = null;
  await loadObsidianPdfs();
  document.getElementById('am-title').textContent = `Добавить литературу / материалы · ${GB.group.course_title}`;
  document.getElementById('am-body').innerHTML = uploadMaterialFormHtml(GB.group.course_id, null, null, 'literature');
  document.getElementById('admin-modal-bg').classList.add('show');
}

function renderCourseMaterials() {
  if (!GB) return;
  const canEdit = !!GB.can_edit;
  const cmats = GB.course_materials || [];
  const lit = cmats.filter(m => m.category === 'literature');
  const gen = cmats.filter(m => m.category !== 'literature');

  const isControlWork = (a) => {
    const s = `${a?.title || ''} ${a?.key || ''}`.trim();
    return /контрольн|коллокв|экзамен|зач[её]т|проверочн|(?:^|[^a-zа-яё])(?:кр|kr|exam|midterm|quiz|test)[\s_-]*\d*(?:$|[^a-zа-яё])/i.test(s);
  };
  const visibleMatTasks = (a) => (a.tasks || []).filter(t => t.col_type !== 'param' && t.col_type !== 'select' && t.col_type !== 'formula');
  const sectionsWithTasks = (GB.assessments || []).filter(a => a.kind === 'multi' && !isControlWork(a) && visibleMatTasks(a).length > 0);

  document.getElementById('stage').innerHTML = `
    <div class="crumb-bar">
      <div class="crumbs">
        <button onclick="VIEW='overview';CUR_ASSESS_ID=null;CUR_STUDENT_ID=null;transitionStage(renderOverview,'push')">${SVG.back} Общая таблица</button>
        <div>
          <h2 class="crumb-title">Материалы и литература курса</h2>
          <div class="crumb-sub">${esc(GB.group.course_title)} · ${esc(GB.group.name)}</div>
        </div>
      </div>
      <div class="bar-actions">
        ${canEdit ? `<button class="btn-active" onclick="openAddCourseMaterialModal()">${SVG.plus} Литература / файл курса</button>` : ''}
      </div>
    </div>

    ${(() => {
      const visibleSecs = canEdit
        ? sectionsWithTasks
        : sectionsWithTasks.filter(a => visibleMatTasks(a).some(t => (t.date_str||'').trim() || (t.topic||'').trim() || (t.description||'').trim() || (t.materials||[]).length > 0));
      const hasAnything = lit.length > 0 || gen.length > 0 || visibleSecs.length > 0;
      return `<div class="stu-grid">
        ${lit.length ? `
          <div class="card-panel">
            <h3><span style="display:inline-flex;align-items:center;gap:7px;">${SVG.bookOpen} Литература по курсу (PDF)</span></h3>
            <div class="mat-grid">${lit.map(m => renderMaterialCard(m, canEdit)).join('')}</div>
          </div>
        ` : ''}

        ${gen.length ? `
          <div class="card-panel">
            <h3><span style="display:inline-flex;align-items:center;gap:7px;">${SVG.fileText} Общие материалы и программа</span></h3>
            <div class="mat-grid">${gen.map(m => renderMaterialCard(m, canEdit)).join('')}</div>
          </div>
        ` : ''}

        ${visibleSecs.map(a => {
          const mTasks = visibleMatTasks(a);
          const showProbsCol = canEdit || mTasks.some(t => (t.materials||[]).some(m => m.category === 'problems'));
          const showMatsCol = canEdit || mTasks.some(t => (t.materials||[]).some(m => m.category !== 'problems'));
          return `<div class="card-panel">
            <h3>
              <span>${esc(a.title)} — темы, задачи и конспекты</span>
              <div style="display:flex;gap:7px;flex-wrap:wrap;">
                ${canEdit ? `<button onclick="openSeminarDatesModal(${a.id})" title="Выставить даты с пропуском праздников и дней КР">${SVG.cal} Авто-даты</button>` : ''}
                <button onclick="openAssessment(${a.id})">Открыть таблицу баллов ${SVG.chevR}</button>
              </div>
            </h3>
            <div class="tbl-wrap">
              <table class="gb">
                <thead><tr><th style="width:95px;">Занятие</th><th style="width:105px;">Дата</th><th>Тема</th>${showProbsCol ? '<th>Задачи (PDF)</th>' : ''}${showMatsCol ? '<th>Материалы</th>' : ''}</tr></thead>
                <tbody>
                  ${mTasks.map(t => {
                    const ms = t.materials || [];
                    const ps = ms.filter(m => m.category === 'problems');
                    const os = ms.filter(m => m.category !== 'problems');
                    const canOpenRow = canEdit || ms.length > 0 || !!(t.topic||'').trim() || !!(t.description||'').trim();
                    const linksHtml = (arr) => arr.map(m => {
                      const u = m.has_file ? `/api/materials/${m.id}/file` : m.ext_url;
                      return `<a class="btn" style="padding:3px 8px;font-size:0.78rem;margin:2px;" href="${esc(u)}" target="_blank">${m.has_file ? SVG.fileText : SVG.extLink} ${esc(m.title)}</a>`;
                    }).join('');
                    const addBtn = (cat, tip) => canEdit
                      ? `<button class="btn-ghost" style="padding:2px 5px;vertical-align:middle;" title="${tip}" onclick="event.stopPropagation();openTaskMaterialsModal(${a.id}, ${t.id}, '${cat}')">${SVG.plus}</button>`
                      : '';
                    return `<tr>
                      <td>${canOpenRow ? `<span class="th-clickable" onclick="openTaskMaterialsModal(${a.id}, ${t.id}, 'problems')" title="Открыть карточку занятия"><strong>${esc(t.title)}</strong></span>` : `<strong>${esc(t.title)}</strong>`}</td>
                      <td class="${canEdit?'editable':''}" style="color:var(--sub);white-space:nowrap;${canEdit?'cursor:cell;':''}"
                          data-meta-field="date_str" data-tid="${t.id}"
                          ${canEdit ? `title="Клик — ввести дату (Enter: ниже, Tab: к теме)" onclick="startInlineTaskMeta(this, ${t.id}, 'date_str', ${jsArg(t.date_str||'')})"` : ''}>
                        ${esc(t.date_str || '—')}
                      </td>
                      <td class="${canEdit?'editable':''}" style="${canEdit?'cursor:cell;':''}"
                          data-meta-field="topic" data-tid="${t.id}"
                          ${canEdit ? `title="Клик — ввести тему (Enter: следующий семинар)" onclick="startInlineTaskMeta(this, ${t.id}, 'topic', ${jsArg(t.topic||'')})"` : (canOpenRow ? `onclick="openTaskMaterialsModal(${a.id}, ${t.id}, 'problems')"` : '')}>
                        ${esc(t.topic || '—')}
                      </td>
                      ${showProbsCol ? `<td><div style="display:flex;flex-wrap:wrap;align-items:center;gap:4px;">${ps.length ? linksHtml(ps) : (canEdit ? '' : '<span style="color:var(--border);">—</span>')}${addBtn('problems', 'Прикрепить список задач (PDF)')}</div></td>` : ''}
                      ${showMatsCol ? `<td><div style="display:flex;flex-wrap:wrap;align-items:center;gap:4px;">${os.length ? linksHtml(os) : (canEdit ? '' : '<span style="color:var(--border);">—</span>')}${addBtn('material', 'Прикрепить материалы к семинару')}</div></td>` : ''}
                    </tr>`;
                  }).join('')}
                </tbody>
              </table>
            </div>
          </div>`;
        }).join('')}

        ${!hasAnything ? `<div class="card-panel" style="font-size:0.86rem;color:var(--sub);">${canEdit ? 'Загрузите литературу или материалы к курсу кнопкой выше.' : 'Материалов пока нет.'}</div>` : ''}
      </div>`;
    })()}
  `;
}



/* ======================== АВТОМАТИЧЕСКИЕ ДАТЫ СЕМИНАРОВ (ПРАЗДНИКИ + КР) ======================== */
let _SD_STATE = { aid: 0, tasks: [], holidays: new Set(), krs: new Set(), firstYmd: '', stepDays: 7, fmt: 'dmy4' };

function _parseFlexibleDateToYmd(s) {
  const t = (s || '').trim();
  let m = t.match(/^(\d{2})\.(\d{2})\.(\d{4})$/);
  if (m) return `${m[3]}-${m[2]}-${m[1]}`;
  m = t.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (m) return t;
  m = t.match(/^(\d{2})\.(\d{2})$/);
  if (m) return `${new Date().getFullYear()}-${m[2]}-${m[1]}`;
  return '';
}

function _formatYmdOut(ymd, fmt) {
  const [y, m, d] = ymd.split('-');
  if (fmt === 'dmy2') return `${d}.${m}`;
  if (fmt === 'iso') return ymd;
  return `${d}.${m}.${y}`;
}

function _saveSemSkipsLocal() {
  try {
    localStorage.setItem('dm_sem_skips_' + _SD_STATE.aid, JSON.stringify({
      firstYmd: _SD_STATE.firstYmd,
      stepDays: _SD_STATE.stepDays,
      fmt: _SD_STATE.fmt,
      holidays: [..._SD_STATE.holidays],
      krs: [..._SD_STATE.krs],
    }));
  } catch {}
}

function openSeminarDatesModal(aid) {
  const a = (GB?.assessments || []).find(x => x.id === aid);
  if (!a) return;
  const semTasks = (a.tasks || []).filter(t => t.col_type === 'input');
  if (!semTasks.length) return alert('В этом разделе пока нет занятий/семинаров.');

  let saved = null;
  try { saved = JSON.parse(localStorage.getItem('dm_sem_skips_' + aid) || 'null'); } catch {}

  const parsedFirst = _parseFlexibleDateToYmd(semTasks[0].date_str);
  const now = new Date();
  const todayYmd = `${now.getFullYear()}-${String(now.getMonth()+1).padStart(2,'0')}-${String(now.getDate()).padStart(2,'0')}`;

  _SD_STATE = {
    aid,
    tasks: semTasks,
    holidays: new Set(saved?.holidays || []),
    krs: new Set(saved?.krs || []),
    firstYmd: parsedFirst || saved?.firstYmd || todayYmd,
    stepDays: Number(saved?.stepDays || 7),
    fmt: saved?.fmt || 'dmy4',
  };

  document.getElementById('am-title').textContent = `Даты семинаров · ${a.title} (${semTasks.length} шт.)`;
  document.getElementById('am-body').innerHTML = `
    <div class="field-row">
      <div class="field">
        <label>Дата первого семинара</label>
        <input type="date" id="sd-first" value="${esc(_SD_STATE.firstYmd)}" onchange="_SD_STATE.firstYmd=this.value;renderSeminarDatesPreview()">
      </div>
      <div class="field">
        <label>Периодичность (дней)</label>
        <select id="sd-step" onchange="_SD_STATE.stepDays=Number(this.value||7);renderSeminarDatesPreview()">
          <option value="7" ${_SD_STATE.stepDays===7?'selected':''}>Раз в неделю (7 дн.)</option>
          <option value="14" ${_SD_STATE.stepDays===14?'selected':''}>Раз в 2 недели (14 дн.)</option>
          <option value="3" ${_SD_STATE.stepDays===3?'selected':''}>Каждые 3 дня</option>
          <option value="1" ${_SD_STATE.stepDays===1?'selected':''}>Ежедневно</option>
        </select>
      </div>
    </div>
    <div class="field-row" style="margin-bottom:8px;">
      <div class="field" style="margin-bottom:0;">
        <label>Формат записи даты</label>
        <select id="sd-fmt" onchange="_SD_STATE.fmt=this.value;renderSeminarDatesPreview()">
          <option value="dmy4" ${_SD_STATE.fmt==='dmy4'?'selected':''}>ДД.ММ.ГГГГ (09.09.2026)</option>
          <option value="dmy2" ${_SD_STATE.fmt==='dmy2'?'selected':''}>ДД.ММ (09.09)</option>
          <option value="iso" ${_SD_STATE.fmt==='iso'?'selected':''}>ГГГГ-ММ-ДД (2026-09-09)</option>
        </select>
      </div>
      <div class="field" style="display:flex;align-items:flex-end;margin-bottom:0;">
        <button onclick="_SD_STATE.holidays.clear();_SD_STATE.krs.clear();renderSeminarDatesPreview()" style="width:100%;justify-content:center;">Сбросить пропуски</button>
      </div>
    </div>
    <div style="font-size:0.79rem;color:var(--sub);margin-bottom:8px;">
      Отметьте дни, на которые выпадают <strong>праздники</strong> или <strong>КР</strong> — эти даты пропустятся, а семинары автоматически сдвинутся дальше:
    </div>
    <div id="sd-list-box" style="max-height:46vh;overflow-y:auto;border:1px solid var(--border);border-radius:7px;"></div>
    <div class="modal-foot">
      <button onclick="closeModal('admin-modal-bg')">Отмена</button>
      <button class="btn-active" id="sd-save-btn" onclick="saveSeminarDatesNow()">Применить даты</button>
    </div>
  `;
  renderSeminarDatesPreview();
  document.getElementById('admin-modal-bg').classList.add('show');
}

function toggleSemSkipDate(ymd, kind) {
  if (kind === 'holiday') {
    if (_SD_STATE.holidays.has(ymd)) _SD_STATE.holidays.delete(ymd);
    else { _SD_STATE.holidays.add(ymd); _SD_STATE.krs.delete(ymd); }
  } else {
    if (_SD_STATE.krs.has(ymd)) _SD_STATE.krs.delete(ymd);
    else { _SD_STATE.krs.add(ymd); _SD_STATE.holidays.delete(ymd); }
  }
  renderSeminarDatesPreview();
}

function computeSeminarDateSchedule() {
  const { tasks, holidays, krs, firstYmd, stepDays } = _SD_STATE;
  if (!firstYmd) return { rows: [], assigned: [] };
  const [yy, mm, dd] = firstYmd.split('-').map(Number);
  if (!yy || !mm || !dd) return { rows: [], assigned: [] };

  const rows = [];
  const assigned = [];
  let idx = 0;
  let k = 0;
  while (idx < tasks.length && k < 120) {
    const dt = new Date(yy, mm - 1, dd + k * Math.max(1, stepDays));
    const ymd = `${dt.getFullYear()}-${String(dt.getMonth()+1).padStart(2,'0')}-${String(dt.getDate()).padStart(2,'0')}`;
    const wd = ['Вс','Пн','Вт','Ср','Чт','Пт','Сб'][dt.getDay()];
    const isH = holidays.has(ymd);
    const isK = krs.has(ymd);
    if (isH) {
      rows.push({ ymd, wd, skip: 'holiday', task: null });
    } else if (isK) {
      rows.push({ ymd, wd, skip: 'kr', task: null });
    } else {
      const t = tasks[idx];
      rows.push({ ymd, wd, skip: '', task: t });
      assigned.push({ task_id: t.id, ymd });
      idx++;
    }
    k++;
  }
  return { rows, assigned };
}

function renderSeminarDatesPreview() {
  const box = document.getElementById('sd-list-box');
  if (!box) return;
  const { rows, assigned } = computeSeminarDateSchedule();
  _SD_STATE._assigned = assigned;

  const wRows = rows.map(r => {
    const dispD = _formatYmdOut(r.ymd, _SD_STATE.fmt);
    const isH = r.skip === 'holiday';
    const isK = r.skip === 'kr';
    const rowBg = isH ? 'color-mix(in srgb, var(--amber) 8%, transparent)' : (isK ? 'color-mix(in srgb, var(--red) 9%, transparent)' : 'transparent');
    const lblHtml = r.task
      ? `<strong style="color:var(--accent);min-width:44px;display:inline-block;">${esc(r.task.title)}</strong>` +
        (r.task.topic ? `<span style="font-size:0.76rem;color:var(--sub);margin-left:6px;">${esc(r.task.topic)}</span>` : '')
      : `<span style="font-size:0.79rem;color:${isH?'var(--amber)':'var(--red)'};font-weight:600;">${isH ? 'Праздник (пропуск)' : 'День КР (пропуск)'}</span>`;

    return `
      <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;padding:6px 10px;border-bottom:1px solid var(--border);background:${rowBg};">
        <div style="display:flex;align-items:center;gap:10px;min-width:0;flex:1;">
          <span style="font-variant-numeric:tabular-nums;font-size:0.83rem;color:var(--text);white-space:nowrap;">${esc(dispD)} <span style="color:var(--sub);">${r.wd}</span></span>
          <div style="min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${lblHtml}</div>
        </div>
        <div style="display:flex;gap:5px;flex-shrink:0;">
          <button class="${isH?'btn-active':''}" style="padding:3px 8px;font-size:0.75rem;${isH?'background:var(--amber);border-color:var(--amber);':''}" onclick="toggleSemSkipDate('${r.ymd}','holiday')">Праздник</button>
          <button class="${isK?'btn-red':''}" style="padding:3px 8px;font-size:0.75rem;${isK?'background:color-mix(in srgb, var(--red) 20%, transparent);font-weight:650;':''}" onclick="toggleSemSkipDate('${r.ymd}','kr')">КР</button>
        </div>
      </div>`;
  }).join('');

  box.innerHTML = wRows || '<div style="padding:12px;color:var(--sub);">Укажите дату первого семинара</div>';
  const btn = document.getElementById('sd-save-btn');
  if (btn) btn.textContent = `Применить даты (${assigned.length} сем.)`;
}

async function saveSeminarDatesNow() {
  const assigned = _SD_STATE._assigned || [];
  if (!assigned.length) return;
  _saveSemSkipsLocal();
  const updates = assigned.map(x => ({ task_id: x.task_id, date_str: _formatYmdOut(x.ymd, _SD_STATE.fmt) }));
  const r = await fetch(`/api/admin/assessments/${_SD_STATE.aid}/seminar_dates`, {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ updates }),
  });
  if (!r.ok) { const d = await r.json().catch(()=>({})); return alert(d.detail || 'Ошибка сохранения дат'); }
  closeModal('admin-modal-bg');
  await reloadCurrentGradebook();
  showToast(`Обновлено дат семинаров: ${updates.length}`);
}

function _guessReportKey(asses, kind) {
  for (const a of asses) {
    const hay = `${a.title || ''} ${a.key || ''}`.toLowerCase();
    if (kind === 'kr1' && /(?:^|[^а-яёa-z])(?:кр|kr)[\s_-]*1(?:$|[^0-9])/i.test(hay)) return a.key;
    if (kind === 'kr2' && /(?:^|[^а-яёa-z])(?:кр|kr)[\s_-]*2(?:$|[^0-9])/i.test(hay)) return a.key;
    if (kind === 'sem' && /семинар|семестр|seminar|(?:^|[^а-яёa-z])sem(?:$|[^а-яёa-z])/i.test(hay)) return a.key;
    if (kind === 'alpha' && /alpha|альфа|итог|total/i.test(hay)) return a.key;
  }
  if (kind === 'alpha') {
    const fs = asses.filter(a => a.kind === 'formula');
    if (fs.length) return fs[fs.length - 1].key;
  }
  return '';
}

function openReportExcelModal() {
  if (!GB) return;
  const asses = GB.assessments || [];
  const subGroups = [...new Set((GB.students || []).map(s => (s.group_label || '').trim()).filter(Boolean))].sort();
  const selOpts = (chosen) => `<option value="">— Пусто —</option>` + asses.map(a =>
    `<option value="${esc(a.key)}" ${a.key === chosen ? 'selected' : ''}>${esc(a.title)}</option>`
  ).join('');

  const defGl = GROUP_FILTER || (subGroups.length === 1 ? subGroups[0] : '');
  const defHdr = defGl || (subGroups.length > 1 ? subGroups.join(', ') : (GB.group.name || ''));

  document.getElementById('am-title').textContent = 'Экспорт отчёта Excel (кр1, кр2, семестр, alpha)';
  document.getElementById('am-body').innerHTML = `
    <div style="font-size:0.82rem;color:var(--sub);margin-bottom:11px;line-height:1.45;">
      Один лист, <strong>только значения (без формул и комментариев)</strong>, фамилии по алфавиту, <code>alpha</code> — целое число.
    </div>
    <div class="field-row">
      <div class="field"><label>Столбец «кр1»</label><select id="rx-kr1">${selOpts(_guessReportKey(asses, 'kr1'))}</select></div>
      <div class="field"><label>Столбец «кр2»</label><select id="rx-kr2">${selOpts(_guessReportKey(asses, 'kr2'))}</select></div>
    </div>
    <div class="field-row">
      <div class="field"><label>Столбец «семестр»</label><select id="rx-sem">${selOpts(_guessReportKey(asses, 'sem'))}</select></div>
      <div class="field"><label>Столбец «alpha» (целое число)</label><select id="rx-alp">${selOpts(_guessReportKey(asses, 'alpha'))}</select></div>
    </div>
    <div class="field-row">
      ${subGroups.length > 1 ? `
        <div class="field"><label>Какие студенты</label>
          <select id="rx-gl" onchange="document.getElementById('rx-hdr').value=this.value || ${jsArg(subGroups.join(', '))};">
            <option value="" ${!GROUP_FILTER ? 'selected' : ''}>Все (${GB.students.length} студ.)</option>
            ${subGroups.map(sg => `<option value="${esc(sg)}" ${GROUP_FILTER === sg ? 'selected' : ''}>${esc(sg)}</option>`).join('')}
          </select>
        </div>` : `<input type="hidden" id="rx-gl" value="${esc(defGl)}">`}
      <div class="field"><label>Подпись группы в строке 1</label><input type="text" id="rx-hdr" value="${esc(defHdr)}"></div>
    </div>
    <div class="field" style="display:flex;flex-direction:column;gap:7px;">
      ${subGroups.length > 1 ? `
        <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
          <input type="checkbox" id="rx-subcol" style="width:auto;"> Добавить столбец «группа» (если выбраны все подгруппы)
        </label>` : ''}
      <label style="display:flex;align-items:center;gap:7px;color:var(--text);cursor:pointer;">
        <input type="checkbox" id="rx-zero" style="width:auto;"> Заменять пустые ячейки на 0
      </label>
    </div>
    <div class="modal-foot">
      <button onclick="closeModal('admin-modal-bg')">Отмена</button>
      <button class="btn-active" onclick="downloadReportExcel()">${SVG.down} Скачать .xlsx</button>
    </div>
  `;
  document.getElementById('admin-modal-bg').classList.add('show');
}

function downloadReportExcel() {
  if (!GB) return;
  const qs = new URLSearchParams({
    kr1: document.getElementById('rx-kr1')?.value || '',
    kr2: document.getElementById('rx-kr2')?.value || '',
    sem: document.getElementById('rx-sem')?.value || '',
    alpha: document.getElementById('rx-alp')?.value || '',
    group_label: document.getElementById('rx-gl')?.value || '',
    group_header: (document.getElementById('rx-hdr')?.value || '').trim(),
    empty_zero: document.getElementById('rx-zero')?.checked ? '1' : '0',
    show_subgroup: document.getElementById('rx-subcol')?.checked ? '1' : '0',
  });
  window.location.href = `/api/admin/export/${GB.group.id}/xlsx_report?${qs.toString()}`;
  closeModal('admin-modal-bg');
  showToast('Отчёт Excel сформирован');
}


const _UI_FONT_MAP = {
  'system':         { f: 'system-ui, -apple-system, "Segoe UI", sans-serif', g: '' },
  'serif':          { f: 'Georgia, "Times New Roman", "Liberation Serif", serif', g: '' },
  'mono':           { f: 'ui-monospace, "SF Mono", "JetBrains Mono", monospace', g: '' },
  'inter':          { f: '"Inter", system-ui, -apple-system, sans-serif', g: 'Inter:wght@400;500;600;700' },
  'ibm-plex-sans':  { f: '"IBM Plex Sans", system-ui, -apple-system, sans-serif', g: 'IBM+Plex+Sans:wght@400;500;600;700' },
  'manrope':        { f: '"Manrope", system-ui, -apple-system, sans-serif', g: 'Manrope:wght@400;500;600;700' },
  'onest':          { f: '"Onest", system-ui, -apple-system, sans-serif', g: 'Onest:wght@400;500;600;700' },
  'literata':       { f: '"Literata", Georgia, serif', g: 'Literata:ital,opsz,wght@0,7..72,400;0,7..72,600;0,7..72,700;1,7..72,400' },
  'pt-serif':       { f: '"PT Serif", Georgia, serif', g: 'PT+Serif:ital,wght@0,400;0,700;1,400' },
  'source-serif-4': { f: '"Source Serif 4", Georgia, serif', g: 'Source+Serif+4:ital,wght@0,400;0,600;0,700;1,400' },
  'jetbrains-mono': { f: '"JetBrains Mono", ui-monospace, monospace', g: 'JetBrains+Mono:wght@400;500;600;700' },
};
function _ensureGoogleFontLink(fid) {
  const m = _UI_FONT_MAP[fid];
  if (!m || !m.g) return;
  const lid = 'gf-' + fid;
  if (document.getElementById(lid)) return;
  const ln = document.createElement('link');
  ln.id = lid; ln.rel = 'stylesheet';
  ln.href = 'https://fonts.googleapis.com/css2?family=' + m.g + '&display=swap';
  document.head.appendChild(ln);
}
function _applySiteFontCss(siteKey, fontId, scriptFontId = '') {
  const m = _UI_FONT_MAP[fontId] || _UI_FONT_MAP['system'];
  _ensureGoogleFontLink(fontId);
  document.documentElement.style.setProperty('--app-font', m.f);
  if (scriptFontId !== '') {
    const sm = _UI_FONT_MAP[scriptFontId] || m;
    _ensureGoogleFontLink(scriptFontId);
    document.documentElement.style.setProperty('--yt-script-font', sm.f);
  }
  try { localStorage.setItem('portal_font_' + siteKey, fontId); if (scriptFontId !== '') localStorage.setItem('portal_font_yt_script', scriptFontId); } catch {}
}

(async () => {
  try { _applySiteFontCss('dm', localStorage.getItem('portal_font_dm') || 'system'); } catch {}
  try {
    const r = await fetch('/api/ui_fonts');
    if (r.ok) { const d = await r.json(); _applySiteFontCss('dm', (d.fonts && d.fonts.dm) || 'system'); }
  } catch {}
})();
window.addEventListener('DOMContentLoaded', initApp);
</script>
</body>
</html>
"""


_HTML_RAW = HTML_PAGE.encode("utf-8")
_HTML_GZ = _gz_mod.compress(_HTML_RAW, compresslevel=6)
_HTML_ETAG = _make_etag(_HTML_RAW)

@app.get("/static/katex/{fpath:path}")
def static_katex(fpath: str, req: Request):
    kbase = (pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest")) / "static" / "katex").resolve()
    target = (kbase / fpath).resolve()
    if not str(target).startswith(str(kbase)) or not target.is_file():
        raise HTTPException(404, "Not found")
    suf = target.suffix.lower()
    mtype = {".css": "text/css; charset=utf-8", ".js": "application/javascript; charset=utf-8", ".woff2": "font/woff2"}.get(suf, "application/octet-stream")
    ent = _STATIC_ASSETS.get(fpath)
    if ent is None:
        raw_b = target.read_bytes()
        gz_b = _gz_mod.compress(raw_b, compresslevel=6) if suf in {".css", ".js"} else None
        ent = (raw_b, gz_b, _make_etag(raw_b))
        _STATIC_ASSETS[fpath] = ent
    return _negotiate_bytes(req, ent[0], ent[1], ent[2], mtype, cache_ctrl="public, max-age=31536000, immutable")

@app.get("/")
def index(req: Request):
    return _negotiate_bytes(req, _HTML_RAW, _HTML_GZ, _HTML_ETAG, "text/html; charset=utf-8")


def cli_init_admin():
    import qrcode

    cfg = eng.load_auth_config()
    username = cfg.get("username") or "admin"
    # Генерируем криптостойкий 20-символьный пароль без путающихся символов
    alphabet = "abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789!@#%-_"
    password = "".join(secrets.choice(alphabet) for _ in range(20))
    totp_secret = eng.generate_totp_secret()

    cfg["username"] = username
    cfg["password_hash"] = eng.hash_password(password)
    cfg["totp_secret"] = totp_secret
    cfg["cookie_secret"] = secrets.token_hex(32)
    eng.save_auth_config(cfg)

    issuer = "dm.example.com"
    uri = f"otpauth://totp/{urllib.parse.quote(issuer)}:{urllib.parse.quote(username)}?secret={totp_secret}&issuer={urllib.parse.quote(issuer)}&algorithm=SHA1&digits=6&period=30"

    print("\n" + "=" * 64)
    print("✅ ПРОФИЛЬ ПРЕПОДАВАТЕЛЯ ИНИЦИАЛИЗИРОВАН (сохрани в Vaultwarden!)")
    print("=" * 64)
    print(f"  Сайт:         https://dm.example.com")
    print(f"  Логин:        {username}")
    print(f"  Пароль:       {password}")
    print(f"  TOTP-ключ:    {totp_secret}")
    print(f"  TOTP URI:     {uri}")
    print("=" * 64)
    print("📱 Отсканируй QR-код в Google Authenticator (или добавь TOTP-ключ в Vaultwarden):\n")
    qr = qrcode.QRCode(border=1)
    qr.add_data(uri)
    qr.make(fit=True)
    qr.print_ascii(invert=True)
    print("")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "init-admin":
        cli_init_admin()
        sys.exit(0)
    port = int(os.environ.get("GRADES_PORT", "8093"))
    threading.Thread(target=_obs_push_worker, daemon=True).start()
    uvicorn.run(app, host="127.0.0.1", port=port, access_log=False)
