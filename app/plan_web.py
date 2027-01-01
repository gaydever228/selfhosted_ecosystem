#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["fastapi", "uvicorn", "httpx", "openai", "pypdf", "feedparser", "python-multipart", "cryptography", "icalendar", "recurring-ical-events", "markdown", "pyyaml"]
# ///
import datetime as dt, json, os, pathlib, re, shutil, sqlite3, subprocess, sys, threading, time, urllib.parse, zoneinfo
import feedparser, httpx, yaml
import uvicorn
from fastapi import Body, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, HTMLResponse

import queue
import digest_control, gcal_sync, llm_router, radar_profile, tasks_sync, ui_fonts, youtube_sync

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))

_SYNC_LOCK = threading.Lock()
_SYNC_DIRTY_AT = 0.0
_LAST_PERIODIC_SYNC = 0.0


def mark_obsidian_dirty():
    global _SYNC_DIRTY_AT
    _invalidate_board_cache()
    with _SYNC_LOCK:
        _SYNC_DIRTY_AT = time.time()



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

_BOARD_CACHE_LOCK = threading.Lock()
_BOARD_CACHE = {"ts": 0.0, "raw": b"", "gz": b"", "etag": ""}
_HOME_CACHE_LOCK = threading.Lock()
_HOME_CACHE = {"ts": 0.0, "raw": b"", "gz": b"", "etag": ""}
_WEATHER_CACHE_LOCK = threading.Lock()
_WEATHER_CACHE = {}
_DIGEST_PARSE_CACHE = {"key": "", "data": None}
_STATIC_ASSETS = {}

def _invalidate_board_cache():
    with _BOARD_CACHE_LOCK:
        _BOARD_CACHE["ts"] = 0.0
    with _HOME_CACHE_LOCK:
        _HOME_CACHE["ts"] = 0.0

def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    return con


def background_loop():
    global _SYNC_DIRTY_AT, _LAST_PERIODIC_SYNC
    last_dl_check = 0.0
    while True:
        try:
            now = time.time()
            should_sync = False
            with _SYNC_LOCK:
                if _SYNC_DIRTY_AT > 0 and (now - _SYNC_DIRTY_AT) >= 5.0:
                    should_sync = True
                    _SYNC_DIRTY_AT = 0.0
            if should_sync:
                tasks_sync.sync_obsidian_todo(do_push=True, pull_first=True)
                _LAST_PERIODIC_SYNC = time.time()
            elif (now - _LAST_PERIODIC_SYNC) >= 240.0:
                tasks_sync.sync_obsidian_todo(do_push=True, pull_first=True)
                _LAST_PERIODIC_SYNC = time.time()

            try:
                youtube_sync.flush_dirty_vault_files(min_idle_sec=8.0)
            except Exception as e:
                print(f"[plan_web yt flush warning] {e}", file=sys.stderr, flush=True)

            if (now - last_dl_check) >= 60.0:
                last_dl_check = now
                try:
                    gcal_sync.send_due_deadline_alerts(force=False)
                except Exception as e:
                    print(f"[Deadline alert warning] {e}", file=sys.stderr, flush=True)
        except Exception as e:
            print(f"[plan_web background error] {e}", file=sys.stderr, flush=True)
        time.sleep(2.5)


app = FastAPI(title="План и Календарь (plan.example.com)")
import portal_auth
app.add_middleware(portal_auth.PortalAuthMiddleware, site_title="План и Календарь")


@app.get("/api/board")
def api_board(req: Request):
    now = time.time()
    with _BOARD_CACHE_LOCK:
        if _BOARD_CACHE["raw"] and (now - _BOARD_CACHE["ts"]) < 6.0:
            raw_b, gz_b, etag = _BOARD_CACHE["raw"], _BOARD_CACHE["gz"], _BOARD_CACHE["etag"]
            return _negotiate_bytes(req, raw_b, gz_b, etag, "application/json")
    all_tasks = tasks_sync.list_tasks(include_done=True)
    _done_cnt = {}
    tasks = []
    for _t in all_tasks:
        if _t.get("status") != "done":
            tasks.append(_t)
        else:
            _ck = _t.get("column_key") or "life"
            if _done_cnt.get(_ck, 0) < 15:
                _done_cnt[_ck] = _done_cnt.get(_ck, 0) + 1
                tasks.append(_t)
    with get_db() as con:
        try:
            for _mig in (
                "ALTER TABLE papers_queue ADD COLUMN est_minutes INTEGER DEFAULT 0",
                "ALTER TABLE papers_queue ADD COLUMN page_count INTEGER DEFAULT 0",
                "ALTER TABLE culture_queue ADD COLUMN duration_minutes INTEGER DEFAULT 0",
            ):
                try:
                    con.execute(_mig)
                except sqlite3.OperationalError:
                    pass
            papers = [dict(r) for r in con.execute("""
                SELECT id, title, authors, pub_date, link, substr(COALESCE(summary_ru, ''), 1, 500) AS summary_ru, priority, topic_tags, status, updated_at,
                       COALESCE(est_minutes, 0) AS est_minutes, COALESCE(page_count, 0) AS page_count,
                       COALESCE(source_tag, '') AS source_tag, COALESCE(badge_text, '') AS badge_text, COALESCE(why_ru, '') AS why_ru,
                       CASE
                         WHEN COALESCE(deep_dive_ru, '') LIKE '⏳%' THEN 'queued'
                         WHEN length(COALESCE(deep_dive_ru, '')) > 100 THEN 'ready'
                         ELSE 'none'
                       END AS deep_dive_state
                FROM papers_queue
                WHERE status='queued'
                ORDER BY COALESCE(priority, 2) DESC, updated_at DESC
            """).fetchall()]
        except sqlite3.OperationalError:
            papers = []

        try:
            try:
                con.execute("ALTER TABLE culture_queue ADD COLUMN clarify_requested INTEGER DEFAULT 0")
            except sqlite3.OperationalError:
                pass
            movies = [dict(r) for r in con.execute("""
                SELECT id, media_type, title, orig_title, creator, year, genre, imdb_rating, kp_rating,
                       ext_link, digital_release, substr(COALESCE(summary_ru, ''), 1, 460) AS summary_ru, source_badge, status, updated_at,
                       COALESCE(clarify_requested, 0) AS clarify_requested,
                       COALESCE(enriched, 0) AS enriched,
                       COALESCE(duration_minutes, 0) AS duration_minutes
                FROM culture_queue
                WHERE status='queued' AND media_type='movie'
                ORDER BY updated_at DESC
            """).fetchall()]
            music = [dict(r) for r in con.execute("""
                SELECT id, media_type, title, orig_title, creator, year, genre,
                       ext_link, spotify_url, substr(COALESCE(summary_ru, ''), 1, 460) AS summary_ru, source_badge, status, updated_at,
                       COALESCE(clarify_requested, 0) AS clarify_requested,
                       COALESCE(enriched, 0) AS enriched,
                       COALESCE(duration_minutes, 0) AS duration_minutes
                FROM culture_queue
                WHERE status='queued' AND media_type='music'
                ORDER BY updated_at DESC
            """).fetchall()]
        except sqlite3.OperationalError:
            movies, music = [], []

        sched_cut = (dt.datetime.now(TZ_MSK).date() - dt.timedelta(days=14)).isoformat()
        schedules = [dict(r) for r in con.execute(
            "SELECT * FROM item_schedules WHERE substr(start_iso, 1, 10) >= ? OR is_deadline = 1 ORDER BY start_iso ASC",
            (sched_cut,),
        ).fetchall()]

    deadlines = gcal_sync.get_active_deadlines(include_all_future=True)
    settings = gcal_sync.load_plan_settings()
    payload = {
        "tasks": tasks,
        "papers": papers,
        "movies": movies,
        "music": music,
        "schedules": schedules,
        "deadlines": deadlines,
        "settings": settings,
        "gcal_colors": gcal_sync.GCAL_COLOR_NAMES,
        "writable_calendars": gcal_sync.list_writable_calendars_meta(),
    }
    raw_b = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz_b = _gz_mod.compress(raw_b, compresslevel=6)
    etag = _make_etag(raw_b)
    with _BOARD_CACHE_LOCK:
        _BOARD_CACHE.update({"ts": time.time(), "raw": raw_b, "gz": gz_b, "etag": etag})
    return _negotiate_bytes(req, raw_b, gz_b, etag, "application/json")


@app.post("/api/tasks")
def api_create_task(payload: dict = Body(...)):
    title = (payload.get("title") or "").strip()
    if not title:
        raise HTTPException(400, "Введите название задачи")
    row, created = tasks_sync.add_task(
        title=title,
        column_key=payload.get("column_key") or "life",
        notes=payload.get("notes") or "",
        person=payload.get("person") or "",
        link=payload.get("link") or "",
        priority=int(payload.get("priority") or 2),
        est_minutes=int(payload.get("est_minutes") or 60),
        due_date=payload.get("due_date") or "",
    )
    mark_obsidian_dirty()
    return {"ok": True, "created": created, "task": row}


@app.patch("/api/tasks/{task_id}")
def api_update_task(task_id: int, payload: dict = Body(...)):
    row = tasks_sync.update_task(task_id, **payload)
    if not row:
        raise HTTPException(404, "Задача не найдена")
    mark_obsidian_dirty()

    cal_synced = False
    cal_moved = False
    sync_fields = {"due_date", "title", "column_key", "notes"} & set((payload or {}).keys())
    if sync_fields:
        with get_db() as con:
            linked = [dict(r) for r in con.execute(
                "SELECT * FROM item_schedules WHERE item_type='task' AND item_id=? ORDER BY start_iso ASC",
                (str(task_id),),
            ).fetchall()]
        if linked:
            new_due = str(row.get("due_date") or "").strip()[:10]
            can_move_date = (len(linked) == 1 and "due_date" in payload and bool(re.fullmatch(r"\d{4}-\d{2}-\d{2}", new_due)))
            for sc in linked:
                upd_kw = {}
                if "title" in payload and row.get("title") and row["title"] != sc.get("title"):
                    upd_kw["summary"] = row["title"]
                if "column_key" in payload and row.get("column_key") and row["column_key"] != sc.get("column_key"):
                    upd_kw["column_key"] = row["column_key"]
                if "notes" in payload and (row.get("notes") or "") != (sc.get("notes") or ""):
                    upd_kw["description"] = row.get("notes") or ""
                if can_move_date:
                    old_start_s = str(sc.get("start_iso") or "")
                    old_date_s = old_start_s[:10]
                    if old_date_s != new_due:
                        try:
                            new_d = dt.date.fromisoformat(new_due)
                            is_ad = bool(sc.get("all_day"))
                            if is_ad:
                                old_sd = dt.date.fromisoformat(old_date_s)
                                old_ed_s = str(sc.get("end_iso") or "")[:10]
                                old_ed = dt.date.fromisoformat(old_ed_s) if re.fullmatch(r"\d{4}-\d{2}-\d{2}", old_ed_s) else (old_sd + dt.timedelta(days=1))
                                dur_d = max(1, (old_ed - old_sd).days)
                                upd_kw["start_iso"] = new_d.isoformat()
                                upd_kw["end_iso"] = (new_d + dt.timedelta(days=dur_d)).isoformat()
                                upd_kw["all_day"] = True
                            else:
                                old_sdt = gcal_sync._parse_iso_dt(old_start_s)
                                old_edt = gcal_sync._parse_iso_dt(str(sc.get("end_iso") or old_start_s))
                                dur_td = old_edt - old_sdt
                                if dur_td.total_seconds() <= 0:
                                    dur_td = dt.timedelta(hours=1)
                                new_sdt = dt.datetime(new_d.year, new_d.month, new_d.day, old_sdt.hour, old_sdt.minute, old_sdt.second, tzinfo=TZ_MSK)
                                new_edt = new_sdt + dur_td
                                upd_kw["start_iso"] = new_sdt.isoformat()
                                upd_kw["end_iso"] = new_edt.isoformat()
                                upd_kw["all_day"] = False
                        except Exception as e:
                            print(f"[task->gcal date shift warning] {e}", file=sys.stderr, flush=True)
                if upd_kw:
                    try:
                        gcal_sync.update_calendar_event(
                            calendar_id=sc["calendar_id"],
                            gcal_event_id=sc["gcal_event_id"],
                            sync_async=True,
                            **upd_kw,
                        )
                        cal_synced = True
                        if "start_iso" in upd_kw:
                            cal_moved = True
                    except Exception as e:
                        print(f"[task->gcal sync warning] {e}", file=sys.stderr, flush=True)
            if cal_synced:
                _invalidate_board_cache()

    return {"ok": True, "task": row, "calendar_synced": cal_synced, "calendar_moved": cal_moved}


@app.delete("/api/tasks/{task_id}")
def api_delete_task(task_id: int):
    tasks_sync.delete_task(task_id)
    mark_obsidian_dirty()
    return {"ok": True}


@app.post("/api/papers/{paper_id:path}/status")
def api_paper_status(paper_id: str, payload: dict = Body(...)):
    st = payload.get("status")
    if st not in {"queued", "read", "rejected", "suggested"}:
        raise HTTPException(400, "Invalid status")
    today = dt.datetime.now(TZ_MSK).date().isoformat()
    with get_db() as con:
        con.execute("UPDATE papers_queue SET status=?, updated_at=? WHERE id=?", (st, today, paper_id))
        con.execute("INSERT OR IGNORE INTO seen VALUES (?, ?)", (paper_id, today))
        con.commit()
    _invalidate_board_cache()
    return {"ok": True}


@app.post("/api/papers/{paper_id:path}/deep_dive")
def api_paper_deep_dive(paper_id: str):
    import llm_router, papers_web
    with get_db() as con:
        row = con.execute("SELECT id, title, deep_dive_ru FROM papers_queue WHERE id=?", (paper_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Статья не найдена")
        cur_dd = (row["deep_dive_ru"] or "").strip()
        if len(cur_dd) > 100 and not cur_dd.startswith("⏳"):
            return {"ok": True, "state": "ready"}
        if cur_dd.startswith("⏳"):
            return {"ok": True, "state": "queued"}
        placeholder = (
            "⏳ **В очереди на глубокий разбор у флагмана (`Gemini-4-Hydrogen`):**\n"
            "Запрос принят с plan.example.com! Проверяю доступность `Gemini-4-Hydrogen`..."
        )
        con.execute("UPDATE papers_queue SET deep_dive_ru=? WHERE id=?", (placeholder, paper_id))
        con.commit()

    llm_router.send_log_to_matrix(
        f"📥 **Запрошен глубокий разбор PDF (plan.example.com):**\n"
        f"- Статья: **«{row['title']}»** (`{paper_id}`)\n"
        f"- Статус: добавлено в очередь, проверяю элитные модели..."
    )
    threading.Thread(target=papers_web.execute_deep_dive_sync, args=(paper_id, False), daemon=True).start()
    _invalidate_board_cache()
    return {"ok": True, "state": "queued"}


@app.post("/api/culture/{cid:path}/clarify")
def api_culture_clarify(cid: str):
    import culture_web, llm_router
    today = dt.datetime.now(TZ_MSK).date().isoformat()
    with get_db() as con:
        try:
            con.execute("ALTER TABLE culture_queue ADD COLUMN clarify_requested INTEGER DEFAULT 0")
        except sqlite3.OperationalError:
            pass
        row = con.execute("SELECT id, title, media_type, clarify_requested FROM culture_queue WHERE id=?", (cid,)).fetchone()
        if not row:
            raise HTTPException(404, "Карточка не найдена")
        already = bool(row["clarify_requested"])
        con.execute("UPDATE culture_queue SET clarify_requested=1, enriched=0, updated_at=? WHERE id=?", (today, cid))
        con.commit()

    if not already:
        llm_router.send_log_to_matrix(
            f"🔎 **Запрошено уточнение данных (plan.example.com):**\n"
            f"- Позиция: **«{row['title']}»** (`{row['media_type']}`)\n"
            f"- Статус: добавлено в очередь наведению справок через SearXNG + КП/IMDb/Spotify."
        )
        def _bg():
            if not culture_web._llm_lock_is_busy():
                culture_web.clarify_culture_item(cid)
                _invalidate_board_cache()
        threading.Thread(target=_bg, daemon=True).start()
    _invalidate_board_cache()
    return {"ok": True, "already": already}


@app.post("/api/queue/duration")
def api_set_queue_duration(payload: dict = Body(...)):
    itype = (payload.get("item_type") or "").strip()
    iid = (payload.get("item_id") or "").strip()
    mins = max(10, min(480, int(payload.get("minutes") or 0)))
    if not iid or itype not in {"paper", "culture"}:
        raise HTTPException(400, "Нужны item_type (paper|culture), item_id и minutes")
    with get_db() as con:
        if itype == "paper":
            con.execute("UPDATE papers_queue SET est_minutes=? WHERE id=?", (mins, iid))
        else:
            con.execute("UPDATE culture_queue SET duration_minutes=? WHERE id=?", (mins, iid))
        con.commit()
    _invalidate_board_cache()
    return {"ok": True, "minutes": mins}


@app.post("/api/papers/{paper_id:path}/priority")
def api_paper_priority(paper_id: str, payload: dict = Body(...)):
    prio = max(1, min(3, int(payload.get("priority") or 2)))
    today = dt.datetime.now(TZ_MSK).date().isoformat()
    with get_db() as con:
        con.execute("UPDATE papers_queue SET priority=?, updated_at=? WHERE id=?", (prio, today, paper_id))
        con.commit()
    _invalidate_board_cache()
    return {"ok": True}


@app.post("/api/culture/{cid:path}/rate")
def api_culture_rate(cid: str, payload: dict = Body(...)):
    rating = max(0, min(10, int(payload.get("rating") or 0)))
    note = (payload.get("note") or "").strip()
    status = payload.get("status") or ("done" if rating > 0 else "done")
    today = dt.datetime.now(TZ_MSK).date().isoformat()
    with get_db() as con:
        row = con.execute("SELECT user_note FROM culture_queue WHERE id=?", (cid,)).fetchone()
        if not row:
            raise HTTPException(404, "Карточка не найдена")
        final_note = note if note else (row["user_note"] or "")
        con.execute(
            "UPDATE culture_queue SET status=?, user_rating=?, user_note=?, updated_at=? WHERE id=?",
            (status, rating, final_note, today, cid),
        )
        con.commit()
    _invalidate_board_cache()
    return {"ok": True}


@app.get("/api/calendar/events")
def api_calendar_events(
    start: str = Query(...),
    end: str = Query(...),
    refresh: int = Query(0),
):
    data = gcal_sync.list_calendar_events(start, end, force_refresh=bool(refresh))
    with get_db() as con:
        schedules = [dict(r) for r in con.execute("SELECT * FROM item_schedules ORDER BY start_iso ASC").fetchall()]
        done_task_ids = [str(r[0]) for r in con.execute("SELECT id FROM tasks WHERE status='done'").fetchall()]
    deadlines = gcal_sync.get_active_deadlines(include_all_future=True)
    return {**data, "schedules": schedules, "deadlines": deadlines, "done_task_ids": done_task_ids}


def _calc_est_minutes(start_s: str, end_s: str, all_day: bool) -> int:
    if all_day:
        return 60
    try:
        s_dt = gcal_sync._parse_iso_dt(start_s)
        e_dt = gcal_sync._parse_iso_dt(end_s)
        mins = int((e_dt - s_dt).total_seconds() // 60)
        return max(15, min(480, mins)) if mins > 0 else 60
    except Exception:
        return 60


def _resolve_personal_col(task_col: str, ev_col: str) -> str:
    if task_col in tasks_sync.VALID_PERSONAL_KEYS:
        return task_col
    if ev_col in tasks_sync.VALID_PERSONAL_KEYS:
        return ev_col
    return "science" if ev_col == "papers" else "life"


@app.post("/api/calendar/events")
def api_calendar_create(payload: dict = Body(...)):
    title = (payload.get("title") or "").strip()
    start = (payload.get("start") or "").strip()
    end = (payload.get("end") or "").strip()
    if not (title and start and end):
        raise HTTPException(400, "Укажите название, начало и окончание события")

    col_key = payload.get("column_key") or "life"
    all_day = bool(payload.get("all_day", False))
    desc = payload.get("description") or ""
    item_type = payload.get("item_type") or "standalone"
    item_id = str(payload.get("item_id") or "")

    if payload.get("as_task") and not item_id:
        t_col = _resolve_personal_col(str(payload.get("task_column_key") or ""), col_key)
        est_m = _calc_est_minutes(start, end, all_day)
        task_row, _ = tasks_sync.add_task(
            title=title,
            column_key=t_col,
            notes=desc,
            est_minutes=est_m,
            due_date=start[:10],
        )
        item_type = "task"
        item_id = str(task_row["id"])
        mark_obsidian_dirty()

    rec_raw = payload.get("recurrence")
    rrule = None
    if isinstance(rec_raw, dict) and rec_raw.get("freq"):
        rrule = gcal_sync.build_rrule(
            freq=rec_raw.get("freq"),
            byday=rec_raw.get("byday"),
            interval=int(rec_raw.get("interval") or 1),
            until_date=rec_raw.get("until") or "",
            all_day=all_day,
        )
    try:
        ev = gcal_sync.create_calendar_event(
            summary=title,
            start_iso=start,
            end_iso=end,
            column_key=col_key,
            description=desc,
            all_day=all_day,
            is_deadline=bool(payload.get("is_deadline", False)),
            warn_days=payload.get("warn_days"),
            item_type=item_type,
            item_id=item_id,
            sync_async=(not bool(rrule)),
            recurrence=rrule,
            calendar_id_override=(payload.get("calendar_id") or "").strip(),
        )
        if item_type == "task" and str(item_id).isdigit() and not payload.get("as_task"):
            try:
                tasks_sync.update_task(int(item_id), due_date=start[:10])
                mark_obsidian_dirty()
            except Exception as e:
                print(f"[gcal->task create due sync warning] {e}", file=sys.stderr, flush=True)
        _invalidate_board_cache()
        return {"ok": True, "event": ev}
    except Exception as e:
        raise HTTPException(502, str(e))


@app.patch("/api/calendar/events")
def api_calendar_update(payload: dict = Body(...)):
    cal_id = (payload.get("calendar_id") or "").strip()
    ev_id = (payload.get("gcal_event_id") or "").strip()
    if not (cal_id and ev_id):
        raise HTTPException(400, "Нужны calendar_id и gcal_event_id")

    new_item_type = None
    new_item_id = None
    if "as_task" in payload:
        want_task = bool(payload.get("as_task"))
        with get_db() as con:
            sc = con.execute("SELECT * FROM item_schedules WHERE calendar_id=? AND gcal_event_id=?", (cal_id, ev_id)).fetchone()
            sc = dict(sc) if sc else None

        cur_type = (sc.get("item_type") if sc else "") or ""
        cur_id = (sc.get("item_id") if sc else "") or ""
        task_exists = False
        if cur_type == "task" and str(cur_id).isdigit():
            with get_db() as con:
                task_exists = bool(con.execute("SELECT 1 FROM tasks WHERE id=?", (int(cur_id),)).fetchone())

        if want_task:
            col_key = payload.get("column_key") or (sc.get("column_key") if sc else "life")
            t_col = _resolve_personal_col(str(payload.get("task_column_key") or ""), col_key)
            t_title = (payload.get("title") or (sc.get("title") if sc else "") or "Задача").strip()
            t_desc = payload.get("description")
            if task_exists:
                tasks_sync.update_task(
                    int(cur_id),
                    title=t_title,
                    column_key=t_col,
                    notes=t_desc,
                )
                new_item_type = "task"
                new_item_id = str(cur_id)
                mark_obsidian_dirty()
            elif cur_type not in {"culture", "paper"}:
                st_s = payload.get("start") or (sc.get("start_iso") if sc else "")
                en_s = payload.get("end") or (sc.get("end_iso") if sc else "")
                all_d = bool(payload.get("all_day")) if payload.get("all_day") is not None else bool(sc and sc.get("all_day"))
                est_m = _calc_est_minutes(st_s, en_s, all_d)
                task_row, _ = tasks_sync.add_task(
                    title=t_title,
                    column_key=t_col,
                    notes=t_desc or "",
                    est_minutes=est_m,
                    due_date=(st_s or "")[:10],
                )
                new_item_type = "task"
                new_item_id = str(task_row["id"])
                mark_obsidian_dirty()
        else:
            if cur_type == "task":
                new_item_type = "standalone"
                new_item_id = ""
    elif payload.get("start"):
        with get_db() as con:
            id_row_u = con.execute("SELECT real_id FROM gcal_id_map WHERE local_id=?", (ev_id,)).fetchone()
            eff_ev_u = id_row_u["real_id"] if id_row_u else ev_id
            sc_u = con.execute(
                "SELECT item_type, item_id FROM item_schedules WHERE calendar_id=? AND gcal_event_id IN (?, ?)",
                (cal_id, ev_id, eff_ev_u),
            ).fetchone()
        if sc_u and sc_u["item_type"] == "task" and str(sc_u["item_id"]).isdigit():
            try:
                tasks_sync.update_task(int(sc_u["item_id"]), due_date=str(payload["start"])[:10])
                mark_obsidian_dirty()
            except Exception as e:
                print(f"[gcal->task move due sync warning] {e}", file=sys.stderr, flush=True)

    if payload.get("start") and "as_task" in payload and bool(payload.get("as_task")):
        with get_db() as con:
            id_row_m2 = con.execute("SELECT real_id FROM gcal_id_map WHERE local_id=?", (ev_id,)).fetchone()
            eff_ev_m2 = id_row_m2["real_id"] if id_row_m2 else ev_id
            sc_m2 = con.execute(
                "SELECT item_type, item_id FROM item_schedules WHERE calendar_id=? AND gcal_event_id IN (?, ?)",
                (cal_id, ev_id, eff_ev_m2),
            ).fetchone()
        t_id_sync = new_item_id or (str(sc_m2["item_id"]) if (sc_m2 and sc_m2["item_type"] == "task") else "")
        if str(t_id_sync).isdigit():
            try:
                tasks_sync.update_task(int(t_id_sync), due_date=str(payload["start"])[:10])
                mark_obsidian_dirty()
            except Exception as e:
                print(f"[gcal->task edit due sync warning] {e}", file=sys.stderr, flush=True)

    try:
        res = gcal_sync.update_calendar_event(
            calendar_id=cal_id,
            gcal_event_id=ev_id,
            summary=payload.get("title"),
            start_iso=payload.get("start"),
            end_iso=payload.get("end"),
            all_day=payload.get("all_day"),
            column_key=payload.get("column_key"),
            description=payload.get("description"),
            is_deadline=payload.get("is_deadline"),
            warn_days=payload.get("warn_days"),
            item_type=new_item_type,
            item_id=new_item_id,
            sync_async=True,
            target_calendar_id=(payload.get("target_calendar_id") or "").strip(),
        )
        _invalidate_board_cache()
        return res
    except Exception as e:
        raise HTTPException(502, str(e))


@app.delete("/api/calendar/events")
def api_calendar_delete(payload: dict = Body(...)):
    cal_id = (payload.get("calendar_id") or "").strip()
    ev_id = (payload.get("gcal_event_id") or "").strip()
    rec_id = (payload.get("recurring_event_id") or "").strip()
    del_mode = (payload.get("delete_mode") or "single").strip().lower()
    cutoff_date = (payload.get("cutoff_date") or "").strip()
    if not (cal_id and (ev_id or rec_id)):
        raise HTTPException(400, "Нужны calendar_id и gcal_event_id")
    try:
        use_async = not (rec_id and del_mode in {"from_date", "all"})
        _res = gcal_sync.delete_calendar_event(
            cal_id, ev_id or rec_id,
            sync_async=use_async,
            recurring_event_id=rec_id,
            delete_mode=del_mode,
            cutoff_date=cutoff_date,
        )
        _invalidate_board_cache()
        return _res
    except Exception as e:
        raise HTTPException(502, str(e))


@app.get("/api/ui_fonts")
def api_get_ui_fonts():
    return ui_fonts.get_payload()


@app.post("/api/ui_fonts")
def api_save_ui_fonts(payload: dict = Body(...)):
    saved = ui_fonts.save_site_fonts(payload)
    return {"ok": True, "fonts": saved, "catalog": ui_fonts.FONT_CATALOG}


@app.get("/api/settings")
def api_get_settings():
    return {
        "settings": gcal_sync.load_plan_settings(),
        "gcal_colors": gcal_sync.GCAL_COLOR_NAMES,
        "extra_google_calendars_meta": gcal_sync.list_extra_google_calendars_meta(),
    }


@app.post("/api/settings")
def api_save_settings(payload: dict = Body(...)):
    saved = gcal_sync.save_plan_settings(payload)
    _invalidate_board_cache()
    return {"ok": True, "settings": saved}


@app.post("/api/sync/obsidian")
def api_sync_obsidian_now():
    changed = tasks_sync.sync_obsidian_todo(do_push=True, pull_first=True)
    _invalidate_board_cache()
    return {"ok": True, "changed": changed}


@app.post("/api/deadlines/test_alert")
def api_test_deadline_alert(payload: dict = Body(default={})):
    room_ovr = str((payload or {}).get("room") or "").strip()
    try:
        res = gcal_sync.send_test_deadline_ping(room_override=room_ovr)
        return {"ok": True, **res}
    except Exception as e:
        raise HTTPException(502, str(e))



# =====================================================================
# ДАННЫЕ ГЛАВНОЙ СТРАНИЦЫ (ПОГОДА, ДАЙДЖЕСТ, НОВИНКИ, ПОИСК, ДАЙАНА)
# =====================================================================
def _wmo_info(code: int):
    c = int(code or 0)
    if c == 0:
        return "sun", "Ясно"
    if c in {1, 2}:
        return "partly", "Переменная облачность"
    if c == 3:
        return "cloud", "Пасмурно"
    if c in {45, 48}:
        return "fog", "Туман"
    if c in {51, 53, 55, 56, 57}:
        return "rain", "Морось"
    if c in {61, 63, 65, 66, 67, 80, 81, 82}:
        return "rain", "Дождь"
    if c in {71, 73, 75, 77, 85, 86}:
        return "snow", "Снег"
    if c in {95, 96, 99}:
        return "storm", "Гроза"
    return "cloud", "Облачно"


def _fetch_weather_cached(city: str, lat: float, lon: float):
    ckey = (city, round(float(lat), 3), round(float(lon), 3))
    now = time.time()
    with _WEATHER_CACHE_LOCK:
        hit = _WEATHER_CACHE.get(ckey)
        if hit and (now - hit["ts"]) < 1200:
            return hit["data"]

    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "timezone": "Europe/Moscow",
        "wind_speed_unit": "ms",
        "forecast_days": 5,
        "current": "temperature_2m,apparent_temperature,weather_code,wind_speed_10m,relative_humidity_2m",
        "hourly": "temperature_2m,weather_code,precipitation_probability",
        "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max",
    }
    raw = None
    for use_proxy in (False, True):
        try:
            with httpx.Client(timeout=8.0, trust_env=use_proxy) as client:
                r = client.get(url, params=params)
                r.raise_for_status()
                raw = r.json()
                break
        except Exception:
            continue

    if not raw:
        with _WEATHER_CACHE_LOCK:
            if ckey in _WEATHER_CACHE:
                return _WEATHER_CACHE[ckey]["data"]
        return {"ok": False, "city": city}

    cur = raw.get("current") or {}
    c_ico, c_txt = _wmo_info(cur.get("weather_code", 0))
    today_ymd = dt.datetime.now(TZ_MSK).date().isoformat()

    hr = raw.get("hourly") or {}
    h_times = hr.get("time") or []
    h_temps = hr.get("temperature_2m") or []
    h_codes = hr.get("weather_code") or []
    h_probs = hr.get("precipitation_probability") or []

    slots_out = []
    for lbl, hr_str in (("Утро", "09:00"), ("День", "15:00"), ("Вечер", "21:00")):
        target = f"{today_ymd}T{hr_str}"
        if target in h_times:
            idx = h_times.index(target)
            ico, _ = _wmo_info(h_codes[idx] if idx < len(h_codes) else 0)
            slots_out.append({
                "label": lbl,
                "temp": round(float(h_temps[idx])) if idx < len(h_temps) and h_temps[idx] is not None else None,
                "icon": ico,
                "pop": int(h_probs[idx] or 0) if idx < len(h_probs) else 0,
            })

    dl = raw.get("daily") or {}
    d_dates = dl.get("time") or []
    d_max = dl.get("temperature_2m_max") or []
    d_min = dl.get("temperature_2m_min") or []
    d_codes = dl.get("weather_code") or []
    d_pop = dl.get("precipitation_probability_max") or []
    wds = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]

    days_out = []
    for i in range(1, min(5, len(d_dates))):
        try:
            wd = wds[dt.date.fromisoformat(d_dates[i]).weekday()]
        except Exception:
            wd = d_dates[i][5:]
        ico, _ = _wmo_info(d_codes[i] if i < len(d_codes) else 0)
        days_out.append({
            "date": d_dates[i],
            "wd": wd,
            "icon": ico,
            "tmin": round(float(d_min[i])) if i < len(d_min) and d_min[i] is not None else None,
            "tmax": round(float(d_max[i])) if i < len(d_max) and d_max[i] is not None else None,
            "pop": int(d_pop[i] or 0) if i < len(d_pop) else 0,
        })

    data = {
        "ok": True,
        "city": city,
        "temp": round(float(cur.get("temperature_2m") or 0)),
        "feels": round(float(cur.get("apparent_temperature") or 0)),
        "wind": round(float(cur.get("wind_speed_10m") or 0), 1),
        "humidity": int(cur.get("relative_humidity_2m") or 0),
        "icon": c_ico,
        "desc": c_txt,
        "slots": slots_out,
        "days": days_out,
    }
    with _WEATHER_CACHE_LOCK:
        _WEATHER_CACHE[ckey] = {"ts": now, "data": data}
    return data


def _parse_latest_morning_digest():
    out_dir = HOME / "out"
    files = sorted(out_dir.glob("*_morning.md"), reverse=True) if out_dir.is_dir() else []
    if not files:
        return {"date": "", "sections": {"world": [], "habr": [], "tech": [], "nplus1": []}, "ai_radar": []}

    fp = files[0]
    ckey = f"{fp.name}:{int(fp.stat().st_mtime)}"
    if _DIGEST_PARSE_CACHE["key"] == ckey and _DIGEST_PARSE_CACHE["data"] is not None:
        return _DIGEST_PARSE_CACHE["data"]

    raw = fp.read_text(encoding="utf-8", errors="ignore")
    raw = raw.split("## 📊 Лог работы")[0]
    digest_date = fp.name[:10]

    sections = {"world": [], "habr": [], "tech": [], "nplus1": []}
    ai_radar = []

    blocks = re.split(r"^##\s+", raw, flags=re.M)
    for blk in blocks[1:]:
        lines = blk.splitlines()
        if not lines:
            continue
        hdr = lines[0].strip()
        body = "\n".join(lines[1:]).strip()
        low = hdr.lower()

        if "радар ии-моделей" in low:
            for ln in body.splitlines():
                s = ln.strip()
                if s and not s.startswith("#"):
                    ai_radar.append(s)
            continue

        sec_key = None
        if "политика" in low or "мировые новости" in low:
            sec_key = "world"
        elif "хабр" in low:
            sec_key = "habr"
        elif "техника" in low or "железо" in low:
            sec_key = "tech"
        elif "n+1" in low or "quanta" in low:
            sec_key = "nplus1"
        if not sec_key:
            continue

        items = []
        cur_item = None
        for ln in body.splitlines():
            m = re.match(r"^-\s+\*\*\[(.+?)\]\((https?://[^)]+)\)\*\*(?:\s+`\[([^\]]+)\]`)?(?:\s+\((\d+/5)\))?", ln.strip())
            if m:
                if cur_item:
                    items.append(cur_item)
                cur_item = {
                    "title": m.group(1).strip(),
                    "url": m.group(2).strip(),
                    "date": (m.group(3) or "").strip(),
                    "score": (m.group(4) or "").strip(),
                    "summary": "",
                    "why": "",
                }
            elif cur_item and ln.strip():
                s_ln = ln.strip()
                m_why = re.match(r"^\*Почему в подборке:\*\s*(.+)$", s_ln)
                if m_why:
                    cur_item["why"] = m_why.group(1).strip()
                else:
                    cur_item["summary"] = (cur_item["summary"] + " " + s_ln).strip()
        if cur_item:
            items.append(cur_item)
        sections[sec_key] = items[:10]

    parsed = {"date": digest_date, "sections": sections, "ai_radar": ai_radar[:14]}
    _DIGEST_PARSE_CACHE["key"] = ckey
    _DIGEST_PARSE_CACHE["data"] = parsed
    return parsed


def _extract_recent_ai_radar_changes(days_back: int = 5):
    """Извлекает из свежих *_morning.md только реальные изменения и новинки ИИ-моделей (без стека, цен и 'без изменений')."""
    out_dir = HOME / "out"
    if not out_dir.is_dir():
        return []
    cutoff_ymd = (dt.datetime.now(TZ_MSK).date() - dt.timedelta(days=days_back)).isoformat()
    files = sorted(out_dir.glob("*_morning.md"), reverse=True)[:days_back + 1]
    events = []
    seen_keys = set()

    skip_phrases = (
        "рабочий стек в строю", "цены математического ядра", "не появилось",
        "без изменений", "новых релизов за сутки нет", "громких новинок за сутки нет",
        "проверка каталога пропущена", "не отдал список", "не удалось спарсить",
        "каталог hf временно недоступен",
    )

    def _add(kind, platform, name, detail="", url="", date_s="", is_free=False):
        clean_n = re.sub(r"[`*]", "", (name or "")).strip()
        if not clean_n or clean_n.startswith(":") or len(clean_n) < 3 or clean_n.lower() in {"free", "openrouter", "google", "opencode", "z.ai"}:
            return
        k = (kind, platform.lower(), clean_n.lower())
        if k in seen_keys:
            return
        seen_keys.add(k)
        events.append({
            "kind": kind, "platform": platform, "name": clean_n,
            "detail": detail.strip(), "url": url.strip(), "date": date_s, "is_free": bool(is_free),
        })

    for fp in files:
        fdate = fp.name[:10]
        if fdate < cutoff_ymd:
            continue
        raw = fp.read_text(encoding="utf-8", errors="ignore").split("## 📊 Лог работы")[0]
        m_sec = re.search(r"^##\s+🤖\s*Радар ИИ-моделей[^\n]*\n([\s\S]*?)(?=^##\s+|\Z)", raw, re.M)
        if not m_sec:
            continue
        for ln in m_sec.group(1).splitlines():
            s = ln.strip()
            if not s.startswith("- "):
                continue
            low = s.lower()
            if any(sp in low for sp in skip_phrases):
                continue

            if "изменения в рабочих моделях стека" in low:
                body = s.split(":**", 1)[-1].strip()
                for part in body.split(";"):
                    pt = part.strip()
                    if pt:
                        m_id = re.search(r"`([^`]+)`", pt)
                        _add("warn", "Рабочий стек", m_id.group(1) if m_id else pt[:48], re.sub(r"`[^`]+`", "", pt).strip(" ()"), "", fdate, False)
            elif "новые платные модели топ-лабораторий" in low:
                body = s.split(":**", 1)[-1].strip()
                for part in body.split(";"):
                    m_p = re.search(r"`([^`]+)`\s*(?:\(([^)]+)\))?", part)
                    if m_p:
                        _add("new", "OpenRouter", m_p.group(1), m_p.group(2) or "", f"https://openrouter.ai/{m_p.group(1)}", fdate, False)
            elif "бесплатные чат-модели openrouter" in low:
                body = s.split(":**", 1)[-1].strip()
                for seg in body.split("|"):
                    sl = seg.lower()
                    clean_seg = re.sub(r"`\s*:free\s*`", "", seg, flags=re.I)
                    if "добавились" in sl:
                        for mid in re.findall(r"`([^`]+)`", clean_seg):
                            _add("new", "OpenRouter", mid, "добавлена в :free", f"https://openrouter.ai/{mid.replace(':free','')}", fdate, True)
                    elif "ушли" in sl:
                        for mid in re.findall(r"`([^`]+)`", clean_seg):
                            _add("gone", "OpenRouter", mid, "ушла из :free", "", fdate, False)
            elif "новые модели в google gemini api" in low:
                body = s.split(":**", 1)[-1].strip()
                for mid in re.findall(r"`([^`]+)`", body):
                    _add("new", "Google Gemini API", mid, "новый релиз в API", "", fdate, True)
            elif "бесплатные в opencode console" in low or "бесплатные на z.ai api" in low:
                plat = "OpenCode" if "opencode" in low else "Z.ai"
                body = s.split(":**", 1)[-1].split("(всего:")[0].strip()
                for seg in body.split("|"):
                    sl = seg.lower()
                    if "новые:" in sl:
                        for mid in re.findall(r"`([^`]+)`", seg):
                            _add("new", plat, mid, "новая бесплатная", "", fdate, True)
                    elif "убраны:" in sl:
                        for mid in re.findall(r"`([^`]+)`", seg):
                            _add("gone", plat, mid, "убрана из free", "", fdate, False)
            elif "локальные новинки" in low:
                plat = "Ноут 16 ГБ" if "16 гб" in low else "Mac 24 ГБ"
                body = s.split(":**", 1)[-1].strip()
                for part in body.split(";"):
                    m_hf = re.search(r"\[`([^`]+)`\]\((https?://[^)]+)\)\s*(?:\(([^)]+)\))?", part)
                    if m_hf:
                        _add("local", plat, m_hf.group(1), m_hf.group(3) or "", m_hf.group(2), fdate, True)

    return events[:20]


def _get_fresh_additions():
    cutoff_7d = (dt.datetime.now(TZ_MSK).date() - dt.timedelta(days=7)).isoformat()
    with get_db() as con:
        try:
            papers = [dict(r) for r in con.execute("""
                SELECT id, title, authors, pub_date, link, status, priority, badge_text, created_at, updated_at,
                       CASE
                         WHEN COALESCE(deep_dive_ru, '') LIKE '⏳%' THEN 'queued'
                         WHEN length(COALESCE(deep_dive_ru, '')) > 100 THEN 'ready'
                         ELSE 'none'
                       END AS deep_dive_state
                FROM papers_queue
                WHERE status != 'rejected'
                ORDER BY created_at DESC, updated_at DESC
                LIMIT 8
            """).fetchall()]
        except sqlite3.OperationalError:
            papers = []

        try:
            culture = [dict(r) for r in con.execute("""
                SELECT id, media_type, title, orig_title, creator, year, status,
                       kp_rating, imdb_rating, spotify_url, release_status, source_badge, created_at, updated_at
                FROM culture_queue
                WHERE status IN ('suggested', 'queued', 'waiting')
                ORDER BY created_at DESC, updated_at DESC
                LIMIT 10
            """).fetchall()]
        except sqlite3.OperationalError:
            culture = []

        try:
            radar_hits = [dict(r) for r in con.execute("""
                SELECT id, check_date, event_type, title, creator, report_md
                FROM waiting_radar_log
                WHERE event_type IN ('released_online', 'new_info')
                ORDER BY check_date DESC
                LIMIT 5
            """).fetchall()]
        except sqlite3.OperationalError:
            radar_hits = []

        ai_changes = _extract_recent_ai_radar_changes(days_back=5)
        seen_names = {re.sub(r"[^a-z0-9]+", "", (x["name"] or "").lower()) for x in ai_changes}
        src_lbl = {"openrouter": "OpenRouter", "google": "Google Gemini API", "opencode": "OpenCode", "zai": "Z.ai", "hf_local": "HF 16/24 ГБ", "hf_local16": "HF 16 ГБ"}
        try:
            # Исключаем дни первичного массового посева (>20 моделей за один день в одном источнике)
            seed_pairs = {
                (r["source"], r["first_seen"])
                for r in con.execute("""
                    SELECT source, first_seen, count(*) AS cnt
                    FROM known_ai_models
                    GROUP BY source, first_seen
                    HAVING cnt > 20
                """).fetchall()
            }
            db_models = con.execute("""
                SELECT model_id, source, is_free, name, first_seen
                FROM known_ai_models
                WHERE first_seen >= ?
                ORDER BY first_seen DESC, rowid DESC
                LIMIT 40
            """, (cutoff_7d,)).fetchall()
            for m in db_models:
                if (m["source"], m["first_seen"]) in seed_pairs:
                    continue
                clean_id = re.sub(r"^(google-api:|opencode:|zai:|hflocal:|hf16:)", "", m["model_id"] or "")
                disp = (m["name"] or clean_id).strip()
                k_norm = re.sub(r"[^a-z0-9]+", "", disp.lower())
                id_norm = re.sub(r"[^a-z0-9]+", "", clean_id.lower())
                if k_norm in seen_names or id_norm in seen_names:
                    continue
                seen_names.add(k_norm)
                seen_names.add(id_norm)
                is_hf = str(m["source"] or "").startswith("hf")
                url = f"https://huggingface.co/{disp}" if (is_hf and "/" in disp) else (f"https://openrouter.ai/{clean_id.replace(':free','')}" if m["source"] == "openrouter" else "")
                ai_changes.append({
                    "kind": "local" if is_hf else "new",
                    "platform": src_lbl.get(m["source"], m["source"] or ""),
                    "name": disp,
                    "model_id": clean_id,
                    "detail": "бесплатная" if m["is_free"] and not is_hf else ("локальная open-weight" if is_hf else "платная"),
                    "url": url,
                    "date": m["first_seen"] or "",
                    "is_free": bool(m["is_free"]),
                })
        except sqlite3.OperationalError:
            pass

    cascade_cfg = llm_router.load_cascade_config()
    in_casc_ids = {m["id"].lower() for m in (cascade_cfg.get("models") or [])}
    for ch in ai_changes:
        nl = (ch.get("model_id") or ch.get("name") or "").lower()
        ch["in_cascade"] = (nl in in_casc_ids) or (f"{nl}:free" in in_casc_ids) or (nl.removesuffix(":free") in in_casc_ids)
    ai_changes.sort(key=lambda x: (x.get("date") or "", 1 if x["kind"] == "warn" else (2 if x["kind"] == "gone" else 0)), reverse=True)
    return {"papers": papers, "culture": culture, "radar_hits": radar_hits, "ai_models": ai_changes[:18]}


def _current_week_monday(date_str: str = "") -> dt.date:
    if date_str and re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_str[:10]):
        d = dt.date.fromisoformat(date_str[:10])
    else:
        d = dt.datetime.now(TZ_MSK).date()
    return d - dt.timedelta(days=d.weekday())


@app.get("/api/home")
def api_home(req: Request):
    now = time.time()
    with _HOME_CACHE_LOCK:
        if _HOME_CACHE["raw"] and (now - _HOME_CACHE["ts"]) < 15.0:
            return _negotiate_bytes(req, _HOME_CACHE["raw"], _HOME_CACHE["gz"], _HOME_CACHE["etag"], "application/json")

    settings = gcal_sync.load_plan_settings()
    weather = _fetch_weather_cached(
        settings.get("weather_city", "Москва"),
        float(settings.get("weather_lat", 55.7558)),
        float(settings.get("weather_lon", 37.6173)),
    )
    digest = _parse_latest_morning_digest()
    fresh = _get_fresh_additions()
    deadlines = gcal_sync.get_active_deadlines(include_all_future=True)

    all_todo = tasks_sync.list_tasks(include_done=False)
    main_todo = [t for t in all_todo if t.get("column_key") in {"life", "science", "youtube"}]
    main_todo.sort(key=lambda t: (
        -int(t.get("priority") or 2),
        (t.get("due_date") or "9999-99-99"),
        -int(t.get("id") or 0),
    ))

    mon = _current_week_monday()
    sun_next = mon + dt.timedelta(days=7)
    try:
        cal_res = gcal_sync.list_calendar_events(mon.isoformat(), sun_next.isoformat(), force_refresh=False)
        week_events = cal_res.get("events") or []
    except Exception:
        week_events = []

    with get_db() as con:
        r_lk = con.execute("SELECT v FROM state WHERE k='home_liked_urls'").fetchone()
    try:
        liked_urls = json.loads(r_lk["v"]) if (r_lk and r_lk["v"]) else []
    except Exception:
        liked_urls = []
    d_cfg = digest_control.load_digest_schedule()
    paused_slots = [sk for sk in ("morning", "midday", "evening") if d_cfg["slots"][sk].get("paused")]

    payload = {
        "weather": weather,
        "digest": digest,
        "fresh": fresh,
        "deadlines": deadlines,
        "focus_tasks": main_todo[:15],
        "total_todo_count": len(main_todo),
        "week_start": mon.isoformat(),
        "week_events": week_events,
        "settings": settings,
        "liked_urls": liked_urls[-150:],
        "yt_urls": youtube_sync.list_material_urls(),
        "digest_paused": bool(d_cfg.get("paused", False)),
        "digest_paused_slots": paused_slots,
    }
    raw_b = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz_b = _gz_mod.compress(raw_b, compresslevel=6)
    etag = _make_etag(raw_b)
    with _HOME_CACHE_LOCK:
        _HOME_CACHE.update({"ts": time.time(), "raw": raw_b, "gz": gz_b, "etag": etag})
    return _negotiate_bytes(req, raw_b, gz_b, etag, "application/json")


@app.get("/api/home/schedule")
def api_home_schedule(week_start: str = Query("")):
    mon = _current_week_monday(week_start)
    sun_next = mon + dt.timedelta(days=7)
    cal_res = gcal_sync.list_calendar_events(mon.isoformat(), sun_next.isoformat(), force_refresh=False)
    return {"week_start": mon.isoformat(), "events": cal_res.get("events") or []}


@app.get("/api/home/search")
def api_home_search(q: str = Query(""), cat: str = Query("general")):
    q_s = (q or "").strip()
    if not q_s:
        return {"results": []}
    params = {"q": q_s, "format": "json"}
    if cat == "science":
        params["categories"] = "science"
    try:
        with httpx.Client(timeout=10.0, trust_env=False) as client:
            r = client.get("http://127.0.0.1:8097/search", params=params)
            r.raise_for_status()
            raw_res = r.json().get("results") or []
        out = []
        for it in raw_res[:8]:
            u = (it.get("url") or "").strip()
            if not u:
                continue
            out.append({
                "title": (it.get("title") or u).strip(),
                "url": u,
                "content": (it.get("content") or "").strip()[:220],
                "engine": (it.get("engine") or "").strip(),
            })
        return {"results": out}
    except Exception as e:
        raise HTTPException(502, f"SearXNG недоступен: {e}")


@app.get("/api/home/geocode")
def api_home_geocode(city: str = Query(...)):
    c_s = (city or "").strip()
    if not c_s:
        raise HTTPException(400, "Введите название города")
    for use_proxy in (False, True):
        try:
            with httpx.Client(timeout=8.0, trust_env=use_proxy) as client:
                r = client.get(
                    "https://geocoding-api.open-meteo.com/v1/search",
                    params={"name": c_s, "count": 1, "language": "ru", "format": "json"},
                )
                r.raise_for_status()
                res = r.json().get("results") or []
                if not res:
                    raise HTTPException(404, f"Город «{c_s}» не найден")
                top = res[0]
                return {
                    "ok": True,
                    "city": top.get("name") or c_s,
                    "country": top.get("country") or "",
                    "lat": round(float(top["latitude"]), 4),
                    "lon": round(float(top["longitude"]), 4),
                }
        except HTTPException:
            raise
        except Exception:
            continue
    raise HTTPException(502, "Не удалось связаться с Open-Meteo Geocoding")


@app.post("/api/home/command")
def api_home_command(payload: dict = Body(...)):
    mode = (payload.get("mode") or "diana").strip().lower()
    text = (payload.get("text") or "").strip()
    if not text:
        raise HTTPException(400, "Введите команду, название или ссылку")

    today = dt.datetime.now(TZ_MSK).date().isoformat()

    if mode == "task":
        row, created = tasks_sync.add_task(
            title=text,
            column_key=(payload.get("column_key") or "life").strip(),
            person=(payload.get("person") or "").strip(),
            priority=int(payload.get("priority") or 2),
            due_date=(payload.get("due_date") or "").strip(),
        )
        mark_obsidian_dirty()
        col_lbl = tasks_sync.COLUMN_LABELS.get(row["column_key"], row["column_key"])
        msg = f"{'Добавлено' if created else 'Уже есть'} в **{col_lbl}**: **{row['title']}**" + (f" (срок: {row['due_date']})" if row.get("due_date") else "")
        return {"ok": True, "messages": [msg]}

    if mode == "culture":
        mtype = "music" if (payload.get("media_type") == "music") else "movie"
        status = payload.get("status") if payload.get("status") in {"queued", "waiting", "done"} else "queued"
        rec = (payload.get("recommender") or "").strip()
        badge = f"Совет: {rec}" if rec else "С Главной (plan.example.com)"
        norm_t = re.sub(r"[^a-zа-яё0-9]+", "", text.lower())[:28] or "item"
        cid = f"home:{norm_t}_{int(time.time())}"
        with get_db() as con:
            con.execute("""INSERT OR REPLACE INTO culture_queue
                (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
                 ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
                 user_rating, user_note, enriched, created_at, updated_at)
                VALUES (?, ?, ?, '', '', '', '', '', '', '', '', '', '', '', '', ?, '', ?, 0, '', 0, ?, ?)""",
                (cid, mtype, text, status, badge, today, today))
            con.commit()
        _invalidate_board_cache()
        st_ru = {"queued": "В очереди", "waiting": "Жду выхода", "done": "Оценено"}.get(status, status)
        tp_ru = "Кино/Сериал" if mtype == "movie" else "Музыка"
        return {
            "ok": True,
            "messages": [f"Добавлено на [culture.example.com](https://culture.example.com) → **{st_ru}** ({tp_ru}): **«{text}»** *(описание, КП/IMDb и Spotify подтянутся в фоне)*"],
        }

    # Режимы diana / arxiv / liked_news -> запускаем obsidian_bot.py cli
    cmd_text = text
    if mode == "liked_news":
        if "!лайк" not in cmd_text.lower() and "!liked" not in cmd_text.lower():
            cmd_text = "!лайк " + cmd_text
    elif mode == "arxiv":
        if re.fullmatch(r"\d{4}\.\d{4,5}(?:v\d+)?", cmd_text):
            cmd_text = f"https://arxiv.org/abs/{cmd_text}"
        extra_f = (payload.get("arxiv_flag") or "").strip()
        if extra_f and extra_f not in cmd_text:
            cmd_text = f"{cmd_text} {extra_f}"

    try:
        proc = subprocess.run(
            ["/usr/bin/uv", "run", "--script", str(HOME / "obsidian_bot.py"), "cli", "--stdin"],
            input=cmd_text,
            cwd=str(HOME),
            capture_output=True,
            text=True,
            timeout=220,
        )
    except subprocess.TimeoutExpired:
        raise HTTPException(504, "Превышено время ожидания ответа Дайаны")

    parsed = None
    for line in reversed((proc.stdout or "").splitlines()):
        s = line.strip()
        if s.startswith("{") and s.endswith("}"):
            try:
                parsed = json.loads(s)
                break
            except Exception:
                continue

    _invalidate_board_cache()
    if not parsed:
        err = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()[-300:]
        raise HTTPException(502, f"Ошибка выполнения команды: {err}")
    if not parsed.get("ok"):
        raise HTTPException(502, parsed.get("error") or "Ошибка выполнения команды")
    return {"ok": True, "messages": parsed.get("messages") or ["Готово."]}

_LIKE_QUEUE = queue.Queue()
_LIKE_WORKER_STARTED = False
_LIKE_WORKER_LOCK = threading.Lock()


def _ensure_like_worker():
    global _LIKE_WORKER_STARTED
    with _LIKE_WORKER_LOCK:
        if _LIKE_WORKER_STARTED:
            return
        _LIKE_WORKER_STARTED = True

    def _run():
        while True:
            item = _LIKE_QUEUE.get()
            try:
                url = item["url"]
                title = item.get("title") or ""
                summary = item.get("summary") or ""
                cmd_in = f"!лайк {url}\n{title}\n{summary}".strip()
                subprocess.run(
                    ["/usr/bin/uv", "run", "--script", str(HOME / "obsidian_bot.py"), "cli", "--stdin"],
                    input=cmd_in,
                    cwd=str(HOME),
                    capture_output=True,
                    text=True,
                    timeout=210,
                )
            except Exception as e:
                print(f"[home like_news worker warning] {e}", file=sys.stderr, flush=True)
            finally:
                _LIKE_QUEUE.task_done()

    threading.Thread(target=_run, daemon=True).start()


@app.post("/api/home/like_news")
def api_home_like_news(payload: dict = Body(...)):
    url = (payload.get("url") or "").strip()
    title = (payload.get("title") or "").strip()
    summary = (payload.get("summary") or "").strip()
    if not url:
        raise HTTPException(400, "Нужна ссылка на новость")

    with get_db() as con:
        r = con.execute("SELECT v FROM state WHERE k='home_liked_urls'").fetchone()
        liked = json.loads(r["v"]) if (r and r["v"]) else []
        already = url in liked
        if not already:
            liked.append(url)
            liked = liked[-200:]
            con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('home_liked_urls', ?)", (json.dumps(liked, ensure_ascii=False),))
            con.commit()

    if not already:
        _ensure_like_worker()
        _LIKE_QUEUE.put({"url": url, "title": title, "summary": summary})
        _invalidate_board_cache()
    return {"ok": True, "already": already}


_YT_CLIP_QUEUE = queue.Queue()
_YT_CLIP_WORKER_STARTED = False
_YT_CLIP_WORKER_LOCK = threading.Lock()


def _ensure_yt_clip_worker():
    global _YT_CLIP_WORKER_STARTED
    with _YT_CLIP_WORKER_LOCK:
        if _YT_CLIP_WORKER_STARTED:
            return
        _YT_CLIP_WORKER_STARTED = True

    def _run():
        while True:
            item = _YT_CLIP_QUEUE.get()
            try:
                url = item["url"]
                title = item.get("title") or ""
                summary = item.get("summary") or ""
                cmd_in = f"!ютуб_мат {url}\n{title}\n{summary}".strip()
                subprocess.run(
                    ["/usr/bin/uv", "run", "--script", str(HOME / "obsidian_bot.py"), "cli", "--stdin"],
                    input=cmd_in,
                    cwd=str(HOME),
                    capture_output=True,
                    text=True,
                    timeout=210,
                )
            except Exception as e:
                print(f"[youtube clip worker warning] {e}", file=sys.stderr, flush=True)
            finally:
                _YT_CLIP_QUEUE.task_done()

    threading.Thread(target=_run, daemon=True).start()


@app.post("/api/home/yt_material")
def api_home_yt_material(payload: dict = Body(...)):
    url = (payload.get("url") or "").strip()
    title = (payload.get("title") or "").strip()
    summary = (payload.get("summary") or "").strip()
    if not (url or title):
        raise HTTPException(400, "Нужна ссылка или название материала")
    mat, created = youtube_sync.add_material(
        title=title or url,
        url=url,
        summary=summary,
        source=payload.get("source") or "digest",
        project_id=payload.get("project_id"),
    )
    if created and url and url.startswith(("http://", "https://")):
        _ensure_yt_clip_worker()
        _YT_CLIP_QUEUE.put({"url": url, "title": title, "summary": summary})
    _invalidate_board_cache()
    return {"ok": True, "already": (not created), "material": mat}


@app.get("/api/youtube/state")
def api_youtube_state():
    return youtube_sync.get_youtube_studio_payload()


@app.post("/api/youtube/projects")
def api_yt_create_project(payload: dict = Body(...)):
    try:
        proj = youtube_sync.add_project(
            title=payload.get("title") or "",
            stage=payload.get("stage") or "idea",
            priority=int(payload.get("priority") or 2),
            summary=payload.get("summary") or "",
            script_files=payload.get("script_files") or [],
            target_date=payload.get("target_date") or "",
            checklist=payload.get("checklist") or [],
        )
        return {"ok": True, "project": proj}
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.patch("/api/youtube/projects/{project_id}")
def api_yt_update_project(project_id: int, payload: dict = Body(...)):
    proj = youtube_sync.update_project(project_id, **payload)
    if not proj:
        raise HTTPException(404, "Проект не найден")
    return {"ok": True, "project": proj}


@app.delete("/api/youtube/projects/{project_id}")
def api_yt_delete_project(project_id: int):
    youtube_sync.delete_project(project_id)
    return {"ok": True}


@app.post("/api/youtube/projects/{project_id}/create_script")
def api_yt_create_script(project_id: int, payload: dict = Body(default={})):
    try:
        return youtube_sync.create_script_for_project(project_id, filename_stem=str((payload or {}).get("filename") or ""))
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/projects/{project_id}/folder")
def api_yt_create_folder(project_id: int, payload: dict = Body(default={})):
    try:
        pl = payload or {}
        return youtube_sync.create_project_folder(
            project_id,
            folder_name=str(pl.get("folder_name") or ""),
            move_existing=bool(pl.get("move_existing", True)),
        )
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/projects/{project_id}/note")
def api_yt_create_note(project_id: int, payload: dict = Body(...)):
    try:
        return youtube_sync.create_note_in_project(
            project_id,
            note_title=str(payload.get("title") or ""),
            is_main=bool(payload.get("is_main", False)),
        )
    except Exception as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/materials")
def api_yt_create_material(payload: dict = Body(...)):
    try:
        url = (payload.get("url") or "").strip()
        title = (payload.get("title") or "").strip()
        summary = (payload.get("summary") or "").strip()
        mat, created = youtube_sync.add_material(
            title=title,
            url=url,
            summary=summary,
            notes=payload.get("notes") or "",
            source=payload.get("source") or "manual",
            vault_rel_path=payload.get("vault_rel_path") or "",
            tags=payload.get("tags") or "",
            project_id=payload.get("project_id"),
        )
        if created and url.startswith(("http://", "https://")) and not (payload.get("vault_rel_path") or "").strip() and bool(payload.get("auto_clip", True)):
            _ensure_yt_clip_worker()
            _YT_CLIP_QUEUE.put({"url": url, "title": title, "summary": summary})
        _invalidate_board_cache()
        return {"ok": True, "created": created, "material": mat}
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.patch("/api/youtube/materials/{mat_id}")
def api_yt_update_material(mat_id: int, payload: dict = Body(...)):
    mat = youtube_sync.update_material(mat_id, **payload)
    if not mat:
        raise HTTPException(404, "Материал не найден")
    return {"ok": True, "material": mat}


@app.delete("/api/youtube/materials/{mat_id}")
def api_yt_delete_material(mat_id: int):
    youtube_sync.delete_material(mat_id)
    _invalidate_board_cache()
    return {"ok": True}


@app.post("/api/youtube/materials/{mat_id}/promote")
def api_yt_promote_material(mat_id: int):
    with get_db() as con:
        r = con.execute("SELECT * FROM yt_materials WHERE id=?", (mat_id,)).fetchone()
    if not r:
        raise HTTPException(404, "Материал не найден")
    mat = dict(r)
    proj = youtube_sync.add_project(
        title=mat["title"],
        stage="idea",
        priority=2,
        summary=(mat.get("summary") or mat.get("notes") or "")[:500],
    )
    youtube_sync.update_material(mat_id, project_id=proj["id"])
    return {"ok": True, "project": proj}


@app.get("/api/youtube/vault_files")
def api_yt_vault_files():
    return {"files": youtube_sync.list_videos_vault_files()}


@app.get("/api/youtube/file")
def api_yt_read_file(path: str = Query(...)):
    try:
        return youtube_sync.read_vault_file(path)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/youtube/resolve")
def api_yt_resolve_wiki(note: str = Query(...), from_path: str = Query("")):
    try:
        return youtube_sync.resolve_wiki_file(note, from_path=from_path)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/file")
def api_yt_write_file(payload: dict = Body(...)):
    rel = str(payload.get("path") or "").strip()
    content = str(payload.get("content") if payload.get("content") is not None else "")
    if not rel:
        raise HTTPException(400, "Нужен path")
    try:
        if payload.get("fast"):
            return youtube_sync.write_vault_file_fast(rel, content)
        return youtube_sync.write_vault_file(rel, content)
    except Exception as e:
        raise HTTPException(400, str(e))


@app.get("/api/youtube/liked_news")
def api_yt_liked_news():
    return {"items": youtube_sync.list_liked_news_for_import()}


@app.get("/api/youtube/locations")
def api_yt_get_locations():
    return {"locations": youtube_sync.load_yt_locations()}


@app.post("/api/youtube/locations")
def api_yt_save_locations(payload: dict = Body(...)):
    locs = youtube_sync.save_yt_locations(payload.get("locations") or [])
    return {"ok": True, "locations": locs}


@app.post("/api/youtube/active_file")
def api_yt_set_active_file(payload: dict = Body(default={})):
    rel = str((payload or {}).get("path") or "").strip()
    try:
        saved = youtube_sync.set_active_file(rel)
        return {"ok": True, "active_file": saved}
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/sync_videoban")
def api_yt_sync_videoban(payload: dict = Body(default={})):
    direction = str((payload or {}).get("direction") or "import").strip().lower()
    try:
        if direction == "export":
            return youtube_sync.export_to_videoban()
        return {"ok": True, **youtube_sync.import_from_videoban(pull_first=True)}
    except Exception as e:
        raise HTTPException(502, str(e))


@app.get("/api/youtube/prod")
def api_yt_get_prod(path: str = Query(...)):
    try:
        return youtube_sync.get_prod_file_data(path)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/youtube/prod/section")
def api_yt_get_prod_section(path: str = Query(""), note: str = Query(""), from_path: str = Query(""), heading: str = Query(...)):
    try:
        target_path = (path or "").strip()
        if not target_path and note:
            resolved = youtube_sync.resolve_wiki_file(note, from_path=from_path)
            target_path = resolved["rel_path"]
        if not target_path:
            raise HTTPException(400, "Нужен path или note")
        return youtube_sync.read_prod_section(target_path, heading)
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/prod/add")
def api_yt_prod_add(payload: dict = Body(...)):
    try:
        return youtube_sync.append_prod_item(
            rel_path=str(payload.get("path") or ""),
            category=str(payload.get("category") or ""),
            text=str(payload.get("text") or ""),
            code=str(payload.get("code") or ""),
            checkbox_mode=str(payload.get("checkbox_mode") or "single"),
            create_category=bool(payload.get("create_category", False)),
        )
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/prod/toggle")
def api_yt_prod_toggle(payload: dict = Body(...)):
    try:
        li = payload.get("line_idx", -1)
        return youtube_sync.toggle_prod_checkbox(
            rel_path=str(payload.get("path") or ""),
            line_idx=int(li) if li is not None else -1,
            category=str(payload.get("category") or ""),
            code=str(payload.get("code") or ""),
        )
    except FileNotFoundError as e:
        raise HTTPException(404, str(e))
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.post("/api/youtube/prod/create")
def api_yt_prod_create(payload: dict = Body(default={})):
    pl = payload or {}
    try:
        return youtube_sync.create_prod_file(
            project_id=pl.get("project_id"),
            title=str(pl.get("title") or ""),
            folder_rel=str(pl.get("folder_rel") or ""),
            categories=pl.get("categories") if isinstance(pl.get("categories"), list) else None,
        )
    except Exception as e:
        raise HTTPException(400, str(e))


@app.get("/api/digest/schedule")
def api_get_digest_schedule():
    return digest_control.get_digest_status()


@app.post("/api/digest/schedule")
def api_save_digest_schedule(payload: dict = Body(...)):
    res = digest_control.save_and_apply_digest_schedule(payload)
    _invalidate_board_cache()
    return res


ALLOWED_USER_SERVICES = {
    "plan-web.service", "grades-web.service", "papers-web.service",
    "culture-web.service", "obsidian-bot.service",
}
ALLOWED_LOG_UNITS = ALLOWED_USER_SERVICES | {
    "digest-hunter.service", "digest-night-cards.service", "db-maintenance.service",
    "digest@morning.service", "digest@midday.service", "digest@evening.service", "watchdog.service",
}


def _collect_server_metrics():
    temps = []
    for z in pathlib.Path("/sys/class/thermal").glob("thermal_zone*/temp"):
        try:
            temps.append(int(z.read_text()) / 1000.0)
        except Exception:
            pass
    mem_total = mem_avail = 0
    try:
        for ln in pathlib.Path("/proc/meminfo").read_text().splitlines():
            if ln.startswith("MemTotal:"):
                mem_total = int(ln.split()[1]) // 1024
            elif ln.startswith("MemAvailable:"):
                mem_avail = int(ln.split()[1]) // 1024
    except Exception:
        pass
    du = shutil.disk_usage("/")
    bat_str = ""
    bat = pathlib.Path("/sys/class/power_supply/BAT0")
    try:
        bat_str = f"{(bat / 'capacity').read_text().strip()}% ({(bat / 'status').read_text().strip()})"
    except Exception:
        pass
    uptime_days = 0.0
    try:
        uptime_days = round(float(pathlib.Path("/proc/uptime").read_text().split()[0]) / 86400.0, 1)
    except Exception:
        pass
    return {
        "cpu_temp": round(max(temps), 1) if temps else None,
        "mem_total_mb": mem_total,
        "mem_avail_mb": mem_avail,
        "mem_used_mb": max(0, mem_total - mem_avail),
        "disk_free_gb": round(du.free / 1e9, 1),
        "disk_total_gb": round(du.total / 1e9, 1),
        "battery": bat_str,
        "uptime_days": uptime_days,
    }


@app.get("/api/system/status")
def api_system_status():
    services = []
    for srv in ("plan-web.service", "grades-web.service", "papers-web.service", "culture-web.service", "obsidian-bot.service"):
        r = subprocess.run(["systemctl", "--user", "is-active", srv], capture_output=True, text=True, timeout=8)
        st = r.stdout.strip() or "unknown"
        services.append({"unit": srv, "active": st == "active", "state": st})

    containers = []
    try:
        r = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}|{{.Status}}"], capture_output=True, text=True, timeout=8)
        if r.returncode == 0:
            for ln in r.stdout.strip().splitlines():
                if "|" in ln:
                    nm, st = ln.split("|", 1)
                    containers.append({"name": nm.strip(), "status": st.strip(), "up": st.strip().startswith("Up")})
            containers.sort(key=lambda x: x["name"])
    except Exception:
        pass

    vpn_info = {"current_pid": None, "last_gemini_pid": None, "bad_pids": []}
    try:
        import throne_vpn
        st_v = throne_vpn.load_state()
        vpn_info["last_gemini_pid"] = st_v.get("last_gemini_pid")
        vpn_info["bad_pids"] = st_v.get("bad_pids") or []
        vpn_info["current_pid"] = throne_vpn.get_current_profile_id()
    except Exception:
        pass

    with get_db() as con:
        def _cnt(sql):
            try:
                return int(con.execute(sql).fetchone()[0])
            except Exception:
                return 0
        counts = {
            "tasks_todo": _cnt("SELECT count(*) FROM tasks WHERE status='todo'"),
            "papers_queued": _cnt("SELECT count(*) FROM papers_queue WHERE status='queued'"),
            "pdfs_pending": _cnt("SELECT count(*) FROM papers_queue WHERE deep_dive_ru LIKE '⏳%' AND status != 'rejected'"),
            "culture_queued": _cnt("SELECT count(*) FROM culture_queue WHERE status='queued'"),
            "culture_waiting": _cnt("SELECT count(*) FROM culture_queue WHERE status='waiting'"),
            "liked_news": _cnt("SELECT count(*) FROM liked_news_pool"),
            "gcal_pending": _cnt("SELECT count(*) FROM gcal_sync_queue"),
        }

    return {
        "metrics": _collect_server_metrics(),
        "services": services,
        "containers": containers,
        "vpn": vpn_info,
        "counts": counts,
    }


@app.post("/api/system/restart")
def api_system_restart(payload: dict = Body(...)):
    unit = str(payload.get("unit") or "").strip()
    if unit not in ALLOWED_USER_SERVICES:
        raise HTTPException(400, "Неизвестный сервис")
    if unit == "plan-web.service":
        def _self_restart():
            time.sleep(0.4)
            subprocess.run(["systemctl", "--user", "restart", "plan-web.service"])
        threading.Thread(target=_self_restart, daemon=True).start()
        return {"ok": True, "self": True}
    r = subprocess.run(["systemctl", "--user", "restart", unit], capture_output=True, text=True, timeout=20)
    if r.returncode != 0:
        raise HTTPException(502, (r.stderr or r.stdout or "Ошибка рестарта").strip())
    act = subprocess.run(["systemctl", "--user", "is-active", unit], capture_output=True, text=True, timeout=8).stdout.strip()
    return {"ok": True, "state": act}


@app.get("/api/system/logs")
def api_system_logs(unit: str = Query("obsidian-bot.service"), lines: int = Query(50)):
    if unit not in ALLOWED_LOG_UNITS:
        raise HTTPException(400, "Неизвестный юнит")
    n = max(10, min(200, int(lines or 50)))
    r = subprocess.run(["journalctl", "--user", "-u", unit, "-n", str(n), "--no-pager"], capture_output=True, text=True, timeout=15)
    return {"unit": unit, "logs": r.stdout or r.stderr or "(пусто)"}


@app.post("/api/system/vpn")
def api_system_vpn(payload: dict = Body(...)):
    act = str(payload.get("action") or "").strip()
    import throne_vpn
    if act == "clear_bad":
        st = throne_vpn.load_state()
        st["bad_pids"] = []
        st["gemini_fail_until"] = 0.0
        throne_vpn.save_state(st)
        return {"ok": True, "msg": "Чёрный список VPN-узлов и пауза подбора Gemini очищены"}
    if act == "default":
        ok = throne_vpn.ensure_general_vpn(prefer_default=True)
        return {"ok": ok, "msg": "Переключено на основной Default VPN" if ok else "Default VPN не ответил"}
    if act == "gemini":
        ok = throne_vpn.ensure_gemini_vpn(force=True)
        return {"ok": ok, "msg": f"Найден рабочий узел для Gemini (id={throne_vpn.get_current_profile_id()})" if ok else "Ни один узел не пропустил Gemini (пауза 15 мин)"}
    raise HTTPException(400, "Неизвестное действие VPN")


@app.get("/api/llm/cascade")
def api_get_llm_cascade(days: int = Query(7), recent_limit: int = Query(50)):
    cfg = llm_router.load_cascade_config()
    qstate = llm_router.load_quota_state()
    gem_cnt = sum(1 for k in ("GEMINI_API_KEY", "GEMINI_API_KEY_2", "GEMINI_API_KEY_3", "GEMINI_API_KEY_4") if os.environ.get(k, "").strip())
    return {
        "config": cfg,
        "quota": qstate,
        "stats": llm_router.get_llm_stats(days=days, recent_limit=recent_limit),
        "providers_ready": {
            "google": gem_cnt,
            "openrouter": bool(os.environ.get("OPENROUTER_API_KEY", "").strip()),
            "openrouter_paid": bool(os.environ.get("OPENROUTER_PAID_KEY", "").strip()),
            "zai": bool(os.environ.get("ZAI_API_KEY", "").strip()),
        },
    }


@app.get("/api/llm/stats")
def api_get_llm_stats(days: int = Query(7), recent_limit: int = Query(50)):
    return llm_router.get_llm_stats(days=days, recent_limit=recent_limit)


@app.post("/api/llm/stats/clear")
def api_clear_llm_stats(payload: dict = Body(default={})):
    pl = payload or {}
    mid = str(pl.get("model_id") or "").strip()
    raw_d = pl.get("days")
    d_val = 7 if raw_d is None else int(raw_d)
    rl_val = int(pl.get("recent_limit") or 50)
    llm_router.clear_llm_stats(mid)
    return {"ok": True, "stats": llm_router.get_llm_stats(days=d_val, recent_limit=rl_val)}


_RADAR_JOB_LOCK = threading.Lock()
_RADAR_BENCH_STATE = {"running": False, "updated": 0, "with_data": 0, "total": 0, "aa_loaded": 0, "finished_at": "", "warning": "", "error": ""}
_RADAR_TEST_STATE = {"running": False, "updated_at": "", "markdown": "", "error": ""}


@app.get("/api/radar/profile")
def api_get_radar_profile():
    return {
        "profile": radar_profile.load_radar_profile(),
        "benchmarks": radar_profile.list_cached_benchmarks(),
        "bench_state": dict(_RADAR_BENCH_STATE),
        "test_state": dict(_RADAR_TEST_STATE),
    }


@app.post("/api/radar/profile")
def api_save_radar_profile(payload: dict = Body(...)):
    saved = radar_profile.save_radar_profile(payload)
    return {"ok": True, "profile": saved, "benchmarks": radar_profile.list_cached_benchmarks()}


@app.post("/api/radar/benchmarks/note")
def api_save_radar_bench_note(payload: dict = Body(...)):
    mk = str(payload.get("model_key") or "").strip()
    if not mk:
        raise HTTPException(400, "Нужен model_key")
    radar_profile.save_manual_benchmark_note(
        mk,
        str(payload.get("manual_note") or ""),
        model_id=str(payload.get("model_id") or ""),
        display_name=str(payload.get("display_name") or ""),
        kind=str(payload.get("kind") or "agent"),
    )
    return {"ok": True, "benchmarks": radar_profile.list_cached_benchmarks()}


@app.post("/api/radar/benchmarks/refresh")
def api_refresh_radar_benchmarks():
    with _RADAR_JOB_LOCK:
        if _RADAR_BENCH_STATE["running"]:
            return {"ok": True, "started": False, "bench_state": dict(_RADAR_BENCH_STATE)}
        _RADAR_BENCH_STATE.update({"running": True, "updated": 0, "error": ""})

    def _job():
        try:
            res = radar_profile.refresh_stack_benchmarks(force=True)
            _RADAR_BENCH_STATE.update({
                "running": False,
                "updated": res.get("updated", 0),
                "with_data": res.get("with_data", 0),
                "total": res.get("total", 0),
                "aa_loaded": res.get("aa_loaded", 0),
                "warning": res.get("warning", ""),
                "finished_at": dt.datetime.now(TZ_MSK).strftime("%d.%m %H:%M"),
                "error": "",
            })
        except Exception as e:
            _RADAR_BENCH_STATE.update({"running": False, "error": str(e)[:220]})

    threading.Thread(target=_job, daemon=True).start()
    return {"ok": True, "started": True, "bench_state": dict(_RADAR_BENCH_STATE)}


@app.get("/api/radar/benchmarks/status")
def api_radar_bench_status():
    return {"bench_state": dict(_RADAR_BENCH_STATE), "benchmarks": radar_profile.list_cached_benchmarks()}


@app.post("/api/radar/test_run")
def api_radar_test_run():
    with _RADAR_JOB_LOCK:
        if _RADAR_TEST_STATE["running"]:
            return {"ok": True, "started": False, "test_state": dict(_RADAR_TEST_STATE)}
        _RADAR_TEST_STATE.update({"running": True, "error": ""})

    def _job():
        try:
            env = os.environ.copy()
            env["DRY_RUN"] = "1"
            env["RADAR_FAST_TEST"] = "1"
            proc = subprocess.run(
                ["/usr/bin/uv", "run", "--script", str(HOME / "digest.py"), "radar-test"],
                cwd=str(HOME), env=env, capture_output=True, text=True, timeout=420,
            )
            if proc.returncode != 0:
                err_s = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[-350:]
                _RADAR_TEST_STATE.update({"running": False, "error": err_s})
            else:
                _RADAR_TEST_STATE.update({
                    "running": False,
                    "updated_at": dt.datetime.now(TZ_MSK).strftime("%d.%m %H:%M"),
                    "markdown": (proc.stdout or "").strip(),
                    "error": "",
                })
        except Exception as e:
            _RADAR_TEST_STATE.update({"running": False, "error": str(e)[:250]})

    threading.Thread(target=_job, daemon=True).start()
    return {"ok": True, "started": True, "test_state": dict(_RADAR_TEST_STATE)}


@app.get("/api/radar/test_run/status")
def api_radar_test_status():
    return {"test_state": dict(_RADAR_TEST_STATE)}


@app.post("/api/llm/cascade")
def api_save_llm_cascade(payload: dict = Body(...)):
    saved = llm_router.save_cascade_config(payload)
    return {"ok": True, "config": saved, "quota": llm_router.load_quota_state()}


@app.post("/api/llm/cascade/remove")
def api_remove_from_llm_cascade(payload: dict = Body(...)):
    mid = str(payload.get("model_id") or "").strip().lower()
    if not mid:
        raise HTTPException(400, "Нужен model_id")
    cfg = llm_router.load_cascade_config()
    before = len(cfg["models"])
    alts = {mid, f"{mid}:free", mid.removesuffix(":free")}
    cfg["models"] = [m for m in cfg["models"] if m["id"].lower() not in alts]
    removed = before - len(cfg["models"])
    saved = llm_router.save_cascade_config(cfg)
    _invalidate_board_cache()
    return {"ok": True, "removed": removed, "config": saved}


SOURCES_FILE = HOME / "sources.yaml"


def _normalize_sources_data(raw: dict) -> dict:
    if not isinstance(raw, dict) or not isinstance(raw.get("sections"), list):
        raise HTTPException(400, "Некорректная структура sources.yaml")
    out_secs = []
    for s in raw["sections"]:
        if not isinstance(s, dict) or not s.get("id"):
            continue
        sec = {
            "id": str(s["id"]).strip(),
            "slot": s.get("slot") if s.get("slot") in {"morning", "midday", "evening"} else "morning",
            "title": str(s.get("title") or s["id"]).strip(),
            "type": s.get("type") if s.get("type") in {"rss", "arxiv_api"} else "rss",
            "tier": s.get("tier") if s.get("tier") in {"general", "math"} else "general",
            "window_days": max(1, min(730, int(s.get("window_days") or 7))),
            "min_items": max(1, min(30, int(s.get("min_items") or 4))),
            "max_items": max(1, min(30, int(s.get("max_items") or 7))),
            "max_candidates": max(5, min(200, int(s.get("max_candidates") or 60))),
            "mark_all_seen": bool(s.get("mark_all_seen", False)),
        }
        if s.get("detailed_summary"):
            sec["detailed_summary"] = True
        sec["profile"] = str(s.get("profile") or "").strip()

        if sec["type"] == "rss":
            feeds_out = []
            for f in (s.get("feeds") or []):
                if isinstance(f, str) and f.strip():
                    feeds_out.append({"name": f.strip(), "urls": [f.strip()]})
                elif isinstance(f, dict):
                    urls = [str(u).strip() for u in (f.get("urls") or []) if str(u).strip()]
                    if urls:
                        feeds_out.append({"name": str(f.get("name") or urls[0]).strip(), "urls": urls})
            sec["feeds"] = feeds_out
            ex_out = [str(x).strip() for x in (s.get("exclude") or []) if str(x).strip()]
            if ex_out:
                sec["exclude"] = ex_out
        else:
            sec["arxiv_queries"] = [str(q).strip() for q in (s.get("arxiv_queries") or []) if str(q).strip()]
            sec["fallback_rss"] = [str(u).strip() for u in (s.get("fallback_rss") or []) if str(u).strip()]
        out_secs.append(sec)
    return {"general_profile": str(raw.get("general_profile") or "").strip(), "sections": out_secs}


@app.get("/api/digest/sources")
def api_get_digest_sources():
    if not SOURCES_FILE.exists():
        raise HTTPException(404, "sources.yaml не найден")
    raw = yaml.safe_load(SOURCES_FILE.read_text(encoding="utf-8")) or {}
    return _normalize_sources_data(raw)


@app.post("/api/digest/sources")
def api_save_digest_sources(payload: dict = Body(...)):
    norm = _normalize_sources_data(payload)
    if SOURCES_FILE.exists():
        bak = SOURCES_FILE.with_suffix(".yaml.bak_ui")
        bak.write_text(SOURCES_FILE.read_text(encoding="utf-8"), encoding="utf-8")
    SOURCES_FILE.write_text(yaml.safe_dump(norm, allow_unicode=True, sort_keys=False, width=120), encoding="utf-8")
    return {"ok": True, "sources": norm}


@app.post("/api/digest/sources/test_feed")
def api_test_digest_feed(payload: dict = Body(...)):
    raw_u = str(payload.get("url") or "").strip()
    if not raw_u:
        raise HTTPException(400, "Укажите URL или @канал")
    u = raw_u
    if u.startswith("@"):
        u = f"https://t.me/s/{u[1:].strip('/')}"
    elif re.match(r"^(?:https?://)?t\.me/(?!s/)([A-Za-z0-9_]+)/?$", u):
        u = f"https://t.me/s/{u.rstrip('/').split('/')[-1]}"

    hdrs = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"}
    last_err = ""
    for trust_env in (True, False):
        try:
            with httpx.Client(headers=hdrs, timeout=14.0, follow_redirects=True, trust_env=trust_env) as c:
                r = c.get(u)
                r.raise_for_status()
            if "://t.me/s/" in u:
                blocks = r.text.split('class="tgme_widget_message_wrap')
                cnt = max(0, len(blocks) - 1)
                if cnt == 0:
                    return {"ok": False, "error": "Лента Telegram пуста или канал закрыт"}
                m_t = re.search(r'<meta[^>]+property="og:title"[^>]+content="([^"]+)"', r.text, re.I)
                return {"ok": True, "kind": "Telegram", "title": m_t.group(1) if m_t else u, "count": cnt}
            feed = feedparser.parse(r.content)
            cnt = len(feed.entries or [])
            if cnt == 0:
                return {"ok": False, "error": "RSS/Atom лента не содержит записей"}
            ftitle = (feed.feed.get("title") or u)[:80]
            return {"ok": True, "kind": "RSS", "title": ftitle, "count": cnt}
        except Exception as e:
            last_err = str(e)[:120]
    return {"ok": False, "error": last_err or "Не удалось загрузить"}


@app.post("/api/digest/run")
def api_run_digest_now(payload: dict = Body(...)):
    slot = str(payload.get("slot") or "").strip().lower()
    if slot == "maintenance":
        import db_maintenance
        res = db_maintenance.run_maintenance(dry_run=False, force_vacuum=bool(payload.get("vacuum", False)), only_if_due=False)
        return {"ok": True, "slot": slot, "summary": db_maintenance.format_summary_line(res)}
    if slot not in {"morning", "midday", "evening", "hunt", "night-cards"}:
        raise HTTPException(400, "Допустимо: morning, midday, evening, hunt, night-cards, maintenance")
    env = os.environ.copy()
    if payload.get("force") and slot not in {"hunt", "night-cards"}:
        env["FORCE_SEND"] = "1"
    subprocess.Popen(
        ["/usr/bin/uv", "run", "--script", str(HOME / "digest.py"), slot],
        cwd=str(HOME),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return {"ok": True, "slot": slot}


@app.post("/api/llm/quota/clear")
def api_clear_llm_quota(payload: dict = Body(default={})):
    lbl = str((payload or {}).get("label") or "").strip()
    rem = llm_router.clear_quota_state(lbl)
    return {"ok": True, "quota": rem}


@app.post("/api/digest/pause")
def api_toggle_digest_pause(payload: dict = Body(...)):
    cfg = digest_control.load_digest_schedule()
    want_p = bool(payload.get("paused"))
    slot_k = (payload.get("slot") or "").strip().lower()
    if slot_k in {"morning", "midday", "evening"}:
        cfg["slots"][slot_k]["paused"] = want_p
    else:
        for sk in ("morning", "midday", "evening"):
            cfg["slots"][sk]["paused"] = want_p
    cfg["paused"] = all(cfg["slots"][sk]["paused"] for sk in ("morning", "midday", "evening"))
    res = digest_control.save_and_apply_digest_schedule(cfg)
    _invalidate_board_cache()
    return res

HTML_PAGE = r"""<!DOCTYPE html>
<html lang="ru" data-theme="gruvbox">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link id="dyn-fav" rel="icon" type="image/svg+xml" href="/favicon.svg?v=3">
<link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png?v=3">
<link rel="shortcut icon" href="/favicon.ico?v=3">
<link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png?v=3">
<title>План и Календарь</title>
<script src="/static/fullcalendar.min.js?v=6.1.15"></script>
<script defer src="/static/marked.min.js"></script>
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
  :root { color-scheme: dark; }
  html { font-size: 16px; }
  @media (min-width: 1850px) {
    html { font-size: 17.5px; }
    .home-top { grid-template-columns: minmax(350px, 410px) minmax(0, 1fr); }
    .set-shell { grid-template-columns: 260px minmax(0, 1fr); }
    .modal-lg { width: min(960px, 90vw) !important; }
  }
  @media (min-width: 2300px) {
    html { font-size: 19px; }
  }
  @media (max-width: 1180px) {
    html { font-size: 15px; }
    header .hide-mob { display: none !important; }
  }
  * { box-sizing: border-box; }
  input[type="checkbox"], input[type="radio"] { accent-color: var(--accent); cursor: pointer; }
  input[type="time"]::-webkit-calendar-picker-indicator,
  input[type="date"]::-webkit-calendar-picker-indicator,
  input[type="datetime-local"]::-webkit-calendar-picker-indicator {
    filter: sepia(0.35) saturate(1.1) brightness(1.05);
    opacity: 0.72;
    cursor: pointer;
  }
  input[type="time"]::-webkit-calendar-picker-indicator:hover,
  input[type="date"]::-webkit-calendar-picker-indicator:hover,
  input[type="datetime-local"]::-webkit-calendar-picker-indicator:hover {
    opacity: 1;
  }
  :root { --app-font: system-ui, -apple-system, "Segoe UI", sans-serif; --yt-script-font: var(--app-font); }
  body { margin: 0; font-family: var(--app-font); background: var(--bg); color: var(--text); line-height: 1.48; min-height: 100vh; }
  button { font-family: inherit; }
  svg.ico { width: 15px; height: 15px; stroke: currentColor; fill: none; stroke-width: 1.9; stroke-linecap: round; stroke-linejoin: round; flex-shrink: 0; }
  svg.ico-sm { width: 13px; height: 13px; }

  header { background: var(--panel); border-bottom: 1px solid var(--border); padding: 10px 18px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; position: sticky; top: 0; z-index: 40; }
  .head-left { display: flex; align-items: center; gap: 14px; flex-wrap: wrap; }
  h1 { margin: 0; font-size: 1.08rem; font-weight: 650; display: inline-flex; align-items: center; gap: 8px; }
  .nav-pills { display: inline-flex; gap: 6px; }
  .head-right { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }

  button, .btn { background: var(--panel); color: var(--text); border: 1px solid var(--border); padding: 6px 11px; border-radius: 6px; cursor: pointer; font-size: 0.84rem; text-decoration: none; display: inline-flex; align-items: center; gap: 6px; transition: border-color .12s, background .12s; }
  button:hover, .btn:hover { border-color: var(--accent); color: var(--accent); }
  .btn-active { background: var(--accent); color: var(--on-accent) !important; border-color: var(--accent); font-weight: 650; }
  .btn-red { border-color: var(--red); color: var(--red); }
  .btn-green { border-color: var(--green); color: var(--green); }
  .btn-ghost { background: transparent; border-color: transparent; color: var(--sub); padding: 4px 6px; }
  .btn-ghost:hover { color: var(--text); border-color: var(--border); }
  .cnt { background: var(--dim-bg); padding: 1px 6px; border-radius: 99px; font-size: 0.74rem; font-weight: 600; }

  input, select, textarea { background: var(--bg); color: var(--text); border: 1px solid var(--border); padding: 6px 9px; border-radius: 5px; font-size: 0.85rem; font-family: inherit; }
  input:focus, select:focus, textarea:focus { outline: none; border-color: var(--accent); }
  select:not(#theme-sel):not(.sc-sel) {
    appearance: none; -webkit-appearance: none;
    padding-right: 26px !important;
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%23808080' stroke-width='2.2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpolyline points='6 9 12 15 18 9'/%3E%3C/svg%3E");
    background-repeat: no-repeat;
    background-position: right 8px center;
    background-size: 13px 13px;
    text-overflow: ellipsis;
  }

  
  header button, header .btn { height: 31px; line-height: 1.25; }
  .theme-wrap { position: relative; display: inline-flex; align-items: center; }
  .theme-wrap select#theme-sel {
    appearance: none; -webkit-appearance: none;
    background: var(--panel); color: var(--text); border: 1px solid var(--border);
    border-radius: 6px; padding: 6px 28px 6px 11px; font-size: 0.84rem; line-height: 1.25;
    cursor: pointer; min-width: 122px; height: 31px;
  }
  .theme-wrap select#theme-sel:hover, .theme-wrap select#theme-sel:focus { border-color: var(--accent); color: var(--accent); outline: none; }
  .theme-wrap .theme-chev { position: absolute; right: 9px; pointer-events: none; color: var(--sub); width: 14px; height: 14px; stroke: currentColor; fill: none; stroke-width: 2; stroke-linecap: round; stroke-linejoin: round; }

  /* Плавный fade между Доской и Календарём */
  .view-pane {
    opacity: 1; transform: translateY(0);
    transition: opacity 0.18s cubic-bezier(0.22, 1, 0.36, 1), transform 0.2s cubic-bezier(0.22, 1, 0.36, 1);
  }
  .view-pane.fading-out { opacity: 0; transform: translateY(6px); pointer-events: none; }
  .view-pane.fading-in { opacity: 0; transform: translateY(-4px); }

  /* Board view */
  #view-board { width: 100%; max-width: 2240px; margin: 0 auto; padding: 14px 22px 40px; display: none; }
  #view-board.active { display: block; }
  .toolbar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; margin-bottom: 14px; }
  .block-toggles { display: flex; flex-wrap: wrap; gap: 7px; align-items: center; }
  .search-wrap { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .search-wrap input { min-width: 220px; }

  .deadlines-strip { background: var(--panel); border: 1px solid var(--border); border-left: 3px solid var(--red); border-radius: 7px; padding: 10px 14px; margin-bottom: 14px; display: none; }
  .deadlines-strip.show { display: block; }
  .dl-head { font-size: 0.84rem; font-weight: 650; color: var(--red); display: flex; align-items: center; gap: 6px; margin-bottom: 6px; }
  .dl-list { display: flex; flex-wrap: wrap; gap: 8px; }
  .dl-chip { background: var(--card); border: 1px solid var(--border); border-radius: 5px; padding: 4px 9px; font-size: 0.8rem; display: inline-flex; align-items: center; gap: 6px; cursor: pointer; }
  .dl-chip:hover { border-color: var(--red); }
  .dl-urgent { border-color: var(--red); color: var(--red); font-weight: 600; }

  .cat-block { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; margin-bottom: 16px; overflow: hidden; }
  .cat-head { padding: 10px 14px; display: flex; justify-content: space-between; align-items: center; cursor: pointer; user-select: none; border-bottom: 1px solid var(--border); }
  .cat-block.collapsed .cat-head { border-bottom: none; }
  .cat-block.collapsed .cat-body { display: none; }
  .cat-title { font-size: 0.96rem; font-weight: 650; display: inline-flex; align-items: center; gap: 8px; }
  .cat-body { padding: 12px; }
  .cols-3 { display: grid; grid-template-columns: repeat(3, minmax(260px, 1fr)); gap: 12px; }
  .cols-2 { display: grid; grid-template-columns: repeat(2, minmax(280px, 1fr)); gap: 12px; }
  @media (max-width: 1180px) { .cols-3 { grid-template-columns: repeat(2, minmax(240px, 1fr)); } }
  @media (max-width: 980px) { .cols-3, .cols-2 { grid-template-columns: 1fr; } }

  .col-box { background: var(--bg); border: 1px solid var(--border); border-radius: 7px; display: flex; flex-direction: column; min-height: 200px; }
  .col-box.drag-over { border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
  .col-head { padding: 9px 11px; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; gap: 8px; border-left: 3px solid var(--col-color, var(--accent)); border-top-left-radius: 6px; }
  .col-name { font-weight: 650; font-size: 0.89rem; display: inline-flex; align-items: center; gap: 6px; }
  .col-add { padding: 8px; border-bottom: 1px solid var(--border); display: flex; flex-direction: column; gap: 6px; background: var(--dim-bg); }
  .col-add-row { display: flex; gap: 5px; }
  .col-add-row input { flex: 1; min-width: 0; padding: 5px 8px; font-size: 0.82rem; }
  .col-add-row select { padding: 4px 6px; font-size: 0.78rem; }
  .col-add-row button { padding: 5px 9px; font-size: 0.8rem; }
  .person-filter { padding: 6px 8px; border-bottom: 1px solid var(--border); display: flex; flex-wrap: wrap; gap: 4px; }
  .pill { font-size: 0.74rem; padding: 2px 7px; border-radius: 99px; border: 1px solid var(--border); background: var(--panel); color: var(--sub); cursor: pointer; }
  .pill.active, .pill:hover { border-color: var(--accent); color: var(--accent); }

  .col-list { padding: 8px; display: flex; flex-direction: column; gap: 7px; flex: 1; max-height: clamp(380px, calc(100vh - 300px), 860px); overflow-y: auto; }
  .t-card { background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--col-color, var(--border)); border-radius: 6px; padding: 8px 10px; transition: border-color .12s; }
  .t-card:hover { border-color: var(--accent); }
  .t-card.is-done { opacity: 0.58; }
  .t-card.is-done .t-title { text-decoration: line-through; color: var(--sub); }
  .t-top { display: flex; align-items: flex-start; gap: 7px; }
  .chk-btn { width: 17px; height: 17px; min-width: 17px; border-radius: 4px; border: 1.5px solid var(--sub); background: transparent; padding: 0; margin-top: 2px; display: inline-flex; align-items: center; justify-content: center; color: transparent; }
  .chk-btn:hover { border-color: var(--green); }
  .chk-btn.checked { background: var(--green); border-color: var(--green); color: var(--on-accent); }
  .t-body { flex: 1; min-width: 0; }
  .t-title { font-size: 0.86rem; font-weight: 550; word-break: break-word; cursor: pointer; }
  .t-sub { font-size: 0.77rem; color: var(--sub); margin-top: 2px; }
  .t-meta { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 5px; align-items: center; }
  .badge { font-size: 0.72rem; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--border); background: var(--panel); color: var(--muted); display: inline-flex; align-items: center; gap: 4px; }
  .badge-prio-3 { border-color: var(--red); color: var(--red); }
  .badge-prio-2 { border-color: var(--amber); color: var(--amber); }
  .badge-prio-1 { border-color: var(--border); color: var(--sub); }
  .badge-sched { border-color: var(--blue); color: var(--blue); }
  .badge-dl { border-color: var(--red); color: var(--red); background: color-mix(in srgb, var(--red) 14%, transparent); font-weight: 600; }
  .badge-person { border-color: var(--aqua); color: var(--aqua); }

  .combo-wrap { position: relative; display: inline-flex; align-items: center; }
  .combo-wrap input { width: 100%; padding-right: 22px !important; }
  .combo-chev { position: absolute; right: 7px; width: 12px; height: 12px; pointer-events: none; color: var(--sub); stroke: currentColor; fill: none; stroke-width: 2; stroke-linecap: round; stroke-linejoin: round; }
  .combo-menu { position: absolute; top: calc(100% + 3px); left: 0; min-width: 155px; width: 100%; max-height: 190px; overflow-y: auto; background: var(--panel); border: 1px solid var(--accent); border-radius: 6px; z-index: 90; display: none; box-shadow: 0 8px 22px rgba(0,0,0,0.45); }
  .combo-menu.show { display: block; }
  .combo-opt { padding: 6px 9px; font-size: 0.82rem; cursor: pointer; display: flex; justify-content: space-between; align-items: center; gap: 8px; border-bottom: 1px solid var(--hover-bg); }
  .combo-opt:hover { background: var(--card); color: var(--accent); }
  .combo-opt .co-cnt { font-size: 0.72rem; color: var(--sub); }

  .t-actions { display: flex; gap: 3px; align-items: center; flex-shrink: 0; }
  .ico-btn { width: 24px; height: 24px; padding: 0; border-radius: 5px; background: transparent; border: 1px solid transparent; color: var(--sub); display: inline-flex; align-items: center; justify-content: center; cursor: pointer; }
  .ico-btn:hover { color: var(--accent); border-color: var(--border); background: var(--panel); }
  .ico-btn.pending { color: var(--amber); border-color: color-mix(in srgb, var(--amber) 40%, transparent); background: color-mix(in srgb, var(--amber) 10%, transparent); }
  .ico-stat { width: 22px; height: 22px; border-radius: 4px; display: inline-flex; align-items: center; justify-content: center; color: var(--sub); }
  .ico-stat.ready { color: var(--green); }
  .ico-stat.queued { color: var(--amber); }
  .src-ico { display: inline-flex; align-items: center; justify-content: center; width: 20px; height: 19px; border-radius: 4px; border: 1px solid var(--border); background: var(--panel); color: var(--sub); cursor: help; }
  .src-ico:hover { color: var(--text); border-color: var(--accent); }
  .t-expand { margin-top: 8px; padding-top: 8px; border-top: 1px solid var(--border); font-size: 0.8rem; color: var(--muted); white-space: pre-line; display: none; }
  .t-card.open .t-expand { display: block; }
  .rate-row { display: flex; flex-wrap: wrap; gap: 3px; margin-top: 6px; align-items: center; }
  .rate-row button { padding: 2px 6px; font-size: 0.74rem; min-width: 24px; justify-content: center; }
  .done-toggle { padding: 6px 10px; border-top: 1px solid var(--border); font-size: 0.78rem; color: var(--sub); cursor: pointer; display: flex; align-items: center; gap: 5px; }
  .done-toggle:hover { color: var(--text); }
  .done-wrap { padding: 6px 8px 8px; display: none; flex-direction: column; gap: 6px; }
  .done-wrap.open { display: flex; }

  /* Calendar view + плавно сжимаемая flex-сетка (панель НЕ накрывает воскресенье!) */
  #view-calendar { display: none; position: relative; height: calc(100vh - 54px); overflow: hidden; }
  #view-calendar.active { display: flex; }
  .cal-main { flex: 1; min-width: 0; padding: 12px 10px 12px 16px; display: flex; flex-direction: column; overflow-x: auto; overflow-y: hidden; }
  #calendar-el { flex: 1; min-height: 0; min-width: 720px; }
  .cal-topbar { display: flex; justify-content: space-between; align-items: center; gap: 10px; margin-bottom: 10px; flex-wrap: wrap; }
  .cal-legend { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; font-size: 0.76rem; color: var(--sub); }
  .leg-dot { width: 9px; height: 9px; border-radius: 2px; display: inline-block; margin-right: 4px; vertical-align: middle; }

  /* FullCalendar Dark Theme Override */
  .fc { --fc-border-color: var(--border); --fc-page-bg-color: var(--bg); --fc-neutral-bg-color: var(--panel); --fc-list-event-hover-bg-color: var(--card); --fc-today-bg-color: color-mix(in srgb, var(--accent) 9%, transparent); --fc-now-indicator-color: var(--red); font-size: 0.84rem; }
  .fc .fc-toolbar-title { font-size: 1.05rem; font-weight: 650; color: var(--text); }
  .fc .fc-button { background: var(--panel); border: 1px solid var(--border); color: var(--text); font-size: 0.82rem; padding: 5px 10px; box-shadow: none !important; }
  .fc .fc-button:hover { border-color: var(--accent); color: var(--accent); background: var(--panel); }
  .fc .fc-button-active { background: var(--accent) !important; border-color: var(--accent) !important; color: var(--on-accent) !important; font-weight: 650; }
  .fc .fc-col-header-cell-cushion, .fc .fc-timegrid-axis-cushion, .fc .fc-timegrid-slot-label-cushion, .fc .fc-daygrid-day-number { color: var(--muted); text-decoration: none; }
  .dh-wrap { display: inline-flex; align-items: center; justify-content: center; gap: 5px; white-space: nowrap; font-size: 0.82rem; }
  .dh-wd { color: var(--sub); font-weight: 550; }
  .dh-dt { color: var(--text); font-weight: 650; font-variant-numeric: tabular-nums; }
  .dh-dt.dh-today { background: var(--accent); color: var(--on-accent); border-radius: 99px; padding: 0 7px; font-weight: 750; }

  /* Поповер кнопки Дедлайны */
  #dl-popover {
    position: fixed; z-index: 88; width: 370px; max-width: calc(100vw - 24px);
    max-height: 70vh; overflow-y: auto; display: none;
    background: var(--panel); border: 1px solid var(--red); border-radius: 9px;
    padding: 11px 13px; box-shadow: 0 14px 34px rgba(0,0,0,0.52);
  }
  #dl-popover.show { display: block; }
  .dlp-head { display: flex; justify-content: space-between; align-items: center; font-weight: 650; font-size: 0.88rem; color: var(--red); margin-bottom: 8px; }
  .dlp-list { display: flex; flex-direction: column; gap: 6px; }
  .dlp-item {
    background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--red);
    border-radius: 6px; padding: 7px 9px; cursor: pointer; font-size: 0.81rem;
    transition: border-color .12s, background .12s;
  }
  .dlp-item:hover { border-color: var(--accent); background: var(--card-alt); }
  .dlp-item.later { border-left-color: var(--amber); opacity: 0.86; }
  .dlp-top { display: flex; justify-content: space-between; align-items: baseline; gap: 8px; font-weight: 600; }
  .dlp-meta { font-size: 0.74rem; color: var(--sub); margin-top: 2px; display: flex; gap: 7px; flex-wrap: wrap; }

  /* Нижняя полоса календаря (сводка / задачи / пульс) */
  #cal-bottom-strip {
    display: none; flex-shrink: 0; margin-top: 6px; min-width: 0;
    background: var(--panel); border: 1px solid var(--border); border-radius: 6px;
    overflow: hidden;
  }
  #cal-bottom-strip.show { display: flex; align-items: stretch; }
  .cbs-gutter {
    flex-shrink: 0; background: var(--card); border-right: 1px solid var(--border);
    display: flex; flex-direction: column; align-items: flex-end; justify-content: center;
    padding: 5px 6px; font-size: 0.69rem; color: var(--sub); line-height: 1.25; text-align: right;
  }
  .cbs-vp { flex: 1; min-width: 0; overflow: hidden; }
  .cbs-track { display: flex; will-change: transform; }
  .cbs-col {
    flex-shrink: 0; border-right: 1px solid var(--border); padding: 6px 7px;
    display: flex; flex-direction: column; gap: 4px; min-width: 0; overflow: hidden;
    cursor: pointer; transition: background .12s;
  }
  .cbs-col:last-child { border-right: none; }
  .cbs-col:hover { background: var(--hover-bg); }
  .cbs-col.is-today { background: color-mix(in srgb, var(--accent) 8%, transparent); }
  .cbs-col.has-dl { box-shadow: inset 0 2px 0 color-mix(in srgb, var(--red) 62%, transparent); }
  .cbs-top { display: flex; align-items: center; justify-content: space-between; gap: 4px; font-size: 0.74rem; white-space: nowrap; overflow: hidden; }
  .cbs-time { color: var(--muted); font-variant-numeric: tabular-nums; overflow: hidden; text-overflow: ellipsis; }
  .cbs-dl-pill { display: inline-flex; align-items: center; gap: 3px; background: color-mix(in srgb, var(--red) 18%, transparent); color: var(--red); border: 1px solid color-mix(in srgb, var(--red) 45%, transparent); border-radius: 4px; padding: 0 5px; font-size: 0.69rem; font-weight: 650; flex-shrink: 0; }
  .cbs-dl-pill svg { width: 10px; height: 10px; }
  .cbs-pills { display: flex; flex-wrap: wrap; gap: 3px 6px; align-items: center; font-size: 0.71rem; color: var(--sub); }
  .cbs-cat { display: inline-flex; align-items: center; gap: 3px; white-space: nowrap; }
  .cbs-dot { width: 6px; height: 6px; border-radius: 50%; flex-shrink: 0; }
  .cbs-tasks-list { display: flex; flex-direction: column; gap: 3px; }
  .cbs-task-chip {
    display: flex; align-items: center; gap: 5px; padding: 2px 6px; border-radius: 4px;
    background: var(--card); border: 1px solid var(--border); border-left: 2.5px solid var(--tc, var(--accent));
    font-size: 0.73rem; color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .cbs-task-chip:hover { border-color: var(--accent); }
  .cbs-pulse {
    width: 100%; padding: 7px 12px; display: flex; flex-wrap: wrap; justify-content: space-between;
    align-items: center; gap: 10px 18px; font-size: 0.78rem;
  }
  .cbs-pulse-grp { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; }
  .cbs-pulse-chip {
    display: inline-flex; align-items: center; gap: 5px; padding: 2px 8px;
    background: var(--card); border: 1px solid var(--border); border-radius: 5px; font-size: 0.76rem;
  }
  .cbs-pulse-chip.clickable { cursor: pointer; }
  .cbs-pulse-chip.clickable:hover { border-color: var(--accent); color: var(--accent); }
  .fc-event { border-radius: 4px !important; border-width: 1px 1px 1px 3px !important; padding: 1px 4px; font-size: 0.78rem; cursor: pointer; }
  .fc-event.ev-ro { border-left-style: dashed !important; }
  .fc-event.ev-deadline { border-left-width: 4px !important; border-left-color: var(--red) !important; box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--red) 55%, transparent); font-weight: 600; }
  .fc-event-main { height: 100%; overflow: hidden; }
  .fc-event-inner { display: flex; align-items: center; gap: 4px; overflow: hidden; min-width: 0; }
  .fc-event-inner.is-stacked { flex-direction: column; align-items: stretch; justify-content: flex-start; gap: 2px; height: 100%; padding: 1px 1px; }
  .fc-ev-head { display: flex; align-items: center; gap: 5px; flex-shrink: 0; min-width: 0; overflow: hidden; line-height: 1.25; }
  .fc-ev-time { white-space: nowrap; flex-shrink: 0; overflow: hidden; text-overflow: ellipsis; font-size: 0.7rem; opacity: 0.8; font-variant-numeric: tabular-nums; }
  .fc-event-inner .ev-t { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; min-width: 0; }
  .fc-event-inner.is-stacked .ev-t { white-space: normal; word-break: break-word; line-height: 1.28; flex: 1; min-height: 0; }
  .cal-task-chk {
    width: 12px; height: 12px; min-width: 12px; padding: 0; margin: 0;
    border-radius: 3px; border: 1.5px solid var(--ev-c, var(--accent));
    background: color-mix(in srgb, var(--bg) 55%, transparent);
    color: transparent; display: inline-flex; align-items: center; justify-content: center;
    cursor: pointer; flex-shrink: 0; line-height: 1;
    transition: background .12s, border-color .12s, color .12s, filter .12s;
  }
  .cal-task-chk svg { width: 9px; height: 9px; stroke: currentColor; fill: none; stroke-width: 3.3; stroke-linecap: round; stroke-linejoin: round; pointer-events: none; }
  .cal-task-chk:hover { border-color: var(--ev-c, var(--accent)); color: transparent; filter: brightness(1.2); }
  .cal-task-chk.checked { background: var(--ev-c, var(--accent)); border-color: var(--ev-c, var(--accent)); color: var(--on-accent); }
  .cal-task-chk.checked:hover { color: var(--on-accent); filter: brightness(1.1); }
  .cm-ev .cal-task-chk { width: 11px; height: 11px; min-width: 11px; border-radius: 2.5px; }
  .cm-ev .cal-task-chk svg { width: 8px; height: 8px; }
  .fc-event.ev-task-done, .cm-ev.ev-task-done, .ws-ev.ev-task-done { opacity: 0.56; }
  .fc-event.ev-task-done .ev-t, .cm-ev.ev-task-done .cm-ev-t, .ws-ev.ev-task-done .ws-ev-title { text-decoration: line-through; }

  /* Режимы «Лента» (42 дня) и «Неделя» (3-недельная карусель): вынесенная ось часов + точный снап */
  #calendar-el { position: relative; }
  #calendar-el.rolling-mode,
  #calendar-el.week-strip-mode { min-width: 0 !important; width: 100%; }

  #calendar-el.rolling-mode .fc-toolbar-title,
  #calendar-el.week-strip-mode .fc-toolbar-title,
  #calendar-el.custom-month-mode .fc-toolbar-title { font-size: 0 !important; line-height: 1.3; }
  #calendar-el.rolling-mode .fc-toolbar-title::after,
  #calendar-el.week-strip-mode .fc-toolbar-title::after,
  #calendar-el.custom-month-mode .fc-toolbar-title::after {
    content: attr(data-strip-title);
    font-size: 1.05rem; font-weight: 650; color: var(--text); text-transform: capitalize;
  }

  #calendar-el.rolling-mode .fc-timegrid-axis,
  #calendar-el.rolling-mode .fc-timegrid-slot-label,
  #calendar-el.rolling-mode .fc-col-header colgroup,
  #calendar-el.rolling-mode .fc-daygrid-body colgroup,
  #calendar-el.rolling-mode .fc-timegrid-slots colgroup,
  #calendar-el.rolling-mode .fc-timegrid-cols colgroup,
  #calendar-el.week-strip-mode .fc-timegrid-axis,
  #calendar-el.week-strip-mode .fc-timegrid-slot-label,
  #calendar-el.week-strip-mode .fc-col-header colgroup,
  #calendar-el.week-strip-mode .fc-daygrid-body colgroup,
  #calendar-el.week-strip-mode .fc-timegrid-slots colgroup,
  #calendar-el.week-strip-mode .fc-timegrid-cols colgroup {
    display: none !important;
  }

  #calendar-el.rolling-mode .fc-view,
  #calendar-el.week-strip-mode .fc-view,
  #calendar-el.rolling-mode .fc-scrollgrid,
  #calendar-el.week-strip-mode .fc-scrollgrid,
  #calendar-el.rolling-mode .fc-scroller-harness,
  #calendar-el.week-strip-mode .fc-scroller-harness,
  #calendar-el.rolling-mode .fc-scrollgrid-section:not(.fc-scrollgrid-section-body) .fc-scroller,
  #calendar-el.week-strip-mode .fc-scrollgrid-section:not(.fc-scrollgrid-section-body) .fc-scroller {
    overflow: visible !important;
  }

  #calendar-el.rolling-mode .fc-scrollgrid,
  #calendar-el.week-strip-mode .fc-scrollgrid,
  #calendar-el.rolling-mode .fc-col-header,
  #calendar-el.week-strip-mode .fc-col-header,
  #calendar-el.rolling-mode .fc-daygrid-body > table,
  #calendar-el.week-strip-mode .fc-daygrid-body > table,
  #calendar-el.rolling-mode .fc-timegrid-cols > table,
  #calendar-el.week-strip-mode .fc-timegrid-cols > table {
    max-width: none !important;
    table-layout: fixed !important;
    border-left: none !important;
    border-right: none !important;
  }
  #calendar-el.rolling-mode .fc-scrollgrid > thead > tr > th,
  #calendar-el.rolling-mode .fc-scrollgrid > tbody > tr > td,
  #calendar-el.week-strip-mode .fc-scrollgrid > thead > tr > th,
  #calendar-el.week-strip-mode .fc-scrollgrid > tbody > tr > td {
    padding: 0 !important;
    border-left: none !important;
    border-right: none !important;
  }

  #calendar-el.rolling-mode .fc-view-harness {
    overflow-x: auto !important; overflow-y: hidden !important;
    scroll-snap-type: x mandatory; scroll-padding-left: 0; scroll-behavior: auto;
    scrollbar-width: none; -ms-overflow-style: none;
  }
  #calendar-el.rolling-mode .fc-view-harness::-webkit-scrollbar { display: none; width: 0; height: 0; }
  #calendar-el .fc-scroller, .cal-main {
    scrollbar-width: thin;
    scrollbar-color: var(--border) transparent;
  }
  #calendar-el .fc-scroller::-webkit-scrollbar, .cal-main::-webkit-scrollbar { width: 6px; height: 6px; }
  #calendar-el .fc-scroller::-webkit-scrollbar-track, .cal-main::-webkit-scrollbar-track { background: transparent; }
  #calendar-el .fc-scroller::-webkit-scrollbar-thumb, .cal-main::-webkit-scrollbar-thumb { background: var(--border); border-radius: 99px; }
  #calendar-el .fc-scroller::-webkit-scrollbar-thumb:hover, .cal-main::-webkit-scrollbar-thumb:hover { background: var(--sub); }
  html.cal-swipe-lock,
  html.cal-swipe-lock body {
    overscroll-behavior-x: none !important;
  }
  #calendar-el.week-strip-mode,
  #calendar-el.week-strip-mode .fc-view-harness,
  #calendar-el.week-strip-mode .fc-scrollgrid-section-body .fc-scroller,
  #calendar-el.rolling-mode,
  #calendar-el.rolling-mode .fc-view-harness,
  #roll-axis-overlay {
    overscroll-behavior-x: none !important;
  }
  #calendar-el.rolling-mode .fc-scrollgrid-section-body .fc-scroller {
    overscroll-behavior-x: auto !important;
  }
  #calendar-el.week-strip-mode .fc-view-harness {
    overflow-x: hidden !important; overflow-y: hidden !important;
  }
  #calendar-el:not(.rolling-mode):not(.week-strip-mode) .fc-view-harness {
    overflow: hidden !important;
  }
  #calendar-el.rolling-mode .fc-col-header th.fc-col-header-cell > .fc-scrollgrid-sync-inner {
    scroll-snap-align: start; scroll-snap-stop: normal;
  }
  #calendar-el.rolling-mode .fc-scrollgrid-section-body .fc-scroller,
  #calendar-el.week-strip-mode .fc-scrollgrid-section-body .fc-scroller {
    overflow-x: hidden !important; overflow-y: auto !important; scrollbar-width: thin;
  }

  #roll-axis-overlay {
    position: absolute; left: 0; display: none; flex-direction: column;
    background: var(--bg); border-right: 1px solid var(--border); z-index: 12; pointer-events: auto;
  }
  #calendar-el.rolling-mode #roll-axis-overlay,
  #calendar-el.week-strip-mode #roll-axis-overlay { display: flex; }
  #roll-axis-hdr {
    background: var(--panel); border-bottom: 1px solid var(--border); flex-shrink: 0;
    display: flex; align-items: flex-end; justify-content: flex-end; padding: 3px 6px; font-size: 0.7rem; color: var(--sub);
  }
  #roll-axis-allday {
    background: var(--bg); border-bottom: 1px solid var(--border); flex-shrink: 0;
    display: none; align-items: center; justify-content: flex-end; padding: 0 6px; font-size: 0.7rem; color: var(--sub);
  }
  #roll-axis-body { flex: 1; overflow: hidden; position: relative; }
  .roll-axis-slot { display: flex; align-items: flex-start; justify-content: flex-end; padding-right: 7px; padding-top: 1px; font-size: 0.74rem; line-height: 1.1; color: var(--sub); border-bottom: 1px solid transparent; box-sizing: border-box; overflow: hidden; }
  .roll-axis-slot.major { color: var(--muted); }

  /* Слой бесшовного слайда Месяца (стык-в-стык без fade) */
  #cal-slide-overlay {
    position: absolute; z-index: 14; overflow: hidden; pointer-events: none; display: none;
    contain: layout style paint;
  }
  .fc-dayGridMonth-view { will-change: transform; background: var(--bg); }
  .month-slide-ghost {
    position: absolute; inset: 0; background: var(--bg); will-change: transform; pointer-events: none;
    contain: layout style paint;
  }

  .fc .fc-myPrev-button, .fc .fc-myNext-button { font-size: 1.08rem; padding: 3px 10px; line-height: 1.15; }
  .ev-dot { width: 7px; height: 7px; border-radius: 50%; flex-shrink: 0; display: inline-block; }

  /* Вид «Месяц»: чёткие числа у каждого дня, нейтральная большая 1 + мелкие 3 буквы, цвет только для Сегодня и Дедлайнов */
  .fc-dayGridMonth-view .fc-daygrid-day-frame { position: relative; min-height: 92px; overflow: hidden; }
  .fc-dayGridMonth-view .fc-daygrid-day-top {
    position: relative; z-index: 3; display: flex; flex-direction: row;
    justify-content: flex-end; align-items: center; padding: 2px 5px 0;
  }
  .fc-dayGridMonth-view .fc-daygrid-day-number {
    font-size: 0.78rem; font-weight: 600; line-height: 1.35;
    color: var(--muted); opacity: 0.85; padding: 1px 5px; user-select: none;
    font-variant-numeric: tabular-nums;
  }
  .fc-dayGridMonth-view td.fc-day-has-deadline:not(.fc-day-today) {
    background: color-mix(in srgb, var(--red) 10%, transparent) !important;
    box-shadow: inset 0 2px 0 color-mix(in srgb, var(--red) 62%, transparent);
  }
  .fc-dayGridMonth-view td.fc-day-has-deadline:not(.fc-day-today) .fc-daygrid-day-number {
    color: var(--red); opacity: 0.95; font-weight: 700;
  }
  .fc-dayGridMonth-view td.fc-day-today.fc-day-has-deadline {
    box-shadow: inset 0 2px 0 color-mix(in srgb, var(--red) 75%, transparent);
  }
  .fc-dayGridMonth-view .fc-day-today .fc-daygrid-day-number {
    background: var(--accent); color: var(--on-accent) !important; font-weight: 750;
    border-radius: 99px; padding: 1px 7px; opacity: 1;
  }
  .fc-dayGridMonth-view .fc-day-other {
    background: var(--other-day-bg) !important;
  }
  .fc-dayGridMonth-view .fc-day-other .fc-daygrid-day-number {
    opacity: 0.34; font-weight: 450;
  }
  .fc-dayGridMonth-view .fc-day-other .fc-daygrid-event { opacity: 0.58; }

  .fc-dayGridMonth-view .month-first-bg {
    position: absolute; inset: 0; pointer-events: none; z-index: 1;
    display: flex; align-items: center; justify-content: center; gap: 3px;
    overflow: hidden; user-select: none; padding: 14px 4px 4px;
    color: var(--text); opacity: 0.14;
  }
  .fc-dayGridMonth-view td.fc-day-other .month-first-bg {
    opacity: 0.08;
  }
  .fc-dayGridMonth-view .month-first-bg .mfb-num {
    font-size: clamp(3.9rem, 6.2vw, 6.4rem);
    font-weight: 900; line-height: 0.82; letter-spacing: -0.06em;
  }
  .fc-dayGridMonth-view .month-first-bg .mfb-mon {
    font-size: clamp(0.78rem, 1.1vw, 1.08rem);
    font-weight: 700; line-height: 1; letter-spacing: 0.08em;
    text-transform: uppercase; align-self: flex-end; padding-bottom: 0.45em; opacity: 0.85;
  }

  .fc-dayGridMonth-view .fc-daygrid-day-events { position: relative; z-index: 3; padding-top: 2px; }
  .fc-dayGridMonth-view .fc-daygrid-event { opacity: 0.94; }
  .fc-dayGridMonth-view .fc-daygrid-dot-event { display: inline-flex !important; width: auto !important; max-width: 100%; padding-right: 4px; }
  .fc-dayGridMonth-view .fc-daygrid-event:hover { opacity: 1; }
  .fc-dayGridMonth-view .fc-daygrid-day:hover { background: var(--hover-bg); }

  /* Нативная 3-месячная вертикальная карусель на CSS Grid (120fps, неподвижная шапка пн-вс) */
  #calendar-el.custom-month-mode { display: flex; flex-direction: column; min-width: 0 !important; width: 100%; }
  #calendar-el.custom-month-mode .fc-view-harness { display: none !important; }
  #custom-month-view {
    display: none; flex: 1; min-height: 0; flex-direction: column;
    border: 1px solid var(--border); border-radius: 6px; overflow: hidden; background: var(--bg);
  }
  #calendar-el.custom-month-mode #custom-month-view { display: flex; }
  .cm-dow-hdr {
    display: grid; grid-template-columns: repeat(7, minmax(0, 1fr)); flex-shrink: 0;
    background: var(--panel); border-bottom: 1px solid var(--border);
  }
  .cm-dow-hdr div {
    text-align: center; padding: 6px 4px; font-size: 0.8rem; font-weight: 650;
    color: var(--muted); border-right: 1px solid var(--border); user-select: none;
  }
  .cm-dow-hdr div:last-child { border-right: none; }
  #cm-track {
    flex: 1; min-height: 0; overflow: hidden; position: relative;
  }
  .cm-page {
    width: 100%; display: grid; grid-template-columns: repeat(7, minmax(0, 1fr));
    background: var(--bg); contain: layout style paint;
  }
  .cm-day {
    position: relative; border-right: 1px solid var(--border); border-bottom: 1px solid var(--border);
    padding: 3px 5px 4px; overflow: hidden; display: flex; flex-direction: column; min-width: 0;
    cursor: pointer; background: var(--bg);
  }
  .cm-day:nth-child(7n) { border-right: none; }
  .cm-day:hover { background: var(--hover-bg); }
  .cm-day.cm-drop-over { box-shadow: inset 0 0 0 2px var(--accent) !important; background: color-mix(in srgb, var(--accent) 10%, transparent) !important; }
  .cm-day.cm-other { background: var(--other-day-bg); }
  .cm-day.cm-today { background: color-mix(in srgb, var(--accent) 10%, transparent); }
  .cm-day.cm-dl:not(.cm-today) {
    background: color-mix(in srgb, var(--red) 11%, transparent);
    box-shadow: inset 0 2px 0 color-mix(in srgb, var(--red) 65%, transparent);
  }
  .cm-day.cm-today.cm-dl { box-shadow: inset 0 2px 0 color-mix(in srgb, var(--red) 78%, transparent); }

  .cm-day-top {
    position: relative; z-index: 3; display: flex; justify-content: flex-end; align-items: center;
    margin-bottom: 2px; flex-shrink: 0; pointer-events: none;
  }
  .cm-day-num {
    font-size: 0.78rem; font-weight: 600; line-height: 1.35; color: var(--muted);
    opacity: 0.85; padding: 1px 5px; user-select: none; font-variant-numeric: tabular-nums;
  }
  .cm-day.cm-other .cm-day-num { opacity: 0.34; font-weight: 450; }
  .cm-day.cm-dl:not(.cm-today) .cm-day-num { color: var(--red); opacity: 0.96; font-weight: 700; }
  .cm-day.cm-today .cm-day-num {
    background: var(--accent); color: var(--on-accent); font-weight: 750;
    border-radius: 99px; padding: 1px 7px; opacity: 1;
  }

  .cm-first-bg {
    position: absolute; inset: 0; pointer-events: none; z-index: 1;
    display: flex; align-items: center; justify-content: center;
    overflow: hidden; user-select: none; padding-top: 10px;
    color: var(--text); opacity: 0.14;
  }
  .cm-day.cm-other .cm-first-bg { opacity: 0.08; }
  .cm-first-inner { display: inline-flex; align-items: baseline; gap: 4px; }
  .cm-first-bg .mfb-num {
    font-size: clamp(3.9rem, 6.2vw, 6.4rem);
    font-weight: 900; line-height: 0.85; letter-spacing: -0.06em;
  }
  .cm-first-bg .mfb-mon {
    font-size: clamp(0.82rem, 1.15vw, 1.12rem);
    font-weight: 750; line-height: 1; letter-spacing: 0.07em;
    text-transform: uppercase; opacity: 0.88;
  }

  .cm-evs {
    position: relative; z-index: 3; display: flex; flex-direction: column;
    align-items: flex-start; gap: 3px; min-height: 0; flex: 1; overflow: hidden;
  }
  .cm-ev {
    max-width: 100%; display: inline-flex; align-items: center; gap: 5px;
    font-size: 0.76rem; line-height: 1.3; color: var(--text);
    padding: 1px 6px 1px 5px; border-radius: 4px; cursor: pointer; user-select: none;
    overflow: hidden; white-space: nowrap; text-overflow: ellipsis;
    background: var(--ev-bg, color-mix(in srgb, var(--blue) 14%, transparent));
    border: 1px solid var(--subtle-line);
    border-left: 2.5px solid var(--ev-c, var(--accent));
    transition: border-color .1s, filter .1s;
  }
  .cm-ev:hover { border-color: var(--ev-c, var(--accent)); filter: brightness(1.12); }
  .cm-ev.cm-ev-ro {
    border-style: solid;
    border-left-style: dashed;
    border-color: var(--subtle-line);
    border-left-color: var(--ev-c, var(--blue));
  }
  .cm-ev.cm-ev-box {
    width: 100%; display: flex; border: 1px solid var(--ev-c, var(--border));
    border-left: 3px solid var(--ev-c, var(--accent));
    background: var(--ev-bg, color-mix(in srgb, var(--blue) 20%, transparent)); padding: 1px 6px;
  }
  .cm-ev.cm-ev-dl {
    width: 100%; display: flex; border: 1px solid color-mix(in srgb, var(--red) 65%, transparent);
    border-left: 4px solid var(--red); background: color-mix(in srgb, var(--red) 18%, transparent);
    font-weight: 600; padding: 1px 6px;
  }
  .cm-day.cm-other .cm-ev { opacity: 0.58; }
  .cm-ev-t { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .cm-more { font-size: 0.71rem; color: var(--sub); padding: 0 4px; pointer-events: none; }

  /* Плавающая hover-карточка для события и даты */
  #cal-hover-card {
    position: fixed; z-index: 92; width: 320px; max-width: calc(100vw - 24px);
    background: var(--panel); border: 1px solid var(--accent); border-radius: 8px;
    padding: 10px 12px; pointer-events: none; display: none;
    box-shadow: 0 12px 30px rgba(0,0,0,0.48); font-size: 0.82rem;
  }
  .chc-title { font-weight: 650; font-size: 0.9rem; color: var(--text); margin-bottom: 4px; }
  .chc-sub { font-size: 0.77rem; color: var(--sub); margin-bottom: 6px; display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }
  .chc-desc { font-size: 0.8rem; color: var(--muted); white-space: pre-line; padding-top: 6px; border-top: 1px solid var(--border); }
  .chc-ev-row { display: flex; align-items: center; gap: 7px; padding: 3px 0; font-size: 0.8rem; border-bottom: 1px solid var(--hover-bg); }
  .chc-ev-row:last-child { border-bottom: none; }
  .chc-dot { width: 8px; height: 8px; border-radius: 2px; flex-shrink: 0; }

  /* Right-Edge Folder-Tab Drawer: плавное выдвижение сбоку с ResizeObserver */
  .folder-dock { display: flex; align-items: stretch; flex-shrink: 0; z-index: 25; position: relative; }
  .folder-tabs { display: flex; flex-direction: column; justify-content: flex-start; padding-top: 58px; gap: 8px; flex-shrink: 0; z-index: 28; }
  .folder-tab {
    width: 34px; height: auto; flex-shrink: 0; padding: 14px 4px; background: var(--panel); color: var(--sub);
    border: 1px solid var(--border); border-right: none; border-radius: 8px 0 0 8px;
    cursor: pointer; display: flex; flex-direction: column; align-items: center; gap: 7px;
    box-shadow: -3px 2px 8px var(--dim-bg); transition: background .12s, color .12s;
  }
  .folder-tab:hover { color: var(--text); border-color: var(--accent); background: var(--card); }
  .folder-tab.active { background: var(--card); color: var(--accent); border-color: var(--accent); border-right: 1px solid var(--card); margin-right: -1px; z-index: 2; font-weight: 650; }
  .folder-tab .ft-label { writing-mode: vertical-rl; transform: rotate(180deg); font-size: 0.79rem; letter-spacing: 0.03em; }
  .folder-tab .ft-cnt { font-size: 0.69rem; background: var(--other-day-bg); padding: 1px 4px; border-radius: 4px; }

  .folder-drawer {
    width: 0; overflow: hidden; background: var(--panel); border-left: 0 solid var(--border);
    display: flex; flex-direction: column; flex-shrink: 0;
    transition: width 0.2s cubic-bezier(0.22, 1, 0.36, 1), border-left-width 0.2s ease;
    box-shadow: -6px 0 20px var(--other-day-bg);
  }
  .folder-drawer-inner {
    width: 300px; min-width: 300px; height: 100%; display: flex; flex-direction: column;
    opacity: 0; transition: opacity 0.16s ease;
  }
  #view-calendar.drawer-open .folder-drawer { width: 300px; border-left-width: 1px; }
  #view-calendar.drawer-open .folder-drawer-inner { opacity: 1; }
  @media (max-width: 760px) {
    #view-calendar.drawer-open .folder-drawer { position: absolute; top: 0; right: 0; bottom: 0; width: 290px; z-index: 30; }
    .folder-drawer-inner { width: 290px; min-width: 290px; }
  }
  .drawer-head { padding: 11px 12px; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; background: var(--card); }
  .drawer-title { font-weight: 650; font-size: 0.92rem; display: inline-flex; align-items: center; gap: 7px; }
  .drawer-cols { padding: 8px 10px; border-bottom: 1px solid var(--border); display: flex; flex-wrap: wrap; gap: 5px; }
  .drawer-hint { padding: 6px 10px; font-size: 0.74rem; color: var(--sub); border-bottom: 1px solid var(--border); display: flex; align-items: center; gap: 6px; }
  .drawer-list { flex: 1; overflow-y: auto; padding: 8px 10px; display: flex; flex-direction: column; gap: 7px; }
  .fc-drag-card {
    background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--col-color, var(--accent));
    border-radius: 6px; padding: 8px 9px; cursor: grab; user-select: none;
  }
  .fc-drag-card:hover { border-color: var(--accent); }
  .fc-drag-card:active { cursor: grabbing; }
  .fc-drag-top { display: flex; align-items: flex-start; gap: 6px; }
  .grip { color: var(--sub); margin-top: 2px; }

  /* Floating Deadline Popover right after Drop */
  .drop-popover {
    position: fixed; right: 24px; bottom: 20px; width: 340px; max-width: calc(100vw - 32px);
    background: var(--panel); border: 1px solid var(--accent); border-radius: 9px;
    padding: 13px 15px; z-index: 60; box-shadow: 0 10px 28px rgba(0,0,0,0.45); display: none;
  }
  .drop-popover.show { display: block; }
  .dp-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; font-weight: 650; font-size: 0.88rem; }
  .dp-meta { font-size: 0.79rem; color: var(--sub); margin-bottom: 10px; }
  .dp-check { display: flex; align-items: center; gap: 8px; padding: 8px 10px; background: var(--card); border: 1px solid var(--border); border-radius: 6px; cursor: pointer; font-size: 0.86rem; font-weight: 550; }
  .dp-check.checked { border-color: var(--red); color: var(--red); }
  .dp-warn-row { margin-top: 8px; display: none; align-items: center; gap: 8px; font-size: 0.82rem; color: var(--muted); }
  .dp-warn-row.show { display: flex; }
  .dp-warn-row input { width: 64px; text-align: center; }
  .dp-foot { margin-top: 10px; display: flex; justify-content: flex-end; gap: 7px; }

  /* Modals */
  .modal-bg { position: fixed; inset: 0; background: rgba(0,0,0,0.62); z-index: 80; display: none; align-items: center; justify-content: center; padding: 16px; }
  .modal-bg.show { display: flex; }
  .modal { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; width: 560px; max-width: 100%; max-height: 90vh; overflow-y: auto; padding: 16px 18px; }
  .modal-lg { width: 760px; }
  .modal-head { display: flex; justify-content: space-between; align-items: center; padding-bottom: 10px; margin-bottom: 12px; border-bottom: 1px solid var(--border); font-weight: 650; font-size: 1rem; }
  .field { margin-bottom: 10px; }
  .field label { display: block; font-size: 0.8rem; color: var(--sub); margin-bottom: 4px; }
  .field input[type="text"], .field input[type="number"], .field input[type="datetime-local"], .field input[type="date"], .field select, .field textarea { width: 100%; }
  .field-row { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  .modal-foot { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-top: 14px; padding-top: 12px; border-top: 1px solid var(--border); }
  .rt-table { width: 100%; border-collapse: collapse; font-size: 0.8rem; }
  .rt-table th, .rt-table td { padding: 6px 6px; border-bottom: 1px solid var(--border); text-align: left; }
  .rt-table th { color: var(--sub); font-weight: 600; }
  /* ---------------- ПОЛНОЭКРАННАЯ СТРАНИЦА НАСТРОЕК (#view-settings) ---------------- */
  #view-settings { width: 100%; max-width: 2100px; margin: 0 auto; padding: 16px 22px 50px; display: none; }
  #view-settings.active { display: block; }
  .set-shell { display: grid; grid-template-columns: 225px minmax(0, 1fr); gap: 16px; align-items: start; }
  .set-nav {
    background: var(--panel); border: 1px solid var(--border); border-radius: 9px;
    padding: 8px; display: flex; flex-direction: column; gap: 5px; position: sticky; top: 68px;
  }
  .set-nav-btn {
    width: 100%; justify-content: flex-start; text-align: left; white-space: nowrap; padding: 9px 11px; border-radius: 7px;
    background: transparent; border: 1px solid transparent; color: var(--muted); font-size: 0.86rem; font-weight: 550;
  }
  .set-nav-btn:hover { background: var(--card); color: var(--text); border-color: var(--border); }
  .set-nav-btn.active { background: var(--accent); color: var(--on-accent) !important; border-color: var(--accent); font-weight: 700; }
  .set-pane { display: none; }
  .set-pane.active { display: block; }
  .set-card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 9px;
    padding: 15px 18px; margin-bottom: 14px;
  }
  .set-card h3 { margin: 0 0 10px; font-size: 0.98rem; font-weight: 650; display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; }
  .set-grid-2 { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; align-items: start; }
  .llm-layout { display: grid; grid-template-columns: minmax(0, 1.55fr) minmax(260px, 0.85fr); gap: 14px; align-items: start; }
  .sys-kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 9px; margin-bottom: 14px; }
  .sys-kpi { background: var(--card); border: 1px solid var(--border); border-radius: 7px; padding: 10px 12px; }
  .sys-kpi-l { font-size: 0.72rem; color: var(--sub); text-transform: uppercase; letter-spacing: 0.04em; }
  .sys-kpi-v { font-size: 1.15rem; font-weight: 700; margin-top: 2px; font-variant-numeric: tabular-nums; }
  .sys-srv-row {
    display: flex; justify-content: space-between; align-items: center; gap: 8px;
    padding: 7px 10px; background: var(--card); border: 1px solid var(--border); border-radius: 6px; font-size: 0.82rem;
  }
  .sys-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; margin-right: 6px; }
  .sys-dot.ok { background: var(--green); }
  .sys-dot.bad { background: var(--red); }
  .sys-log-pre {
    background: var(--bg); border: 1px solid var(--border); border-radius: 7px;
    padding: 10px 12px; font-family: monospace; font-size: 0.74rem; line-height: 1.45;
    max-height: 360px; overflow: auto; white-space: pre-wrap; word-break: break-word; color: var(--muted);
  }
  @media (max-width: 960px) {
    .set-shell { grid-template-columns: 1fr; }
    .set-nav { position: static; flex-direction: row; overflow-x: auto; padding: 6px; scrollbar-width: none; }
    .set-nav-btn { width: auto; white-space: nowrap; flex-shrink: 0; padding: 7px 11px; }
    .set-grid-2, .llm-layout { grid-template-columns: 1fr; }
  }
  @media (max-width: 760px) {
    #view-settings { padding: 10px 10px 40px; }
    .set-card { padding: 12px 12px; }
  }
  .src-feed-row {
    display: flex; align-items: center; gap: 8px; flex-wrap: wrap;
    background: var(--card); border: 1px solid var(--border); border-radius: 7px;
    padding: 8px 10px; margin-bottom: 7px; font-size: 0.82rem;
  }
  .src-urls { flex: 1; min-width: 210px; }
  .src-u-txt { font-family: monospace; font-size: 0.75rem; color: var(--sub); word-break: break-all; margin-top: 2px; }
  .ws-hdr-empty { display: none; font-size: 0.74rem; color: var(--sub); font-weight: 400; margin-left: auto; }

  /* ---------------- АДАПТАЦИЯ ПОД ВЕРТИКАЛЬНЫЕ ЭКРАНЫ (<= 760px) ---------------- */
  @media (max-width: 760px) {
    .hide-mob { display: none !important; }
    header { position: static; padding: 8px 10px; gap: 7px; }
    .head-left { width: 100%; justify-content: space-between; gap: 8px; }
    .head-left h1 { font-size: 0.96rem; }
    .nav-pills { width: 100%; display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 4px; }
    .nav-pills button { justify-content: center; padding: 5px 4px; font-size: 0.77rem; gap: 4px; height: 30px; }
    .nav-pills button svg.ico { width: 13px; height: 13px; }
    .yt-pm-grid3 { grid-template-columns: 1fr; }
    .head-right { width: 100%; justify-content: space-between; gap: 6px; }
    .theme-wrap select#theme-sel { min-width: 108px; height: 29px; font-size: 0.78rem; padding: 4px 24px 4px 9px; }

    /* Главная */
    #view-home { padding: 8px 10px 32px; gap: 10px; height: auto !important; min-height: 0; overflow-y: visible; }
    .quick-dock {
      flex-wrap: nowrap; overflow-x: auto; padding: 6px 8px; gap: 6px;
      scrollbar-width: none; -webkit-overflow-scrolling: touch;
    }
    .quick-dock::-webkit-scrollbar { display: none; }
    .qd-lbl { display: none; }
    .qd-pill { flex-shrink: 0; font-size: 0.79rem; padding: 4px 10px; }
    .h-card { padding: 11px 12px; border-radius: 9px; }
    .h-card-head { margin-bottom: 8px; padding-bottom: 7px; gap: 6px; }
    .h-card-title { font-size: 0.92rem; }
    .h-tab { font-size: 0.75rem; padding: 3px 8px; }

    .cw-clock-row { gap: 12px; padding-bottom: 9px; }
    .analog-clock { width: 86px; height: 86px; }
    .cw-time-big { font-size: 1.62rem; }
    .cw-date { font-size: 0.84rem; }
    .cw-w-temp { font-size: 1.5rem; }
    .cw-w-ico { width: 30px; height: 30px; }

    /* Расписание на Главной: вертикальный список дней со схлопыванием пустых */
    .wsched-grid { grid-template-columns: 1fr !important; gap: 6px; min-height: 0; }
    .ws-col.ws-is-empty .ws-col-body { display: none; }
    .ws-col.ws-is-empty .ws-col-hdr { border-bottom: none; opacity: 0.72; }
    .ws-hdr-empty { display: inline; }
    .ws-col-hdr { gap: 8px; justify-content: flex-start; padding: 6px 9px; }
    .ws-col-body { max-height: none; padding: 6px 8px; }
    .ws-ev { padding: 6px 9px; font-size: 0.84rem; }

    .home-mid .h-card { height: auto !important; min-height: 0; }
    .h-scroll { max-height: 340px; }
    .h-row { padding: 8px 10px; font-size: 0.84rem; }
    .cmd-input-row { flex-direction: column; }
    .cmd-input-row button { justify-content: center; padding: 8px; }
    .cmd-extra select, .cmd-extra input { flex: 1 1 130px; width: auto !important; }

    /* Доска */
    #view-board { padding: 10px 10px 36px; }
    .toolbar { gap: 8px; margin-bottom: 10px; }
    .block-toggles { width: 100%; }
    .block-toggles > span { display: none; }
    .block-toggles button { flex: 1; justify-content: center; padding: 6px 6px; font-size: 0.8rem; }
    .search-wrap { width: 100%; }
    .search-wrap input { flex: 1; min-width: 0; }
    .cat-body { padding: 8px; }
    .col-box { min-height: 0; }
    .col-add-row { flex-wrap: wrap; }
    .col-add-row input[id^="add-t-"] { flex: 1 1 100%; }
    .col-add-row select, .col-add-row button { flex: 1; justify-content: center; }
    .col-list { max-height: 380px; }
    .chk-btn { width: 20px; height: 20px; min-width: 20px; }
    .ico-btn { width: 28px; height: 28px; }

    /* Календарь */
    #view-calendar { height: calc(100dvh - 112px); min-height: 520px; }
    .cal-main { padding: 6px 6px 8px; overflow-x: hidden; }
    #calendar-el { min-width: 0 !important; width: 100%; }
    .cal-topbar { margin-bottom: 6px; gap: 6px; justify-content: flex-end; }
    .cal-legend { display: none !important; }
    .fc .fc-header-toolbar { flex-wrap: wrap; gap: 5px; margin-bottom: 7px !important; }
    .fc .fc-toolbar-chunk:nth-child(2) { order: -1; width: 100%; text-align: center; }
    .fc .fc-toolbar-chunk:nth-child(1),
    .fc .fc-toolbar-chunk:nth-child(3) { display: flex; }
    .fc .fc-toolbar-chunk:nth-child(3) { flex: 1; justify-content: flex-end; }
    .fc .fc-toolbar-chunk:nth-child(3) .fc-button-group { width: 100%; display: flex; }
    .fc .fc-toolbar-chunk:nth-child(3) .fc-button { flex: 1; padding: 4px 5px; font-size: 0.74rem; }
    .fc .fc-toolbar-title,
    #calendar-el.rolling-mode .fc-toolbar-title::after,
    #calendar-el.week-strip-mode .fc-toolbar-title::after,
    #calendar-el.custom-month-mode .fc-toolbar-title::after { font-size: 0.94rem !important; }
    .fc .fc-button { padding: 4px 8px; font-size: 0.76rem; }

    /* Компактная ось часов и заголовки дней в 7-дневной Неделе */
    #roll-axis-hdr, #roll-axis-allday { padding: 2px 3px; font-size: 0.62rem; }
    .roll-axis-slot { padding-right: 4px; font-size: 0.66rem; }
    #calendar-el.week-strip-mode .dh-wrap { flex-direction: column; gap: 0; font-size: 0.68rem; line-height: 1.15; }
    #calendar-el.week-strip-mode .dh-dt.dh-today { padding: 0 4px; }
    #calendar-el.week-strip-mode .fc-event { font-size: 0.66rem; padding: 1px 2px; }
    #calendar-el.week-strip-mode .fc-event-inner span:first-child { display: none; }

    /* Месяц на телефоне */
    .cm-dow-hdr div { padding: 4px 2px; font-size: 0.72rem; }
    .cm-day { padding: 2px 2px; }
    .cm-day-num { font-size: 0.69rem; padding: 0 4px; }
    .cm-ev { font-size: 0.64rem; padding: 1px 3px; gap: 2px; }
    .cm-ev .ev-dot { width: 5px; height: 5px; }
    .cm-first-bg .mfb-num { font-size: 2.3rem; }
    .cm-first-bg .mfb-mon { font-size: 0.58rem; }
    .cm-more { font-size: 0.62rem; }

    /* Правые корешки папок и нижняя полоса */
    .folder-tabs { padding-top: 44px; gap: 6px; }
    .folder-tab { width: 25px; padding: 10px 2px; gap: 5px; }
    .folder-tab .ft-label { font-size: 0.7rem; }
    .folder-tab .ft-cnt { font-size: 0.63rem; padding: 0 3px; }
    #view-calendar.drawer-open .folder-drawer { width: min(86vw, 310px); }
    .folder-drawer-inner { width: min(86vw, 310px); min-width: 0; }
    .cbs-gutter { font-size: 0.62rem; padding: 3px 3px; }
    .cbs-col { padding: 4px 4px; }
    .cbs-top { font-size: 0.68rem; }
    .cbs-pills { font-size: 0.65rem; }
    #calendar-el.week-strip-mode ~ #cal-bottom-strip .cbs-pills { display: none; }
    #calendar-el.week-strip-mode ~ #cal-bottom-strip .cbs-top { flex-direction: column; align-items: center; gap: 2px; }

    /* Модалки и поповеры */
    .modal-bg { padding: 8px; }
    .modal { width: 100%; max-height: 92dvh; padding: 14px 13px; }
    .field-row { grid-template-columns: 1fr; gap: 0; }
    #dl-popover { left: 10px !important; right: 10px; width: auto; max-width: none; }
    .drop-popover { left: 10px; right: 10px; bottom: 10px; width: auto; max-width: none; }
  }
  @media (max-width: 540px) {
    .nav-pills button { flex-direction: column; height: auto; padding: 4px 2px; font-size: 0.67rem; gap: 2px; line-height: 1.1; }
    .nav-pills button svg.ico { width: 14px; height: 14px; }
  }
  .toast { position: fixed; left: 20px; bottom: 20px; background: var(--card); border: 1px solid var(--accent); color: var(--text); padding: 8px 13px; border-radius: 6px; font-size: 0.83rem; z-index: 95; display: none; box-shadow: 0 6px 18px rgba(0,0,0,0.4); }
  .toast.show { display: block; }
  /* ---------------- ГЛАВНАЯ СТРАНИЦА (HOMEPAGE — НА ВЕСЬ ЭКРАН БЕЗ СКРОЛЛА) ---------------- */
  #view-home {
    width: 100%; max-width: none; margin: 0; padding: 10px 20px 12px;
    height: calc(100vh - 54px); overflow-y: auto; display: none;
  }
  #view-home.active { display: flex; flex-direction: column; gap: 11px; }
  .quick-dock {
    display: flex; flex-wrap: wrap; gap: 7px; align-items: center; flex-shrink: 0;
    padding: 7px 13px; background: var(--panel); border: 1px solid var(--border); border-radius: 9px;
  }
  .qd-lbl { font-size: 0.82rem; color: var(--sub); margin-right: 4px; }
  .qd-pill {
    background: var(--card); color: var(--text); border: 1px solid var(--border);
    padding: 4px 11px; border-radius: 6px; font-size: 0.84rem; text-decoration: none;
    display: inline-flex; align-items: center; gap: 5px; cursor: pointer;
    transition: border-color .12s, color .12s;
  }
  .qd-pill:hover { border-color: var(--accent); color: var(--accent); }

  .home-top { display: grid; grid-template-columns: minmax(310px, 355px) minmax(0, 1fr); gap: 12px; align-items: stretch; flex-shrink: 0; }
  .home-mid {
    display: grid; grid-template-columns: minmax(280px, 0.92fr) minmax(360px, 1.38fr) minmax(300px, 1fr);
    grid-template-rows: minmax(0, 1fr); gap: 12px; align-items: stretch;
    flex: 1 1 0; min-height: 300px;
  }
  .home-bot { display: grid; grid-template-columns: minmax(340px, 1.25fr) minmax(300px, 1fr); gap: 12px; align-items: start; flex-shrink: 0; }
  .home-bot .h-card { padding: 11px 15px; }
  .home-bot .h-card-head { margin-bottom: 7px; padding-bottom: 6px; }

  .h-card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 10px;
    padding: 13px 15px; display: flex; flex-direction: column; min-width: 0;
  }
  .h-card-head {
    display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;
    margin-bottom: 9px; padding-bottom: 8px; border-bottom: 1px solid var(--border); flex-shrink: 0;
  }
  .h-card-title { font-size: 0.98rem; font-weight: 650; display: inline-flex; align-items: center; gap: 7px; color: var(--text); }
  .h-tabs { display: inline-flex; gap: 5px; flex-wrap: wrap; }
  .h-tab {
    background: var(--bg); color: var(--sub); border: 1px solid var(--border);
    padding: 3px 9px; border-radius: 6px; font-size: 0.79rem; cursor: pointer;
  }
  .h-tab:hover { color: var(--text); border-color: var(--accent); }
  .h-tab.active { background: var(--accent); color: var(--on-accent); border-color: var(--accent); font-weight: 650; }
  .h-link { font-size: 0.81rem; color: var(--sub); text-decoration: none; display: inline-flex; align-items: center; gap: 4px; cursor: pointer; }
  .h-link:hover { color: var(--accent); }

  /* Часы + Погода */
  .cw-clock-row { display: flex; align-items: center; gap: 14px; padding-bottom: 10px; border-bottom: 1px solid var(--border); }
  .analog-clock { width: 102px; height: 102px; flex-shrink: 0; }
  .cw-time-big { font-size: 1.85rem; font-weight: 700; line-height: 1.08; font-variant-numeric: tabular-nums; letter-spacing: -0.02em; }
  .cw-date { font-size: 0.88rem; color: var(--muted); text-transform: capitalize; margin-top: 3px; }
  .cw-tz { font-size: 0.76rem; color: var(--sub); margin-top: 2px; }
  .cw-weather { padding-top: 9px; display: flex; flex-direction: column; gap: 7px; flex: 1; justify-content: space-between; }
  .cw-w-now { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .cw-w-left { display: flex; align-items: center; gap: 9px; }
  .cw-w-ico { width: 34px; height: 34px; color: var(--accent); flex-shrink: 0; }
  .cw-w-temp { font-size: 1.7rem; font-weight: 700; line-height: 1; font-variant-numeric: tabular-nums; }
  .cw-w-meta { font-size: 0.79rem; color: var(--sub); line-height: 1.32; text-align: right; }
  .cw-w-city { font-size: 0.85rem; font-weight: 650; color: var(--text); cursor: pointer; }
  .cw-w-city:hover { color: var(--accent); }
  .cw-w-slots { display: grid; grid-template-columns: repeat(3, 1fr); gap: 6px; }
  .cw-slot { background: var(--card); border: 1px solid var(--border); border-radius: 6px; padding: 4px 6px; text-align: center; font-size: 0.79rem; }
  .cw-slot-l { color: var(--sub); font-size: 0.71rem; }
  .cw-slot-v { font-weight: 650; margin-top: 1px; font-variant-numeric: tabular-nums; display: inline-flex; align-items: center; gap: 3px; }
  .cw-w-days { display: grid; grid-template-columns: repeat(4, 1fr); gap: 5px; }
  .cw-day { background: var(--bg); border: 1px solid var(--border); border-radius: 6px; padding: 4px 5px; text-align: center; font-size: 0.74rem; }
  .cw-day-wd { color: var(--sub); font-weight: 600; }
  .cw-day-t { font-variant-numeric: tabular-nums; margin-top: 1px; }

  /* Компактное недельное расписание (Стиль 1 — только занятые слоты) */
  .wsched-grid { display: grid; grid-template-columns: repeat(7, minmax(0, 1fr)); gap: 7px; flex: 1; min-height: 185px; }
  @media (max-width: 1180px) { .wsched-grid { grid-template-columns: repeat(4, minmax(0, 1fr)); } }
  @media (max-width: 960px) { .wsched-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  .ws-col {
    background: var(--bg); border: 1px solid var(--border); border-radius: 7px;
    display: flex; flex-direction: column; min-width: 0; overflow: hidden;
  }
  .ws-col.is-today { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 6%, var(--bg)); }
  .ws-col-hdr {
    padding: 6px 8px; background: var(--card); border-bottom: 1px solid var(--border);
    display: flex; justify-content: space-between; align-items: center; font-size: 0.82rem;
    cursor: pointer; user-select: none; flex-shrink: 0;
  }
  .ws-col-hdr:hover { color: var(--accent); }
  .ws-col.is-today .ws-col-hdr { background: color-mix(in srgb, var(--accent) 16%, var(--card)); }
  .ws-col-body { padding: 6px; display: flex; flex-direction: column; gap: 5px; flex: 1; overflow-y: auto; max-height: 225px; scrollbar-width: thin; scrollbar-color: var(--border) transparent; }
  .ws-ev {
    background: color-mix(in srgb, var(--ev-c, var(--accent)) 14%, var(--card)); border: 1px solid color-mix(in srgb, var(--ev-c, var(--accent)) 30%, var(--border)); border-left: 3px solid var(--ev-c, var(--accent));
    border-radius: 6px; padding: 5px 7px; cursor: pointer; font-size: 0.82rem; line-height: 1.3;
    transition: border-color .12s, background .12s;
  }
  .ws-ev:hover { border-color: var(--accent); background: var(--card-alt); }
  .ws-ev.is-ro { border-left-style: dashed; }
  .ws-ev.is-dl { border-left-color: var(--red); background: color-mix(in srgb, var(--red) 15%, var(--card)); }
  .ws-ev.is-past { opacity: 0.56; }
  .ws-ev-time { font-size: 0.73rem; color: var(--sub); font-variant-numeric: tabular-nums; display: flex; justify-content: space-between; align-items: center; gap: 4px; }
  .ws-ev-title { font-weight: 550; color: var(--text); word-break: break-word; margin-top: 2px; }
  .ws-empty { font-size: 0.76rem; color: var(--sub); opacity: 0.55; padding: 8px 2px; text-align: center; }

  /* Списки внутри среднего ряда: растягиваются строго на оставшуюся высоту окна */
  .home-mid .h-card { min-height: 0; height: 100%; overflow: hidden; }
  .h-scroll {
    overflow-y: auto; flex: 1 1 0; min-height: 0; max-height: none;
    display: flex; flex-direction: column; gap: 7px;
    scrollbar-width: thin; scrollbar-color: var(--border) transparent;
  }
  @media (max-width: 1180px) {
    #view-home { height: auto; min-height: calc(100vh - 54px); overflow-y: visible; }
    .home-top { grid-template-columns: 1fr; }
    .home-mid { grid-template-columns: repeat(2, minmax(0, 1fr)); grid-template-rows: auto; flex: none; min-height: 0; }
    .home-mid .h-card { height: 420px; min-height: 360px; overflow: hidden; }
    .home-mid > .h-card:last-child { grid-column: 1 / -1; height: 360px; min-height: 320px; }
    .home-bot { grid-template-columns: 1fr; }
  }
  @media (max-width: 760px) {
    .home-mid { grid-template-columns: 1fr; }
    .home-mid .h-card,
    .home-mid > .h-card:last-child { grid-column: auto; height: auto; min-height: 0; overflow: visible; }
    .home-mid .h-scroll { flex: none; max-height: 360px; overflow-y: auto; }
  }
  .h-row {
    background: var(--card); border: 1px solid var(--border); border-radius: 7px;
    padding: 9px 11px; font-size: 0.88rem; transition: border-color .12s;
  }
  .h-row:hover { border-color: var(--accent); }
  .h-row-top { display: flex; align-items: flex-start; justify-content: space-between; gap: 8px; }
  .h-row-title { font-weight: 550; color: var(--text); text-decoration: none; word-break: break-word; line-height: 1.36; }
  .h-row-title:hover { color: var(--accent); }
  .h-row-sub { font-size: 0.78rem; color: var(--sub); margin-top: 4px; display: flex; flex-wrap: wrap; gap: 7px; align-items: center; }
  .h-dig-body { display: none; margin-top: 7px; padding-top: 7px; border-top: 1px solid var(--border); font-size: 0.84rem; color: var(--muted); line-height: 1.45; }
  .h-row.open .h-dig-body { display: block; }
  .ai-chg-badge { font-size: 0.71rem; font-weight: 650; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--border); white-space: nowrap; }
  .ai-chg-new { color: var(--green); border-color: var(--green); background: color-mix(in srgb, var(--green) 12%, transparent); }
  .ai-chg-local { color: var(--blue); border-color: var(--blue); background: color-mix(in srgb, var(--blue) 14%, transparent); }
  .ai-chg-gone, .ai-chg-warn { color: var(--red); border-color: var(--red); background: color-mix(in srgb, var(--red) 14%, transparent); }
  .like-btn {
    background: transparent; border: 1px solid transparent; color: var(--sub);
    width: 24px; height: 24px; padding: 0; border-radius: 5px; flex-shrink: 0;
    display: inline-flex; align-items: center; justify-content: center; cursor: pointer;
    transition: color .12s, border-color .12s, background .12s;
  }
  .like-btn:hover { color: var(--accent); border-color: var(--border); background: var(--panel); }
  .like-btn.liked { color: var(--accent); }
  .like-btn.liked svg { fill: currentColor; }
  .dig-pause-pill {
    padding: 2px 8px; border-radius: 5px; font-size: 0.75rem; font-weight: 650;
    border: 1px solid var(--amber); color: var(--amber); background: color-mix(in srgb, var(--amber) 12%, transparent);
    cursor: pointer; display: inline-flex; align-items: center; gap: 4px;
  }
  .dig-pause-pill:hover { border-color: var(--accent); color: var(--accent); }
  .ds-banner {
    display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap;
    padding: 11px 13px; border-radius: 8px; margin-bottom: 13px;
    background: var(--card); border: 1px solid var(--border);
  }
  .ds-banner.paused { border-color: var(--amber); background: color-mix(in srgb, var(--amber) 9%, transparent); }
  .ds-slot-card {
    background: var(--card); border: 1px solid var(--border); border-radius: 8px;
    padding: 11px 13px; margin-bottom: 10px; transition: border-color .15s;
  }
  .ds-slot-card.is-paused {
    border-color: var(--amber); background: color-mix(in srgb, var(--amber) 6%, transparent);
  }
  .ds-slot-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 9px; }
  .ds-days-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 6px; }
  @media (max-width: 480px) { .ds-days-grid { grid-template-columns: 1fr; } }
  .ds-day-box {
    background: var(--bg); border: 1px solid var(--border); border-radius: 6px;
    padding: 5px 8px; display: flex; flex-direction: row; justify-content: space-between; align-items: center; gap: 8px;
  }
  .ds-day-box.off { opacity: 0.45; }
  .ds-day-box label { display: inline-flex; align-items: center; gap: 6px; font-size: 0.8rem; font-weight: 600; cursor: pointer; margin: 0; color: var(--text); white-space: nowrap; }
  .ds-day-box input[type="time"] { width: 106px; flex-shrink: 0; padding: 3px 6px; font-size: 0.79rem; }
  .llm-row {
    display: flex; align-items: center; gap: 8px; flex-wrap: wrap;
    background: var(--card); border: 1px solid var(--border); border-radius: 7px;
    padding: 7px 9px; margin-bottom: 6px; font-size: 0.81rem;
  }
  .llm-row.is-off { opacity: 0.48; }
  .llm-row.is-elite { border-left: 3px solid var(--accent); }
  .llm-pos { font-size: 0.74rem; color: var(--sub); min-width: 22px; text-align: right; font-variant-numeric: tabular-nums; }
  .llm-ord { display: inline-flex; flex-direction: column; gap: 2px; }
  .llm-ord button { padding: 0 5px; height: 17px; font-size: 0.68rem; line-height: 1; justify-content: center; }
  .llm-info { flex: 1; min-width: 175px; }
  .llm-id { font-family: monospace; font-size: 0.74rem; color: var(--sub); word-break: break-all; }
  .llm-prov { font-size: 0.7rem; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--border); background: var(--bg); color: var(--muted); }
  .llm-prov-google { border-color: var(--blue); color: var(--blue); }
  .llm-prov-openrouter { border-color: var(--purple); color: var(--purple); }
  .llm-prov-zai { border-color: var(--green); color: var(--green); }
  .llm-prov-openrouter_paid { border-color: var(--amber); color: var(--amber); }
  .llm-q-warn { font-size: 0.7rem; color: var(--amber); }
  .llm-flags { display: inline-flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .llm-flags label { display: inline-flex; align-items: center; gap: 4px; font-size: 0.75rem; color: var(--muted); cursor: pointer; margin: 0; }
  .llm-row-wrap { background: var(--card); border: 1px solid var(--border); border-radius: 7px; margin-bottom: 6px; overflow: hidden; }
  .llm-row-wrap.is-off { opacity: 0.5; }
  .llm-row-wrap.is-elite { border-left: 3px solid var(--accent); }
  .llm-row-wrap.is-reserve:not(.is-elite) { border-left: 3px solid var(--blue); }
  .llm-row-wrap.llm-moved-flash { border-color: var(--accent); background: var(--card-alt); transition: background 0.25s ease, border-color 0.25s ease; }
  .llm-row-wrap .llm-row { background: transparent; border: none; border-radius: 0; margin-bottom: 0; }
  .llm-keys-btn {
    padding: 1px 7px; font-size: 0.7rem; border-radius: 4px; cursor: pointer;
    background: var(--bg); border: 1px solid var(--border); color: var(--muted);
    display: inline-flex; align-items: center; gap: 4px;
  }
  .llm-keys-btn:hover { border-color: var(--accent); color: var(--accent); }
  .llm-keys-box {
    border-top: 1px solid var(--border); background: var(--bg);
    padding: 7px 10px 8px; display: flex; flex-direction: column; gap: 5px;
  }
  .llm-key-row {
    display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap;
    padding: 4px 8px; border-radius: 5px; background: var(--panel); border: 1px solid var(--border);
    font-size: 0.77rem;
  }
  .llm-key-row.is-off { opacity: 0.45; }
  .llm-res-tag { font-size: 0.69rem; padding: 0 5px; border-radius: 4px; border: 1px solid var(--blue); color: var(--blue); }
  .llm-mini-stat { font-size: 0.71rem; color: var(--sub); margin-top: 2px; display: flex; flex-wrap: wrap; gap: 6px; align-items: center; font-variant-numeric: tabular-nums; }
  .llm-key-stat { font-size: 0.71rem; color: var(--sub); font-variant-numeric: tabular-nums; }
  .llm-st-bar { height: 4px; border-radius: 99px; background: var(--bg); border: 1px solid var(--border); overflow: hidden; margin-top: 5px; }
  .llm-st-bar > div { height: 100%; border-radius: 99px; transition: width 0.25s ease; }
  .llm-st-tbl-wrap { overflow-x: auto; border: 1px solid var(--border); border-radius: 7px; background: var(--bg); }
  .llm-st-tbl { width: 100%; border-collapse: collapse; font-size: 0.79rem; font-variant-numeric: tabular-nums; }
  .llm-st-tbl th, .llm-st-tbl td { padding: 7px 9px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }
  .llm-st-tbl th { background: var(--card); color: var(--sub); font-weight: 650; font-size: 0.74rem; white-space: nowrap; }
  .llm-st-tbl tr:last-child td { border-bottom: none; }
  .llm-st-tbl tr:hover td { background: var(--hover-bg); }
  .llm-st-tbl tr.is-unused { opacity: 0.52; }
  .llm-area-pill { font-size: 0.7rem; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--border); background: var(--panel); color: var(--muted); white-space: nowrap; display: inline-flex; align-items: center; gap: 4px; }
  .llm-st-pill-ok { font-size: 0.7rem; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--green); color: var(--green); background: color-mix(in srgb, var(--green) 12%, transparent); white-space: nowrap; }
  .llm-st-pill-err { font-size: 0.7rem; padding: 1px 6px; border-radius: 4px; border: 1px solid var(--red); color: var(--red); background: color-mix(in srgb, var(--red) 12%, transparent); white-space: nowrap; }
  .llm-th-sort { cursor: pointer; user-select: none; }
  .llm-th-sort:hover { color: var(--accent); }
  .llm-th-sort.active { color: var(--accent); }
  .llm-st-subbar { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 9px; font-size: 0.78rem; color: var(--sub); }
  .llm-charts-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; margin-bottom: 12px; }
  @media (max-width: 960px) { .llm-charts-grid { grid-template-columns: 1fr; } }
  .llm-chart-box { background: var(--bg); border: 1px solid var(--border); border-radius: 8px; padding: 11px 13px; min-width: 0; }
  .llm-chart-hdr { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 8px; font-size: 0.82rem; font-weight: 650; color: var(--muted); }
  .llm-chart-leg { display: flex; flex-wrap: wrap; gap: 6px 10px; font-size: 0.71rem; color: var(--sub); margin-bottom: 6px; }
  .llm-leg-item { display: inline-flex; align-items: center; gap: 4px; }
  .llm-leg-dot { width: 8px; height: 8px; border-radius: 2px; display: inline-block; flex-shrink: 0; }
  .llm-hm-tbl { width: 100%; border-collapse: separate; border-spacing: 2px; font-size: 0.7rem; font-variant-numeric: tabular-nums; }
  .llm-hm-tbl th { color: var(--sub); font-weight: 600; text-align: center; padding: 2px 1px; }
  .llm-hm-tbl td.hm-lbl { white-space: nowrap; max-width: 170px; overflow: hidden; text-overflow: ellipsis; padding-right: 8px; color: var(--text); font-weight: 550; }
  .llm-hm-cell { text-align: center; border-radius: 3px; height: 22px; min-width: 22px; border: 1px solid var(--hover-bg); color: var(--text); font-size: 0.66rem; font-weight: 650; }
  .ds-hunter-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 9px; margin-top: 9px; }
  .proc-layout { display: grid; grid-template-columns: minmax(340px, 1.08fr) minmax(320px, 0.92fr); gap: 14px; align-items: start; }
  @media (max-width: 1040px) { .proc-layout { grid-template-columns: 1fr; } }
  .proc-cal-wrap { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; padding: 12px 14px; }
  .proc-cal-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
  .proc-grid { display: grid; grid-template-columns: 44px 66px minmax(0, 1fr); border: 1px solid var(--border); border-radius: 7px; background: var(--bg); overflow: hidden; user-select: none; }
  .proc-hdr-row { display: grid; grid-template-columns: 44px 66px minmax(0, 1fr); font-size: 0.72rem; color: var(--sub); padding: 0 2px 5px; font-weight: 600; }
  .proc-hours-col { position: relative; border-right: 1px solid var(--border); background: var(--panel); }
  .proc-hr-lbl { position: absolute; left: 0; right: 5px; text-align: right; font-size: 0.7rem; color: var(--sub); line-height: 1; font-variant-numeric: tabular-nums; transform: translateY(-4px); pointer-events: none; }
  .proc-hunter-col { position: relative; border-right: 1px solid var(--border); background: var(--dim-bg); }
  .proc-events-col { position: relative; }
  .proc-h-line { position: absolute; left: 0; right: 0; height: 1px; background: var(--border); opacity: 0.45; pointer-events: none; }
  .proc-h-half { position: absolute; left: 0; right: 0; height: 1px; border-top: 1px dashed var(--border); opacity: 0.18; pointer-events: none; }
  .proc-hunter-seg {
    position: absolute; left: 5px; right: 5px; border-radius: 5px;
    background: color-mix(in srgb, var(--blue) 22%, transparent);
    border: 1px solid color-mix(in srgb, var(--blue) 55%, transparent);
    cursor: pointer; transition: border-color .12s, background .12s;
  }
  .proc-hunter-seg:hover, .proc-hunter-seg.selected { border-color: var(--accent); background: color-mix(in srgb, var(--blue) 30%, transparent); }
  .proc-hunter-seg.is-off { opacity: 0.25; border-style: dashed; }
  .proc-hunter-lbl { position: absolute; top: 4px; left: 3px; right: 3px; text-align: center; font-size: 0.67rem; font-weight: 650; color: var(--text); pointer-events: none; line-height: 1.2; }
  .proc-h-handle {
    position: absolute; left: 6px; right: 6px; height: 8px; cursor: ns-resize; z-index: 6;
    display: flex; align-items: center; justify-content: center;
  }
  .proc-h-handle::after { content: ""; width: 22px; height: 3px; border-radius: 99px; background: var(--accent); opacity: 0.8; }
  .proc-h-handle.top { top: -3px; }
  .proc-h-handle.bot { bottom: -3px; }
  .proc-ev {
    position: absolute; border-radius: 6px; padding: 3px 7px; cursor: grab; overflow: hidden; z-index: 4;
    background: color-mix(in srgb, var(--pc, var(--accent)) 18%, var(--card));
    border: 1px solid color-mix(in srgb, var(--pc, var(--accent)) 45%, var(--border));
    border-left: 3.5px solid var(--pc, var(--accent));
    display: flex; align-items: center; gap: 6px; font-size: 0.77rem; line-height: 1.15;
    box-shadow: 0 2px 6px var(--dim-bg); transition: box-shadow .12s, border-color .12s;
  }
  .proc-ev:hover { border-color: var(--accent); z-index: 8; }
  .proc-ev.selected { border-color: var(--accent); box-shadow: 0 0 0 1px var(--accent), 0 4px 12px rgba(0,0,0,0.35); z-index: 9; }
  .proc-ev.dragging { cursor: grabbing; opacity: 0.92; z-index: 20; box-shadow: 0 8px 20px rgba(0,0,0,0.5); }
  .proc-ev.is-off { opacity: 0.38; border-left-style: dashed; }
  .proc-ev-time { font-variant-numeric: tabular-nums; font-weight: 700; font-size: 0.74rem; color: var(--text); flex-shrink: 0; }
  .proc-ev-title { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text); font-weight: 550; }
  .proc-ev-tag { margin-left: auto; font-size: 0.67rem; color: var(--sub); white-space: nowrap; flex-shrink: 0; }
  .proc-ref-line { position: absolute; left: 0; right: 0; border-top: 1px dashed var(--amber); opacity: 0.68; pointer-events: none; z-index: 2; }
  .proc-ref-lbl { position: absolute; right: 6px; top: -13px; font-size: 0.66rem; color: var(--amber); background: var(--bg); padding: 0 4px; border-radius: 3px; white-space: nowrap; }
  .proc-now-line { position: absolute; left: 0; right: 0; height: 2px; background: var(--red); z-index: 12; pointer-events: none; }
  .proc-now-dot { position: absolute; left: -4px; top: -3px; width: 8px; height: 8px; border-radius: 50%; background: var(--red); }
  .proc-list-item {
    display: flex; justify-content: space-between; align-items: center; gap: 8px;
    padding: 7px 10px; border-radius: 6px; border: 1px solid var(--border); background: var(--card);
    border-left: 3px solid var(--pc, var(--accent)); cursor: pointer; font-size: 0.81rem; margin-bottom: 6px;
    transition: border-color .12s, background .12s;
  }
  .proc-list-item:hover { border-color: var(--accent); }
  .proc-list-item.selected { border-color: var(--accent); background: var(--card-alt); }
  .proc-list-item.is-off { opacity: 0.52; }
  .proc-warn-strip {
    margin-bottom: 9px; padding: 7px 10px; border-radius: 6px; font-size: 0.77rem;
    border: 1px solid var(--amber); background: color-mix(in srgb, var(--amber) 10%, transparent); color: var(--amber);
    display: flex; align-items: center; gap: 7px;
  }
  .rp-item-card { background: var(--card); border: 1px solid var(--border); border-radius: 7px; padding: 10px 12px; margin-bottom: 8px; }
  .rp-grid-agent { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 7px; margin-bottom: 7px; }
  .rp-grid-local { display: grid; grid-template-columns: 170px minmax(180px, 1.2fr) minmax(160px, 1fr) auto; gap: 7px; align-items: end; margin-bottom: 6px; }
  @media (max-width: 820px) { .rp-grid-local { grid-template-columns: 1fr; } }
  .rp-preview { background: var(--bg); border: 1px solid var(--border); border-left: 3px solid var(--accent); border-radius: 7px; padding: 12px 14px; font-size: 0.83rem; line-height: 1.5; max-height: 480px; overflow-y: auto; }
  .sc-vp { overflow: hidden; width: 100%; }
  .sc-track { display: flex; width: 100%; will-change: transform; transition: transform 0.28s cubic-bezier(0.22, 1, 0.36, 1); }
  .sc-slide { flex: 0 0 100%; width: 100%; min-width: 0; }
  .sc-foot { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-top: 9px; padding-top: 7px; border-top: 1px solid var(--border); flex-wrap: wrap; }
  .sc-dots { display: inline-flex; align-items: center; gap: 5px; flex-wrap: wrap; }
  .sc-dot { width: 7px; height: 7px; border-radius: 99px; background: var(--border); cursor: pointer; transition: width 0.2s cubic-bezier(0.22, 1, 0.36, 1), background 0.2s; }
  .sc-dot.active { width: 18px; background: var(--dot-c, var(--accent)); }
  .sc-arrows { display: inline-flex; align-items: center; gap: 5px; flex-shrink: 0; }
  .sc-arr-btn { width: 24px; height: 24px; padding: 0; justify-content: center; border-radius: 5px; line-height: 1; color: var(--sub); background: var(--card); border: 1px solid var(--border); }
  .sc-arr-btn:hover { color: var(--accent); border-color: var(--accent); }
  .sc-sel-wrap { position: relative; display: inline-flex; align-items: center; }
  .sc-sel {
    appearance: none; -webkit-appearance: none;
    height: 24px; line-height: 1.2; padding: 0 24px 0 8px;
    font-size: 0.74rem; max-width: 195px; border-radius: 5px;
    background: var(--card); color: var(--text); border: 1px solid var(--border);
    cursor: pointer; text-overflow: ellipsis;
  }
  .sc-sel:hover, .sc-sel:focus { border-color: var(--accent); color: var(--accent); outline: none; }
  .sc-sel-chev {
    position: absolute; right: 7px; width: 12px; height: 12px;
    pointer-events: none; color: var(--sub); stroke: currentColor; fill: none;
    stroke-width: 2; stroke-linecap: round; stroke-linejoin: round;
  }

  /* Командный центр и Поиск */
  .cmd-modes { display: flex; flex-wrap: wrap; gap: 5px; margin-bottom: 8px; }
  .cmd-extra { display: none; gap: 6px; flex-wrap: wrap; margin-bottom: 7px; }
  .cmd-extra.show { display: flex; }
  .cmd-input-row { display: flex; gap: 7px; align-items: stretch; }
  .cmd-input-row textarea { flex: 1; min-height: 40px; max-height: 110px; resize: vertical; padding: 8px 10px; font-size: 0.84rem; }
  .cmd-out {
    display: none; margin-top: 9px; padding: 9px 11px; background: var(--bg);
    border: 1px solid var(--border); border-left: 3px solid var(--accent); border-radius: 6px;
    font-size: 0.81rem; max-height: 220px; overflow-y: auto; line-height: 1.48;
  }
  .cmd-out.show { display: block; }
  .cmd-out.err { border-left-color: var(--red); color: var(--red); }
  .search-res-box { display: none; flex-direction: column; gap: 6px; margin-top: 9px; max-height: 230px; overflow-y: auto; }
  .search-res-box.show { display: flex; }

  /* Повторения в модалке события */
  .rec-days { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 6px; }
  .rec-day-btn {
    padding: 3px 8px; font-size: 0.76rem; border-radius: 5px;
    background: var(--bg); border: 1px solid var(--border); color: var(--sub); cursor: pointer;
  }
  .rec-day-btn.active { background: var(--accent); color: var(--on-accent); border-color: var(--accent); font-weight: 650; }
  .del-series-row { display: flex; flex-wrap: wrap; gap: 5px; align-items: center; }
  .yt-btn {
    background: transparent; border: 1px solid transparent; color: var(--sub);
    width: 24px; height: 24px; padding: 0; border-radius: 5px; flex-shrink: 0;
    display: inline-flex; align-items: center; justify-content: center; cursor: pointer;
    transition: color .12s, border-color .12s, background .12s;
  }
  .yt-btn:hover { color: var(--red); border-color: var(--border); background: var(--panel); }
  .yt-btn.saved { color: var(--red); border-color: color-mix(in srgb, var(--red) 45%, transparent); background: color-mix(in srgb, var(--red) 14%, transparent); }

  /* ---------------- YOUTUBE-СТУДИЯ (#view-youtube) ---------------- */
  #view-youtube { width: 100%; max-width: none; margin: 0; padding: 14px 22px 24px; display: none; }
  #view-youtube.active { display: block; }
  .yt-top { display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 13px; }
  .yt-mob-stages { display: none; gap: 5px; overflow-x: auto; padding-bottom: 8px; margin-bottom: 6px; scrollbar-width: none; }
  .yt-mob-stages::-webkit-scrollbar { display: none; }
  .yt-kanban { display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 11px; align-items: stretch; }
  .yt-col { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; display: flex; flex-direction: column; min-height: calc(100vh - 145px); min-width: 0; }
  .yt-col.drag-over { border-color: var(--accent); box-shadow: inset 0 0 0 1px var(--accent); }
  .yt-col-head {
    padding: 10px 12px; border-bottom: 1px solid var(--border); border-left: 3px solid var(--yc, var(--accent));
    border-top-left-radius: 7px; display: flex; justify-content: space-between; align-items: center; gap: 6px;
    font-weight: 650; font-size: 0.88rem;
  }
  .yt-col-body { padding: 9px; display: flex; flex-direction: column; gap: 8px; flex: 1; max-height: calc(100vh - 195px); overflow-y: auto; scrollbar-width: thin; }
  @media (max-width: 1220px) {
    .yt-kanban { grid-template-columns: repeat(3, minmax(0, 1fr)); align-items: start; }
    .yt-col { min-height: 290px; }
    .yt-col-body { max-height: 460px; }
  }
  @media (max-width: 760px) {
    #view-youtube { padding: 10px 10px 36px; }
    .yt-mob-stages { display: flex; }
    .yt-kanban { grid-template-columns: 1fr; }
    .yt-col { min-height: 0; display: none; }
    .yt-col.mob-active { display: flex; }
    .yt-col-body { max-height: none; }
  }
  .yt-pcard {
    background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--yc, var(--border));
    border-radius: 6px; padding: 8px 10px; cursor: pointer; transition: border-color .12s, background .12s;
  }
  .yt-pcard:hover { border-color: var(--accent); background: var(--card-alt); }
  .yt-pcard-title { font-size: 0.85rem; font-weight: 600; color: var(--text); word-break: break-word; line-height: 1.35; }
  .yt-pcard-sum { font-size: 0.75rem; color: var(--sub); margin-top: 3px; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden; }
  .yt-pcard-meta { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 6px; align-items: center; }

  .yt-mat-shell { display: grid; grid-template-columns: 245px minmax(0, 1fr); gap: 14px; align-items: start; }
  @media (max-width: 900px) { .yt-mat-shell { grid-template-columns: 1fr; } }
  .yt-mat-side { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; padding: 9px; display: flex; flex-direction: column; gap: 4px; position: sticky; top: 64px; max-height: calc(100vh - 100px); overflow-y: auto; }
  .yt-side-item {
    display: flex; justify-content: space-between; align-items: center; gap: 6px;
    padding: 7px 9px; border-radius: 6px; font-size: 0.82rem; cursor: pointer;
    border: 1px solid transparent; color: var(--muted); transition: border-color .12s, background .12s;
  }
  .yt-side-item:hover { background: var(--card); color: var(--text); }
  .yt-side-item.active { background: var(--accent); color: var(--on-accent); font-weight: 650; }
  .yt-side-item.drag-over { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 18%, var(--card)); color: var(--text); }
  .yt-mat-card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 8px;
    padding: 11px 13px; margin-bottom: 9px; transition: border-color .12s;
  }
  .yt-mat-card:hover { border-color: var(--accent); }
  .yt-mat-card.is-used { opacity: 0.56; }

  .yt-files-shell { display: grid; grid-template-columns: minmax(290px, 0.82fr) minmax(0, 1.65fr); gap: 14px; align-items: stretch; height: calc(100vh - 132px); min-height: 480px; }
  .yt-files-shell.sidebar-hidden { grid-template-columns: 1fr; }
  .yt-files-shell.sidebar-hidden .yt-file-list { display: none; }
  .yt-proj-chip { display: inline-flex; align-items: center; gap: 5px; font-size: 0.74rem; padding: 2px 7px; border-radius: 4px; border: 1px solid var(--accent); color: var(--accent); background: color-mix(in srgb, var(--accent) 12%, var(--card)); }
  .yt-file-list {
    background: var(--panel); border: 1px solid var(--border); border-radius: 9px; padding: 10px;
    height: 100%; overflow-y: auto; scrollbar-width: thin; scrollbar-color: var(--border) transparent;
  }
  .yt-file-list::-webkit-scrollbar, .yt-md-scroll::-webkit-scrollbar { width: 7px; height: 7px; }
  .yt-file-list::-webkit-scrollbar-track, .yt-md-scroll::-webkit-scrollbar-track { background: transparent; }
  .yt-file-list::-webkit-scrollbar-thumb, .yt-md-scroll::-webkit-scrollbar-thumb { background: var(--border); border-radius: 99px; }
  .yt-file-list::-webkit-scrollbar-thumb:hover, .yt-md-scroll::-webkit-scrollbar-thumb:hover { background: var(--sub); }
  .yt-file-row {
    padding: 7px 9px; border-radius: 6px; border: 1px solid var(--border); background: var(--card);
    margin-bottom: 6px; cursor: pointer; font-size: 0.81rem; transition: border-color .12s;
  }
  .yt-file-row:hover { border-color: var(--accent); }
  .yt-file-row.active { border-color: var(--accent); background: var(--card-alt); }
  .yt-viewer { background: var(--panel); border: 1px solid var(--border); border-radius: 9px; padding: 9px 14px 0; height: 100%; min-height: 0; display: flex; flex-direction: column; overflow: hidden; }
  .yt-viewer-head {
    display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: nowrap;
    padding-bottom: 8px; border-bottom: 1px solid var(--border); flex-shrink: 0; min-height: 36px;
  }
  .yt-viewer-title-wrap { display: flex; align-items: center; gap: 10px; min-width: 0; flex: 1; }
  .yt-viewer-title-info { display: flex; align-items: baseline; gap: 9px; min-width: 0; flex-wrap: nowrap; overflow: hidden; }
  .yt-viewer-title-info strong { font-size: 0.96rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .yt-viewer-meta { font-size: 0.74rem; color: var(--sub); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .yt-viewer-body { flex: 1; min-height: 0; display: grid; grid-template-columns: minmax(0, 1fr) 272px; gap: 0; margin: 0 -14px; }
  .yt-viewer-body.scenes-open { grid-template-columns: minmax(0, 1fr) 292px 272px; }
  .yt-viewer-body.tools-hidden { grid-template-columns: minmax(0, 1fr); }
  .yt-viewer-body.tools-hidden.scenes-open { grid-template-columns: minmax(0, 1fr) 292px; }
  .yt-viewer-body.tools-hidden .yt-tools-side { display: none; }
  .yt-scenes-side {
    border-left: 1px solid var(--border); background: color-mix(in srgb, var(--bg) 28%, var(--panel));
    display: flex; flex-direction: column; height: 100%; min-height: 0; overflow: hidden;
  }
  .yt-scenes-head {
    padding: 9px 11px; border-bottom: 1px solid var(--border); flex-shrink: 0;
    display: flex; justify-content: space-between; align-items: center; gap: 6px;
    font-size: 0.78rem; font-weight: 650; color: var(--text);
  }
  .yt-scenes-scroll {
    flex: 1; min-height: 0; overflow-y: auto; padding: 8px 9px 20px;
    scrollbar-width: thin; scrollbar-color: var(--border) transparent;
  }
  .yt-scenes-scroll::-webkit-scrollbar { width: 6px; }
  .yt-scenes-scroll::-webkit-scrollbar-thumb { background: var(--border); border-radius: 99px; }
  .yt-sc-hdr {
    font-size: 0.69rem; font-weight: 700; color: var(--accent);
    margin: 10px 2px 5px; padding-bottom: 2px; border-bottom: 1px dashed color-mix(in srgb, var(--border) 75%, transparent);
    line-height: 1.3; word-break: break-word;
  }
  .yt-sc-hdr:first-child { margin-top: 2px; }
  .yt-sc-item {
    border: 1px solid var(--border); border-left: 3px solid var(--lc, var(--border));
    border-radius: 6px; background: var(--card); margin-bottom: 5px;
    transition: border-color .12s, background .12s, opacity .15s;
  }
  .yt-sc-item:hover { border-color: var(--lc, var(--accent)); background: var(--card-alt); }
  .yt-sc-item.active { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 12%, var(--card)); }
  .yt-sc-item.done { opacity: 0.62; }
  .yt-sc-item.done .yt-sc-code { text-decoration: line-through; color: var(--sub); }
  .yt-sc-row { display: flex; align-items: center; gap: 6px; padding: 5px 7px; cursor: pointer; font-size: 0.76rem; }
  .yt-sc-code { font-family: ui-monospace, SFMono-Regular, monospace; font-weight: 650; color: var(--text); min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex: 1; }
  .yt-sc-code.empty { font-family: inherit; font-weight: 500; color: var(--sub); font-style: italic; }
  .yt-sc-loc { font-size: 0.67rem; padding: 0 5px; border-radius: 4px; color: var(--lc, var(--sub)); border: 1px solid color-mix(in srgb, var(--lc, var(--sub)) 42%, transparent); white-space: nowrap; flex-shrink: 0; }
  .yt-sc-min { font-size: 0.67rem; color: var(--sub); white-space: nowrap; flex-shrink: 0; font-variant-numeric: tabular-nums; }
  .yt-sc-detail {
    padding: 5px 8px 7px; border-top: 1px solid color-mix(in srgb, var(--border) 65%, transparent);
    font-size: 0.74rem; color: var(--muted); line-height: 1.4;
  }
  .yt-sc-acts { display: flex; justify-content: flex-end; gap: 5px; margin-top: 5px; }
  .yt-sc-acts button { padding: 2px 7px; font-size: 0.7rem; }
  @media (max-width: 1220px) {
    .yt-viewer-body.scenes-open { grid-template-columns: minmax(0, 1fr) 285px; }
    .yt-viewer-body.scenes-open .yt-tools-side { display: none; }
  }
  .yt-canvas { position: relative; min-width: 0; min-height: 0; height: 100%; display: flex; flex-direction: column; overflow: hidden; }
  .yt-md-scroll { flex: 1; min-height: 0; overflow-y: auto; padding: 14px 20px 30px 20px; scrollbar-width: thin; scrollbar-color: var(--border) transparent; }
  .yt-md-render { font-family: var(--yt-script-font); font-size: calc(0.95rem * var(--yt-font-scale, 1)); line-height: 1.66; color: var(--text); }
  .yt-files-shell.sidebar-hidden .yt-md-scroll > .yt-md-render { max-width: 960px; margin: 0 auto; }
  .yt-float-legend {
    display: none; position: absolute; top: 12px; left: 14px; z-index: 6;
    flex-direction: column; gap: 5px; padding: 8px 10px; border-radius: 7px;
    background: color-mix(in srgb, var(--bg) 82%, var(--panel));
    border: 1px solid var(--border); font-size: 0.71rem; color: var(--sub);
    opacity: 0.84; transition: opacity .15s; backdrop-filter: blur(4px); max-width: 148px;
  }
  .yt-float-legend:hover { opacity: 1; }
  .yt-side-legend { display: grid; grid-template-columns: 1fr 1fr; gap: 5px 8px; font-size: 0.72rem; color: var(--sub); }
  @media (min-width: 1620px) {
    .yt-files-shell.sidebar-hidden .yt-float-legend { display: flex; }
    .yt-files-shell.sidebar-hidden .yt-side-legend-sec { display: none; }
  }
  .yt-tools-side {
    border-left: 1px solid var(--border); background: color-mix(in srgb, var(--bg) 42%, var(--panel));
    padding: 10px 12px 18px; overflow-y: auto; height: 100%; display: flex; flex-direction: column; gap: 11px;
    scrollbar-width: thin; scrollbar-color: var(--border) transparent;
  }
  .yt-tools-side::-webkit-scrollbar { width: 6px; }
  .yt-tools-side::-webkit-scrollbar-thumb { background: var(--border); border-radius: 99px; }
  .yt-ts-sec { display: flex; flex-direction: column; gap: 6px; padding-bottom: 10px; border-bottom: 1px solid var(--border); }
  .yt-ts-sec:last-child { border-bottom: none; padding-bottom: 0; }
  .yt-ts-lbl { font-size: 0.69rem; font-weight: 700; letter-spacing: 0.05em; text-transform: uppercase; color: var(--sub); display: flex; justify-content: space-between; align-items: center; }
  .yt-ts-row { display: flex; gap: 6px; align-items: center; flex-wrap: wrap; }
  .yt-ts-loc-item {
    display: flex; flex-direction: column; gap: 3px; padding: 6px 8px; border-radius: 6px;
    background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--lc, var(--border));
    cursor: pointer; font-size: 0.76rem; transition: border-color .12s, background .12s;
  }
  .yt-ts-loc-item:hover { border-color: var(--lc, var(--accent)); background: var(--card-alt); }
  .yt-ts-loc-item.active { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 13%, var(--card)); }
  .yt-ts-loc-top { display: flex; justify-content: space-between; align-items: baseline; gap: 6px; }
  .yt-ts-loc-sub { font-size: 0.69rem; color: var(--sub); }
  .yt-ed-wrap { flex: 1; min-height: 0; display: flex; flex-direction: column; padding: 10px 14px 12px; }
  .yt-pm-grid3 { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 9px; margin-bottom: 10px; }
  @media (max-width: 960px) {
    .yt-viewer-body,
    .yt-viewer-body.scenes-open,
    .yt-viewer-body.tools-hidden.scenes-open { grid-template-columns: 1fr; grid-template-rows: minmax(0, 1fr) auto; }
    .yt-tools-side,
    .yt-scenes-side { border-left: none; border-top: 1px solid var(--border); max-height: 280px; }
    .yt-viewer-title-info { flex-direction: column; gap: 1px; align-items: flex-start; }
  }
  .yt-md-render h1, .yt-md-render h2, .yt-md-render h3, .yt-md-render h4 { color: var(--accent); margin: 1.05em 0 0.45em; scroll-margin-top: 12px; border-radius: 5px; transition: background .35s ease; }
  .yt-md-render h1 { font-size: 1.32em; } .yt-md-render h2 { font-size: 1.15em; } .yt-md-render h3 { font-size: 1.04em; }
  .yt-md-render .yt-h-flash { background: color-mix(in srgb, var(--accent) 26%, transparent); padding: 2px 6px; }
  .yt-md-render blockquote { border-left: 3px solid var(--accent); margin: 8px 0; padding: 4px 11px; color: var(--muted); background: var(--dim-bg); border-radius: 4px; }
  .yt-md-render pre { background: var(--bg); border: 1px solid var(--border); padding: 9px 11px; border-radius: 6px; overflow-x: auto; font-size: 0.85em; }
  .yt-md-render code { background: var(--card); padding: 1px 4px; border-radius: 3px; font-size: 0.88em; }
  .yt-md-render a { color: var(--accent); }
  .yt-wiki-link { color: var(--blue) !important; text-decoration: none; border-bottom: 1px dashed color-mix(in srgb, var(--blue) 60%, transparent); cursor: pointer; }
  .yt-wiki-link:hover { color: var(--accent) !important; border-bottom-color: var(--accent); }
  .yt-wiki-link.ext { color: var(--aqua) !important; border-bottom-color: color-mix(in srgb, var(--aqua) 60%, transparent); }
  .yt-hl {
    padding: 0 5px; border-radius: 4px; color: var(--text); cursor: pointer;
    transition: background .15s, border-color .15s, opacity .15s;
  }
  .yt-hl-m-todo { background: color-mix(in srgb, var(--accent) 26%, transparent); border-bottom: 1.5px solid color-mix(in srgb, var(--accent) 78%, transparent); }
  .yt-hl-s-todo { background: color-mix(in srgb, var(--red) 25%, transparent); border-bottom: 1.5px solid color-mix(in srgb, var(--red) 78%, transparent); }
  .yt-hl-done { background: color-mix(in srgb, var(--green) 26%, transparent); border-bottom: 1.5px solid color-mix(in srgb, var(--green) 80%, transparent); opacity: 0.78; }
  .yt-hl-partial { background: color-mix(in srgb, var(--yt-partial) 34%, transparent); border-bottom: 1.5px dashed var(--yt-partial); }
  .yt-hl:hover { filter: brightness(1.12); }
  .yt-md-render.yt-hide-notes .yt-note-wrap,
  .yt-md-render.yt-hide-notes .yt-hl,
  .yt-md-render.yt-hide-notes details.yt-bq-note { display: none !important; }
  details.yt-bq-note {
    margin: 9px 0; border-radius: 6px; overflow: hidden;
    border: 1px solid var(--border); border-left: 3px solid var(--accent);
    background: color-mix(in srgb, var(--bg) 55%, var(--panel));
  }
  details.yt-bq-note > summary {
    list-style: none; cursor: pointer; user-select: none;
    padding: 4px 10px; font-size: 0.72rem; color: var(--sub);
    display: flex; align-items: center; gap: 6px;
    background: color-mix(in srgb, var(--card) 70%, transparent);
    transition: color .12s, background .12s;
  }
  details.yt-bq-note > summary::-webkit-details-marker { display: none; }
  details.yt-bq-note > summary:hover { color: var(--accent); background: var(--card); }
  details.yt-bq-note > summary::before { content: "Тех. детали / заметка"; font-weight: 600; flex-shrink: 0; }
  details.yt-bq-note:not([open]) > summary::after {
    content: attr(data-preview); color: var(--muted); opacity: 0.75;
    overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex: 1;
  }
  details.yt-bq-note .yt-bq-chev { width: 12px; height: 12px; flex-shrink: 0; stroke: currentColor; fill: none; stroke-width: 2.2; transition: transform .15s; }
  details.yt-bq-note[open] .yt-bq-chev { transform: rotate(90deg); }
  details.yt-bq-note > .yt-bq-body { padding: 7px 12px; font-size: 0.92em; color: var(--muted); border-top: 1px solid color-mix(in srgb, var(--border) 60%, transparent); }
  details.yt-bq-note > .yt-bq-body > :first-child { margin-top: 0; }
  details.yt-bq-note > .yt-bq-body > :last-child { margin-bottom: 0; }
  .yt-file-row.is-current { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 10%, var(--card)); }
  .yt-legend-bar {
    display: flex; align-items: center; justify-content: space-between; gap: 8px 14px; flex-wrap: wrap;
    padding: 5px 9px; margin-bottom: 6px; border-radius: 6px; flex-shrink: 0;
    background: var(--bg); border: 1px solid var(--border); font-size: 0.73rem; color: var(--sub);
  }
  .yt-leg-grp { display: inline-flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .yt-leg-it { display: inline-flex; align-items: center; gap: 5px; }
  .yt-leg-dot { width: 9px; height: 9px; border-radius: 3px; display: inline-block; flex-shrink: 0; }
  #yt-hl-pop {
    position: fixed; z-index: 96; display: none; padding: 7px 9px; border-radius: 8px;
    background: var(--panel); border: 1px solid var(--accent); box-shadow: 0 10px 26px rgba(0,0,0,0.52);
    font-size: 0.76rem; color: var(--text); min-width: 245px;
  }
  #yt-hl-pop.show { display: block; }
  .ythp-row { display: flex; align-items: center; gap: 5px; flex-wrap: wrap; }
  .ythp-btn { padding: 3px 8px; font-size: 0.74rem; border-radius: 5px; background: var(--card); border: 1px solid var(--border); color: var(--muted); cursor: pointer; display: inline-flex; align-items: center; gap: 5px; }
  .ythp-btn:hover { border-color: var(--accent); color: var(--text); }
  .ythp-btn.active { border-color: var(--btn-c, var(--accent)); background: color-mix(in srgb, var(--btn-c, var(--accent)) 22%, var(--card)); color: var(--text); font-weight: 650; }
  .yt-loc-block {
    position: relative; margin: 8px 0; padding: 8px 12px 8px 14px; border-radius: 7px;
    color: var(--text); cursor: pointer;
    background: color-mix(in srgb, var(--lc, var(--accent)) 12%, transparent);
    border: 1px solid color-mix(in srgb, var(--lc, var(--accent)) 26%, transparent);
    border-left: 3.5px solid var(--lc, var(--accent));
    transition: opacity .16s, background .15s, border-color .15s;
  }
  .yt-loc-block:hover { border-color: color-mix(in srgb, var(--lc, var(--accent)) 55%, transparent); }
  .yt-loc-inline { cursor: pointer; color: var(--text); }
  .yt-filt-hidden { display: none !important; }
  .yt-loc-filter-bar {
    display: flex; align-items: center; justify-content: space-between; gap: 6px 10px; flex-wrap: wrap;
    padding: 5px 9px; margin-bottom: 6px; border-radius: 6px; flex-shrink: 0;
    background: var(--bg); border: 1px solid var(--border); font-size: 0.74rem;
  }
  .yt-loc-block > :first-child { margin-top: 0; }
  .yt-loc-block > :last-child { margin-bottom: 0; }
  .yt-loc-inline {
    padding: 1px 4px; border-radius: 4px;
    background: color-mix(in srgb, var(--lc, var(--accent)) 15%, transparent);
    box-shadow: inset 2.5px 0 0 var(--lc, var(--accent));
    transition: opacity .16s, background .15s;
  }
  .yt-loc.is-filmed { opacity: 0.48; }
  .yt-loc-stats-panel {
    margin-bottom: 7px; padding: 9px 11px; border-radius: 7px; flex-shrink: 0;
    background: var(--bg); border: 1px solid var(--border); font-size: 0.76rem;
  }
  .yt-lstat-head { display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 7px; padding-bottom: 6px; border-bottom: 1px solid var(--border); }
  .yt-lstat-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(235px, 1fr)); gap: 6px 10px; }
  .yt-lstat-row {
    background: var(--panel); border: 1px solid var(--border); border-left: 3px solid var(--lc, var(--accent));
    border-radius: 6px; padding: 5px 8px;
  }
  .yt-lstat-bar { height: 4px; border-radius: 99px; background: var(--bg); margin-top: 4px; overflow: hidden; }
  .yt-lstat-bar > div { height: 100%; border-radius: 99px; background: var(--green); transition: width .2s ease; }
  .yt-loc-badge-mini {
    display: inline-flex; align-items: center; gap: 4px; font-size: 0.68rem; font-weight: 650;
    color: var(--lc, var(--accent)); background: color-mix(in srgb, var(--lc, var(--accent)) 16%, var(--bg));
    border: 1px solid color-mix(in srgb, var(--lc, var(--accent)) 42%, transparent);
    border-radius: 4px; padding: 0 6px; line-height: 1.5; margin-bottom: 4px; user-select: none; cursor: pointer;
  }
  #yt-loc-assign-pop, #yt-loc-tip {
    position: fixed; z-index: 97; display: none; border-radius: 8px;
    background: var(--panel); border: 1px solid var(--accent);
    box-shadow: 0 12px 30px rgba(0,0,0,0.55); font-size: 0.78rem; color: var(--text);
  }
  #yt-loc-assign-pop { width: 345px; max-width: calc(100vw - 20px); padding: 11px 12px; }
  #yt-loc-assign-pop.show, #yt-loc-tip.show { display: block; }
  #yt-loc-tip { width: 310px; max-width: calc(100vw - 20px); padding: 9px 11px; }
  #yt-ctx-menu {
    position: fixed; z-index: 99; display: none; min-width: 230px; max-width: calc(100vw - 16px);
    padding: 5px; border-radius: 8px; background: var(--panel); border: 1px solid var(--accent);
    box-shadow: 0 12px 30px rgba(0,0,0,0.54);
  }
  #yt-ctx-menu.show { display: block; }
  .yt-ctx-item {
    display: flex; align-items: center; gap: 8px; width: 100%; padding: 6px 9px;
    border: none; border-radius: 5px; background: transparent; color: var(--text);
    font-size: 0.79rem; text-align: left; cursor: pointer;
  }
  .yt-ctx-item:hover { background: var(--card); color: var(--accent); }
  .yt-ctx-sep { height: 1px; background: var(--border); margin: 4px 6px; }
  #yt-prod-add-pop {
    position: fixed; z-index: 98; display: none; width: 420px; max-width: calc(100vw - 20px);
    max-height: 86vh; overflow-y: auto; padding: 12px 14px; border-radius: 9px;
    background: var(--panel); border: 1px solid var(--accent);
    box-shadow: 0 14px 36px rgba(0,0,0,0.58); font-size: 0.79rem; color: var(--text);
  }
  #yt-prod-add-pop.show { display: block; }
  .yt-prod-ctx-prev {
    font-size: 0.73rem; color: var(--sub); background: var(--bg); border: 1px solid var(--border);
    border-radius: 6px; padding: 5px 8px; margin-bottom: 8px; line-height: 1.4; word-break: break-word;
  }
  .yt-prod-ctx-prev .yp-ins {
    color: var(--accent); font-weight: 650; font-family: ui-monospace, SFMono-Regular, monospace;
    background: color-mix(in srgb, var(--accent) 16%, transparent); padding: 0 4px; border-radius: 3px;
  }
  .yt-side-tabs { display: inline-flex; gap: 4px; align-items: center; min-width: 0; }
  .yt-side-tab {
    padding: 3px 8px; font-size: 0.74rem; border-radius: 5px;
    background: var(--bg); border: 1px solid var(--border); color: var(--sub); cursor: pointer;
  }
  .yt-side-tab:hover { color: var(--text); border-color: var(--accent); }
  .yt-side-tab.active { background: var(--accent); color: var(--on-accent); border-color: var(--accent); font-weight: 650; }
  .yt-prod-cat-bar { display: flex; flex-wrap: wrap; gap: 4px; padding: 7px 9px; border-bottom: 1px solid var(--border); flex-shrink: 0; }
  .yt-prod-cat-pill {
    padding: 2px 7px; font-size: 0.7rem; border-radius: 5px; cursor: pointer;
    background: var(--card); border: 1px solid var(--border); color: var(--muted);
    display: inline-flex; align-items: center; gap: 4px;
  }
  .yt-prod-cat-pill:hover { border-color: var(--accent); color: var(--text); }
  .yt-prod-cat-pill.active { background: var(--accent); color: var(--on-accent); border-color: var(--accent); font-weight: 650; }
  .yt-prod-filter-bar { display: flex; gap: 6px; align-items: center; padding: 6px 9px; border-bottom: 1px solid var(--border); flex-shrink: 0; }
  .yt-prod-cat-hdr {
    display: flex; justify-content: space-between; align-items: center; gap: 6px;
    font-size: 0.71rem; font-weight: 700; color: var(--accent);
    margin: 10px 2px 5px; padding-bottom: 3px; border-bottom: 1px dashed color-mix(in srgb, var(--border) 80%, transparent);
  }
  .yt-prod-cat-hdr:first-child { margin-top: 2px; }
  .yt-prod-item {
    border: 1px solid var(--border); border-left: 3px solid var(--blue);
    border-radius: 6px; background: var(--card); margin-bottom: 5px;
    transition: border-color .12s, background .12s, opacity .15s;
  }
  .yt-prod-item:hover { border-color: var(--accent); background: var(--card-alt); }
  .yt-prod-item.done { border-left-color: var(--green); opacity: 0.62; }
  .yt-prod-item.done .yt-prod-code { text-decoration: line-through; color: var(--sub); }
  .yt-prod-item.active { border-color: var(--accent); background: color-mix(in srgb, var(--accent) 12%, var(--card)); }
  .yt-prod-row { display: flex; align-items: center; gap: 6px; padding: 5px 7px; cursor: pointer; font-size: 0.76rem; }
  .yt-prod-code { font-family: ui-monospace, SFMono-Regular, monospace; font-weight: 700; color: var(--text); flex-shrink: 0; }
  .yt-prod-prev { color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex: 1; min-width: 0; font-size: 0.73rem; }
  .yt-prod-ref-btn {
    font-size: 0.66rem; padding: 0 5px; height: 18px; border-radius: 4px; flex-shrink: 0;
    border: 1px solid color-mix(in srgb, var(--blue) 45%, transparent); color: var(--blue);
    background: color-mix(in srgb, var(--blue) 12%, transparent);
  }
  .yt-prod-ref-btn:hover { border-color: var(--accent); color: var(--accent); }
  .yt-prod-detail {
    padding: 6px 8px 7px; border-top: 1px solid color-mix(in srgb, var(--border) 65%, transparent);
    font-size: 0.74rem; color: var(--muted); line-height: 1.42; word-break: break-word;
  }
  .yt-prod-cb-row { display: flex; align-items: flex-start; gap: 6px; padding: 3px 0; }
  .yt-prod-cb-row.done .yt-prod-cb-txt { text-decoration: line-through; color: var(--sub); }
  .yt-prod-cb-txt { flex: 1; min-width: 0; word-break: break-word; }
  .yt-prod-cb-txt a { color: var(--accent); }
  .yt-prod-cb-dt { font-size: 0.66rem; color: var(--sub); white-space: nowrap; flex-shrink: 0; font-variant-numeric: tabular-nums; }
  .yt-wiki-link.yt-h-flash { background: color-mix(in srgb, var(--accent) 32%, transparent); padding: 1px 4px; border-radius: 4px; }
  .yt-loc-pills { display: flex; flex-wrap: wrap; gap: 5px; margin-bottom: 8px; }
  .yt-loc-pill {
    padding: 3px 8px; font-size: 0.75rem; border-radius: 5px; cursor: pointer;
    background: var(--card); border: 1px solid var(--border); color: var(--muted);
    display: inline-flex; align-items: center; gap: 5px;
  }
  .yt-loc-pill:hover { border-color: var(--lc, var(--accent)); color: var(--text); }
  .yt-loc-pill.active {
    border-color: var(--lc, var(--accent));
    background: color-mix(in srgb, var(--lc, var(--accent)) 24%, var(--card));
    color: var(--text); font-weight: 650;
  }
  .yt-zoom-grp { display: inline-flex; align-items: center; border: 1px solid var(--border); border-radius: 6px; overflow: hidden; background: var(--bg); }
  .yt-zoom-grp button { border: none; border-radius: 0; background: transparent; padding: 3px 7px; font-size: 0.74rem; height: 26px; }
  .yt-zoom-grp button:hover { background: var(--card); }
  .yt-zoom-grp span { font-size: 0.72rem; color: var(--sub); padding: 0 5px; font-variant-numeric: tabular-nums; cursor: pointer; min-width: 38px; text-align: center; }
  .yt-zoom-grp span:hover { color: var(--accent); }
  .yt-editor-ta { width: 100%; flex: 1; min-height: 300px; font-family: ui-monospace, SFMono-Regular, monospace; font-size: calc(0.86rem * var(--yt-font-scale, 1)); line-height: 1.55; resize: none; }
  @media (max-width: 960px) {
    .yt-files-shell { grid-template-columns: 1fr; height: auto; }
    .yt-file-list { max-height: 300px; }
    .yt-viewer { height: 75vh; }
  }
  .yt-chk-row { display: flex; align-items: center; gap: 7px; padding: 5px 8px; background: var(--card); border: 1px solid var(--border); border-radius: 5px; font-size: 0.82rem; margin-bottom: 5px; }
  .yt-chk-row.done span { text-decoration: line-through; color: var(--sub); }

</style>
</head>
<body>
<header>
  <div class="head-left">
    <h1 style="cursor:pointer;" onclick="switchView('home')">
      <svg class="ico" style="width:19px;height:19px" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>
      План и Календарь
    </h1>
    <div class="nav-pills">
      <button id="nav-home" class="btn-active" onclick="switchView('home')">
        <svg class="ico" viewBox="0 0 24 24"><path d="M3 9l9-7 9 7v11a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/><polyline points="9 22 9 12 15 12 15 22"/></svg>
        Главная
      </button>
      <button id="nav-board" onclick="switchView('board')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7"/><rect x="14" y="3" width="7" height="7"/><rect x="14" y="14" width="7" height="7"/><rect x="3" y="14" width="7" height="7"/></svg>
        Доска
      </button>
      <button id="nav-calendar" onclick="switchView('calendar')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/><line x1="8" y1="14" x2="16" y2="14"/></svg>
        Календарь
      </button>
      <button id="nav-youtube" onclick="switchView('youtube')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="2" y="4" width="20" height="16" rx="3"/><polygon points="10 9 16 12 10 15 10 9"/></svg>
        YouTube
      </button>
      <button id="nav-settings" onclick="switchView('settings')">
        <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>
        Настройки
      </button>
    </div>
  </div>
  <div class="head-right">
    <button id="head-dl-btn" class="btn-red" style="display:none" onclick="toggleDeadlinesPopover(event)">
      <svg class="ico" viewBox="0 0 24 24"><path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9"/><path d="M13.73 21a2 2 0 0 1-3.46 0"/></svg>
      <span>Дедлайны</span> <span class="cnt" id="head-dl-cnt">0</span>
    </button>
    <a class="btn hide-mob" href="https://dm.example.com">Ведомости</a>
    <a class="btn hide-mob" href="https://articles.example.com">Научные статьи</a>
    <a class="btn hide-mob" href="https://culture.example.com">Кино и Музыка</a>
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
<div id="dl-popover"></div>

<!-- СТРАНИЦА 0: ГЛАВНАЯ (HOMEPAGE) -->
<section id="view-home" class="view-pane">
  <div class="quick-dock">
    <span class="qd-lbl">Сервисы:</span>
    <span class="qd-pill" onclick="switchView('board')">Доска задач</span>
    <span class="qd-pill" onclick="switchView('calendar')">Полный календарь</span>
    <span class="qd-pill" onclick="switchView('youtube')">YouTube-студия</span>
    <a class="qd-pill" href="https://dm.example.com">Ведомости</a>
    <a class="qd-pill" href="https://articles.example.com">Научные статьи</a>
    <a class="qd-pill" href="https://culture.example.com">Кино и Музыка</a>
    <a class="qd-pill" href="https://vault.example.com" target="_blank">Vaultwarden</a>
    <a class="qd-pill" href="https://status.example.com" target="_blank">Статус сервера</a>
  </div>

  <div class="home-top">
    <!-- Часы и Погода -->
    <div class="h-card">
      <div class="cw-clock-row">
        <svg class="analog-clock" viewBox="0 0 120 120" aria-label="Часы">
          <circle cx="60" cy="60" r="56" fill="var(--bg)" stroke="var(--border)" stroke-width="2"/>
          <g id="hc-ticks"></g>
          <line id="hc-hr" x1="60" y1="60" x2="60" y2="30" stroke="var(--text)" stroke-width="3.6" stroke-linecap="round"/>
          <line id="hc-min" x1="60" y1="60" x2="60" y2="18" stroke="var(--muted)" stroke-width="2.4" stroke-linecap="round"/>
          <line id="hc-sec" x1="60" y1="67" x2="60" y2="15" stroke="var(--accent)" stroke-width="1.3" stroke-linecap="round"/>
          <circle cx="60" cy="60" r="3.2" fill="var(--accent)"/>
        </svg>
        <div style="min-width:0;">
          <div class="cw-time-big" id="hc-digital">--:--</div>
          <div class="cw-date" id="hc-date">...</div>
          <div class="cw-tz" id="hc-tz">Москва (UTC+3)</div>
        </div>
      </div>
      <div class="cw-weather" id="home-weather-box">
        <div style="font-size:0.8rem;color:var(--sub);">Загрузка погоды...</div>
      </div>
    </div>

    <!-- Расписание на неделю (Стиль 1) -->
    <div class="h-card">
      <div class="h-card-head">
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
          <span class="h-card-title">
            <svg class="ico" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>
            Расписание
          </span>
          <div style="display:inline-flex;align-items:center;gap:4px;">
            <button style="padding:2px 7px;" onclick="shiftHomeWeek(-7)" title="Предыдущая неделя">‹</button>
            <span id="hs-week-lbl" style="font-size:0.82rem;color:var(--muted);min-width:110px;text-align:center;">...</span>
            <button style="padding:2px 7px;" onclick="shiftHomeWeek(7)" title="Следующая неделя">›</button>
            <button style="padding:2px 8px;font-size:0.76rem;" onclick="shiftHomeWeek(0)">Сегодня</button>
          </div>
        </div>
        <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
          <div class="h-tabs">
            <button class="h-tab active" id="hs-flt-all" onclick="setHomeSchedFilter('all')">Все</button>
            <button class="h-tab" id="hs-flt-rec" onclick="setHomeSchedFilter('recurring')">Регулярные</button>
          </div>
          <button style="padding:4px 10px;font-size:0.8rem;" onclick="openNewEventModal(fmtDateYmd(new Date())+'T11:00:00', fmtDateYmd(new Date())+'T12:00:00', false)">+ Событие</button>
          <button class="btn-active" style="padding:4px 10px;font-size:0.8rem;" onclick="openNewRecurringModal()">+ Повторяющееся</button>
        </div>
      </div>
      <div class="wsched-grid" id="home-sched-grid"></div>
    </div>
  </div>

  <div class="home-mid">
    <!-- Дедлайны и задачи -->
    <div class="h-card">
      <div class="h-card-head">
        <span class="h-card-title">Дедлайны и фокус</span>
        <div style="display:inline-flex;align-items:center;gap:8px;">
          <button class="btn-active" style="padding:3px 9px;font-size:0.79rem;" onclick="openNewTaskModal('science')">+ Задача</button>
          <span class="h-link" onclick="switchView('board')">Вся доска →</span>
        </div>
      </div>
      <div class="h-scroll" id="home-tasks-box"></div>
    </div>

    <!-- Дайджест сегодня -->
    <div class="h-card">
      <div class="h-card-head">
        <div style="display:inline-flex;align-items:center;gap:7px;flex-wrap:wrap;">
          <span class="h-card-title">Дайджест <span id="home-dig-date" style="font-weight:400;font-size:0.77rem;color:var(--sub);"></span></span>
          <button id="home-dig-ctrl-btn" class="btn-ghost" style="padding:2px 6px;font-size:0.76rem;" onclick="openDigestModal()" title="Настроить расписание дайджеста или поставить на паузу (отпуск)"><svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg> Расписание</button>
        </div>
        <div class="h-tabs">
          <button class="h-tab active" id="hdig-world" onclick="setHomeDigTab('world')">Новости</button>
          <button class="h-tab" id="hdig-habr" onclick="setHomeDigTab('habr')">Хабр</button>
          <button class="h-tab" id="hdig-tech" onclick="setHomeDigTab('tech')">Техника</button>
          <button class="h-tab" id="hdig-nplus1" onclick="setHomeDigTab('nplus1')">N+1</button>
        </div>
      </div>
      <div class="h-scroll" id="home-digest-box"></div>
    </div>

    <!-- Новое: Статьи / Кино и Музыка / ИИ-модели -->
    <div class="h-card">
      <div class="h-card-head">
        <div style="display:inline-flex;align-items:center;gap:6px;">
          <span class="h-card-title">Новое</span>
          <button id="home-llm-ctrl-btn" class="btn-ghost" style="padding:2px 6px;font-size:0.75rem;display:none;" onclick="openLlmModal()" title="Управление каскадом моделей llm_router.py"><svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg> Каскад</button>
        </div>
        <div class="h-tabs">
          <button class="h-tab active" id="hfr-papers" onclick="setHomeFreshTab('papers')">Статьи</button>
          <button class="h-tab" id="hfr-culture" onclick="setHomeFreshTab('culture')">Кино/Муз</button>
          <button class="h-tab" id="hfr-ai" onclick="setHomeFreshTab('ai')">ИИ-модели</button>
        </div>
      </div>
      <div class="h-scroll" id="home-fresh-box"></div>
    </div>
  </div>

  <div class="home-bot">
    <!-- Быстрая команда Дайане / Добавить (в обход Matrix) -->
    <div class="h-card">
      <div class="h-card-head" style="margin-bottom:8px;">
        <span class="h-card-title">Команда Дайане и быстрый ввод</span>
        <span style="font-size:0.74rem;color:var(--sub);">в обход Matrix</span>
      </div>
      <div class="cmd-modes">
        <button class="h-tab active" id="cmode-diana" onclick="setHomeCmdMode('diana')">Дайана (авто)</button>
        <button class="h-tab" id="cmode-culture" onclick="setHomeCmdMode('culture')">Фильм / Музыка</button>
        <button class="h-tab" id="cmode-arxiv" onclick="setHomeCmdMode('arxiv')">Статья arXiv</button>
        <button class="h-tab" id="cmode-liked_news" onclick="setHomeCmdMode('liked_news')">В liked_news</button>
        <button class="h-tab" id="cmode-task" onclick="setHomeCmdMode('task')">Задача</button>
      </div>
      <div class="cmd-extra" id="cmd-extra-culture">
        <select id="cmd-c-type"><option value="movie">Кино / Сериал</option><option value="music">Музыка / Альбом</option></select>
        <select id="cmd-c-st"><option value="queued">В очередь</option><option value="waiting">Жду выхода</option></select>
        <input type="text" id="cmd-c-rec" placeholder="От кого совет (необяз.)" style="flex:1;min-width:130px;">
      </div>
      <div class="cmd-extra" id="cmd-extra-arxiv">
        <select id="cmd-a-flag">
          <option value="">В очередь (средний)</option>
          <option value="!3">В очередь (высокий)</option>
          <option value="!1">В очередь (низкий)</option>
          <option value="!прочитано">Сразу в «Прочитано»</option>
        </select>
      </div>
      <div class="cmd-extra" id="cmd-extra-task">
        <select id="cmd-t-col">
          <option value="life">Бытовое</option>
          <option value="science">Научное</option>
          <option value="youtube">Ютубное</option>
          <option value="shopping">Покупковое</option>
          <option value="wishlist">Вишлистовое</option>
        </select>
        <input type="date" id="cmd-t-due" title="Срок (необяз.)">
        <input type="text" id="cmd-t-person" placeholder="Для кого (вишлист)" style="width:140px;">
      </div>
      <div class="cmd-input-row">
        <textarea id="home-cmd-inp" rows="1" placeholder="Например: Дайана, поставь каждую среду в 15:30 семинар по алгоритмам..." onkeydown="if(event.key==='Enter'&&!event.shiftKey){event.preventDefault();submitHomeCommand();}"></textarea>
        <button class="btn-active" id="home-cmd-btn" onclick="submitHomeCommand()">Отправить</button>
      </div>
      <div class="cmd-out" id="home-cmd-out"></div>
    </div>

    <!-- Быстрый поиск -->
    <div class="h-card">
      <div class="h-card-head" style="margin-bottom:8px;">
        <span class="h-card-title">Быстрый поиск</span>
        <div class="h-tabs">
          <button class="h-tab active" id="hsrch-general" onclick="setHomeSearchCat('general')">SearXNG</button>
          <button class="h-tab" id="hsrch-science" onclick="setHomeSearchCat('science')">Наука</button>
        </div>
      </div>
      <div style="display:flex;gap:6px;">
        <input type="text" id="home-search-inp" placeholder="Найти в интернете или по научным базам..." style="flex:1;" onkeydown="if(event.key==='Enter')runHomeSearch()">
        <button class="btn-active" id="home-search-btn" onclick="runHomeSearch()">Найти</button>
      </div>
      <div style="display:flex;gap:6px;margin-top:7px;flex-wrap:wrap;font-size:0.74rem;">
        <span style="color:var(--sub);">Открыть в:</span>
        <span class="h-link" onclick="openExtSearch('google')">Google ↗</span>
        <span class="h-link" onclick="openExtSearch('arxiv')">arXiv ↗</span>
        <span class="h-link" onclick="openExtSearch('scholar')">Scholar ↗</span>
        <span class="h-link" onclick="openExtSearch('wiki')">Wikipedia ↗</span>
        <span class="h-link" id="hsrch-clear" style="margin-left:auto;display:none;" onclick="clearHomeSearch()">Очистить</span>
      </div>
      <div class="search-res-box" id="home-search-res"></div>
    </div>
  </div>
</section>

<!-- СТРАНИЦА 1: СВОДНАЯ ДОСКА (3 БЛОКА / 8 КОЛОНОК) -->
<section id="view-board" class="view-pane">
  <div class="toolbar">
    <div class="block-toggles">
      <span style="font-size:0.8rem;color:var(--sub);">Блоки:</span>
      <button id="blk-btn-tasks" onclick="toggleBlockHidden('tasks')">Задачи <span class="cnt" id="blk-cnt-tasks">0</span></button>
      <button id="blk-btn-queue" onclick="toggleBlockHidden('queue')">Очередь <span class="cnt" id="blk-cnt-queue">0</span></button>
      <button id="blk-btn-shopping" onclick="toggleBlockHidden('shopping')">Покупки <span class="cnt" id="blk-cnt-shopping">0</span></button>
    </div>
    <div class="search-wrap">
      <input type="text" id="board-search" placeholder="Поиск по задачам, статьям, вишлисту..." oninput="renderBoard()">
      <button onclick="syncObsidianNow(this)">
        <svg class="ico" viewBox="0 0 24 24"><polyline points="23 4 23 10 17 10"/><polyline points="1 20 1 14 7 14"/><path d="M3.51 9a9 9 0 0 1 14.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0 0 20.49 15"/></svg>
        <span>Obsidian</span>
      </button>
    </div>
  </div>

  <div id="deadlines-strip" class="deadlines-strip">
    <div class="dl-head">
      <svg class="ico" viewBox="0 0 24 24"><path d="M4 15s1-1 4-1 5 2 8 2 4-1 4-1V3s-1 1-4 1-5-2-8-2-4 1-4 1z"/><line x1="4" y1="22" x2="4" y2="15"/></svg>
      Ближайшие жёсткие дедлайны
    </div>
    <div class="dl-list" id="deadlines-list"></div>
  </div>

  <div id="board-root"></div>
</section>

<!-- СТРАНИЦА 2: КАЛЕНДАРЬ + КОРЕШКИ ПАПОК СПРАВА -->
<section id="view-calendar" class="view-pane">
  <div class="cal-main">
    <div class="cal-topbar">
      <div class="cal-legend" id="cal-legend"></div>
      <div style="display:flex;gap:7px;align-items:center;flex-wrap:wrap;">
        <span id="roll-days-wrap" style="display:none;align-items:center;gap:5px;font-size:0.78rem;color:var(--sub);">
          Дней:
          <select id="roll-days-sel" style="height:28px;padding:2px 7px;font-size:0.8rem;" onchange="setRollingDays(Number(this.value))">
            <option value="3">3</option>
            <option value="5">5</option>
            <option value="7">7</option>
            <option value="10">10</option>
            <option value="14">14</option>
          </select>
        </span>
        <span id="cal-sync-status" style="font-size:0.76rem;color:var(--sub);"></span>
        <button onclick="refreshCalendar(true)">
          <svg class="ico" viewBox="0 0 24 24"><polyline points="23 4 23 10 17 10"/><polyline points="1 20 1 14 7 14"/><path d="M3.51 9a9 9 0 0 1 14.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0 0 20.49 15"/></svg>
          Обновить
        </button>
      </div>
    </div>
    <div id="calendar-el"></div>
    <div id="cal-bottom-strip"></div>
  </div>

  <!-- Корешки-файлики справа -->
  <div class="folder-dock">
    <div class="folder-tabs">
      <button class="folder-tab" id="ftab-tasks" onclick="toggleFolder('tasks')" title="Задачи">
        <svg class="ico" viewBox="0 0 24 24"><polyline points="9 11 12 14 22 4"/><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11"/></svg>
        <span class="ft-label">Задачи</span>
        <span class="ft-cnt" id="fcnt-tasks">0</span>
      </button>
      <button class="folder-tab" id="ftab-queue" onclick="toggleFolder('queue')" title="Очередь">
        <svg class="ico" viewBox="0 0 24 24"><polygon points="12 2 2 7 12 12 22 7 12 2"/><polyline points="2 17 12 22 22 17"/><polyline points="2 12 12 17 22 12"/></svg>
        <span class="ft-label">Очередь</span>
        <span class="ft-cnt" id="fcnt-queue">0</span>
      </button>
      <button class="folder-tab" id="ftab-shopping" onclick="toggleFolder('shopping')" title="Покупки">
        <svg class="ico" viewBox="0 0 24 24"><path d="M6 2L3 6v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V6l-3-4z"/><line x1="3" y1="6" x2="21" y2="6"/><path d="M16 10a4 4 0 0 1-8 0"/></svg>
        <span class="ft-label">Покупки</span>
        <span class="ft-cnt" id="fcnt-shopping">0</span>
      </button>
    </div>
    <aside class="folder-drawer" id="folder-drawer">
      <div class="folder-drawer-inner">
        <div class="drawer-head">
          <span class="drawer-title" id="drawer-title">Задачи</span>
          <button class="btn-ghost" onclick="closeFolder()" title="Свернуть панель">
            <svg class="ico" viewBox="0 0 24 24"><polyline points="13 17 18 12 13 7"/><polyline points="6 17 11 12 6 7"/></svg>
          </button>
        </div>
        <div class="drawer-cols" id="drawer-cols"></div>
        <div class="drawer-hint">
          <svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="9" cy="5" r="1"/><circle cx="9" cy="12" r="1"/><circle cx="9" cy="19" r="1"/><circle cx="15" cy="5" r="1"/><circle cx="15" cy="12" r="1"/><circle cx="15" cy="19" r="1"/></svg>
          Перетащи карточку на нужный час календаря
        </div>
        <div class="drawer-list" id="drawer-list"></div>
      </div>
    </aside>
  </div>
</section>


<!-- СТРАНИЦА 3: ПОЛНОЭКРАННЫЕ НАСТРОЙКИ И УПРАВЛЕНИЕ СИСТЕМОЙ -->
<section id="view-settings" class="view-pane">
  <div class="set-shell">
    <nav class="set-nav">
      <button class="set-nav-btn active" id="stab-general" onclick="setSettingsTab('general')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>
        Календарь и Погода
      </button>
      <button class="set-nav-btn" id="stab-digest" onclick="setSettingsTab('digest')">
        <svg class="ico" viewBox="0 0 24 24"><path d="M4 22h16a2 2 0 0 0 2-2V4a2 2 0 0 0-2-2H8a2 2 0 0 0-2 2v16a2 2 0 0 1-2 2Zm0 0a2 2 0 0 1-2-2v-9c0-1.1.9-2 2-2h2"/><path d="M18 14h-8"/><path d="M15 18h-5"/><path d="M10 6h8v4h-8V6Z"/></svg>
        Расписание процедур
      </button>
      <button class="set-nav-btn" id="stab-sources" onclick="setSettingsTab('sources')">
        <svg class="ico" viewBox="0 0 24 24"><path d="M4 11a9 9 0 0 1 9 9"/><path d="M4 4a16 16 0 0 1 16 16"/><circle cx="5" cy="19" r="1"/></svg>
        Источники дайджеста
      </button>
      <button class="set-nav-btn" id="stab-llm" onclick="setSettingsTab('llm')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="4" y="4" width="16" height="16" rx="2"/><rect x="9" y="9" width="6" height="6"/><line x1="9" y1="1" x2="9" y2="4"/><line x1="15" y1="1" x2="15" y2="4"/><line x1="9" y1="20" x2="9" y2="23"/><line x1="15" y1="20" x2="15" y2="23"/><line x1="20" y1="9" x2="23" y2="9"/><line x1="20" y1="14" x2="23" y2="14"/><line x1="1" y1="9" x2="4" y2="9"/><line x1="1" y1="14" x2="4" y2="14"/></svg>
        Каскад ИИ и Квоты
      </button>
      <button class="set-nav-btn" id="stab-radar" onclick="setSettingsTab('radar')">
        <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/><circle cx="12" cy="12" r="6"/><circle cx="12" cy="12" r="2"/><line x1="12" y1="12" x2="19.07" y2="4.93"/></svg>
        ИИ-радар и Профиль
      </button>
      <button class="set-nav-btn" id="stab-system" onclick="setSettingsTab('system')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="2" y="2" width="20" height="8" rx="2"/><rect x="2" y="14" width="20" height="8" rx="2"/><line x1="6" y1="6" x2="6.01" y2="6"/><line x1="6" y1="18" x2="6.01" y2="18"/></svg>
        Система и Сервер B
      </button>
    </nav>

    <div class="set-content">
      <!-- ВКЛАДКА 1: КАЛЕНДАРЬ, ПОГОДА, ДЕДЛАЙНЫ, ВНЕШНИЕ КАЛЕНДАРИ -->
      <div class="set-pane active" id="spane-general">
        <div class="set-grid-2">
          <div class="set-card">
            <h3>Отображение календаря и погода</h3>
            <div class="field-row">
              <div class="field"><label>Начало дня (час)</label><select id="set-slot-min"></select></div>
              <div class="field"><label>Конец дня (час)</label><select id="set-slot-max"></select></div>
            </div>
            <div class="field">
              <label>Нижняя область (в «Неделе», «Ленте» и «Дне»)</label>
              <select id="set-bottom-mode">
                <option value="summary">Сводка по каждому дню (часы, категории, дедлайны)</option>
                <option value="tasks">Задачи ко дню (по сроку) + сводка</option>
                <option value="pulse">Общая полоса-пульс периода (дедлайны и часы)</option>
                <option value="none">Скрыть нижнюю панель (только сетка часов)</option>
              </select>
            </div>
            <label style="display:flex;align-items:center;gap:7px;color:var(--text);font-size:0.84rem;cursor:pointer;margin-bottom:12px;">
              <input type="checkbox" id="set-expand-rows" style="width:auto;" checked> Растягивать сетку часов на свободную высоту экрана
            </label>
            <div style="padding-top:10px;border-top:1px solid var(--border);display:flex;gap:6px;flex-wrap:wrap;align-items:flex-end;">
              <div class="field" style="flex:2;min-width:140px;margin-bottom:0;"><label>Погода на Главной — город</label><input type="text" id="set-w-city" value="Москва"></div>
              <div class="field" style="width:88px;margin-bottom:0;"><label>Широта</label><input type="number" step="0.0001" id="set-w-lat" value="55.7558"></div>
              <div class="field" style="width:88px;margin-bottom:0;"><label>Долгота</label><input type="number" step="0.0001" id="set-w-lon" value="37.6173"></div>
              <button type="button" onclick="lookupWeatherCity(this)">Найти</button>
            </div>
          </div>

          <div class="set-card">
            <h3>Напоминания о жёстких дедлайнах</h3>
            <div class="field-row">
              <div class="field"><label>Предупреждать за (дней)</label><input type="number" id="set-dl-days" min="1" max="60" value="7"></div>
              <div class="field"><label>Час напоминания (МСК, 0–23)</label><input type="number" id="set-dl-hour" min="0" max="23" value="9"></div>
            </div>
            <div class="field">
              <label>Комната Matrix для напоминаний (пусто = чат заметок с Дайаной)</label>
              <div style="display:flex;gap:7px;flex-wrap:wrap;">
                <input type="text" id="set-dl-room" placeholder="!room_id:example.com" style="flex:1;min-width:180px;">
                <button type="button" onclick="testDeadlineAlert()">Проверить</button>
              </div>
            </div>
          </div>
        </div>

        <div class="set-card">
          <h3>
            <span>Шрифты сайтов и сценариев</span>
            <button type="button" class="btn-active" onclick="saveSiteFontsFromSettings(this)">Сохранить шрифты</button>
          </h3>
          <div style="font-size:0.78rem;color:var(--sub);margin-bottom:10px;">
            Применяется для каждого поддомена отдельно (синхронно на всех устройствах). Шрифт текста сценария в YouTube-студии настраивается независимо.
          </div>
          <div id="set-fonts-grid" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px;"></div>
        </div>

        <div class="set-card" id="set-ext-gcal-wrap" style="display:none;">
          <h3>Дополнительные Google-календари (Teaching, Семейный и др.)</h3>
          <div style="font-size:0.79rem;color:var(--sub);margin-bottom:9px;">
            Включи <strong>Запись</strong> и выбери роль <strong>Преподавательский</strong>, чтобы Дайана сама распределяла учебные события в этот календарь.
          </div>
          <div style="overflow-x:auto;"><table class="rt-table">
            <thead><tr><th>Календарь</th><th>Категория</th><th>Цвет</th><th>Запись</th><th>Роль (Дайана)</th></tr></thead>
            <tbody id="set-ext-gcal-body"></tbody>
          </table></div>
        </div>

        <div class="set-card">
          <h3>Apple / iCloud календари (.ics, чтение)</h3>
          <div id="set-ics-list" style="display:flex;flex-direction:column;gap:6px;margin-bottom:9px;"></div>
          <div style="display:flex;gap:6px;flex-wrap:wrap;">
            <input type="text" id="new-ics-name" placeholder="Название (напр. Личный Apple)" style="flex:1;min-width:140px;">
            <input type="text" id="new-ics-url" placeholder="webcal://... или https://..." style="flex:2;min-width:220px;">
            <input type="color" id="new-ics-color" value="#88c0d0" style="width:42px;padding:2px;height:32px;">
            <button type="button" onclick="addIcsRow()">Добавить</button>
          </div>
        </div>

        <div class="set-card">
          <h3>Цвета и привязка колонок к Google Calendar</h3>
          <div style="overflow-x:auto;"><table class="rt-table">
            <thead><tr><th>Колонка</th><th>Google Calendar ID</th><th>Цвет Google</th></tr></thead>
            <tbody id="set-routing-body"></tbody>
          </table></div>
          <div style="display:flex;justify-content:flex-end;margin-top:12px;">
            <button class="btn-active" onclick="saveSettings()">Сохранить настройки календаря и погоды</button>
          </div>
        </div>
      </div>

      <!-- ВКЛАДКА 2: ДАЙДЖЕСТ И ОТПУСК -->
      <div class="set-pane" id="spane-digest">
        <div id="digest-modal-body"><div style="font-size:0.84rem;color:var(--sub);">Загрузка расписания таймеров...</div></div>
      </div>

      <!-- ВКЛАДКА 2.5: ИСТОЧНИКИ ДАЙДЖЕСТА (sources.yaml) -->
      <div class="set-pane" id="spane-sources">
        <div id="sources-pane-body"><div class="set-card" style="font-size:0.84rem;color:var(--sub);">Загрузка источников из sources.yaml...</div></div>
      </div>

      <!-- ВКЛАДКА 3: КАСКАД ИИ И КВОТЫ -->
      <div class="set-pane" id="spane-llm">
        <div id="llm-modal-body"><div style="font-size:0.84rem;color:var(--sub);">Загрузка каскада ИИ-моделей...</div></div>
      </div>

      <!-- ВКЛАДКА 3.5: ИИ-РАДАР И ПРОФИЛЬ -->
      <div class="set-pane" id="spane-radar">
        <div id="radar-pane-body"><div class="set-card" style="font-size:0.84rem;color:var(--sub);">Загрузка профиля ИИ-радара...</div></div>
      </div>

      <!-- ВКЛАДКА 4: СИСТЕМА И СЕРВЕР B -->
      <div class="set-pane" id="spane-system">
        <div id="sys-pane-body"><div style="font-size:0.84rem;color:var(--sub);">Загрузка состояния Сервера B...</div></div>
      </div>
    </div>
  </div>
</section>

<!-- СТРАНИЦА 4: YOUTUBE-СТУДИЯ (КАНБАН + МАТЕРИАЛЫ + ФАЙЛЫ VIDEOS/) -->
<section id="view-youtube" class="view-pane">
  <div id="yt-root"><div class="set-card" style="font-size:0.85rem;color:var(--sub);">Загрузка YouTube-студии...</div></div>
</section>

<!-- МОДАЛКА РАБОЧЕГО ПРОСТРАНСТВА ВИДЕОПРОЕКТА -->
<div class="modal-bg" id="yt-proj-modal-bg" onclick="if(event.target===this)closeModal('yt-proj-modal-bg')">
  <div class="modal modal-lg" style="width:820px;">
    <div class="modal-head">
      <span id="yt-pm-head">Видеопроект</span>
      <button class="btn-ghost" onclick="closeModal('yt-proj-modal-bg')">
        <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <div id="yt-pm-body"></div>
  </div>
</div>

<!-- МОДАЛКА ИМПОРТА ИЗ LIKED_NEWS -->
<div class="modal-bg" id="yt-liked-modal-bg" onclick="if(event.target===this)closeModal('yt-liked-modal-bg')">
  <div class="modal modal-lg" style="width:760px;">
    <div class="modal-head">
      <span>Выбрать статьи из Obsidian → liked_news</span>
      <button class="btn-ghost" onclick="closeModal('yt-liked-modal-bg')">
        <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <div style="display:flex;gap:8px;margin-bottom:10px;flex-wrap:wrap;">
      <input type="text" id="yt-liked-search" placeholder="Поиск по заголовку, теме или описанию..." style="flex:1;" oninput="renderYtLikedModalList()">
      <select id="yt-liked-target-proj" style="max-width:240px;"></select>
    </div>
    <div id="yt-liked-list" style="max-height:60vh;overflow-y:auto;"></div>
  </div>
</div>

<!-- МОДАЛКА ЧТЕНИЯ КЛИППИНГА / СЦЕНАРИЯ -->
<div class="modal-bg" id="yt-clip-modal-bg" onclick="if(event.target===this)closeModal('yt-clip-modal-bg')">
  <div class="modal modal-lg" style="width:820px;">
    <div class="modal-head">
      <span id="yt-cm-head">Материал</span>
      <button class="btn-ghost" onclick="closeModal('yt-clip-modal-bg')">
        <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <div id="yt-cm-meta" style="font-size:0.78rem;color:var(--sub);margin-bottom:10px;"></div>
    <div id="yt-cm-body" class="yt-md-render" style="max-height:68vh;"></div>
  </div>
</div>

<!-- ВСПЛЫВАЮЩИЙ ПОПОВЕР ПРИ ПЕРЕТАСКИВАНИИ НА КАЛЕНДАРЬ (ЧЕКБОКС ЖЁСТКОГО ДЕДЛАЙНА) -->
<div class="drop-popover" id="drop-popover">
  <div class="dp-head">
    <span style="display:inline-flex;align-items:center;gap:6px;">
      <svg class="ico" viewBox="0 0 24 24"><polyline points="20 6 9 17 4 12"/></svg>
      Добавлено в календарь
    </span>
    <button class="btn-ghost" onclick="closeDropPopover()">
      <svg class="ico ico-sm" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
    </button>
  </div>
  <div class="dp-meta" id="dp-meta"></div>
  <label class="dp-check" id="dp-check-label">
    <input type="checkbox" id="dp-is-dl" onchange="onDropDeadlineToggle()">
    <svg class="ico" viewBox="0 0 24 24"><path d="M4 15s1-1 4-1 5 2 8 2 4-1 4-1V3s-1 1-4 1-5-2-8-2-4 1-4 1z"/><line x1="4" y1="22" x2="4" y2="15"/></svg>
    <span>Жёсткий дедлайн (напоминания в Matrix и Google)</span>
  </label>
  <div class="dp-warn-row" id="dp-warn-row">
    <span>Предупреждать за</span>
    <input type="number" id="dp-warn-days" min="1" max="60" value="7" onchange="onDropDeadlineToggle()">
    <span>дн. каждый день</span>
  </div>
  <div class="dp-foot">
    <button onclick="openDropEventModal()">Подробнее</button>
    <button class="btn-active" onclick="closeDropPopover()">Готово</button>
  </div>
</div>

<!-- МОДАЛКА РЕДАКТИРОВАНИЯ ЗАДАЧИ -->
<div class="modal-bg" id="task-modal-bg" onclick="if(event.target===this)closeModal('task-modal-bg')">
  <div class="modal">
    <div class="modal-head">
      <span id="tm-head">Редактировать задачу</span>
      <button class="btn-ghost" onclick="closeModal('task-modal-bg')">
        <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <input type="hidden" id="tm-mode" value="edit">
    <input type="hidden" id="tm-id">
    <div class="field"><label>Название</label><input type="text" id="tm-title"></div>
    <div class="field-row">
      <div class="field"><label>Колонка</label>
        <select id="tm-col">
          <option value="life">Задачи — Бытовое</option>
          <option value="science">Задачи — Научное</option>
          <option value="youtube">Задачи — Ютубное</option>
          <option value="shopping">Покупки — Покупковое</option>
          <option value="wishlist">Покупки — Вишлистовое</option>
        </select>
      </div>
      <div class="field"><label>Приоритет</label>
        <select id="tm-prio">
          <option value="3">Высокий</option>
          <option value="2">Средний</option>
          <option value="1">Низкий</option>
        </select>
      </div>
    </div>
    <div class="field-row">
      <div class="field"><label>Длительность для календаря (мин)</label><input type="number" id="tm-est" min="15" max="480" step="15" value="60"></div>
      <div class="field"><label>Для кого (для вишлиста)</label>
        <div class="combo-wrap" style="width:100%;">
          <input type="text" id="tm-person" autocomplete="off" placeholder="Имя знакомого"
                 onfocus="openPersonCombo('tm-person')"
                 onclick="openPersonCombo('tm-person')"
                 oninput="renderPersonCombo('tm-person')"
                 onblur="setTimeout(()=>closePersonCombo('tm-person'), 130)">
          <svg class="combo-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>
          <div class="combo-menu" id="menu-tm-person"></div>
        </div>
      </div>
    </div>
    <div class="field-row">
      <div class="field"><label>Срок / дата на календаре (необяз.)</label><input type="date" id="tm-due"></div>
      <div class="field"><label>Ссылка (необязательно)</label><input type="text" id="tm-link" placeholder="https://..."></div>
    </div>
    <div class="field"><label>Заметка</label><textarea id="tm-notes" rows="3"></textarea></div>
    <div class="modal-foot">
      <button class="btn-red" id="tm-del-btn" onclick="deleteTaskFromModal()">Удалить</button>
      <div style="display:flex;gap:8px;">
        <button onclick="closeModal('task-modal-bg')">Отмена</button>
        <button class="btn-active" onclick="saveTaskFromModal()">Сохранить</button>
      </div>
    </div>
  </div>
</div>

<!-- МОДАЛКА СОБЫТИЯ КАЛЕНДАРЯ -->
<div class="modal-bg" id="event-modal-bg" onclick="if(event.target===this)closeModal('event-modal-bg')">
  <div class="modal">
    <div class="modal-head">
      <span id="em-head">Событие календаря</span>
      <button class="btn-ghost" onclick="closeModal('event-modal-bg')">
        <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <input type="hidden" id="em-mode">
    <input type="hidden" id="em-cal-id">
    <input type="hidden" id="em-ev-id">
    <input type="hidden" id="em-rec-id">
    <input type="hidden" id="em-orig-date">
    <div id="em-readonly-note" style="display:none;margin-bottom:10px;padding:7px 10px;border-radius:5px;background:var(--card);font-size:0.8rem;color:var(--sub);"></div>
    <div class="field"><label>Название</label><input type="text" id="em-title"></div>
    <div class="field-row">
      <div class="field"><label>Начало</label><input type="datetime-local" id="em-start"></div>
      <div class="field"><label>Окончание</label><input type="datetime-local" id="em-end"></div>
    </div>
    <div class="field-row">
      <div class="field" id="em-target-cal-wrap"><label>Календарь Google</label>
        <select id="em-target-cal" onchange="onEmTargetCalChange()"></select>
      </div>
      <div class="field"><label>Категория / Цвет</label>
        <select id="em-col" onchange="syncEmTaskColFromEventCol()">
          <option value="life">Бытовое</option>
          <option value="science">Научное (задачи)</option>
          <option value="youtube">Ютубное</option>
          <option value="cinema">Киношное</option>
          <option value="music">Музыкальное</option>
          <option value="papers">Научное (статьи)</option>
          <option value="shopping">Покупковое</option>
          <option value="wishlist">Вишлистовое</option>
        </select>
      </div>
    </div>
    <div class="field" style="margin-top:-4px;">
      <label style="display:inline-flex;align-items:center;gap:7px;cursor:pointer;color:var(--text);">
        <input type="checkbox" id="em-allday" style="width:auto;"> Весь день
      </label>
    </div>
    <div class="field" id="em-task-box">
      <label class="dp-check" id="em-task-lbl">
        <input type="checkbox" id="em-is-task" onchange="syncEmTaskUi()">
        <svg class="ico" viewBox="0 0 24 24"><polyline points="9 11 12 14 22 4"/><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11"/></svg>
        <span>Это задача (добавить на доску и в Obsidian)</span>
      </label>
      <div class="dp-warn-row" id="em-task-col-row">
        <span>Колонка задачи:</span>
        <select id="em-task-col" style="flex:1;">
          <option value="life">Задачи — Бытовое</option>
          <option value="science">Задачи — Научное</option>
          <option value="youtube">Задачи — Ютубное</option>
          <option value="shopping">Покупки — Покупковое</option>
          <option value="wishlist">Покупки — Вишлистовое</option>
        </select>
      </div>
      <div id="em-linked-queue-note" style="display:none;font-size:0.78rem;color:var(--sub);padding:6px 8px;background:var(--card);border-radius:5px;border:1px solid var(--border);"></div>
    </div>
    <div class="field" id="em-dl-box">
      <label class="dp-check" id="em-dl-lbl">
        <input type="checkbox" id="em-is-dl" onchange="syncEmDlUi()">
        <svg class="ico" viewBox="0 0 24 24"><path d="M4 15s1-1 4-1 5 2 8 2 4-1 4-1V3s-1 1-4 1-5-2-8-2-4 1-4 1z"/><line x1="4" y1="22" x2="4" y2="15"/></svg>
        <span>Жёсткий дедлайн (ежедневный отсчёт в Matrix + напоминание Google)</span>
      </label>
      <div class="dp-warn-row" id="em-warn-row">
        <span>Начинать предупреждать за</span>
        <input type="number" id="em-warn-days" min="1" max="60" value="7">
        <span>дн. до дедлайна</span>
      </div>
    </div>
    <div class="field" id="em-rec-box" style="display:none;padding:9px 10px;background:var(--card);border:1px solid var(--border);border-radius:6px;">
      <div class="field-row" style="margin-bottom:0;">
        <div class="field" style="margin-bottom:0;">
          <label>Повторение (расписание)</label>
          <select id="em-rec-freq" onchange="syncEmRecUi()">
            <option value="none">Не повторять</option>
            <option value="weekly">Еженедельно</option>
            <option value="biweekly">Раз в 2 недели</option>
            <option value="monthly">Ежемесячно</option>
          </select>
        </div>
        <div class="field" id="em-rec-until-wrap" style="margin-bottom:0;display:none;">
          <label>Повторять до (необяз.)</label>
          <input type="date" id="em-rec-until">
        </div>
      </div>
      <div id="em-rec-days-wrap" style="display:none;margin-top:8px;">
        <label style="margin-bottom:3px;">Дни недели:</label>
        <div class="rec-days" id="em-rec-days">
          <button type="button" class="rec-day-btn" data-d="MO" onclick="this.classList.toggle('active')">Пн</button>
          <button type="button" class="rec-day-btn" data-d="TU" onclick="this.classList.toggle('active')">Вт</button>
          <button type="button" class="rec-day-btn" data-d="WE" onclick="this.classList.toggle('active')">Ср</button>
          <button type="button" class="rec-day-btn" data-d="TH" onclick="this.classList.toggle('active')">Чт</button>
          <button type="button" class="rec-day-btn" data-d="FR" onclick="this.classList.toggle('active')">Пт</button>
          <button type="button" class="rec-day-btn" data-d="SA" onclick="this.classList.toggle('active')">Сб</button>
          <button type="button" class="rec-day-btn" data-d="SU" onclick="this.classList.toggle('active')">Вс</button>
        </div>
      </div>
    </div>
    <div id="em-rec-edit-note" style="display:none;margin-bottom:10px;padding:7px 10px;border-radius:5px;background:var(--card);border-left:3px solid var(--accent);font-size:0.8rem;color:var(--muted);">
      ↻ Повторяющееся событие (серия Google Calendar).
    </div>
    <div class="field"><label>Описание</label><textarea id="em-desc" rows="3"></textarea></div>
    <div class="modal-foot" style="flex-wrap:wrap;">
      <div class="del-series-row">
        <button class="btn-red" id="em-del-btn" onclick="deleteEventFromModal('single')">Удалить событие</button>
        <button class="btn-red" id="em-del-from-btn" style="display:none;" onclick="deleteEventFromModal('from_date')" title="Остановить серию с этой даты и далее (прошлые занятия останутся в истории)">Остановить с этой даты</button>
        <button class="btn-ghost" id="em-del-all-btn" style="display:none;color:var(--red);" onclick="deleteEventFromModal('all')" title="Удалить всю серию вместе с историей">Всю серию</button>
      </div>
      <div style="display:flex;gap:8px;">
        <button onclick="closeModal('event-modal-bg')">Закрыть</button>
        <button class="btn-active" id="em-save-btn" onclick="saveEventFromModal()">Сохранить</button>
      </div>
    </div>
  </div>
</div>

<!-- МОБИЛЬНАЯ МОДАЛКА СОБЫТИЙ ДНЯ (при тапе в Месяце на телефоне) -->
<div class="modal-bg" id="mob-day-modal-bg" onclick="if(event.target===this)closeModal('mob-day-modal-bg')">
  <div class="modal">
    <div class="modal-head">
      <span id="mdm-title" style="text-transform:capitalize;">День</span>
      <button class="btn-ghost" onclick="closeModal('mob-day-modal-bg')">
        <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
      </button>
    </div>
    <div id="mdm-body" style="display:flex;flex-direction:column;gap:7px;"></div>
    <div class="modal-foot">
      <button onclick="closeModal('mob-day-modal-bg')">Закрыть</button>
      <button class="btn-active" id="mdm-add-btn">+ Новое событие</button>
    </div>
  </div>
</div>

<div id="cal-hover-card"></div>
<div id="yt-hl-pop" onmouseenter="onYtHlPopEnter()" onmouseleave="scheduleYtHlPopHide()"></div>
<div id="yt-loc-assign-pop"></div>
<div id="yt-loc-tip"></div>
<div id="yt-ctx-menu"></div>
<div id="yt-prod-add-pop"></div>
<div class="toast" id="toast"></div>

<script>
const SVG = {
  check: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="20 6 9 17 4 12"/></svg>',
  clock: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>',
  flag: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M4 15s1-1 4-1 5 2 8 2 4-1 4-1V3s-1 1-4 1-5-2-8-2-4 1-4 1z"/><line x1="4" y1="22" x2="4" y2="15"/></svg>',
  edit: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7"/><path d="M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z"/></svg>',
  cal: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>',
  link: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>',
  user: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>',
  chev: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>',
  grip: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="9" cy="5" r="1"/><circle cx="9" cy="12" r="1"/><circle cx="9" cy="19" r="1"/><circle cx="15" cy="5" r="1"/><circle cx="15" cy="12" r="1"/><circle cx="15" cy="19" r="1"/></svg>',
  tasks: '<svg class="ico" viewBox="0 0 24 24"><polyline points="9 11 12 14 22 4"/><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11"/></svg>',
  queue: '<svg class="ico" viewBox="0 0 24 24"><polygon points="12 2 2 7 12 12 22 7 12 2"/><polyline points="2 17 12 22 22 17"/><polyline points="2 12 12 17 22 12"/></svg>',
  shop: '<svg class="ico" viewBox="0 0 24 24"><path d="M6 2L3 6v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V6l-3-4z"/><line x1="3" y1="6" x2="21" y2="6"/><path d="M16 10a4 4 0 0 1-8 0"/></svg>',
  home: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M3 9l9-7 9 7v11a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/></svg>',
  flask: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M9 3h6"/><path d="M10 3v6l-5 9a2 2 0 0 0 1.7 3h10.6a2 2 0 0 0 1.7-3l-5-9V3"/></svg>',
  play: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polygon points="5 3 19 12 5 21 5 3"/></svg>',
  film: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="2" y="2" width="20" height="20" rx="2"/><line x1="7" y1="2" x2="7" y2="22"/><line x1="17" y1="2" x2="17" y2="22"/><line x1="2" y1="12" x2="22" y2="12"/></svg>',
  music: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M9 18V5l12-2v13"/><circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/></svg>',
  book: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20"/><path d="M6.5 2H20v20H6.5A2.5 2.5 0 0 1 4 19.5v-15A2.5 2.5 0 0 1 6.5 2z"/></svg>',
  gift: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="20 12 20 22 4 22 4 12"/><rect x="2" y="7" width="20" height="5"/><line x1="12" y1="22" x2="12" y2="7"/><path d="M12 7H7.5a2.5 2.5 0 0 1 0-5C11 2 12 7 12 7z"/><path d="M12 7h4.5a2.5 2.5 0 0 0 0-5C13 2 12 7 12 7z"/></svg>',
  search: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="11" cy="11" r="8"/><line x1="21" y1="21" x2="16.65" y2="16.65"/></svg>',
  newspaper: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M4 22h16a2 2 0 0 0 2-2V4a2 2 0 0 0-2-2H8a2 2 0 0 0-2 2v16a2 2 0 0 1-2 2Zm0 0a2 2 0 0 1-2-2v-9c0-1.1.9-2 2-2h2"/><path d="M18 14h-8"/><path d="M15 18h-5"/><path d="M10 6h8v4h-8V6Z"/></svg>',
  sparkles: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M12 3l1.9 5.1L19 10l-5.1 1.9L12 17l-1.9-5.1L5 10l5.1-1.9L12 3z"/></svg>',
  quote: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>',
  star: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polygon points="12 2 15.09 8.26 22 9.27 17 14.14 18.18 21.02 12 17.77 5.82 21.02 7 14.14 2 9.27 8.91 8.26 12 2"/></svg>',
  disc: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/><circle cx="12" cy="12" r="3"/></svg>',
  tag: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z"/><line x1="7" y1="7" x2="7.01" y2="7"/></svg>',
  filePlus: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="12" y1="18" x2="12" y2="12"/><line x1="9" y1="15" x2="15" y2="15"/></svg>',
  fileCheck: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><path d="M9 15l2 2 4-4"/></svg>',
  upload: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="17 8 12 3 7 8"/><line x1="12" y1="3" x2="12" y2="15"/></svg>',
  hourglass: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M5 22h14"/><path d="M5 2h14"/><path d="M17 22v-4.172a2 2 0 0 0-.586-1.414L12 12l-4.414 4.414A2 2 0 0 0 7 17.828V22"/><path d="M7 2v4.172a2 2 0 0 0 .586 1.414L12 12l4.414-4.414A2 2 0 0 0 17 6.172V2"/></svg>',
  gear: '<svg class="ico ico-sm" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>',
  pause: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="6" y="4" width="4" height="16"/><rect x="14" y="4" width="4" height="16"/></svg>',
  rss: '<svg class="ico ico-sm" viewBox="0 0 24 24"><path d="M4 11a9 9 0 0 1 9 9"/><path d="M4 4a16 16 0 0 1 16 16"/><circle cx="5" cy="19" r="1"/></svg>',
  code: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="16 18 22 12 16 6"/><polyline points="8 6 2 12 8 18"/></svg>',
  copy: '<svg class="ico ico-sm" viewBox="0 0 24 24"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',
  bar: '<svg class="ico ico-sm" viewBox="0 0 24 24"><line x1="18" y1="20" x2="18" y2="10"/><line x1="12" y1="20" x2="12" y2="4"/><line x1="6" y1="20" x2="6" y2="14"/></svg>',
  refresh: '<svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="23 4 23 10 17 10"/><polyline points="1 20 1 14 7 14"/><path d="M3.51 9a9 9 0 0 1 14.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0 0 20.49 15"/></svg>',
};

const COL_META = {
  life:     { label: 'Бытовое',     block: 'tasks',    color: 'var(--blue)',   bg: 'color-mix(in srgb, var(--blue) 22%, transparent)',   icon: SVG.home },
  science:  { label: 'Научное',     block: 'tasks',    color: 'var(--purple)', bg: 'color-mix(in srgb, var(--purple) 24%, transparent)', icon: SVG.flask },
  youtube:  { label: 'Ютубное',     block: 'tasks',    color: 'var(--red)',    bg: 'color-mix(in srgb, var(--red) 22%, transparent)',    icon: SVG.play },
  cinema:   { label: 'Киношное',    block: 'queue',    color: 'var(--amber)',  bg: 'color-mix(in srgb, var(--amber) 22%, transparent)',  icon: SVG.film },
  music:    { label: 'Музыкальное', block: 'queue',    color: 'var(--green)',  bg: 'color-mix(in srgb, var(--green) 24%, transparent)',  icon: SVG.music },
  papers:   { label: 'Статьи',      block: 'queue',    color: 'var(--purple)', bg: 'color-mix(in srgb, var(--purple) 24%, transparent)', icon: SVG.book },
  shopping: { label: 'Покупковое',  block: 'shopping', color: 'var(--accent)', bg: 'color-mix(in srgb, var(--accent) 22%, transparent)', icon: SVG.shop },
  wishlist: { label: 'Вишлистовое', block: 'shopping', color: 'var(--aqua)',   bg: 'color-mix(in srgb, var(--aqua) 22%, transparent)',   icon: SVG.gift },
  external_google: { label: 'Google (чтение)', block: 'ext', color: 'var(--sub)',  bg: 'color-mix(in srgb, var(--sub) 18%, transparent)',  icon: SVG.cal },
  external_apple:  { label: 'Apple ICS',       block: 'ext', color: 'var(--blue)', bg: 'color-mix(in srgb, var(--blue) 20%, transparent)', icon: SVG.cal },
};

const BLOCKS = [
  { key: 'tasks',    label: 'Задачи',  icon: SVG.tasks, grid: 'cols-3', cols: ['life', 'science', 'youtube'] },
  { key: 'queue',    label: 'Очередь', icon: SVG.queue, grid: 'cols-3', cols: ['cinema', 'music', 'papers'] },
  { key: 'shopping', label: 'Покупки', icon: SVG.shop,  grid: 'cols-2', cols: ['shopping', 'wishlist'] },
];

let BOARD = { tasks: [], papers: [], movies: [], music: [], schedules: [], deadlines: [], settings: null, gcal_colors: {} };
let CUR_VIEW = localStorage.getItem('plan_view') || 'home';
let HIDDEN_BLOCKS = JSON.parse(localStorage.getItem('plan_hidden_blocks') || '{}');
let COLLAPSED_BLOCKS = JSON.parse(localStorage.getItem('plan_collapsed_blocks') || '{}');
let DONE_OPEN = {};
let EXPANDED_CARDS = new Set();
let WISHLIST_PERSON = '';

let ACTIVE_FOLDER = null;   // 'tasks' | 'queue' | 'shopping' | null
let DRAWER_COL = 'all';     // 'all' or specific col key
let FC_INSTANCE = null;
let FC_DRAGGABLE = null;
let LAST_DROPPED_EV = null;
let DRAFT_ICS = [];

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
  const p = P[t] || P['miasma'];
  const inner = `<rect x="14" y="17" width="36" height="33" rx="6" fill="none" stroke="${p.fg}" stroke-width="3.6"/><path d="M14 27h36" stroke="${p.acc}" stroke-width="4.2"/><path d="M23 12v9M41 12v9" stroke="${p.acc}" stroke-width="4" stroke-linecap="round"/><circle cx="25" cy="36" r="2.8" fill="${p.fg}"/><circle cx="35" cy="36" r="2.8" fill="${p.fg}"/><circle cx="35" cy="43" r="2.8" fill="${p.acc}"/>`;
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
setTheme(localStorage.getItem('papers_theme') || 'miasma');

function esc(s) { return (s == null ? '' : String(s)).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;'); }
function jsArg(v) { return esc(JSON.stringify(v == null ? '' : v)); }
function stripEmoji(s) { return String(s || '').replace(/[\u{1F000}-\u{1FAFF}\u231A-\u231B\u23E9-\u23FA\u2600-\u27BF\u2B50\u2B55\uFE0F]/gu, '').replace(/[ \t]{2,}/g, ' ').trim(); }

function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.classList.add('show');
  clearTimeout(el._tm);
  el._tm = setTimeout(() => el.classList.remove('show'), 2600);
}

function fmtShortSched(iso, allDay) {
  if (!iso) return '';
  const d = new Date(iso.length === 10 ? iso + 'T00:00:00' : iso);
  if (isNaN(d)) return iso.slice(0, 10);
  const wds = ['Вс','Пн','Вт','Ср','Чт','Пт','Сб'];
  const dayStr = `${wds[d.getDay()]} ${String(d.getDate()).padStart(2,'0')}.${String(d.getMonth()+1).padStart(2,'0')}`;
  if (allDay || iso.length === 10) return dayStr;
  return `${dayStr} ${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
}

function daysLabel(n) {
  if (n < 0) return `просрочено ${Math.abs(n)} дн.`;
  if (n === 0) return 'сегодня';
  if (n === 1) return 'завтра';
  if (n <= 4) return `через ${n} дн.`;
  return `через ${n} дн.`;
}

function toLocalInputVal(iso) {
  if (!iso) return '';
  const d = new Date(iso.length === 10 ? iso + 'T09:00:00' : iso);
  if (isNaN(d)) return '';
  const p = n => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth()+1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`;
}

function localInputToIso(val) {
  if (!val) return '';
  const d = new Date(val);
  const offMin = -d.getTimezoneOffset();
  const sign = offMin >= 0 ? '+' : '-';
  const p = n => String(Math.floor(Math.abs(n))).padStart(2, '0');
  const offStr = `${sign}${p(offMin/60)}:${p(offMin%60)}`;
  return `${d.getFullYear()}-${p(d.getMonth()+1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}:00${offStr}`;
}

function minsToFcDuration(m) {
  const hrs = Math.floor(m / 60);
  const mins = m % 60;
  return `${String(hrs).padStart(2,'0')}:${String(mins).padStart(2,'0')}:00`;
}

function fmtDurBadge(m) {
  const mins = Math.max(1, Math.round(Number(m) || 0));
  const h = Math.floor(mins / 60);
  const r = mins % 60;
  if (!h) return r + 'м';
  if (!r) return h + 'ч';
  return `${h}ч ${r}м`;
}

async function editQueueDuration(itemType, itemId, curMins) {
  if (itemType === 'task') { openTaskModal(Number(itemId)); return; }
  const val = prompt('Длительность в минутах (например, 48, 125, 180):', String(curMins || 90));
  if (val === null) return;
  const n = Math.round(Number(String(val).replace(',', '.')));
  if (!n || n < 10 || n > 480) return alert('Укажите число минут от 10 до 480');
  const r = await fetch('/api/queue/duration', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ item_type: itemType, item_id: itemId, minutes: n }),
  });
  if (!r.ok) return showToast('Ошибка сохранения длительности');
  showToast('Длительность обновлена: ' + fmtDurBadge(n));
  await loadBoard(true);
}

function getSchedulesFor(itemType, itemId) {
  return (BOARD.schedules || []).filter(s => s.item_type === itemType && String(s.item_id) === String(itemId));
}

let _LAST_BOARD_ETAG = '';
async function loadBoard(forceRender = true) {
  const hdrs = (!forceRender && _LAST_BOARD_ETAG) ? {'If-None-Match': _LAST_BOARD_ETAG} : {};
  const r = await fetch('/api/board', { headers: hdrs });
  if (r.status === 304) return;
  const newEtag = r.headers.get('etag') || '';
  if (!forceRender && newEtag && newEtag === _LAST_BOARD_ETAG) return;
  _LAST_BOARD_ETAG = newEtag;
  BOARD = await r.json();
  syncCalDoneIdsFromBoard();
  if (BOARD.settings) applyCalendarDisplayPrefs(BOARD.settings);
  renderBoard();
  if (ACTIVE_FOLDER) renderDrawer();
  if (CUR_VIEW === 'calendar') renderCalBottomStrip();
}

let _VIEW_TRANS_LOCK = 0;
let CUR_SET_TAB = localStorage.getItem('plan_set_tab') || 'general';

function switchView(v, histMode = 'push', immediate = false) {
  if (!['home', 'board', 'calendar', 'youtube', 'settings'].includes(v)) v = 'home';
  CUR_VIEW = v;
  if (v !== 'settings') localStorage.setItem('plan_view', v);
  if (histMode === 'replace') history.replaceState({ view: v }, '', '#' + v);
  else if (histMode === 'push' && window.location.hash !== '#' + v) history.pushState({ view: v }, '', '#' + v);

  ['home', 'board', 'calendar', 'youtube', 'settings'].forEach(k => {
    const nb = document.getElementById('nav-' + k);
    if (nb) nb.classList.toggle('btn-active', k === v);
  });

  const panes = {
    home: document.getElementById('view-home'),
    board: document.getElementById('view-board'),
    calendar: document.getElementById('view-calendar'),
    youtube: document.getElementById('view-youtube'),
    settings: document.getElementById('view-settings'),
  };
  const showEl = panes[v];
  const activeOther = Object.entries(panes).find(([k, el]) => k !== v && el && el.classList.contains('active'))?.[1] || null;

  const applyPane = () => {
    Object.entries(panes).forEach(([k, el]) => {
      if (k !== v && el) el.classList.remove('active', 'fading-out', 'fading-in');
    });
    showEl.classList.add('active');
    if (v === 'home') {
      ensureHomeClockTicks();
      updateHomeClock();
      loadHome(false);
    } else if (v === 'calendar') {
      initCalendarIfNeeded();
      requestAnimationFrame(() => {
        if (FC_INSTANCE) {
          FC_INSTANCE.updateSize();
          layoutActiveStripIfNeeded(_STRIP_COL_W === 0);
        }
      });
    } else if (v === 'youtube') {
      loadYoutubeStudio(false);
    } else if (v === 'settings') {
      setSettingsTab(CUR_SET_TAB);
    }
    if (typeof syncCalSwipeLock === 'function') syncCalSwipeLock();
  };

  if (immediate || !activeOther) {
    if (!immediate) showEl.classList.add('fading-in');
    applyPane();
    if (!immediate) {
      requestAnimationFrame(() => requestAnimationFrame(() => showEl.classList.remove('fading-in')));
    }
    return;
  }

  const myLock = ++_VIEW_TRANS_LOCK;
  activeOther.classList.add('fading-out');
  setTimeout(() => {
    if (myLock !== _VIEW_TRANS_LOCK) return;
    showEl.classList.add('fading-in');
    applyPane();
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        if (myLock === _VIEW_TRANS_LOCK) showEl.classList.remove('fading-in');
      });
    });
  }, 150);
}

function toggleBlockHidden(bKey) {
  HIDDEN_BLOCKS[bKey] = !HIDDEN_BLOCKS[bKey];
  localStorage.setItem('plan_hidden_blocks', JSON.stringify(HIDDEN_BLOCKS));
  renderBoard();
}

function toggleBlockCollapse(bKey) {
  COLLAPSED_BLOCKS[bKey] = !COLLAPSED_BLOCKS[bKey];
  localStorage.setItem('plan_collapsed_blocks', JSON.stringify(COLLAPSED_BLOCKS));
  renderBoard();
}

function schedBadgesHtml(itemType, itemId) {
  const list = getSchedulesFor(itemType, itemId);
  if (!list.length) return '';
  return list.slice(0, 2).map(sc => {
    const cls = sc.is_deadline ? 'badge badge-dl' : 'badge badge-sched';
    const ico = sc.is_deadline ? SVG.flag : SVG.clock;
    const dlTxt = sc.is_deadline ? 'Дедлайн · ' : '';
    return `<span class="${cls}" title="Открыть в календаре" onclick="event.stopPropagation();switchView('calendar')">${ico} ${dlTxt}${esc(fmtShortSched(sc.start_iso, !!sc.all_day))}</span>`;
  }).join('');
}

function renderBoard() {
  const q = (document.getElementById('board-search').value || '').trim().toLowerCase();
  const matchQ = (str) => !q || (str || '').toLowerCase().includes(q);

  const activeTasks = BOARD.tasks.filter(t => t.status === 'todo');
  const cntTasks = activeTasks.filter(t => ['life','science','youtube'].includes(t.column_key)).length;
  const cntQueue = BOARD.movies.length + BOARD.music.length + BOARD.papers.length;
  const cntShop = activeTasks.filter(t => ['shopping','wishlist'].includes(t.column_key)).length;

  document.getElementById('blk-cnt-tasks').textContent = cntTasks;
  document.getElementById('blk-cnt-queue').textContent = cntQueue;
  document.getElementById('blk-cnt-shopping').textContent = cntShop;
  document.getElementById('fcnt-tasks').textContent = cntTasks;
  document.getElementById('fcnt-queue').textContent = cntQueue;
  document.getElementById('fcnt-shopping').textContent = cntShop;

  ['tasks','queue','shopping'].forEach(k => {
    document.getElementById('blk-btn-' + k).classList.toggle('btn-active', !HIDDEN_BLOCKS[k]);
  });

  // Deadlines strip & header counter
  const dls = (BOARD.deadlines || []).filter(d => d.days_left <= d.warn_days);
  const dlBtn = document.getElementById('head-dl-btn');
  dlBtn.style.display = dls.length ? 'inline-flex' : 'none';
  document.getElementById('head-dl-cnt').textContent = dls.length;

  const strip = document.getElementById('deadlines-strip');
  strip.classList.toggle('show', dls.length > 0);
  document.getElementById('deadlines-list').innerHTML = dls.map(d => `
    <span class="dl-chip ${d.days_left <= 1 ? 'dl-urgent' : ''}" onclick="switchView('calendar')">
      ${SVG.flag}
      <strong>${esc(daysLabel(d.days_left))}</strong>
      <span>${esc(d.title)}</span>
      <span style="color:var(--sub);">(${esc(d.date)} ${esc(d.time)})</span>
    </span>
  `).join('');

  const root = document.getElementById('board-root');
  const savedColScroll = {};
  root.querySelectorAll('.col-list[data-col-list]').forEach(el => {
    if (el.scrollTop > 0) savedColScroll[el.dataset.colList] = el.scrollTop;
  });
  const savedWinY = window.scrollY;
  root.innerHTML = BLOCKS.filter(b => !HIDDEN_BLOCKS[b.key]).map(b => {
    const isCol = !!COLLAPSED_BLOCKS[b.key];
    const totalCnt = b.key === 'tasks' ? cntTasks : (b.key === 'queue' ? cntQueue : cntShop);
    return `
      <div class="cat-block ${isCol ? 'collapsed' : ''}">
        <div class="cat-head" onclick="toggleBlockCollapse('${b.key}')">
          <span class="cat-title">${b.icon} ${esc(b.label)} <span class="cnt">${totalCnt}</span></span>
          <span style="color:var(--sub);display:inline-flex;align-items:center;gap:4px;font-size:0.8rem;">
            ${isCol ? 'Развернуть' : 'Свернуть'} ${SVG.chev}
          </span>
        </div>
        <div class="cat-body">
          <div class="${b.grid}">
            ${b.cols.map(colKey => renderColumn(colKey, matchQ)).join('')}
          </div>
        </div>
      </div>
    `;
  }).join('');
  const restoreBoardScroll = () => {
    root.querySelectorAll('.col-list[data-col-list]').forEach(el => {
      const top = savedColScroll[el.dataset.colList];
      if (top) el.scrollTop = top;
    });
    if (CUR_VIEW === 'board' && savedWinY > 0 && Math.abs(window.scrollY - savedWinY) > 2) {
      window.scrollTo(0, savedWinY);
    }
  };
  restoreBoardScroll();
}

function renderColumn(colKey, matchQ) {
  const cm = COL_META[colKey];
  const isPersonal = ['life','science','youtube','shopping','wishlist'].includes(colKey);

  if (isPersonal) {
    let items = BOARD.tasks.filter(t => t.column_key === colKey && matchQ(`${t.title} ${t.notes} ${t.person}`));
    const todo = items.filter(t => t.status === 'todo');
    const done = items.filter(t => t.status === 'done');

    let personBar = '';
    if (colKey === 'wishlist') {
      const people = [...new Set(BOARD.tasks.filter(t => t.column_key === 'wishlist' && t.person).map(t => t.person))].sort();
      if (people.length) {
        personBar = `<div class="person-filter">
          <span class="pill ${!WISHLIST_PERSON ? 'active' : ''}" onclick="WISHLIST_PERSON='';renderBoard()">Все</span>
          ${people.map(p => `<span class="pill ${WISHLIST_PERSON === p ? 'active' : ''}" data-p="${esc(p)}" onclick="WISHLIST_PERSON=this.getAttribute('data-p');renderBoard()">${esc(p)}</span>`).join('')}
        </div>`;
      }
      if (WISHLIST_PERSON) {
        items = items.filter(t => t.person === WISHLIST_PERSON);
      }
    }
    const visTodo = (colKey === 'wishlist' && WISHLIST_PERSON) ? todo.filter(t => t.person === WISHLIST_PERSON) : todo;
    const visDone = (colKey === 'wishlist' && WISHLIST_PERSON) ? done.filter(t => t.person === WISHLIST_PERSON) : done;

    const addBox = colKey === 'wishlist' ? `
      <div class="col-add">
        <div class="col-add-row">
          <div class="combo-wrap" style="max-width:128px;flex:1;">
            <input type="text" id="add-p-${colKey}" autocomplete="off" placeholder="Для кого"
                   onfocus="openPersonCombo('add-p-${colKey}')"
                   onclick="openPersonCombo('add-p-${colKey}')"
                   oninput="renderPersonCombo('add-p-${colKey}')"
                   onblur="setTimeout(()=>closePersonCombo('add-p-${colKey}'), 130)">
            <svg class="combo-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>
            <div class="combo-menu" id="menu-add-p-${colKey}"></div>
          </div>
          <input type="text" id="add-t-${colKey}" placeholder="Что хочет..." onkeydown="if(event.key==='Enter')quickAddTask('${colKey}')">
          <button onclick="quickAddTask('${colKey}')">+</button>
        </div>
        <div class="col-add-row">
          <input type="text" id="add-l-${colKey}" placeholder="Ссылка (необяз.)">
        </div>
      </div>` : `
      <div class="col-add">
        <div class="col-add-row">
          <input type="text" id="add-t-${colKey}" placeholder="Добавить..." onkeydown="if(event.key==='Enter')quickAddTask('${colKey}')">
          <select id="add-pr-${colKey}" title="Приоритет">
            <option value="2" selected>Ср</option>
            <option value="3">Выс</option>
            <option value="1">Низ</option>
          </select>
          <select id="add-est-${colKey}" title="Длительность">
            <option value="30">30м</option>
            <option value="60" selected>1ч</option>
            <option value="90">1.5ч</option>
            <option value="120">2ч</option>
          </select>
          <button onclick="quickAddTask('${colKey}')">+</button>
        </div>
      </div>`;

    return `
      <div class="col-box" style="--col-color:${cm.color}"
           ondragover="event.preventDefault();this.classList.add('drag-over')"
           ondragleave="this.classList.remove('drag-over')"
           ondrop="onBoardColDrop(event, '${colKey}', this)">
        <div class="col-head">
          <span class="col-name">${cm.icon} ${esc(cm.label)}</span>
          <span class="cnt">${visTodo.length}</span>
        </div>
        ${addBox}
        ${personBar}
        <div class="col-list" data-col-list="${colKey}">
          ${visTodo.map(t => renderPersonalCard(t, cm.color)).join('') || '<div style="font-size:0.78rem;color:var(--sub);padding:6px;">Пусто</div>'}
        </div>
        ${visDone.length ? `
          <div class="done-toggle" onclick="DONE_OPEN['${colKey}']=!DONE_OPEN['${colKey}'];renderBoard()">
            ${SVG.chev} Выполнено (${visDone.length})
          </div>
          <div class="done-wrap ${DONE_OPEN[colKey] ? 'open' : ''}">
            ${visDone.slice(0, 12).map(t => renderPersonalCard(t, cm.color)).join('')}
          </div>
        ` : ''}
      </div>
    `;
  }

  // Queue columns: cinema, music, papers
  if (colKey === 'cinema' || colKey === 'music') {
    const src = colKey === 'cinema' ? BOARD.movies : BOARD.music;
    const list = src.filter(it => matchQ(`${it.title} ${it.orig_title} ${it.creator} ${it.source_badge}`));
    return `
      <div class="col-box" style="--col-color:${cm.color}">
        <div class="col-head">
          <span class="col-name">${cm.icon} ${esc(cm.label)}</span>
          <div style="display:flex;align-items:center;gap:6px;">
            <a href="https://culture.example.com" target="_blank" style="color:var(--sub);" title="Открыть culture.example.com">${SVG.link}</a>
            <span class="cnt">${list.length}</span>
          </div>
        </div>
        <div class="col-list" data-col-list="${colKey}">
          ${list.map(it => renderCultureCard(it, colKey, cm.color)).join('') || '<div style="font-size:0.78rem;color:var(--sub);padding:6px;">Очередь пуста</div>'}
        </div>
      </div>
    `;
  }

  // papers
  const plist = BOARD.papers.filter(p => matchQ(`${p.title} ${p.authors} ${p.topic_tags}`));
  return `
    <div class="col-box" style="--col-color:${cm.color}">
      <div class="col-head">
        <span class="col-name">${cm.icon} ${esc(cm.label)}</span>
        <div style="display:flex;align-items:center;gap:6px;">
          <a href="https://articles.example.com" target="_blank" style="color:var(--sub);" title="Открыть articles.example.com">${SVG.link}</a>
          <span class="cnt">${plist.length}</span>
        </div>
      </div>
      <div class="col-list" data-col-list="papers">
        ${plist.map(p => renderPaperCard(p, cm.color)).join('') || '<div style="font-size:0.78rem;color:var(--sub);padding:6px;">Очередь пуста</div>'}
      </div>
    </div>
  `;
}

function renderPersonalCard(t, color) {
  const isDone = t.status === 'done';
  const prioLbl = t.priority === 3 ? 'Высокий' : (t.priority === 1 ? 'Низкий' : '');
  const schedHtml = schedBadgesHtml('task', t.id);
  const estStr = t.est_minutes ? `${t.est_minutes >= 60 ? (t.est_minutes/60).toFixed(t.est_minutes%60?1:0) + 'ч' : t.est_minutes + 'м'}` : '';
  return `
    <div class="t-card ${isDone ? 'is-done' : ''}" style="--col-color:${color}" draggable="true"
         ondragstart="event.dataTransfer.setData('text/plain', String(${t.id}))">
      <div class="t-top">
        <button class="chk-btn ${isDone ? 'checked' : ''}" onclick="toggleTaskDone(${t.id}, '${isDone ? 'todo' : 'done'}')">${SVG.check}</button>
        <div class="t-body">
          <div class="t-title" onclick="openTaskModal(${t.id})">${esc(t.title)}</div>
          ${t.notes ? `<div class="t-sub">${esc(t.notes.slice(0, 90))}${t.notes.length > 90 ? '...' : ''}</div>` : ''}
          <div class="t-meta">
            ${t.person ? `<span class="badge badge-person">${SVG.user} ${esc(t.person)}</span>` : ''}
            ${prioLbl ? `<span class="badge badge-prio-${t.priority}">${prioLbl}</span>` : ''}
            ${estStr && !isDone ? `<span class="badge">${estStr}</span>` : ''}
            ${t.link ? `<a class="badge" href="${esc(t.link)}" target="_blank" onclick="event.stopPropagation()" style="text-decoration:none;">${SVG.link} Ссылка</a>` : ''}
            ${schedHtml}
          </div>
        </div>
        <div class="t-actions">
          <button class="btn-ghost" title="Редактировать" onclick="openTaskModal(${t.id})">${SVG.edit}</button>
        </div>
      </div>
    </div>
  `;
}

function paperSourceIconHtml(p) {
  const st = (p.source_tag || '').toLowerCase();
  const b = (p.badge_text || '').trim();
  const why = (p.why_ru || '').toLowerCase();
  let ico = SVG.newspaper;
  let tip = 'Из дайджеста';

  if (b.toLowerCase().includes('matrix') || why.includes('matrix')) {
    ico = SVG.sparkles;
    tip = 'Скинута Дайане (через Matrix)';
  } else if (st === 'manual') {
    ico = SVG.upload;
    tip = b || 'Добавлено вручную (articles.example.com)';
  } else if (st === 'author') {
    ico = SVG.user;
    tip = b || 'Любимый автор';
  } else if (st === 'citation') {
    ico = SVG.quote;
    tip = b || 'Цитирует вашу работу';
  } else {
    ico = SVG.newspaper;
    tip = b ? `Из дайджеста (${b})` : 'Из научного дайджеста';
  }
  return `<span class="src-ico" title="${esc(tip)}">${ico}</span>`;
}

function sourceBadgeIconHtml(badge) {
  const b = (badge || '').trim();
  if (!b) return '';
  const low = b.toLowerCase();
  let ico = SVG.tag;
  if (low.includes('дайджест')) ico = SVG.newspaper;
  else if (low.includes('дайан') || low.includes('matrix')) ico = SVG.sparkles;
  else if (low.includes('совет')) ico = SVG.quote;
  else if (low.includes('оценк') || low.includes('ии')) ico = SVG.star;
  else if (low.includes('дискограф')) ico = SVG.disc;
  return `<span class="src-ico" title="${esc(b)}">${ico}</span>`;
}

function renderCultureCard(it, colKey, color) {
  const isOpen = EXPANDED_CARDS.has('c:' + it.id);
  const schedHtml = schedBadgesHtml('culture', it.id);
  const isClarifying = !!it.clarify_requested;
  const clarifyTitle = isClarifying ? 'Уточнить (в очереди у агента)' : 'Уточнить';
  const clarifyIco = isClarifying ? SVG.hourglass : SVG.search;
  let rateBtns = '';
  for (let s = 1; s <= 10; s++) {
    rateBtns += `<button data-id="${esc(it.id)}" onclick="rateCulture(this.dataset.id, ${s}, event)">${s}</button>`;
  }
  const subParts = [it.creator, it.year].filter(v => v && v.toLowerCase() !== 'неизвестен');
  return `
    <div class="t-card ${isOpen ? 'open' : ''}" style="--col-color:${color}">
      <div class="t-top">
        <div class="t-body" data-ek="c:${esc(it.id)}" onclick="toggleExpandCard(this.dataset.ek)">
          <div class="t-title">${esc(it.title)}${it.orig_title && it.orig_title.toLowerCase() !== (it.title||'').toLowerCase() ? ` <span style="font-weight:400;font-size:0.78rem;color:var(--sub);">/ ${esc(it.orig_title)}</span>` : ''}</div>
          ${subParts.length ? `<div class="t-sub">${esc(subParts.join(' · '))}</div>` : ''}
          <div class="t-meta">
            ${sourceBadgeIconHtml(it.source_badge)}
            ${it.duration_minutes ? `<span class="badge" style="cursor:pointer;" title="Длительность (клик — изменить)" data-id="${esc(it.id)}" onclick="event.stopPropagation();editQueueDuration('culture', this.dataset.id, ${it.duration_minutes})">${fmtDurBadge(it.duration_minutes)}</span>` : ''}
            ${it.kp_rating ? `<span class="badge">КП ${esc(it.kp_rating)}</span>` : ''}
            ${it.imdb_rating ? `<span class="badge">IMDb ${esc(it.imdb_rating)}</span>` : ''}
            ${colKey === 'music' && it.spotify_url ? `<a class="badge" href="${esc(it.spotify_url)}" target="_blank" onclick="event.stopPropagation()" style="text-decoration:none;">${SVG.link} Spotify</a>` : ''}
            ${schedHtml}
          </div>
        </div>
        <div class="t-actions">
          <button class="ico-btn ${isClarifying ? 'pending' : ''}" title="${clarifyTitle}" data-id="${esc(it.id)}" onclick="clarifyCulture(this.dataset.id, event)">${clarifyIco}</button>
        </div>
      </div>
      <div class="t-expand">
        ${esc((it.summary_ru || 'Описание загружается...').slice(0, 420))}
        <div class="rate-row">
          <span style="font-size:0.74rem;color:var(--sub);margin-right:3px;">Оценить (в «Оценено»):</span>
          ${rateBtns}
        </div>
      </div>
    </div>
  `;
}

function renderPaperCard(p, color) {
  const isOpen = EXPANDED_CARDS.has('p:' + p.id);
  const schedHtml = schedBadgesHtml('paper', p.id);
  const prioLbl = p.priority === 3 ? 'Высокий' : (p.priority === 1 ? 'Низкий' : 'Средний');
  const ddState = p.deep_dive_state || 'none';

  let ddControlHtml = '';
  if (ddState === 'ready') {
    ddControlHtml = `<span class="ico-stat ready" title="Подробный разбор PDF готов">${SVG.fileCheck}</span>`;
  } else if (ddState === 'queued') {
    ddControlHtml = `<span class="ico-stat queued" title="Разбор PDF в очереди у флагмана">${SVG.hourglass}</span>`;
  } else {
    ddControlHtml = `<button class="ico-btn" title="Добавить в очередь на подробный разбор PDF" data-id="${esc(p.id)}" onclick="queuePaperDeepDive(this.dataset.id, event)">${SVG.filePlus}</button>`;
  }

  return `
    <div class="t-card ${isOpen ? 'open' : ''}" style="--col-color:${color}">
      <div class="t-top">
        <button class="chk-btn" title="Отметить прочитанной (в Базу ИИ)" data-id="${esc(p.id)}" onclick="markPaperRead(this.dataset.id)">${SVG.check}</button>
        <div class="t-body" data-ek="p:${esc(p.id)}" onclick="toggleExpandCard(this.dataset.ek)">
          <div class="t-title">${esc(p.title)}</div>
          <div class="t-sub">${esc((p.authors || '').slice(0, 75))}</div>
          <div class="t-meta">
            ${paperSourceIconHtml(p)}
            <span class="badge badge-prio-${p.priority || 2}">${prioLbl}</span>
            ${(p.est_minutes || p.page_count) ? `<span class="badge" style="cursor:pointer;" title="Оценка вдумчивого чтения (клик — изменить)" data-id="${esc(p.id)}" onclick="event.stopPropagation();editQueueDuration('paper', this.dataset.id, ${p.est_minutes || 90})">${p.est_minutes ? fmtDurBadge(p.est_minutes) : ''}${p.page_count ? (p.est_minutes ? ' · ' : '') + p.page_count + ' стр.' : ''}</span>` : ''}
            ${p.link ? `<a class="badge" href="${esc(p.link)}" target="_blank" onclick="event.stopPropagation()" style="text-decoration:none;">${SVG.link} arXiv</a>` : ''}
            ${schedHtml}
          </div>
        </div>
        <div class="t-actions">${ddControlHtml}</div>
      </div>
      <div class="t-expand">
        ${esc((p.summary_ru || 'Подробное саммари на articles.example.com').replace(/[#*`]/g, '').slice(0, 460))}
        ${ddState === 'ready' ? `<div style="margin-top:8px;"><a class="btn" href="https://articles.example.com" target="_blank" onclick="event.stopPropagation()">${SVG.fileCheck} Открыть полный разбор PDF на articles.example.com</a></div>` : ''}
      </div>
    </div>
  `;
}

function toggleExpandCard(k) {
  if (EXPANDED_CARDS.has(k)) EXPANDED_CARDS.delete(k); else EXPANDED_CARDS.add(k);
  renderBoard();
}

function getKnownWishlistPeople() {
  const counts = {};
  (BOARD.tasks || []).forEach(t => {
    const p = (t.person || '').trim();
    if (p) counts[p] = (counts[p] || 0) + 1;
  });
  return Object.entries(counts)
    .sort((a, b) => (b[1] - a[1]) || a[0].localeCompare(b[0], 'ru'))
    .map(([name, cnt]) => ({ name, cnt }));
}

function openPersonCombo(inputId) {
  renderPersonCombo(inputId);
  const menu = document.getElementById('menu-' + inputId);
  if (menu) menu.classList.add('show');
}

function closePersonCombo(inputId) {
  const menu = document.getElementById('menu-' + inputId);
  if (menu) menu.classList.remove('show');
}

function selectPersonComboEl(inputId, val) {
  const inp = document.getElementById(inputId);
  if (inp) inp.value = val;
  closePersonCombo(inputId);
}

function renderPersonCombo(inputId) {
  const inp = document.getElementById(inputId);
  const menu = document.getElementById('menu-' + inputId);
  if (!inp || !menu) return;
  const q = (inp.value || '').trim().toLowerCase();
  const people = getKnownWishlistPeople();
  const filtered = q ? people.filter(p => p.name.toLowerCase().includes(q)) : people;
  let html = filtered.map(p =>
    `<div class="combo-opt" data-val="${esc(p.name)}" onmousedown="event.preventDefault();selectPersonComboEl('${inputId}', this.getAttribute('data-val'))">
      <span>${esc(p.name)}</span>
      <span class="co-cnt">${p.cnt}</span>
    </div>`
  ).join('');
  const exact = people.some(p => p.name.toLowerCase() === q);
  if (q && !exact) {
    const rawVal = inp.value.trim();
    html += `<div class="combo-opt" data-val="${esc(rawVal)}" onmousedown="event.preventDefault();selectPersonComboEl('${inputId}', this.getAttribute('data-val'))">
      <span>+ Использовать «${esc(rawVal)}»</span>
    </div>`;
  }
  if (!html) {
    html = `<div style="padding:7px 9px;font-size:0.78rem;color:var(--sub);">Введите новое имя — оно запомнится</div>`;
  }
  menu.innerHTML = html;
}

async function quickAddTask(colKey) {
  const tEl = document.getElementById('add-t-' + colKey);
  const title = (tEl?.value || '').trim();
  if (!title) {
    const prePrio = document.getElementById('add-pr-' + colKey)?.value || '2';
    const preEst = document.getElementById('add-est-' + colKey)?.value || '60';
    const prePers = document.getElementById('add-p-' + colKey)?.value?.trim() || '';
    const preLink = document.getElementById('add-l-' + colKey)?.value?.trim() || '';
    openNewTaskModal(colKey, { priority: prePrio, est_minutes: preEst, person: prePers, link: preLink });
    return;
  }
  const payload = { title, column_key: colKey };
  if (colKey === 'wishlist') {
    payload.person = (document.getElementById('add-p-' + colKey)?.value || '').trim();
    payload.link = (document.getElementById('add-l-' + colKey)?.value || '').trim();
  } else {
    payload.priority = Number(document.getElementById('add-pr-' + colKey)?.value || 2);
    payload.est_minutes = Number(document.getElementById('add-est-' + colKey)?.value || 60);
  }
  const r = await fetch('/api/tasks', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  if (!r.ok) {
    const e = await r.json().catch(() => ({}));
    return alert(e.detail || 'Не удалось добавить задачу');
  }
  tEl.value = '';
  if (colKey === 'wishlist') {
    if (document.getElementById('add-p-' + colKey)) document.getElementById('add-p-' + colKey).value = '';
    if (document.getElementById('add-l-' + colKey)) document.getElementById('add-l-' + colKey).value = '';
  }
  showToast('Задача добавлена');
  await loadBoard(true);
  if (CUR_VIEW === 'home') await loadHome(true);
}

async function toggleTaskDone(id, status) {
  await fetch('/api/tasks/' + id, { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ status }) });
  await loadBoard();
}

async function onBoardColDrop(ev, targetCol, el) {
  ev.preventDefault();
  el.classList.remove('drag-over');
  const tid = Number(ev.dataTransfer.getData('text/plain'));
  if (!tid) return;
  await fetch('/api/tasks/' + tid, { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ column_key: targetCol }) });
  showToast('Перенесено в «' + COL_META[targetCol].label + '»');
  await loadBoard();
}

async function clarifyCulture(cid, ev) {
  ev.stopPropagation();
  const r = await fetch('/api/culture/' + encodeURIComponent(cid) + '/clarify', { method: 'POST' });
  if (!r.ok) return showToast('Ошибка постановки в очередь уточнения');
  const d = await r.json();
  showToast(d.already ? 'Уже в очереди на уточнение агентом' : 'Задача «Уточнить» поставлена в очередь агенту');
  await loadBoard();
  setTimeout(() => loadBoard(false), 12000);
}

async function queuePaperDeepDive(pid, ev) {
  ev.stopPropagation();
  const r = await fetch('/api/papers/' + encodeURIComponent(pid) + '/deep_dive', { method: 'POST' });
  if (!r.ok) return showToast('Ошибка постановки PDF в очередь');
  showToast('Статья добавлена в очередь на глубокий разбор PDF');
  await loadBoard();
  setTimeout(() => loadBoard(false), 15000);
}

async function markPaperRead(pid) {
  await fetch('/api/papers/' + encodeURIComponent(pid) + '/status', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ status: 'read' })
  });
  showToast('Статья перенесена в «Прочитано» (articles.example.com)');
  await loadBoard();
}

async function rateCulture(cid, score, ev) {
  ev.stopPropagation();
  await fetch('/api/culture/' + encodeURIComponent(cid) + '/rate', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ rating: score })
  });
  showToast('Оценка ' + score + '/10 сохранена на culture.example.com');
  await loadBoard();
}

async function syncObsidianNow(btn) {
  btn.disabled = true;
  try {
    await fetch('/api/sync/obsidian', { method: 'POST' });
    await loadBoard();
    showToast('Синхронизировано с Obsidian');
  } finally {
    btn.disabled = false;
  }
}

/* Task edit modal */
function openNewTaskModal(defaultCol = 'life', preset = {}) {
  document.getElementById('tm-mode').value = 'create';
  document.getElementById('tm-head').textContent = 'Новая задача';
  document.getElementById('tm-id').value = '';
  document.getElementById('tm-title').value = '';
  document.getElementById('tm-col').value = defaultCol || 'life';
  document.getElementById('tm-prio').value = String(preset.priority || 2);
  document.getElementById('tm-est').value = Number(preset.est_minutes || 60);
  document.getElementById('tm-person').value = preset.person || '';
  document.getElementById('tm-due').value = preset.due_date || '';
  document.getElementById('tm-link').value = preset.link || '';
  document.getElementById('tm-notes').value = '';
  const delBtn = document.getElementById('tm-del-btn');
  if (delBtn) delBtn.style.display = 'none';
  document.getElementById('task-modal-bg').classList.add('show');
  setTimeout(() => document.getElementById('tm-title')?.focus(), 30);
}

function openTaskModal(id) {
  const t = BOARD.tasks.find(x => x.id === id);
  if (!t) return;
  document.getElementById('tm-mode').value = 'edit';
  document.getElementById('tm-head').textContent = 'Редактировать задачу';
  document.getElementById('tm-id').value = t.id;
  document.getElementById('tm-title').value = t.title || '';
  document.getElementById('tm-col').value = t.column_key || 'life';
  document.getElementById('tm-prio').value = String(t.priority || 2);
  document.getElementById('tm-est').value = t.est_minutes || 60;
  document.getElementById('tm-person').value = t.person || '';
  const _linkedSc = getSchedulesFor('task', t.id)[0];
  document.getElementById('tm-due').value = ((t.due_date || (_linkedSc ? _linkedSc.start_iso : '') || '').slice(0, 10));
  document.getElementById('tm-link').value = t.link || '';
  document.getElementById('tm-notes').value = t.notes || '';
  const delBtn = document.getElementById('tm-del-btn');
  if (delBtn) delBtn.style.display = 'inline-flex';
  document.getElementById('task-modal-bg').classList.add('show');
}

async function saveTaskFromModal() {
  const mode = document.getElementById('tm-mode')?.value || 'edit';
  const id = Number(document.getElementById('tm-id').value);
  const payload = {
    title: document.getElementById('tm-title').value.trim(),
    column_key: document.getElementById('tm-col').value,
    priority: Number(document.getElementById('tm-prio').value),
    est_minutes: Number(document.getElementById('tm-est').value) || 60,
    person: document.getElementById('tm-person').value.trim(),
    due_date: document.getElementById('tm-due').value.trim(),
    link: document.getElementById('tm-link').value.trim(),
    notes: document.getElementById('tm-notes').value.trim(),
  };
  if (!payload.title) return alert('Введите название задачи');
  const r = (mode === 'create')
    ? await fetch('/api/tasks', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) })
    : await fetch('/api/tasks/' + id, { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  if (!r.ok) { const e = await r.json().catch(() => ({})); return alert(e.detail || 'Ошибка сохранения'); }
  const respD = await r.json().catch(() => ({}));
  closeModal('task-modal-bg');
  showToast(mode === 'create' ? 'Задача добавлена' : (respD.calendar_moved ? 'Задача сохранена и перенесена в календаре' : (respD.calendar_synced ? 'Задача сохранена и обновлена в календаре' : 'Задача сохранена')));
  await loadBoard(true);
  if (respD.calendar_synced) {
    invalidateClientCalCache();
    if (FC_INSTANCE) refreshCalendar(false, true);
  }
  if (CUR_VIEW === 'home') await loadHome(true);
}

async function deleteTaskFromModal() {
  const id = Number(document.getElementById('tm-id').value);
  if (!confirm('Удалить эту задачу?')) return;
  await fetch('/api/tasks/' + id, { method: 'DELETE' });
  closeModal('task-modal-bg');
  showToast('Задача удалена');
  await loadBoard(true);
  if (CUR_VIEW === 'home') await loadHome(true);
}

function closeModal(id) { document.getElementById(id).classList.remove('show'); }
document.addEventListener('keydown', (e) => {
  if (e.key !== 'Escape') return;
  ['task-modal-bg', 'event-modal-bg', 'mob-day-modal-bg', 'yt-proj-modal-bg', 'yt-liked-modal-bg', 'yt-clip-modal-bg'].forEach(id => {
    const el = document.getElementById(id);
    if (el && el.classList.contains('show')) el.classList.remove('show');
  });
  closeDropPopover();
  closeDeadlinesPopover();
  closeYtLocAssignPop();
  hideYtLocTipNow();
});
document.addEventListener('mousedown', (e) => {
  const dp = document.getElementById('dl-popover');
  if (dp && dp.classList.contains('show') && !e.target.closest('#dl-popover') && !e.target.closest('#head-dl-btn')) {
    closeDeadlinesPopover();
  }
});

/* ---------------- CALENDAR + RIGHT FOLDER TABS ---------------- */
function toggleFolder(blockKey) {
  const view = document.getElementById('view-calendar');
  if (ACTIVE_FOLDER === blockKey) {
    closeFolder();
    return;
  }
  ACTIVE_FOLDER = blockKey;
  DRAWER_COL = localStorage.getItem('plan_drawer_col_' + blockKey) || 'all';
  localStorage.setItem('plan_active_folder', blockKey);
  view.classList.add('drawer-open');
  ['tasks','queue','shopping'].forEach(k => {
    document.getElementById('ftab-' + k).classList.toggle('active', k === blockKey);
  });
  renderDrawer();
}

function closeFolder() {
  ACTIVE_FOLDER = null;
  localStorage.removeItem('plan_active_folder');
  document.getElementById('view-calendar').classList.remove('drawer-open');
  ['tasks','queue','shopping'].forEach(k => document.getElementById('ftab-' + k).classList.remove('active'));
}

function setDrawerCol(col) {
  DRAWER_COL = col;
  if (ACTIVE_FOLDER) localStorage.setItem('plan_drawer_col_' + ACTIVE_FOLDER, col);
  renderDrawer();
}

function renderDrawer() {
  if (!ACTIVE_FOLDER) return;
  const blk = BLOCKS.find(b => b.key === ACTIVE_FOLDER);
  document.getElementById('drawer-title').innerHTML = `${blk.icon} ${esc(blk.label)}`;
  document.getElementById('drawer-cols').innerHTML =
    `<span class="pill ${DRAWER_COL === 'all' ? 'active' : ''}" onclick="setDrawerCol('all')">Все</span>` +
    blk.cols.map(c => `<span class="pill ${DRAWER_COL === c ? 'active' : ''}" onclick="setDrawerCol('${c}')">${esc(COL_META[c].label)}</span>`).join('');

  const colsToShow = DRAWER_COL === 'all' ? blk.cols : [DRAWER_COL];
  const cards = [];

  colsToShow.forEach(c => {
    const cm = COL_META[c];
    if (['life','science','youtube','shopping','wishlist'].includes(c)) {
      BOARD.tasks.filter(t => t.column_key === c && t.status === 'todo').forEach(t => {
        cards.push({
          item_type: 'task', item_id: String(t.id), col_key: c, color: cm.color, col_label: cm.label,
          title: t.person ? `[${t.person}] ${t.title}` : t.title,
          sub: t.notes || '', est: t.est_minutes || 60,
        });
      });
    } else if (c === 'cinema') {
      BOARD.movies.forEach(m => cards.push({
        item_type: 'culture', item_id: m.id, col_key: 'cinema', color: cm.color, col_label: cm.label,
        title: m.title, sub: [m.creator, m.year].filter(Boolean).join(' · '),
        est: Number(m.duration_minutes || 0) || 120, isApprox: !m.duration_minutes,
      }));
    } else if (c === 'music') {
      BOARD.music.forEach(m => cards.push({
        item_type: 'culture', item_id: m.id, col_key: 'music', color: cm.color, col_label: cm.label,
        title: m.creator ? `${m.creator} — ${m.title}` : m.title, sub: m.year || '',
        est: Number(m.duration_minutes || 0) || 50, isApprox: !m.duration_minutes,
      }));
    } else if (c === 'papers') {
      BOARD.papers.forEach(p => cards.push({
        item_type: 'paper', item_id: p.id, col_key: 'papers', color: cm.color, col_label: cm.label,
        title: p.title, sub: [(p.authors || '').slice(0, 50), p.page_count ? (p.page_count + ' стр.') : ''].filter(Boolean).join(' · '),
        est: Number(p.est_minutes || 0) || 90, isApprox: !p.est_minutes,
      }));
    }
  });

  const listEl = document.getElementById('drawer-list');
  const drawerScope = `${ACTIVE_FOLDER}:${DRAWER_COL}`;
  const prevDrawerTop = (listEl.dataset.scrollScope === drawerScope) ? listEl.scrollTop : 0;
  listEl.dataset.scrollScope = drawerScope;
  listEl.innerHTML = cards.map(c => {
    const scHtml = schedBadgesHtml(c.item_type, c.item_id);
    const estTxt = (c.isApprox ? '~' : '') + fmtDurBadge(c.est);
    return `
      <div class="fc-drag-card" style="--col-color:${c.color}"
           data-title="${esc(c.title)}" data-item-type="${esc(c.item_type)}"
           data-item-id="${esc(c.item_id)}" data-col-key="${esc(c.col_key)}" data-est="${c.est}">
        <div class="fc-drag-top">
          <span class="grip">${SVG.grip}</span>
          <div style="flex:1;min-width:0;">
            <div style="font-size:0.83rem;font-weight:550;word-break:break-word;">${esc(c.title)}</div>
            ${c.sub ? `<div style="font-size:0.74rem;color:var(--sub);margin-top:2px;">${esc(c.sub)}</div>` : ''}
            <div class="t-meta">
              <span class="badge">${esc(c.col_label)}</span>
              <span class="badge" style="cursor:pointer;" title="${c.isApprox ? 'Оценивается в фоне — клик, чтобы задать вручную' : 'Реальная длительность — клик, чтобы изменить'}" data-it="${esc(c.item_type)}" data-id="${esc(c.item_id)}" onclick="event.stopPropagation();editQueueDuration(this.dataset.it, this.dataset.id, ${c.est})">${estTxt}</span>
              ${scHtml}
            </div>
          </div>
        </div>
      </div>
    `;
  }).join('') || '<div style="font-size:0.8rem;color:var(--sub);padding:8px;">Нет активных элементов в этом списке.</div>';
  listEl.scrollTop = prevDrawerTop;
}

function renderLegend() {
  const keys = ['life','science','youtube','cinema','music','papers','shopping','wishlist'];
  document.getElementById('cal-legend').innerHTML = keys.map(k =>
    `<span><span class="leg-dot" style="background:${COL_META[k].color}"></span>${esc(COL_META[k].label)}</span>`
  ).join('');
}

let NEXT_FORCE_REFRESH = false;
let NEXT_BYPASS_CLIENT_CACHE = false;

/* --- Клиентский кэш и фоновый префетч событий (0 мс при свайпе Недели/Месяца/Ленты!) --- */
const CAL_CACHE = {
  windows: [],
  inflight: new Map(),
};

let CAL_DONE_TASK_IDS = new Set();

function isCalTaskDone(itemId) {
  const sid = String(itemId || '');
  if (!sid) return false;
  if (CAL_DONE_TASK_IDS.has(sid)) return true;
  const t = (BOARD.tasks || []).find(x => String(x.id) === sid);
  return !!(t && t.status === 'done');
}

function calTaskColor(ev) {
  const cm = COL_META[ev.column_key] || COL_META.life;
  return ev.is_deadline ? 'var(--red)' : (ev.custom_color || cm.color);
}

function calTaskChkHtml(ev) {
  if (!ev || ev.item_type !== 'task' || !ev.item_id) return '';
  const tid = String(ev.item_id);
  const done = isCalTaskDone(tid);
  const col = calTaskColor(ev);
  return `<button type="button" class="cal-task-chk ${done ? 'checked' : ''}" data-tid="${esc(tid)}" style="--ev-c:${col}" title="${done ? 'Отметить невыполненной' : 'Отметить выполненной'}" onpointerdown="event.stopPropagation()" onmousedown="event.stopPropagation()" onclick="toggleCalTaskDone(event, this.dataset.tid, ${done ? 'false' : 'true'})"><svg viewBox="0 0 24 24"><polyline points="20 6 9 17 4 12"/></svg></button>`;
}

function syncCalDoneIdsFromBoard() {
  (BOARD.tasks || []).forEach(t => {
    const sid = String(t.id);
    if (t.status === 'done') CAL_DONE_TASK_IDS.add(sid);
    else CAL_DONE_TASK_IDS.delete(sid);
  });
}

function refreshCalTaskCheckboxesDom() {
  if (FC_INSTANCE) {
    FC_INSTANCE.getEvents().forEach(fcEv => {
      const ep = fcEv.extendedProps || {};
      if (ep.item_type === 'task' && ep.item_id) {
        const done = isCalTaskDone(ep.item_id);
        fcEv.setExtendedProp('_taskDone', done);
        fcEv.setProp('classNames', [
          ep.is_deadline ? 'ev-deadline' : '',
          !ep.writable ? 'ev-ro' : '',
          done ? 'ev-task-done' : '',
        ].filter(Boolean));
      }
    });
    if (FC_INSTANCE.view && FC_INSTANCE.view.type === 'dayGridMonth') {
      renderCustomMonthCarousel();
    }
  }
  const mdm = document.getElementById('mob-day-modal-bg');
  if (mdm && mdm.classList.contains('show') && window._MOB_DAY_MODAL_DATE) {
    openMobileMonthDayModal(window._MOB_DAY_MODAL_DATE);
  }
}

async function toggleCalTaskDone(ev, taskId, wantDone) {
  ev.preventDefault();
  ev.stopPropagation();
  const sid = String(taskId || '');
  if (!sid) return;
  if (wantDone) CAL_DONE_TASK_IDS.add(sid);
  else CAL_DONE_TASK_IDS.delete(sid);
  const tObj = (BOARD.tasks || []).find(x => String(x.id) === sid);
  if (tObj) tObj.status = wantDone ? 'done' : 'todo';
  refreshCalTaskCheckboxesDom();

  const r = await fetch('/api/tasks/' + encodeURIComponent(sid), {
    method: 'PATCH',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ status: wantDone ? 'done' : 'todo' }),
  });
  if (!r.ok) {
    if (wantDone) CAL_DONE_TASK_IDS.delete(sid);
    else CAL_DONE_TASK_IDS.add(sid);
    if (tObj) tObj.status = wantDone ? 'todo' : 'done';
    refreshCalTaskCheckboxesDom();
    return showToast('Ошибка обновления задачи');
  }
  showToast(wantDone ? 'Задача выполнена' : 'Задача возвращена в активные');
  await loadBoard(true);
  refreshCalTaskCheckboxesDom();
}

function mapRawEventsToFc(rawList) {
  return (rawList || []).map(e => {
    const cm = COL_META[e.column_key] || COL_META.life;
    const borderCol = e.is_deadline ? 'var(--red)' : (e.custom_color || cm.color);
    const bgCol = e.is_deadline ? 'color-mix(in srgb, var(--red) 20%, transparent)' : (e.custom_color ? `color-mix(in srgb, ${e.custom_color} 22%, transparent)` : cm.bg);
    const taskDone = (e.item_type === 'task' && e.item_id) ? isCalTaskDone(e.item_id) : false;
    return {
      id: e.id,
      title: e.title,
      start: e.start,
      end: e.end,
      allDay: !!e.allDay,
      editable: !!e.writable,
      backgroundColor: bgCol,
      borderColor: borderCol,
      textColor: 'var(--text)',
      classNames: [e.is_deadline ? 'ev-deadline' : '', !e.writable ? 'ev-ro' : '', taskDone ? 'ev-task-done' : ''].filter(Boolean),
      extendedProps: { ...e, _taskDone: taskDone },
    };
  });
}

function fmtDateYmd(d) {
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

function addDaysYmd(ymd, deltaDays) {
  const parts = String(ymd || '').slice(0, 10).split('-').map(Number);
  if (parts.length !== 3 || parts.some(isNaN)) return String(ymd || '').slice(0, 10);
  return fmtDateYmd(new Date(parts[0], parts[1] - 1, parts[2] + deltaDays));
}

function computeCanonicalWindow(startDt, endDt) {
  const midMs = (startDt.getTime() + endDt.getTime()) / 2;
  const mid = new Date(midMs);
  let wStart = new Date(mid.getFullYear(), mid.getMonth() - 1, 1, 0, 0, 0);
  let wEnd = new Date(mid.getFullYear(), mid.getMonth() + 3, 1, 0, 0, 0);
  const needStart = new Date(startDt.getFullYear(), startDt.getMonth(), startDt.getDate() - 14);
  const needEnd = new Date(endDt.getFullYear(), endDt.getMonth(), endDt.getDate() + 14);
  if (needStart < wStart) wStart = new Date(needStart.getFullYear(), needStart.getMonth(), 1);
  if (needEnd > wEnd) wEnd = new Date(needEnd.getFullYear(), needEnd.getMonth() + 2, 1);
  return {
    startMs: wStart.getTime(),
    endMs: wEnd.getTime(),
    startIso: fmtDateYmd(wStart),
    endIso: fmtDateYmd(wEnd),
    key: fmtDateYmd(wStart) + ':' + fmtDateYmd(wEnd),
  };
}

function findCachedWindow(startMs, endMs) {
  for (let i = CAL_CACHE.windows.length - 1; i >= 0; i--) {
    const w = CAL_CACHE.windows[i];
    if (w.startMs <= startMs && w.endMs >= endMs) return w;
  }
  return null;
}

function applyCalMetaFromData(data) {
  if (data.schedules) BOARD.schedules = data.schedules;
  if (data.deadlines) BOARD.deadlines = data.deadlines;
  if (Array.isArray(data.done_task_ids)) {
    CAL_DONE_TASK_IDS = new Set(data.done_task_ids.map(String));
  }
  const stEl = document.getElementById('cal-sync-status');
  if (stEl) {
    stEl.textContent = data.pending_sync > 0
      ? (`Отправка в Google (${data.pending_sync})...`)
      : (data.synced_at ? ('Синхр. ' + data.synced_at) : '');
  }
  if (data.pending_sync > 0) {
    setTimeout(() => {
      if (CUR_VIEW === 'calendar' && !isCalGestureActive()) silentRevalidateCalendar();
    }, 2500);
  }
  if (ACTIVE_FOLDER) renderDrawer();
}

function _evStamp(iso, fallbackMs) {
  if (!iso) return fallbackMs;
  const t = Date.parse(iso.length === 10 ? (iso + 'T00:00:00') : iso);
  return isNaN(t) ? fallbackMs : t;
}

function hydrateEvTimes(ev) {
  const s = _evStamp(ev.start, 0);
  ev._startMs = s;
  const minDur = ev.allDay ? 86400000 : 60000;
  ev._endMs = Math.max(s + minDur, _evStamp(ev.end, s + 3600000));
  return ev;
}

function filterEventsForRange(rawList, startMs, endMs) {
  const padS = startMs - 86400000;
  const padE = endMs + 86400000;
  return (rawList || []).filter(e => {
    if (e._startMs === undefined) hydrateEvTimes(e);
    return e._endMs >= padS && e._startMs <= padE;
  });
}

function fetchCalWindow(win, forceRefresh = false) {
  const inflightKey = win.key + (forceRefresh ? ':1' : ':0');
  if (CAL_CACHE.inflight.has(inflightKey)) return CAL_CACHE.inflight.get(inflightKey);
  const url = `/api/calendar/events?start=${encodeURIComponent(win.startIso)}&end=${encodeURIComponent(win.endIso)}&refresh=${forceRefresh ? 1 : 0}`;
  const prom = fetch(url)
    .then(r => r.json())
    .then(data => {
      const evs = (data.events || []).map(hydrateEvTimes);
      const entry = {
        ...win,
        fetchedAt: Date.now(),
        events: evs,
        sig: JSON.stringify(evs.map(e => [e.id, e.title, e.start, e.end, e.column_key, e.is_deadline, e.allDay])),
      };
      const idx = CAL_CACHE.windows.findIndex(x => x.key === win.key);
      if (idx >= 0) CAL_CACHE.windows[idx] = entry;
      else CAL_CACHE.windows.push(entry);
      if (CAL_CACHE.windows.length > 6) CAL_CACHE.windows.shift();
      applyCalMetaFromData(data);
      return entry;
    })
    .finally(() => {
      CAL_CACHE.inflight.delete(inflightKey);
    });
  CAL_CACHE.inflight.set(inflightKey, prom);
  return prom;
}

function prefetchAdjacentWindow(startDt, endDt) {
  if (!startDt || !endDt) return;
  const sMs = startDt.getTime();
  const eMs = endDt.getTime();
  const hit = findCachedWindow(sMs, eMs);
  const margin = 28 * 86400000;
  if (!hit || (sMs - hit.startMs) < margin || (hit.endMs - eMs) < margin) {
    const win = computeCanonicalWindow(startDt, endDt);
    if (!findCachedWindow(win.startMs, win.endMs)) {
      fetchCalWindow(win, false).then(() => {
        if (FC_INSTANCE?.view?.type === 'dayGridMonth' && !isCalGestureActive()) {
          renderCustomMonthCarousel();
        }
      }).catch(() => {});
    }
  }
}

function patchClientCacheEvent(op, evObj, fullId = null) {
  CAL_CACHE.windows.forEach(w => {
    if (op === 'upsert' && evObj) {
      const idx = w.events.findIndex(x => x.id === evObj.id);
      const merged = hydrateEvTimes(idx >= 0 ? { ...w.events[idx], ...evObj } : { ...evObj });
      if (idx >= 0) w.events[idx] = merged;
      else w.events.push(merged);
    } else if (op === 'patch' && evObj && evObj.id) {
      const idx = w.events.findIndex(x => x.id === evObj.id);
      if (idx >= 0) w.events[idx] = hydrateEvTimes({ ...w.events[idx], ...evObj });
    } else if (op === 'delete' && fullId) {
      w.events = w.events.filter(x => x.id !== fullId);
    }
    w.sig = JSON.stringify(w.events.map(e => [e.id, e.title, e.start, e.end, e.column_key, e.is_deadline, e.allDay]));
  });
}

function invalidateClientCalCache() {
  CAL_CACHE.windows = [];
}

function silentRevalidateCalendar() {
  if (!FC_INSTANCE || !FC_INSTANCE.view || isCalGestureActive()) return;
  const st = FC_INSTANCE.view.activeStart;
  const en = FC_INSTANCE.view.activeEnd;
  if (!st || !en) return;
  const prevWin = findCachedWindow(st.getTime(), en.getTime());
  const prevSig = prevWin ? prevWin.sig : '';
  const targetWin = prevWin ? { startMs: prevWin.startMs, endMs: prevWin.endMs, startIso: prevWin.startIso, endIso: prevWin.endIso, key: prevWin.key } : computeCanonicalWindow(st, en);
  fetchCalWindow(targetWin, false).then(entry => {
    if (entry.sig !== prevSig && FC_INSTANCE && !isCalGestureActive()) {
      if (FC_INSTANCE.view && FC_INSTANCE.view.type === 'dayGridMonth') renderCustomMonthCarousel();
      else FC_INSTANCE.refetchEvents();
    }
  }).catch(() => {});
}

/* ============================================================================
   НАТИВНАЯ 3-МЕСЯЧНАЯ ВЕРТИКАЛЬНАЯ КАРУСЕЛЬ ДЛЯ «МЕСЯЦА» (120 FPS, без cloneNode!)
   ============================================================================ */
let _CM_YEAR = new Date().getFullYear();
let _CM_MONTH = new Date().getMonth(); // 0..11
let _CM_EV_MAP = new Map();
let _CM_DAY_MAP = new Map();
let _CM_DRAG_EV_ID = '';
let _CM_DRAWER_DRAG = null;

function markMonthDeadlineCells() {
  if (FC_INSTANCE && FC_INSTANCE.view && FC_INSTANCE.view.type === 'dayGridMonth') {
    renderCustomMonthCarousel();
  }
}

function getCalendarEventsForMonthSpan(baseYear, baseMonth) {
  const sDt = new Date(baseYear, baseMonth - 1, -7);
  const eDt = new Date(baseYear, baseMonth + 2, 14);
  const sMs = sDt.getTime();
  const eMs = eDt.getTime();
  const hit = findCachedWindow(sMs, eMs);
  if (hit) return filterEventsForRange(hit.events, sMs, eMs);
  // Фоллбэк: сливаем уникальные события из всех кэш-окон
  const uniq = new Map();
  CAL_CACHE.windows.forEach(w => {
    (w.events || []).forEach(ev => {
      if (ev._startMs === undefined) hydrateEvTimes(ev);
      if (ev._endMs >= sMs && ev._startMs <= eMs) uniq.set(ev.id, ev);
    });
  });
  return [...uniq.values()];
}

function buildMonthDayIndex(rawEvents, minMs, maxMs) {
  const dayMap = new Map();
  const evMap = new Map();
  (rawEvents || []).forEach(ev => {
    if (ev._startMs === undefined) hydrateEvTimes(ev);
    if (ev._endMs < minMs || ev._startMs > maxMs) return;
    evMap.set(ev.id, ev);
    const sD = new Date(ev._startMs);
    const cur = new Date(sD.getFullYear(), sD.getMonth(), sD.getDate(), 0, 0, 0);
    const endLimit = Math.min(ev._endMs, maxMs + 86400000);
    let guard = 0;
    while (cur.getTime() < endLimit && guard++ < 45) {
      const ds = fmtDateYmd(cur);
      let arr = dayMap.get(ds);
      if (!arr) { arr = []; dayMap.set(ds, arr); }
      arr.push(ev);
      cur.setDate(cur.getDate() + 1);
      if (ev.allDay && cur.getTime() >= ev._endMs) break;
    }
  });
  dayMap.forEach(arr => {
    arr.sort((a, b) => {
      if (!!a.is_deadline !== !!b.is_deadline) return a.is_deadline ? -1 : 1;
      if (!!a.allDay !== !!b.allDay) return a.allDay ? -1 : 1;
      return (a._startMs || 0) - (b._startMs || 0);
    });
  });
  return { dayMap, evMap };
}

function buildSingleMonthPageHtml(year, month, dayMap, todayYmd, pageH) {
  const firstOfMonth = new Date(year, month, 1);
  const lastOfMonth = new Date(year, month + 1, 0);
  const leadDays = (firstOfMonth.getDay() + 6) % 7; // Mon=0..Sun=6
  const totalNeeded = leadDays + lastOfMonth.getDate();
  const rows = totalNeeded <= 35 ? 5 : 6;
  const totalCells = rows * 7;
  const gridStart = new Date(year, month, 1 - leadDays);
  const mSh = ['ЯНВ','ФЕВ','МАР','АПР','МАЙ','ИЮН','ИЮЛ','АВГ','СЕН','ОКТ','НОЯ','ДЕК'];
  const maxEvsShow = rows === 5 ? 6 : 5;

  let cellsHtml = '';
  for (let i = 0; i < totalCells; i++) {
    const d = new Date(gridStart.getFullYear(), gridStart.getMonth(), gridStart.getDate() + i);
    const ds = fmtDateYmd(d);
    const isOther = (d.getMonth() !== month);
    const isToday = (ds === todayYmd);
    const isFirst = (d.getDate() === 1);
    const evs = dayMap.get(ds) || [];
    const hasDl = evs.some(e => e.is_deadline);

    let cls = 'cm-day';
    if (isOther) cls += ' cm-other';
    if (isToday) cls += ' cm-today';
    if (hasDl) cls += ' cm-dl';

    let evsHtml = '';
    const visEvs = evs.slice(0, maxEvsShow);
    for (let j = 0; j < visEvs.length; j++) {
      const ev = visEvs[j];
      const cm = COL_META[ev.column_key] || COL_META.life;
      const col = ev.is_deadline ? 'var(--red)' : (ev.custom_color || cm.color);
      const bg = ev.is_deadline ? 'color-mix(in srgb, var(--red) 20%, transparent)' : (ev.custom_color ? `color-mix(in srgb, ${ev.custom_color} 22%, transparent)` : cm.bg);
      const dragAttr = ev.writable ? ' draggable="true"' : '';
      const roCls = ev.writable ? '' : ' cm-ev-ro';
      const isTaskEv = (ev.item_type === 'task' && !!ev.item_id);
      const doneCls = (isTaskEv && isCalTaskDone(ev.item_id)) ? ' ev-task-done' : '';
      const chkHtml = isTaskEv ? calTaskChkHtml(ev) : '';
      if (ev.is_deadline) {
        evsHtml += `<div class="cm-ev cm-ev-dl${doneCls}" data-eid="${esc(ev.id)}"${dragAttr}>${chkHtml}${SVG.flag}<span class="cm-ev-t">${esc(ev.title)}</span></div>`;
      } else if (ev.allDay) {
        evsHtml += `<div class="cm-ev cm-ev-box${roCls}${doneCls}" style="--ev-c:${col};--ev-bg:${bg}" data-eid="${esc(ev.id)}"${dragAttr}>${chkHtml}<span class="cm-ev-t">${esc(ev.title)}</span></div>`;
      } else {
        const leadEl = chkHtml || `<span class="ev-dot" style="background:${col}"></span>`;
        evsHtml += `<div class="cm-ev${roCls}${doneCls}" style="--ev-c:${col};--ev-bg:${bg}" data-eid="${esc(ev.id)}"${dragAttr}>${leadEl}<span class="cm-ev-t">${esc(ev.title)}</span></div>`;
      }
    }
    if (evs.length > maxEvsShow) {
      evsHtml += `<div class="cm-more">+ ещё ${evs.length - maxEvsShow}</div>`;
    }

    const firstBg = isFirst
      ? `<div class="cm-first-bg" aria-hidden="true"><span class="cm-first-inner"><span class="mfb-num">1</span><span class="mfb-mon">${mSh[d.getMonth()]}</span></span></div>`
      : '';

    cellsHtml += `<div class="${cls}" data-date="${ds}">${firstBg}<div class="cm-day-top"><span class="cm-day-num">${d.getDate()}</span></div><div class="cm-evs">${evsHtml}</div></div>`;
  }
  return `<div class="cm-page" data-ym="${year}-${month}" style="height:${pageH}px;grid-template-rows:repeat(${rows}, minmax(0, 1fr));">${cellsHtml}</div>`;
}

function setCustomMonthTitle(year, month) {
  const titleEl = document.querySelector('#calendar-el .fc-toolbar-title');
  if (!titleEl) return;
  const mFull = ['январь','февраль','март','апрель','май','июнь','июль','август','сентябрь','октябрь','ноябрь','декабрь'];
  titleEl.setAttribute('data-strip-title', `${mFull[month]} ${year} г.`);
}

function ensureCustomMonthDom() {
  const calEl = document.getElementById('calendar-el');
  if (!calEl) return null;
  let cmEl = document.getElementById('custom-month-view');
  if (!cmEl) {
    cmEl = document.createElement('div');
    cmEl.id = 'custom-month-view';
    cmEl.innerHTML =
      '<div class="cm-dow-hdr"><div>пн</div><div>вт</div><div>ср</div><div>чт</div><div>пт</div><div>сб</div><div>вс</div></div>' +
      '<div id="cm-track"></div>';
    calEl.appendChild(cmEl);
    bindCustomMonthInteractions(cmEl);
  }
  return cmEl;
}

function renderCustomMonthCarousel() {
  const cmEl = ensureCustomMonthDom();
  if (!cmEl) return;
  const track = document.getElementById('cm-track');
  if (!track) return;
  const pageH = track.clientHeight || Math.max(420, (document.getElementById('calendar-el')?.clientHeight || 600) - 82);

  const prevDt = new Date(_CM_YEAR, _CM_MONTH - 1, 1);
  const curDt = new Date(_CM_YEAR, _CM_MONTH, 1);
  const nextDt = new Date(_CM_YEAR, _CM_MONTH + 1, 1);

  const rawEvs = getCalendarEventsForMonthSpan(_CM_YEAR, _CM_MONTH);
  const minMs = new Date(prevDt.getFullYear(), prevDt.getMonth(), -7).getTime();
  const maxMs = new Date(nextDt.getFullYear(), nextDt.getMonth() + 1, 14).getTime();
  const { dayMap, evMap } = buildMonthDayIndex(rawEvs, minMs, maxMs);
  _CM_DAY_MAP = dayMap;
  _CM_EV_MAP = evMap;

  const todayYmd = fmtDateYmd(new Date());
  track.innerHTML =
    buildSingleMonthPageHtml(prevDt.getFullYear(), prevDt.getMonth(), dayMap, todayYmd, pageH) +
    buildSingleMonthPageHtml(curDt.getFullYear(), curDt.getMonth(), dayMap, todayYmd, pageH) +
    buildSingleMonthPageHtml(nextDt.getFullYear(), nextDt.getMonth(), dayMap, todayYmd, pageH);

  if (MONTH_SWIPE.state === 'idle' || _CM_REBASING) {
    track.scrollTop = pageH;
  }
  setCustomMonthTitle(_CM_YEAR, _CM_MONTH);
}

let _CM_REBASING = false;

function shiftEventIsoByDays(iso, diffDays) {
  if (!iso) return iso;
  if (iso.length === 10) {
    const [y, m, d] = iso.split('-').map(Number);
    return fmtDateYmd(new Date(y, m - 1, d + diffDays));
  }
  const m = iso.match(/^(\d{4})-(\d{2})-(\d{2})(T.*)$/);
  if (!m) return iso;
  const nd = new Date(Number(m[1]), Number(m[2]) - 1, Number(m[3]) + diffDays);
  return fmtDateYmd(nd) + m[4];
}

async function moveMonthEventToDate(evId, targetDateStr) {
  const ev = _CM_EV_MAP.get(evId);
  if (!ev || !ev.writable || !targetDateStr) return;
  const oldDateStr = (ev.start || '').slice(0, 10);
  if (!oldDateStr || oldDateStr === targetDateStr) return;
  const [oy, om, od] = oldDateStr.split('-').map(Number);
  const [ny, nm, nd] = targetDateStr.split('-').map(Number);
  const diffDays = Math.round((new Date(ny, nm - 1, nd) - new Date(oy, om - 1, od)) / 86400000);
  if (!diffDays) return;

  const newStart = shiftEventIsoByDays(ev.start, diffDays);
  const newEnd = shiftEventIsoByDays(ev.end, diffDays);
  patchClientCacheEvent('patch', { id: ev.id, start: newStart, end: newEnd });
  renderCustomMonthCarousel();
  try {
    const r = await fetch('/api/calendar/events', {
      method: 'PATCH', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ calendar_id: ev.calendar_id, gcal_event_id: ev.gcal_event_id, start: newStart, end: newEnd, all_day: !!ev.allDay }),
    });
    if (!r.ok) throw new Error('Ошибка переноса');
    const sc = (BOARD.schedules || []).find(s => s.calendar_id === ev.calendar_id && s.gcal_event_id === ev.gcal_event_id);
    if (sc) { sc.start_iso = newStart; sc.end_iso = newEnd; renderBoard(); if (ACTIVE_FOLDER) renderDrawer(); }
    showToast('Дата события обновлена');
  } catch (err) {
    invalidateClientCalCache();
    refreshCalendar(false, true);
    alert(err.message);
  }
}

async function dropDrawerCardOnMonthDate(cardData, dateStr) {
  if (!cardData || !dateStr) return;
  const [y, m, d] = dateStr.split('-').map(Number);
  const nextDateStr = fmtDateYmd(new Date(y, m - 1, d + 1));
  try {
    const resp = await fetch('/api/calendar/events', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        title: cardData.title,
        start: dateStr,
        end: nextDateStr,
        all_day: true,
        column_key: cardData.colKey || 'life',
        item_type: cardData.itemType || 'standalone',
        item_id: cardData.itemId || '',
        is_deadline: false,
      }),
    });
    if (!resp.ok) throw new Error((await resp.json()).detail || 'Ошибка создания');
    const created = (await resp.json()).event;
    patchClientCacheEvent('upsert', created);
    BOARD.schedules = (BOARD.schedules || []).concat([{
      item_type: created.item_type, item_id: created.item_id, column_key: created.column_key,
      title: created.title, calendar_id: created.calendar_id, gcal_event_id: created.gcal_event_id,
      start_iso: created.start, end_iso: created.end, all_day: 1,
      is_deadline: 0, warn_days: created.warn_days,
    }]);
    renderCustomMonthCarousel();
    renderBoard();
    if (ACTIVE_FOLDER) renderDrawer();
    showDropPopover(created);
  } catch (err) {
    alert('Не удалось добавить событие: ' + err.message);
  }
}

function bindCustomMonthInteractions(cmEl) {
  const track = cmEl.querySelector('#cm-track');
  if (!track || track._cmBound) return;
  track._cmBound = true;

  // 1. Клик по событию или по пустой дате
  track.addEventListener('click', (e) => {
    if (e.target.closest('.cal-task-chk')) return;
    const evEl = e.target.closest('.cm-ev');
    if (evEl) {
      e.stopPropagation();
      hideCalHoverCard();
      const evObj = _CM_EV_MAP.get(evEl.dataset.eid);
      if (evObj) openEditEventModal(evObj);
      return;
    }
    const dayEl = e.target.closest('.cm-day');
    if (dayEl && dayEl.dataset.date) {
      hideCalHoverCard();
      const ds = dayEl.dataset.date;
      if (window.innerWidth <= 760 && (_CM_DAY_MAP.get(ds) || []).length > 0) {
        openMobileMonthDayModal(ds);
        return;
      }
      const [y, m, d] = ds.split('-').map(Number);
      openNewEventModal(ds, fmtDateYmd(new Date(y, m - 1, d + 1)), true);
    }
  });

  // 2. Точный единый hover: прямо на текст/пилюлю события -> событие; на пустое место ячейки -> дата!
  track.addEventListener('mousemove', (e) => {
    if (isCalGestureActive() || _CM_DRAWER_DRAG || _CM_DRAG_EV_ID) return;
    const evEl = e.target.closest('.cm-ev');
    if (evEl) {
      const eid = evEl.dataset.eid;
      if (_HOVER_MODE !== 'event' || _HOVER_KEY !== eid) {
        const evObj = _CM_EV_MAP.get(eid);
        if (evObj) showRawEventHover(e, evObj);
      } else {
        placeCalHoverCard(e);
      }
      return;
    }
    const dayEl = e.target.closest('.cm-day');
    if (!dayEl || !dayEl.dataset.date) { hideCalHoverCard(); return; }
    const ds = dayEl.dataset.date;
    if (_HOVER_MODE !== 'day' || _HOVER_KEY !== ds) {
      _HOVER_MODE = 'day';
      _HOVER_KEY = ds;
      renderCustomMonthDayHover(ds, dayEl.classList.contains('cm-other'));
    }
    placeCalHoverCard(e);
  });
  track.addEventListener('mouseleave', () => hideCalHoverCard());

  // 3. Перетаскивание существующих событий между днями месяца
  track.addEventListener('dragstart', (e) => {
    const evEl = e.target.closest('.cm-ev[draggable="true"]');
    if (!evEl) return;
    _CM_DRAG_EV_ID = evEl.dataset.eid || '';
    hideCalHoverCard();
    e.dataTransfer.effectAllowed = 'move';
    e.dataTransfer.setData('text/plain', _CM_DRAG_EV_ID);
  });
  track.addEventListener('dragend', () => {
    _CM_DRAG_EV_ID = '';
    track.querySelectorAll('.cm-drop-over').forEach(el => el.classList.remove('cm-drop-over'));
  });
  track.addEventListener('dragover', (e) => {
    if (!_CM_DRAG_EV_ID) return;
    const dayEl = e.target.closest('.cm-day');
    if (!dayEl) return;
    e.preventDefault();
    track.querySelectorAll('.cm-drop-over').forEach(el => { if (el !== dayEl) el.classList.remove('cm-drop-over'); });
    dayEl.classList.add('cm-drop-over');
  });
  track.addEventListener('drop', (e) => {
    if (!_CM_DRAG_EV_ID) return;
    e.preventDefault();
    const dayEl = e.target.closest('.cm-day');
    const eid = _CM_DRAG_EV_ID;
    _CM_DRAG_EV_ID = '';
    track.querySelectorAll('.cm-drop-over').forEach(el => el.classList.remove('cm-drop-over'));
    if (dayEl && dayEl.dataset.date) moveMonthEventToDate(eid, dayEl.dataset.date);
  });

  // 4. Поддержка перетаскивания карточек из правого дровера (Задачи / Очередь / Покупки) на день Месяца
  const drawerList = document.getElementById('drawer-list');
  if (drawerList && !drawerList._cmDropBound) {
    drawerList._cmDropBound = true;
    drawerList.addEventListener('pointerdown', (e) => {
      if (!FC_INSTANCE || !FC_INSTANCE.view || FC_INSTANCE.view.type !== 'dayGridMonth') return;
      const card = e.target.closest('.fc-drag-card');
      if (!card) return;
      _CM_DRAWER_DRAG = {
        title: card.dataset.title,
        itemType: card.dataset.itemType,
        itemId: card.dataset.itemId,
        colKey: card.dataset.colKey,
      };
      hideCalHoverCard();
    }, true);

    window.addEventListener('pointermove', (e) => {
      if (!_CM_DRAWER_DRAG) return;
      const trk = document.getElementById('cm-track');
      if (!trk) return;
      const els = document.elementsFromPoint(e.clientX, e.clientY);
      const dayEl = els.find(el => el.classList && el.classList.contains('cm-day'));
      trk.querySelectorAll('.cm-drop-over').forEach(el => { if (el !== dayEl) el.classList.remove('cm-drop-over'); });
      if (dayEl) dayEl.classList.add('cm-drop-over');
    });

    window.addEventListener('pointerup', (e) => {
      if (!_CM_DRAWER_DRAG) return;
      const cardData = _CM_DRAWER_DRAG;
      _CM_DRAWER_DRAG = null;
      const trk = document.getElementById('cm-track');
      if (!trk) return;
      trk.querySelectorAll('.cm-drop-over').forEach(el => el.classList.remove('cm-drop-over'));
      const els = document.elementsFromPoint(e.clientX, e.clientY);
      const dayEl = els.find(el => el.classList && el.classList.contains('cm-day'));
      if (dayEl && dayEl.dataset.date) {
        dropDrawerCardOnMonthDate(cardData, dayEl.dataset.date);
      }
    });
  }

  // 5. Плавный 120 FPS вертикальный скролл/свайп по 3-месячной карусели (как в Неделе и Ленте!)
  track.addEventListener('wheel', (e) => {
    if (!FC_INSTANCE || !FC_INSTANCE.view || FC_INSTANCE.view.type !== 'dayGridMonth') return;
    const dx = normWheelDelta(e.deltaX, e.deltaMode);
    const dy = normWheelDelta(e.deltaY, e.deltaMode);
    const d = (Math.abs(dy) >= Math.abs(dx) * 0.85) ? dy : dx;
    if (Math.abs(d) < 1.0) return;
    e.preventDefault();

    const now = Date.now();
    if (MONTH_SWIPE.state === 'animating') {
      const a = Math.abs(d);
      if (a < MONTH_SWIPE.minTailAbs) MONTH_SWIPE.minTailAbs = a;
      return;
    }
    if (MONTH_SWIPE.state === 'draining') {
      if (!shouldBreakDrain(MONTH_SWIPE, now, d)) {
        scheduleDrainEnd(MONTH_SWIPE, 185);
        return;
      }
      clearTimeout(MONTH_SWIPE.drainTm);
      MONTH_SWIPE.state = 'idle';
    }
    if (MONTH_SWIPE.state === 'springing') {
      cancelAnimationFrame(MONTH_SWIPE.rafId);
      MONTH_SWIPE.state = 'idle';
    }

    const pageH = track.clientHeight || 500;
    if (MONTH_SWIPE.state === 'idle') {
      hideCalHoverCard();
      MONTH_SWIPE.state = 'dragging';
      MONTH_SWIPE.rawAccum = 0;
      MONTH_SWIPE.dragPx = track.scrollTop - pageH;
      MONTH_SWIPE.recent = [];
    }

    MONTH_SWIPE.rawAccum += d;
    const vel = pushVelocitySample(MONTH_SWIPE, now, d, 160);
    const deadzone = 22;
    const absRaw = Math.abs(MONTH_SWIPE.rawAccum);
    if (absRaw > deadzone) {
      const sign = MONTH_SWIPE.rawAccum > 0 ? 1 : -1;
      const net = (absRaw - deadzone) * sign;
      // Живой 1:1 выезд реального следующего/предыдущего месяца прямо под шапкой пн-вс!
      MONTH_SWIPE.dragPx = Math.max(-pageH * 0.92, Math.min(pageH * 0.92, net));
      track.scrollTop = pageH + MONTH_SWIPE.dragPx;
    }

    clearTimeout(MONTH_SWIPE.settleTm);
    const farDrag = Math.abs(MONTH_SWIPE.dragPx) >= Math.max(175, pageH * 0.28);
    const fastWheelSpin = vel.winCount >= 2 && vel.winAbs >= 195;
    const briskTrackpad = vel.winCount >= 4 && vel.winAbs >= 165 && vel.winPeak >= 24;

    if (farDrag || fastWheelSpin || briskTrackpad) {
      const dir = (vel.winAbs >= 40 ? vel.winSum : MONTH_SWIPE.rawAccum) > 0 ? 1 : -1;
      animateCustomMonthStep(dir);
    } else {
      MONTH_SWIPE.settleTm = setTimeout(springCustomMonthBack, 120);
    }
  }, { passive: false });

  // 6. Сенсорный свайп пальцем на телефоне / iPad
  let _tmY0 = 0, _tmX0 = 0, _tmT0 = 0, _tmActive = false;
  track.addEventListener('touchstart', (e) => {
    if (e.touches.length !== 1 || MONTH_SWIPE.state === 'animating') return;
    _tmY0 = e.touches[0].clientY;
    _tmX0 = e.touches[0].clientX;
    _tmT0 = Date.now();
    _tmActive = true;
    cancelAnimationFrame(MONTH_SWIPE.rafId);
  }, { passive: true });
  track.addEventListener('touchmove', (e) => {
    if (!_tmActive || e.touches.length !== 1) return;
    const dy = _tmY0 - e.touches[0].clientY;
    const dx = _tmX0 - e.touches[0].clientX;
    if (Math.abs(dy) < 10 && Math.abs(dy) < Math.abs(dx)) return;
    e.preventDefault();
    const pageH = track.clientHeight || 500;
    MONTH_SWIPE.state = 'dragging';
    MONTH_SWIPE.dragPx = Math.max(-pageH * 0.9, Math.min(pageH * 0.9, dy));
    track.scrollTop = pageH + MONTH_SWIPE.dragPx;
  }, { passive: false });
  track.addEventListener('touchend', () => {
    if (!_tmActive) return;
    _tmActive = false;
    if (MONTH_SWIPE.state !== 'dragging') return;
    const pageH = track.clientHeight || 500;
    const dtMs = Math.max(30, Date.now() - _tmT0);
    const speed = Math.abs(MONTH_SWIPE.dragPx) / dtMs;
    if (Math.abs(MONTH_SWIPE.dragPx) >= Math.min(130, pageH * 0.22) || (Math.abs(MONTH_SWIPE.dragPx) >= 48 && speed >= 0.45)) {
      animateCustomMonthStep(MONTH_SWIPE.dragPx > 0 ? 1 : -1);
    } else {
      springCustomMonthBack();
    }
  }, { passive: true });
}

function animateTrackScrollTop(track, targetTop, durationMs, onDone) {
  cancelAnimationFrame(MONTH_SWIPE.rafId);
  const startTop = track.scrollTop;
  const delta = targetTop - startTop;
  if (Math.abs(delta) < 1) {
    track.scrollTop = targetTop;
    if (onDone) onDone();
    return;
  }
  const t0 = performance.now();
  const tick = (now) => {
    const p = Math.min(1, (now - t0) / durationMs);
    const ease = 1 - Math.pow(1 - p, 3);
    track.scrollTop = startTop + delta * ease;
    if (p < 1) {
      MONTH_SWIPE.rafId = requestAnimationFrame(tick);
    } else {
      track.scrollTop = targetTop;
      if (onDone) onDone();
    }
  };
  MONTH_SWIPE.rafId = requestAnimationFrame(tick);
}

function springCustomMonthBack() {
  const track = document.getElementById('cm-track');
  if (!track) { MONTH_SWIPE.state = 'idle'; return; }
  MONTH_SWIPE.state = 'springing';
  animateTrackScrollTop(track, track.clientHeight, 190, () => {
    if (MONTH_SWIPE.state === 'springing') {
      MONTH_SWIPE.state = 'idle';
      MONTH_SWIPE.rawAccum = 0;
      MONTH_SWIPE.dragPx = 0;
      MONTH_SWIPE.recent = [];
    }
  });
}

function animateCustomMonthStep(dir, overrideYear = null, overrideMonth = null) {
  if (MONTH_SWIPE.state === 'animating') return;
  const track = document.getElementById('cm-track');
  if (!track) return;

  hideCalHoverCard();
  clearTimeout(MONTH_SWIPE.settleTm);
  clearTimeout(MONTH_SWIPE.drainTm);
  MONTH_SWIPE.state = 'animating';
  MONTH_SWIPE.commitDir = dir;
  MONTH_SWIPE.commitTs = Date.now();
  MONTH_SWIPE.minTailAbs = 9999;

  const targetDt = (overrideYear !== null && overrideMonth !== null)
    ? new Date(overrideYear, overrideMonth, 1)
    : new Date(_CM_YEAR, _CM_MONTH + dir, 1);
  const ty = targetDt.getFullYear();
  const tm = targetDt.getMonth();
  const pageH = track.clientHeight || 500;

  // Если прыгаем на «Сегодня» через >1 месяц — подставляем целевой месяц прямо в соседний невидимый слот и плавно едем вертикально!
  if (overrideYear !== null && overrideMonth !== null) {
    const slotIdx = dir > 0 ? 2 : 0;
    const pages = track.querySelectorAll('.cm-page');
    if (pages[slotIdx]) {
      const rawEvs = getCalendarEventsForMonthSpan(ty, tm);
      const { dayMap } = buildMonthDayIndex(rawEvs, new Date(ty, tm, -7).getTime(), new Date(ty, tm + 1, 14).getTime());
      const tmp = document.createElement('div');
      tmp.innerHTML = buildSingleMonthPageHtml(ty, tm, dayMap, fmtDateYmd(new Date()), pageH);
      pages[slotIdx].replaceWith(tmp.firstElementChild);
    }
  }

  setCustomMonthTitle(ty, tm);
  const targetTop = dir > 0 ? (2 * pageH) : 0;

  animateTrackScrollTop(track, targetTop, 250, () => {
    _CM_YEAR = ty;
    _CM_MONTH = tm;
    _CM_REBASING = true;
    FC_INSTANCE.gotoDate(new Date(ty, tm, 15));
    renderCustomMonthCarousel();
    _CM_REBASING = false;
    MONTH_SWIPE.state = 'draining';
    scheduleDrainEnd(MONTH_SWIPE, 185);
  });
}

function goTodayAction() {
  if (!FC_INSTANCE || !FC_INSTANCE.view) return;
  const calEl = document.getElementById('calendar-el');
  const vt = FC_INSTANCE.view.type;
  const today = new Date();
  const tMid = new Date(today.getFullYear(), today.getMonth(), today.getDate());

  if (vt === 'timeGridRolling') {
    const harness = calEl?.querySelector('.fc-view-harness');
    const st = FC_INSTANCE.view.activeStart;
    const tot = calEl.querySelectorAll('.fc-col-header th.fc-col-header-cell').length || 42;
    const vis = _STRIP_VIS_DAYS || 7;
    const diffDays = Math.round((tMid - st) / 86400000);
    if (harness && _STRIP_COL_W > 0 && diffDays >= 0 && diffDays <= tot - vis) {
      harness.scrollTo({ left: diffDays * _STRIP_COL_W, behavior: 'smooth' });
    } else {
      _ROLL_ANCHOR_DATE = null;
      _STRIP_MODE = '';
      FC_INSTANCE.today();
    }
    return;
  }

  if (vt === 'timeGridWeek3') {
    const dow = (tMid.getDay() + 6) % 7;
    const todayMon = new Date(tMid.getFullYear(), tMid.getMonth(), tMid.getDate() - dow);
    const st = FC_INSTANCE.view.activeStart;
    const curMon = new Date(st.getFullYear(), st.getMonth(), st.getDate() + 7);
    const diffWeeks = Math.round((todayMon - curMon) / (7 * 86400000));
    if (diffWeeks === 1 || diffWeeks === -1) {
      animateWeekStep(diffWeeks);
    } else if (diffWeeks !== 0) {
      FC_INSTANCE.today();
    }
    return;
  }

  if (vt === 'dayGridMonth') {
    const diffMonths = (today.getFullYear() - _CM_YEAR) * 12 + (today.getMonth() - _CM_MONTH);
    if (diffMonths !== 0) {
      animateCustomMonthStep(diffMonths > 0 ? 1 : -1, today.getFullYear(), today.getMonth());
    }
    return;
  }

  FC_INSTANCE.today();
}

function stepPrevNextAction(dir) {
  if (!FC_INSTANCE || !FC_INSTANCE.view) return;
  const vt = FC_INSTANCE.view.type;
  if (vt === 'timeGridRolling') stepRollingByPages(dir);
  else if (vt === 'timeGridWeek3') animateWeekStep(dir);
  else if (vt === 'dayGridMonth') animateCustomMonthStep(dir);
  else if (dir > 0) FC_INSTANCE.next();
  else FC_INSTANCE.prev();
}

function initCalendarIfNeeded() {
  if (FC_INSTANCE) return;
  renderLegend();

  const drawerList = document.getElementById('drawer-list');
  FC_DRAGGABLE = new FullCalendar.Draggable(drawerList, {
    itemSelector: '.fc-drag-card',
    eventData: (el) => ({
      title: el.dataset.title,
      duration: minsToFcDuration(Number(el.dataset.est || 60)),
      extendedProps: {
        fromDrawer: true,
        item_type: el.dataset.itemType,
        item_id: el.dataset.itemId,
        column_key: el.dataset.colKey,
        est_minutes: Number(el.dataset.est || 60),
      }
    })
  });

  let savedView = localStorage.getItem('plan_fc_view') || 'timeGridWeek3';
  if (savedView === 'timeGridWeek') savedView = 'timeGridWeek3';
  if (!['dayGridMonth', 'timeGridWeek3', 'timeGridRolling', 'timeGridDay'].includes(savedView)) {
    savedView = 'timeGridWeek3';
  }

  const calEl = document.getElementById('calendar-el');
  FC_INSTANCE = new FullCalendar.Calendar(calEl, {
    initialView: savedView,
    datesSet: (arg) => {
      localStorage.setItem('plan_fc_view', arg.view.type);
      const vt = arg.view.type;
      const isRoll = (vt === 'timeGridRolling');
      const isWeek = (vt === 'timeGridWeek3');
      const isMonth = (vt === 'dayGridMonth');
      calEl.classList.toggle('rolling-mode', isRoll);
      calEl.classList.toggle('week-strip-mode', isWeek);
      calEl.classList.toggle('custom-month-mode', isMonth);
      const rdw = document.getElementById('roll-days-wrap');
      if (rdw) rdw.style.display = isRoll ? 'inline-flex' : 'none';

      if (isRoll) {
        const shouldReset = (!_ROLL_ANCHOR_DATE && _STRIP_MODE !== 'rolling');
        layoutStripView({ mode: 'rolling', resetToToday: shouldReset });
        requestAnimationFrame(() => syncStripLeftAxis(calEl, _STRIP_AXIS_W));
      } else if (isWeek) {
        layoutStripView({ mode: 'week', resetToToday: false });
        requestAnimationFrame(() => syncStripLeftAxis(calEl, _STRIP_AXIS_W));
      } else if (isMonth) {
        clearStripWidths();
        const curDt = FC_INSTANCE.getDate();
        _CM_YEAR = curDt.getFullYear();
        _CM_MONTH = curDt.getMonth();
        renderCustomMonthCarousel();
        requestAnimationFrame(() => {
          const trk = document.getElementById('cm-track');
          if (trk && MONTH_SWIPE.state === 'idle') {
            renderCustomMonthCarousel();
          }
        });
      } else {
        clearStripWidths();
      }
      bindCalGestures();
      syncCalSwipeLock();
      prefetchAdjacentWindow(arg.start, arg.end);
      requestAnimationFrame(renderCalBottomStrip);
    },
    eventsSet: () => {
      if (!FC_INSTANCE || !FC_INSTANCE.view) return;
      const vt = FC_INSTANCE.view.type;
      if (vt === 'dayGridMonth') {
        if (!isCalGestureActive()) renderCustomMonthCarousel();
        return;
      }
      if (isCalGestureActive()) return;
      if (vt === 'timeGridRolling' || vt === 'timeGridWeek3') {
        requestAnimationFrame(() => {
          if (_STRIP_COL_W <= 0) {
            layoutStripView({ mode: vt === 'timeGridRolling' ? 'rolling' : 'week', resetToToday: vt === 'timeGridRolling' });
          } else {
            syncStripLeftAxis(calEl, _STRIP_AXIS_W);
          }
          renderCalBottomStrip();
        });
      } else {
        requestAnimationFrame(renderCalBottomStrip);
      }
    },
    eventMouseEnter: (info) => {
      if (!isCalGestureActive()) showCalEventHover(info.jsEvent, info.event);
    },
    eventMouseLeave: () => {
      hideCalHoverCard();
    },
    ...(() => {
      const p = getCalPrefs();
      return {
        slotMinTime: `${String(p.cal_slot_min).padStart(2,'0')}:00:00`,
        slotMaxTime: `${String(p.cal_slot_max).padStart(2,'0')}:00:00`,
        expandRows: !!p.cal_expand_rows,
      };
    })(),
    locale: 'ru',
    firstDay: 1,
    dayHeaderContent: (arg) => {
      const vt = arg.view?.type || '';
      if (vt === 'dayGridMonth') return arg.text;
      const d = arg.date;
      const wds = ['вс','пн','вт','ср','чт','пт','сб'];
      const wdsFull = ['воскресенье','понедельник','вторник','среда','четверг','пятница','суббота'];
      const mSh = ['янв','фев','мар','апр','май','июн','июл','авг','сен','окт','ноя','дек'];
      const dd = String(d.getDate()).padStart(2, '0');
      const mm = String(d.getMonth() + 1).padStart(2, '0');
      const tip = `${wdsFull[d.getDay()]}, ${d.getDate()} ${mSh[d.getMonth()]} ${d.getFullYear()}`;
      if (vt === 'timeGridDay') {
        return { html: `<span class="dh-wrap" title="${tip}"><span class="dh-wd">${wdsFull[d.getDay()]}</span><span class="dh-dt ${arg.isToday ? 'dh-today' : ''}">${d.getDate()} ${mSh[d.getMonth()]}</span></span>` };
      }
      const dtTxt = d.getDate() === 1 ? `${d.getDate()} ${mSh[d.getMonth()]}` : `${dd}.${mm}`;
      return { html: `<span class="dh-wrap" title="${tip}"><span class="dh-wd">${wds[d.getDay()]}</span><span class="dh-dt ${arg.isToday ? 'dh-today' : ''}">${dtTxt}</span></span>` };
    },
    height: '100%',
    nowIndicator: true,
    selectable: true,
    editable: true,
    droppable: true,

    slotDuration: '00:30:00',
    eventTimeFormat: { hour: '2-digit', minute: '2-digit', hour12: false, omitZeroMinute: false },
    allDayText: 'День',
    buttonText: { today: 'Сегодня', month: 'Месяц', week: 'Неделя', day: 'День' },
    customButtons: {
      myPrev: { text: '‹', hint: 'Назад', click: () => stepPrevNextAction(-1) },
      myNext: { text: '›', hint: 'Вперёд', click: () => stepPrevNextAction(1) },
      myToday: { text: 'Сегодня', hint: 'Перейти на сегодня', click: () => goTodayAction() },
    },
    views: {
      timeGridWeek3: {
        type: 'timeGrid',
        visibleRange: (curDate) => {
          const dow = (curDate.getDay() + 6) % 7;
          const mon = new Date(curDate.getFullYear(), curDate.getMonth(), curDate.getDate() - dow);
          const start = new Date(mon.getFullYear(), mon.getMonth(), mon.getDate() - 7);
          const end = new Date(mon.getFullYear(), mon.getMonth(), mon.getDate() + 14);
          return { start, end };
        },
        dateIncrement: { days: 7 },
        buttonText: 'Неделя'
      },
      timeGridRolling: {
        type: 'timeGrid',
        visibleRange: (curDate) => {
          const start = new Date(curDate.getFullYear(), curDate.getMonth(), curDate.getDate() - 14);
          const end = new Date(start.getFullYear(), start.getMonth(), start.getDate() + 42);
          return { start, end };
        },
        dateIncrement: { days: 7 },
        buttonText: 'Лента'
      }
    },
    headerToolbar: { left: 'myPrev,myNext myToday', center: 'title', right: 'dayGridMonth,timeGridWeek3,timeGridRolling,timeGridDay' },

    events: (info, successCb, failCb) => {
      const force = NEXT_FORCE_REFRESH;
      const bypass = NEXT_BYPASS_CLIENT_CACHE;
      NEXT_FORCE_REFRESH = false;
      NEXT_BYPASS_CLIENT_CACHE = false;

      const sMs = info.start.getTime();
      const eMs = info.end.getTime();
      const isMonth = FC_INSTANCE?.view?.type === 'dayGridMonth';
      const hit = (!force && !bypass) ? findCachedWindow(sMs, eMs) : null;
      if (hit) {
        // В режиме Месяца рендерит наша быстрая CSS-Grid карусель (не тратим CPU FullCalendar впустую!)
        successCb(isMonth ? [] : mapRawEventsToFc(filterEventsForRange(hit.events, sMs, eMs)));
        if (isMonth && !isCalGestureActive()) renderCustomMonthCarousel();
        if (Date.now() - hit.fetchedAt > 50000) {
          silentRevalidateCalendar();
        }
        return;
      }

      const win = computeCanonicalWindow(info.start, info.end);
      fetchCalWindow(win, force)
        .then(entry => {
          successCb(isMonth ? [] : mapRawEventsToFc(filterEventsForRange(entry.events, sMs, eMs)));
          if (isMonth && !isCalGestureActive()) renderCustomMonthCarousel();
        })
        .catch(failCb);
    },

    eventContent: (arg) => {
      const ep = arg.event.extendedProps || {};
      const chkHtml = calTaskChkHtml(ep);
      const dlIco = ep.is_deadline ? SVG.flag : '';
      const rawT = (arg.timeText || '').replace(/\s*-\s*/g, '–').trim();
      const durMin = (arg.event.start && arg.event.end)
        ? (arg.event.end.getTime() - arg.event.start.getTime()) / 60000
        : 60;
      const isTimeGrid = arg.view && arg.view.type.startsWith('timeGrid');
      const useStacked = (isTimeGrid && !arg.event.allDay && !!rawT && durMin >= 45);
      if (useStacked) {
        return {
          html: `<div class="fc-event-inner is-stacked"><div class="fc-ev-head">${chkHtml}${dlIco}<span class="fc-ev-time">${esc(rawT)}</span></div><div class="ev-t">${esc(arg.event.title)}</div></div>`
        };
      }
      const shortT = (durMin <= 35 && rawT.includes('–')) ? rawT.split('–')[0] : rawT;
      const timeStr = shortT ? `<span class="fc-ev-time">${esc(shortT)}</span>` : '';
      return {
        html: `<div class="fc-event-inner">${chkHtml}${dlIco}${timeStr}<span class="ev-t">${esc(arg.event.title)}</span></div>`
      };
    },

    eventReceive: async (info) => {
      const ev = info.event;
      const ep = ev.extendedProps || {};
      const colKey = ep.column_key || 'life';
      const cm = COL_META[colKey] || COL_META.life;
      const est = Number(ep.est_minutes || 60);
      const startDate = ev.start;
      const endDate = ev.end || new Date(startDate.getTime() + est * 60000);
      const startIso = ev.allDay ? ev.startStr.slice(0, 10) : localInputToIso(toLocalInputVal(startDate.toISOString()));
      const endIso = ev.allDay
        ? (ev.endStr && ev.endStr.slice(0, 10) > ev.startStr.slice(0, 10) ? ev.endStr.slice(0, 10) : addDaysYmd(ev.startStr, 1))
        : localInputToIso(toLocalInputVal(endDate.toISOString()));

      ev.setProp('backgroundColor', cm.bg);
      ev.setProp('borderColor', cm.color);
      ev.setProp('textColor', 'var(--text)');
      ev.setProp('editable', true);
      if (!ev.end) ev.setEnd(endDate);

      try {
        const resp = await fetch('/api/calendar/events', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({
            title: ev.title, start: startIso, end: endIso, all_day: ev.allDay,
            column_key: colKey, item_type: ep.item_type || 'standalone', item_id: ep.item_id || '', is_deadline: false,
          }),
        });
        if (!resp.ok) throw new Error((await resp.json()).detail || 'Ошибка создания');
        const created = (await resp.json()).event;
        ev.setProp('id', created.id);
        Object.entries(created).forEach(([k, v]) => ev.setExtendedProp(k, v));
        patchClientCacheEvent('upsert', created);
        BOARD.schedules = (BOARD.schedules || []).concat([{
          item_type: created.item_type, item_id: created.item_id, column_key: created.column_key,
          title: created.title, calendar_id: created.calendar_id, gcal_event_id: created.gcal_event_id,
          start_iso: created.start, end_iso: created.end, all_day: created.allDay ? 1 : 0,
          is_deadline: 0, warn_days: created.warn_days,
        }]);
        if (created.item_type === 'task' && created.item_id) {
          const tObj = (BOARD.tasks || []).find(x => String(x.id) === String(created.item_id));
          if (tObj) tObj.due_date = String(created.start || '').slice(0, 10);
        }
        renderBoard();
        if (ACTIVE_FOLDER) renderDrawer();
        showDropPopover(created);
      } catch (err) {
        ev.remove();
        alert('Не удалось добавить событие: ' + err.message);
      }
    },

    eventDrop: async (info) => {
      const ev = info.event;
      const ep = ev.extendedProps || {};
      if (!ep.writable) { info.revert(); return; }
      const endDate = ev.end || new Date(ev.start.getTime() + 3600000);
      const stIso = ev.allDay ? ev.startStr.slice(0, 10) : localInputToIso(toLocalInputVal(ev.start.toISOString()));
      const enIso = ev.allDay
        ? (ev.endStr && ev.endStr.slice(0, 10) > ev.startStr.slice(0, 10) ? ev.endStr.slice(0, 10) : addDaysYmd(ev.startStr, 1))
        : localInputToIso(toLocalInputVal(endDate.toISOString()));
      ev.setExtendedProp('start', stIso);
      ev.setExtendedProp('end', enIso);
      ev.setExtendedProp('allDay', ev.allDay);
      try {
        const r = await fetch('/api/calendar/events', {
          method: 'PATCH', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({ calendar_id: ep.calendar_id, gcal_event_id: ep.gcal_event_id, start: stIso, end: enIso, all_day: ev.allDay }),
        });
        if (!r.ok) throw new Error('Ошибка переноса');
        patchClientCacheEvent('patch', { id: ev.id, start: stIso, end: enIso, allDay: ev.allDay });
        const sc = (BOARD.schedules || []).find(s => s.calendar_id === ep.calendar_id && s.gcal_event_id === ep.gcal_event_id);
        if (sc) {
          sc.start_iso = stIso; sc.end_iso = enIso; sc.all_day = ev.allDay ? 1 : 0;
          if (sc.item_type === 'task' && sc.item_id) {
            const tObj = (BOARD.tasks || []).find(x => String(x.id) === String(sc.item_id));
            if (tObj) tObj.due_date = stIso.slice(0, 10);
          }
          renderBoard(); if (ACTIVE_FOLDER) renderDrawer();
        }
        showToast('Время события обновлено');
      } catch (err) {
        info.revert();
        alert(err.message);
      }
    },

    eventResize: async (info) => {
      const ev = info.event;
      const ep = ev.extendedProps || {};
      if (!ep.writable) { info.revert(); return; }
      const stIso = localInputToIso(toLocalInputVal(ev.start.toISOString()));
      const enIso = localInputToIso(toLocalInputVal(ev.end.toISOString()));
      ev.setExtendedProp('start', stIso);
      ev.setExtendedProp('end', enIso);
      try {
        const r = await fetch('/api/calendar/events', {
          method: 'PATCH', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({ calendar_id: ep.calendar_id, gcal_event_id: ep.gcal_event_id, start: stIso, end: enIso, all_day: false }),
        });
        if (!r.ok) throw new Error('Ошибка изменения длительности');
        patchClientCacheEvent('patch', { id: ev.id, start: stIso, end: enIso, allDay: false });
        const sc = (BOARD.schedules || []).find(s => s.calendar_id === ep.calendar_id && s.gcal_event_id === ep.gcal_event_id);
        if (sc) { sc.start_iso = stIso; sc.end_iso = enIso; renderBoard(); if (ACTIVE_FOLDER) renderDrawer(); }
        showToast('Длительность обновлена');
      } catch (err) {
        info.revert();
        alert(err.message);
      }
    },

    select: (info) => {
      openNewEventModal(info.startStr, info.endStr, info.allDay);
    },

    eventClick: (info) => {
      hideCalHoverCard();
      openEditEventModal(info.event.extendedProps || {});
    },
  });
  FC_INSTANCE.render();

  const calMainEl = document.querySelector('.cal-main');
  if (calMainEl && window.ResizeObserver) {
    let rafId = 0;
    const ro = new ResizeObserver(() => {
      if (!FC_INSTANCE || CUR_VIEW !== 'calendar') return;
      cancelAnimationFrame(rafId);
      rafId = requestAnimationFrame(() => {
        if (FC_INSTANCE.view && FC_INSTANCE.view.type === 'dayGridMonth') {
          if (MONTH_SWIPE.state === 'idle') renderCustomMonthCarousel();
        } else {
          FC_INSTANCE.updateSize();
          layoutActiveStripIfNeeded(false);
        }
      });
    });
    ro.observe(calMainEl);
  }
}

/* --- Единый движок полосы для «Ленты» (42 дня) и «Недели» (21 день, 3 недели Пн–Вс) --- */
let _STRIP_COL_W = 0;
let _STRIP_AXIS_W = 52;
let _STRIP_VIS_DAYS = 7;
let _STRIP_TOTAL_DAYS = 0;
let _STRIP_MODE = '';
let _ROLL_VIS_DAYS = Number(localStorage.getItem('plan_roll_days') || 7);
let _ROLL_ANCHOR_DATE = null;
let _ROLL_REBASE_LOCK = false;
let _WEEK_REBASING = false;
let _PRESERVE_SCROLL_TOP = null;

function layoutActiveStripIfNeeded(resetIfFresh = false) {
  if (!FC_INSTANCE || !FC_INSTANCE.view) return;
  const vt = FC_INSTANCE.view.type;
  if (vt === 'timeGridRolling') {
    layoutStripView({ mode: 'rolling', resetToToday: resetIfFresh });
  } else if (vt === 'timeGridWeek3') {
    layoutStripView({ mode: 'week', resetToToday: false });
  } else if (vt === 'dayGridMonth') {
    renderCustomMonthCarousel();
  }
}

function setRollingDays(n) {
  _ROLL_VIS_DAYS = n;
  localStorage.setItem('plan_roll_days', String(n));
  if (FC_INSTANCE && FC_INSTANCE.view && FC_INSTANCE.view.type === 'timeGridRolling') {
    layoutStripView({ mode: 'rolling', resetToToday: false });
  }
}

function clearStripWidths() {
  const calEl = document.getElementById('calendar-el');
  if (!calEl) return;
  const harness = calEl.querySelector('.fc-view-harness');
  if (harness) {
    harness.style.marginLeft = '';
    harness.scrollLeft = 0;
  }
  const titleEl = calEl.querySelector('.fc-toolbar-title');
  if (titleEl && FC_INSTANCE?.view?.type !== 'dayGridMonth') {
    titleEl.removeAttribute('data-strip-title');
  }
  calEl.querySelectorAll('.fc-scrollgrid, .fc-col-header, .fc-daygrid-body, .fc-daygrid-body > table, .fc-timegrid-body, .fc-timegrid-slots > table, .fc-timegrid-cols > table, .fc-col-header th.fc-col-header-cell, .fc-timegrid-col, .fc-daygrid-day')
    .forEach(el => { el.style.width = ''; el.style.minWidth = ''; el.style.maxWidth = ''; });
  _STRIP_COL_W = 0;
  _STRIP_TOTAL_DAYS = 0;
  _STRIP_MODE = '';
}

function setStripTitleText(visStart, visEnd) {
  const titleEl = document.querySelector('#calendar-el .fc-toolbar-title');
  if (!titleEl) return;
  const mNames = ['янв.','февр.','мар.','апр.','мая','июн.','июл.','авг.','сент.','окт.','нояб.','дек.'];
  let txt;
  if (visStart.getMonth() === visEnd.getMonth() && visStart.getFullYear() === visEnd.getFullYear()) {
    txt = `${visStart.getDate()} – ${visEnd.getDate()} ${mNames[visEnd.getMonth()]} ${visEnd.getFullYear()} г.`;
  } else if (visStart.getFullYear() === visEnd.getFullYear()) {
    txt = `${visStart.getDate()} ${mNames[visStart.getMonth()]} – ${visEnd.getDate()} ${mNames[visEnd.getMonth()]} ${visEnd.getFullYear()} г.`;
  } else {
    txt = `${visStart.getDate()} ${mNames[visStart.getMonth()]} ${visStart.getFullYear()} – ${visEnd.getDate()} ${mNames[visEnd.getMonth()]} ${visEnd.getFullYear()} г.`;
  }
  titleEl.setAttribute('data-strip-title', txt);
}

function updateStripTitle(harness, forcedStartIdx = null) {
  if (!FC_INSTANCE || !FC_INSTANCE.view || !_STRIP_COL_W) return;
  const vt = FC_INSTANCE.view.type;
  if (vt !== 'timeGridRolling' && vt !== 'timeGridWeek3') return;
  const startDt = FC_INSTANCE.view.activeStart;
  const idx = (forcedStartIdx !== null)
    ? forcedStartIdx
    : Math.max(0, Math.round(harness.scrollLeft / _STRIP_COL_W));
  const visDays = Number(_STRIP_VIS_DAYS || 7);
  const visStart = new Date(startDt.getFullYear(), startDt.getMonth(), startDt.getDate() + idx);
  const visEnd = new Date(visStart.getFullYear(), visStart.getMonth(), visStart.getDate() + visDays - 1);
  setStripTitleText(visStart, visEnd);
}

function syncStripLeftAxis(calEl, axisW) {
  const harness = calEl.querySelector('.fc-view-harness');
  const fcBodyScroller = calEl.querySelector('.fc-scrollgrid-section-body .fc-scroller');
  const fcHeader = calEl.querySelector('.fc-scrollgrid-section-header');
  const fcGrid = calEl.querySelector('.fc-scrollgrid');
  const slotsTable = calEl.querySelector('.fc-timegrid-slots > table') || calEl.querySelector('.fc-timegrid-slots');
  if (!harness || !fcBodyScroller || !slotsTable) return;

  const calRect = calEl.getBoundingClientRect();
  const harnessRect = harness.getBoundingClientRect();
  const bodyRect = fcBodyScroller.getBoundingClientRect();
  const hdrRect = fcHeader ? fcHeader.getBoundingClientRect() : null;
  if (harnessRect.height < 40 || bodyRect.height < 40) return;

  const slotRows = calEl.querySelectorAll('.fc-timegrid-slots tr');
  const slotCnt = slotRows.length;
  if (!slotCnt) return;

  const heights = [];
  for (let idx = 0; idx < slotCnt; idx++) {
    const h = slotRows[idx].getBoundingClientRect().height;
    if (!h || h <= 0) return;
    heights.push(h);
  }

  let overlay = document.getElementById('roll-axis-overlay');
  if (!overlay) {
    overlay = document.createElement('div');
    overlay.id = 'roll-axis-overlay';
    overlay.innerHTML = '<div id="roll-axis-hdr">МСК</div><div id="roll-axis-allday">День</div><div id="roll-axis-body"></div>';
    calEl.appendChild(overlay);
  }

  // Вычисляем точный верх таблицы слотов относительно верха harness при scrollTop = 0
  const slotsTopAtZero = slotsTable.getBoundingClientRect().top + fcBodyScroller.scrollTop;
  const totalTopOffset = Math.max(24, slotsTopAtZero - harnessRect.top);
  const hdrH = hdrRect ? Math.max(24, Math.min(totalTopOffset, hdrRect.bottom - harnessRect.top)) : 32;
  const allDayH = Math.max(0, totalTopOffset - hdrH);

  overlay.style.top = (harnessRect.top - calRect.top).toFixed(2) + 'px';
  overlay.style.height = Math.max(120, harness.clientHeight).toFixed(2) + 'px';
  overlay.style.width = axisW + 'px';

  const axisHdr = document.getElementById('roll-axis-hdr');
  const axisAllDay = document.getElementById('roll-axis-allday');
  const axisBody = document.getElementById('roll-axis-body');

  axisHdr.style.height = hdrH.toFixed(2) + 'px';
  if (allDayH > 6) {
    axisAllDay.style.display = 'flex';
    axisAllDay.style.height = allDayH.toFixed(2) + 'px';
    axisBody.style.marginTop = '0px';
  } else {
    axisAllDay.style.display = 'none';
    axisBody.style.marginTop = allDayH.toFixed(2) + 'px';
  }

  const firstLbl = slotRows[0]?.querySelector('.fc-timegrid-slot-label-cushion')?.textContent?.trim() || '';
  const lastLbl = slotRows[slotCnt - 1]?.querySelector('.fc-timegrid-slot-label-cushion')?.textContent?.trim() || '';
  const cacheSig = firstLbl + '|' + lastLbl + '|' + heights.map(h => h.toFixed(2)).join(',');
  if (axisBody.dataset.sig !== cacheSig) {
    axisBody.dataset.sig = cacheSig;
    let slotsHtml = '';
    for (let idx = 0; idx < slotCnt; idx++) {
      const tr = slotRows[idx];
      const isMajor = (idx % 2 === 0);
      const lblEl = tr.querySelector('.fc-timegrid-slot-label-cushion');
      const txt = lblEl ? lblEl.textContent.trim() : '';
      slotsHtml += `<div class="roll-axis-slot ${isMajor ? 'major' : ''}" style="height:${heights[idx].toFixed(2)}px;">${esc(txt)}</div>`;
    }
    axisBody.innerHTML = slotsHtml;
  }
  axisBody.scrollTop = fcBodyScroller.scrollTop;

  if (!fcBodyScroller._axisBound) {
    fcBodyScroller._axisBound = true;
    fcBodyScroller.addEventListener('scroll', () => {
      const ab = document.getElementById('roll-axis-body');
      if (ab) ab.scrollTop = fcBodyScroller.scrollTop;
    }, { passive: true });
    overlay.addEventListener('wheel', (e) => {
      if (Math.abs(e.deltaY) >= Math.abs(e.deltaX)) {
        fcBodyScroller.scrollTop += e.deltaY;
        e.preventDefault();
      }
    }, { passive: false });
    if (window.ResizeObserver) {
      let axRaf = 0;
      const axRo = new ResizeObserver(() => {
        if (!FC_INSTANCE || !FC_INSTANCE.view) return;
        const vt = FC_INSTANCE.view.type;
        if (vt !== 'timeGridRolling' && vt !== 'timeGridWeek3') return;
        cancelAnimationFrame(axRaf);
        axRaf = requestAnimationFrame(() => syncStripLeftAxis(calEl, _STRIP_AXIS_W));
      });
      axRo.observe(fcBodyScroller);
      if (fcGrid) axRo.observe(fcGrid);
      if (fcHeader) axRo.observe(fcHeader);
    }
  }
}

function layoutStripView({ mode, resetToToday = false }) {
  const calEl = document.getElementById('calendar-el');
  if (!calEl || !FC_INSTANCE || !FC_INSTANCE.view) return;
  const isRoll = (mode === 'rolling' && FC_INSTANCE.view.type === 'timeGridRolling');
  const isWeek = (mode === 'week' && FC_INSTANCE.view.type === 'timeGridWeek3');
  if (!isRoll && !isWeek) return;

  const harness = calEl.querySelector('.fc-view-harness');
  const sg = calEl.querySelector('.fc-scrollgrid');
  if (!harness || !sg) return;

  if (isRoll) {
    const rSel = document.getElementById('roll-days-sel');
    if (rSel) rSel.value = String(_ROLL_VIS_DAYS);
  }

  const availW = calEl.clientWidth;
  if (availW < 200) return;

  const isNarrowMob = (availW < 540);
  const visDays = isRoll
    ? (isNarrowMob ? Math.min(3, Number(_ROLL_VIS_DAYS || 3)) : ((availW < 640 && _ROLL_VIS_DAYS > 5) ? 5 : Number(_ROLL_VIS_DAYS || 7)))
    : 7;
  const baseAxis = isNarrowMob ? 34 : 52;
  const minColW = (isWeek && isNarrowMob) ? 38 : 68;
  const colW = Math.max(minColW, Math.floor((availW - baseAxis) / visDays));
  const axisW = availW - visDays * colW;
  const totalDays = calEl.querySelectorAll('.fc-col-header th.fc-col-header-cell').length || (isRoll ? 42 : 21);
  const totalW = totalDays * colW;

  const prevColW = _STRIP_COL_W;
  const prevMode = _STRIP_MODE;
  const prevTotal = _STRIP_TOTAL_DAYS;
  const prevIdx = (prevColW > 0 && prevMode === mode) ? Math.round(harness.scrollLeft / prevColW) : null;
  const geoChanged = (prevColW !== colW || prevMode !== mode || prevTotal !== totalDays);

  _STRIP_COL_W = colW;
  _STRIP_AXIS_W = axisW;
  _STRIP_VIS_DAYS = visDays;
  _STRIP_TOTAL_DAYS = totalDays;
  _STRIP_MODE = mode;

  harness.style.marginLeft = axisW + 'px';
  calEl.querySelectorAll('.fc-scrollgrid, .fc-col-header, .fc-daygrid-body, .fc-daygrid-body > table, .fc-timegrid-body, .fc-timegrid-slots > table, .fc-timegrid-cols > table')
    .forEach(el => {
      el.style.width = totalW + 'px';
      el.style.minWidth = totalW + 'px';
    });
  calEl.querySelectorAll('.fc-col-header th.fc-col-header-cell, .fc-timegrid-col, .fc-daygrid-day')
    .forEach(el => {
      el.style.width = colW + 'px';
      el.style.minWidth = colW + 'px';
      el.style.maxWidth = colW + 'px';
    });

  if (isWeek) {
    if (WEEK_SWIPE.state === 'idle' || _WEEK_REBASING) {
      harness.scrollLeft = 7 * colW;
    }
    updateStripTitle(harness, 7);
  } else {
    const activeSt = FC_INSTANCE.view.activeStart;
    if (resetToToday) {
      const today = new Date();
      const tMid = new Date(today.getFullYear(), today.getMonth(), today.getDate());
      const diffDays = Math.round((tMid - activeSt) / 86400000);
      const clampIdx = Math.max(0, Math.min(totalDays - visDays, diffDays));
      harness.scrollLeft = clampIdx * colW;
    } else if (_ROLL_ANCHOR_DATE) {
      const diffDays = Math.round((_ROLL_ANCHOR_DATE - activeSt) / 86400000);
      const clampIdx = Math.max(0, Math.min(totalDays - visDays, diffDays));
      harness.scrollLeft = clampIdx * colW;
      _ROLL_ANCHOR_DATE = null;
    } else if (geoChanged && prevIdx !== null) {
      const clampIdx = Math.max(0, Math.min(totalDays - visDays, prevIdx));
      harness.scrollLeft = clampIdx * colW;
    }
    updateStripTitle(harness);
  }

  const fcBodyScroller = calEl.querySelector('.fc-scrollgrid-section-body .fc-scroller');
  if (fcBodyScroller && _PRESERVE_SCROLL_TOP !== null) {
    fcBodyScroller.scrollTop = _PRESERVE_SCROLL_TOP;
    _PRESERVE_SCROLL_TOP = null;
  }
  syncStripLeftAxis(calEl, axisW);
  requestAnimationFrame(renderCalBottomStrip);

  if (!harness._rollBound) {
    harness._rollBound = true;
    let settleTm = 0;

    const onRollSettled = () => {
      if (!FC_INSTANCE || !FC_INSTANCE.view || FC_INSTANCE.view.type !== 'timeGridRolling' || _ROLL_REBASE_LOCK || !_STRIP_COL_W) return;
      const tot = calEl.querySelectorAll('.fc-col-header th.fc-col-header-cell').length || 42;
      const vis = _STRIP_VIS_DAYS || 7;
      const maxIdx = Math.max(0, tot - vis);
      const curIdx = Math.max(0, Math.min(maxIdx, Math.round(harness.scrollLeft / _STRIP_COL_W)));
      const targetLeft = curIdx * _STRIP_COL_W;

      if (Math.abs(harness.scrollLeft - targetLeft) > 1.5) {
        harness.scrollTo({ left: targetLeft, behavior: 'smooth' });
        return;
      }

      updateStripTitle(harness, curIdx);
      if (curIdx <= 5 || curIdx >= tot - vis - 5) {
        const fcBody = calEl.querySelector('.fc-scrollgrid-section-body .fc-scroller');
        _PRESERVE_SCROLL_TOP = fcBody ? fcBody.scrollTop : null;
        const st = FC_INSTANCE.view.activeStart;
        _ROLL_ANCHOR_DATE = new Date(st.getFullYear(), st.getMonth(), st.getDate() + curIdx);
        const newCenter = new Date(_ROLL_ANCHOR_DATE.getFullYear(), _ROLL_ANCHOR_DATE.getMonth(), _ROLL_ANCHOR_DATE.getDate() + 3);
        _ROLL_REBASE_LOCK = true;
        FC_INSTANCE.gotoDate(newCenter);
        _ROLL_REBASE_LOCK = false;
      }
    };

    harness.addEventListener('scroll', () => {
      if (!FC_INSTANCE || !FC_INSTANCE.view) return;
      syncBottomStripScroll(harness.scrollLeft);
      if (FC_INSTANCE.view.type !== 'timeGridRolling' || _ROLL_REBASE_LOCK) return;
      hideCalHoverCard();
      updateStripTitle(harness);
      clearTimeout(settleTm);
      settleTm = setTimeout(onRollSettled, 155);
    }, { passive: true });

    harness.addEventListener('scrollend', () => {
      if (!FC_INSTANCE || !FC_INSTANCE.view || FC_INSTANCE.view.type !== 'timeGridRolling' || _ROLL_REBASE_LOCK) return;
      clearTimeout(settleTm);
      onRollSettled();
    });
  }
}

function stepRollingByDays(deltaDays) {
  const calEl = document.getElementById('calendar-el');
  const harness = calEl?.querySelector('.fc-view-harness');
  if (!harness || !_STRIP_COL_W || !FC_INSTANCE?.view || !deltaDays) return;
  const tot = calEl.querySelectorAll('.fc-col-header th.fc-col-header-cell').length || 42;
  const vis = _STRIP_VIS_DAYS || 7;
  const curIdx = Math.round(harness.scrollLeft / _STRIP_COL_W);
  const baseIdx = (harness._rollTargetIdx !== undefined && (Date.now() - (harness._rollTargetTs || 0)) < 320)
    ? harness._rollTargetIdx
    : curIdx;
  const rawTarget = baseIdx + deltaDays;
  if (rawTarget < 0 || rawTarget > tot - vis) {
    harness._rollTargetIdx = undefined;
    const fcBody = calEl.querySelector('.fc-scrollgrid-section-body .fc-scroller');
    _PRESERVE_SCROLL_TOP = fcBody ? fcBody.scrollTop : null;
    const st = FC_INSTANCE.view.activeStart;
    _ROLL_ANCHOR_DATE = new Date(st.getFullYear(), st.getMonth(), st.getDate() + rawTarget);
    const newCenter = new Date(_ROLL_ANCHOR_DATE.getFullYear(), _ROLL_ANCHOR_DATE.getMonth(), _ROLL_ANCHOR_DATE.getDate() + 3);
    _ROLL_REBASE_LOCK = true;
    FC_INSTANCE.gotoDate(newCenter);
    _ROLL_REBASE_LOCK = false;
    return;
  }
  harness._rollTargetIdx = rawTarget;
  harness._rollTargetTs = Date.now();
  harness.scrollTo({ left: rawTarget * _STRIP_COL_W, behavior: 'smooth' });
}

function stepRollingByPages(dir) {
  stepRollingByDays(dir * (_STRIP_VIS_DAYS || 7));
}

/* --- Физические жесты для Недели и общие утилиты скорости/антиинерции --- */
const WEEK_SWIPE = {
  state: 'idle',
  rawAccum: 0, dragPx: 0, recent: [], commitDir: 0, minTailAbs: 9999,
  commitTs: 0, settleTm: 0, drainTm: 0, rafId: 0,
};

const MONTH_SWIPE = {
  state: 'idle',
  rawAccum: 0, dragPx: 0, recent: [], commitDir: 0, minTailAbs: 9999,
  commitTs: 0, settleTm: 0, drainTm: 0, rafId: 0,
};

function isCalGestureActive() {
  return WEEK_SWIPE.state === 'dragging' || WEEK_SWIPE.state === 'animating'
      || MONTH_SWIPE.state === 'dragging' || MONTH_SWIPE.state === 'animating';
}

function normWheelDelta(val, mode) {
  if (mode === 1) return val * 32;
  if (mode === 2) return val * 400;
  return val;
}

function pushVelocitySample(stObj, now, d, windowMs = 160) {
  stObj.recent.push({ t: now, d });
  const cut = now - windowMs;
  while (stObj.recent.length > 0 && stObj.recent[0].t < cut) {
    stObj.recent.shift();
  }
  let sum = 0, peak = 0;
  for (let i = 0; i < stObj.recent.length; i++) {
    sum += stObj.recent[i].d;
    const a = Math.abs(stObj.recent[i].d);
    if (a > peak) peak = a;
  }
  return { winSum: sum, winAbs: Math.abs(sum), winPeak: peak, winCount: stObj.recent.length };
}

function scheduleDrainEnd(stObj, ms = 185) {
  clearTimeout(stObj.drainTm);
  stObj.drainTm = setTimeout(() => {
    stObj.state = 'idle';
    stObj.rawAccum = 0;
    stObj.dragPx = 0;
    stObj.recent = [];
    stObj.minTailAbs = 9999;
  }, ms);
}

function shouldBreakDrain(stObj, now, d) {
  const absD = Math.abs(d);
  const dir = d > 0 ? 1 : -1;
  if (dir !== stObj.commitDir && absD >= 8) return true;
  if (absD < stObj.minTailAbs) stObj.minTailAbs = absD;
  if ((now - stObj.commitTs) >= 340 && absD >= 22 && absD > (stObj.minTailAbs * 2.2 + 10)) {
    return true;
  }
  return false;
}

function animateWeekScrollTo(harness, targetLeft, durationMs, onDone) {
  cancelAnimationFrame(WEEK_SWIPE.rafId);
  const startLeft = harness.scrollLeft;
  const delta = targetLeft - startLeft;
  if (Math.abs(delta) < 1) {
    harness.scrollLeft = targetLeft;
    if (onDone) onDone();
    return;
  }
  const t0 = performance.now();
  const tick = (now) => {
    const p = Math.min(1, (now - t0) / durationMs);
    const ease = 1 - Math.pow(1 - p, 3);
    harness.scrollLeft = startLeft + delta * ease;
    syncBottomStripScroll(harness.scrollLeft);
    if (p < 1) {
      WEEK_SWIPE.rafId = requestAnimationFrame(tick);
    } else {
      harness.scrollLeft = targetLeft;
      syncBottomStripScroll(harness.scrollLeft);
      if (onDone) onDone();
    }
  };
  WEEK_SWIPE.rafId = requestAnimationFrame(tick);
}

function animateWeekStep(dir) {
  if (WEEK_SWIPE.state === 'animating') return;
  const calEl = document.getElementById('calendar-el');
  const harness = calEl?.querySelector('.fc-view-harness');
  if (!harness || !_STRIP_COL_W || !FC_INSTANCE?.view || FC_INSTANCE.view.type !== 'timeGridWeek3') return;

  hideCalHoverCard();
  clearTimeout(WEEK_SWIPE.settleTm);
  clearTimeout(WEEK_SWIPE.drainTm);
  WEEK_SWIPE.state = 'animating';
  WEEK_SWIPE.commitDir = dir;
  WEEK_SWIPE.commitTs = Date.now();
  WEEK_SWIPE.minTailAbs = 9999;

  const pageW = 7 * _STRIP_COL_W;
  const targetLeft = dir > 0 ? (2 * pageW) : 0;
  updateStripTitle(harness, dir > 0 ? 14 : 0);

  animateWeekScrollTo(harness, targetLeft, 240, () => {
    const fcBody = calEl.querySelector('.fc-scrollgrid-section-body .fc-scroller');
    _PRESERVE_SCROLL_TOP = fcBody ? fcBody.scrollTop : null;
    const st = FC_INSTANCE.view.activeStart;
    const targetMon = new Date(st.getFullYear(), st.getMonth(), st.getDate() + 7 + dir * 7);
    _WEEK_REBASING = true;
    FC_INSTANCE.gotoDate(targetMon);
    _WEEK_REBASING = false;
    WEEK_SWIPE.state = 'draining';
    scheduleDrainEnd(WEEK_SWIPE, 185);
  });
}

function springWeekBack() {
  const calEl = document.getElementById('calendar-el');
  const harness = calEl?.querySelector('.fc-view-harness');
  if (!harness || !_STRIP_COL_W) { WEEK_SWIPE.state = 'idle'; return; }
  WEEK_SWIPE.state = 'springing';
  animateWeekScrollTo(harness, 7 * _STRIP_COL_W, 180, () => {
    if (WEEK_SWIPE.state === 'springing') {
      WEEK_SWIPE.state = 'idle';
      WEEK_SWIPE.rawAccum = 0;
      WEEK_SWIPE.dragPx = 0;
      WEEK_SWIPE.recent = [];
    }
  });
}

function syncCalSwipeLock() {
  const calEl = document.getElementById('calendar-el');
  const vt = FC_INSTANCE?.view?.type || '';
  const isHorizView = (CUR_VIEW === 'calendar') && (vt === 'timeGridWeek3' || vt === 'timeGridRolling');
  const hovered = !!(calEl && (calEl._ptrInside || calEl.matches(':hover')));
  document.documentElement.classList.toggle('cal-swipe-lock', isHorizView && hovered);
}

function bindCalGestures() {
  const calEl = document.getElementById('calendar-el');
  if (calEl && !calEl._lockHoverBound) {
    calEl._lockHoverBound = true;
    calEl.addEventListener('mouseenter', () => { calEl._ptrInside = true; syncCalSwipeLock(); });
    calEl.addEventListener('mouseleave', () => { calEl._ptrInside = false; syncCalSwipeLock(); });
  }
  const harness = calEl?.querySelector('.fc-view-harness');
  if (!harness || harness._gesturesBound) return;
  harness._gesturesBound = true;

  harness.addEventListener('wheel', (e) => {
    if (!FC_INSTANCE || !FC_INSTANCE.view) return;
    const vt = FC_INSTANCE.view.type;
    if (vt === 'timeGridRolling') {
      if (document.querySelector('.fc-popover')) return;
      const dxR = normWheelDelta(e.deltaX, e.deltaMode);
      const dyR = normWheelDelta(e.deltaY, e.deltaMode);
      if (e.shiftKey && Math.abs(dyR) > 0 && Math.abs(dxR) < 1 && _STRIP_COL_W > 0) {
        e.preventDefault();
        stepRollingByDays(dyR > 0 ? 1 : -1);
      }
      return;
    }
    if (vt !== 'timeGridWeek3') return;
    if (document.querySelector('.fc-popover')) return;

    const dx = normWheelDelta(e.deltaX, e.deltaMode);
    const dy = normWheelDelta(e.deltaY, e.deltaMode);
    const effDx = (Math.abs(dx) > 0) ? dx : (e.shiftKey ? dy : 0);
    const absDx = Math.abs(effDx);
    const absDy = Math.abs(dy);

    // Захватываем горизонтальный свайп с самого 1-го пикселя, чтобы Chrome/Safari не угнали его в историю «Назад»
    const isHoriz = e.shiftKey ? (absDx > 0) : (absDx > 0 && absDx >= absDy * 0.95);
    if (WEEK_SWIPE.state === 'dragging' && absDx > 0) {
      e.preventDefault();
    } else if (!isHoriz) {
      return;
    } else {
      e.preventDefault();
    }
    if (absDx < 0.8) return;

    const now = Date.now();
    if (WEEK_SWIPE.state === 'animating') {
      const a = Math.abs(effDx);
      if (a < WEEK_SWIPE.minTailAbs) WEEK_SWIPE.minTailAbs = a;
      return;
    }
    if (WEEK_SWIPE.state === 'draining') {
      if (!shouldBreakDrain(WEEK_SWIPE, now, effDx)) {
        scheduleDrainEnd(WEEK_SWIPE, 185);
        return;
      }
      clearTimeout(WEEK_SWIPE.drainTm);
      WEEK_SWIPE.state = 'idle';
    }
    if (WEEK_SWIPE.state === 'springing') {
      cancelAnimationFrame(WEEK_SWIPE.rafId);
      WEEK_SWIPE.state = 'idle';
    }

    const pageW = 7 * (_STRIP_COL_W || 120);
    if (WEEK_SWIPE.state === 'idle') {
      hideCalHoverCard();
      WEEK_SWIPE.state = 'dragging';
      WEEK_SWIPE.rawAccum = 0;
      WEEK_SWIPE.dragPx = harness.scrollLeft - pageW;
      WEEK_SWIPE.recent = [];
    }

    WEEK_SWIPE.rawAccum += effDx;
    const vel = pushVelocitySample(WEEK_SWIPE, now, effDx, 160);
    const deadzone = 16;
    const absRaw = Math.abs(WEEK_SWIPE.rawAccum);
    if (absRaw > deadzone) {
      const sign = WEEK_SWIPE.rawAccum > 0 ? 1 : -1;
      const net = (absRaw - deadzone) * sign;
      WEEK_SWIPE.dragPx = Math.max(-pageW * 0.92, Math.min(pageW * 0.92, net));
      harness.scrollLeft = pageW + WEEK_SWIPE.dragPx;
      syncBottomStripScroll(harness.scrollLeft);
    }

    clearTimeout(WEEK_SWIPE.settleTm);
    const farDrag = Math.abs(WEEK_SWIPE.dragPx) >= Math.max(180, pageW * 0.25);
    const briskFlick = (vel.winCount >= 3 && vel.winAbs >= 165 && vel.winPeak >= 24)
                    || (vel.winCount >= 2 && vel.winAbs >= 210);

    if (farDrag || briskFlick) {
      animateWeekStep(WEEK_SWIPE.rawAccum > 0 ? 1 : -1);
    } else {
      WEEK_SWIPE.settleTm = setTimeout(springWeekBack, 120);
    }
  }, { passive: false });

  // Сенсорный горизонтальный свайп для Недели на телефоне / iPad
  let _twX0 = 0, _twY0 = 0, _twT0 = 0, _twMode = '';
  harness.addEventListener('touchstart', (e) => {
    if (e.touches.length !== 1 || FC_INSTANCE?.view?.type !== 'timeGridWeek3' || WEEK_SWIPE.state === 'animating') return;
    _twX0 = e.touches[0].clientX;
    _twY0 = e.touches[0].clientY;
    _twT0 = Date.now();
    _twMode = 'pending';
  }, { passive: true });
  harness.addEventListener('touchmove', (e) => {
    if (!_twMode || e.touches.length !== 1 || FC_INSTANCE?.view?.type !== 'timeGridWeek3') return;
    const dx = _twX0 - e.touches[0].clientX;
    const dy = _twY0 - e.touches[0].clientY;
    if (_twMode === 'pending') {
      if (Math.abs(dx) < 10 && Math.abs(dy) < 10) return;
      _twMode = (Math.abs(dx) > Math.abs(dy) * 1.15) ? 'horiz' : 'vert';
    }
    if (_twMode !== 'horiz') return;
    e.preventDefault();
    const pageW = 7 * (_STRIP_COL_W || 100);
    WEEK_SWIPE.state = 'dragging';
    WEEK_SWIPE.dragPx = Math.max(-pageW * 0.9, Math.min(pageW * 0.9, dx));
    harness.scrollLeft = pageW + WEEK_SWIPE.dragPx;
  }, { passive: false });
  harness.addEventListener('touchend', () => {
    const wasH = (_twMode === 'horiz');
    _twMode = '';
    if (!wasH || WEEK_SWIPE.state !== 'dragging') return;
    const pageW = 7 * (_STRIP_COL_W || 100);
    const dtMs = Math.max(30, Date.now() - _twT0);
    const speed = Math.abs(WEEK_SWIPE.dragPx) / dtMs;
    if (Math.abs(WEEK_SWIPE.dragPx) >= Math.min(130, pageW * 0.22) || (Math.abs(WEEK_SWIPE.dragPx) >= 45 && speed >= 0.45)) {
      animateWeekStep(WEEK_SWIPE.dragPx > 0 ? 1 : -1);
    } else {
      springWeekBack();
    }
  }, { passive: true });
}

/* --- Hover-карточка для событий (при наведении на сам текст) и для даты (при наведении на ячейку) --- */
let _HOVER_MODE = ''; // '' | 'event' | 'day'
let _HOVER_KEY = '';

function placeCalHoverCard(ev) {
  const card = document.getElementById('cal-hover-card');
  if (!card) return;
  card.style.display = 'block';
  const cw = card.offsetWidth || 320;
  const ch = card.offsetHeight || 160;
  let x = ev.clientX + 16;
  let y = ev.clientY + 14;
  if (x + cw > window.innerWidth - 12) x = ev.clientX - cw - 14;
  if (y + ch > window.innerHeight - 12) y = window.innerHeight - ch - 12;
  card.style.left = Math.max(10, x) + 'px';
  card.style.top = Math.max(10, y) + 'px';
}

function hideCalHoverCard() {
  _HOVER_MODE = '';
  _HOVER_KEY = '';
  const card = document.getElementById('cal-hover-card');
  if (card) card.style.display = 'none';
}

function showRawEventHover(jsEv, ev) {
  const card = document.getElementById('cal-hover-card');
  if (!card || !ev) return;
  _HOVER_MODE = 'event';
  _HOVER_KEY = ev.id || '';
  const cm = COL_META[ev.column_key] || COL_META.life;
  const st = ev.start ? new Date(ev.start.length === 10 ? (ev.start + 'T00:00:00') : ev.start) : null;
  const en = ev.end ? new Date(ev.end.length === 10 ? (ev.end + 'T00:00:00') : ev.end) : null;
  const fmtT = (d) => `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
  const dStr = st ? st.toLocaleDateString('ru-RU', { weekday: 'short', day: 'numeric', month: 'long' }) : '';
  const tStr = ev.allDay ? 'Весь день' : (st ? `${fmtT(st)}${en ? ' – ' + fmtT(en) : ''}` : '');

  let dlHtml = '';
  if (ev.is_deadline && st) {
    const todayMid = new Date(); todayMid.setHours(0,0,0,0);
    const evMid = new Date(st.getFullYear(), st.getMonth(), st.getDate());
    const diff = Math.round((evMid - todayMid) / 86400000);
    const dTxt = diff < 0 ? `просрочено ${Math.abs(diff)} дн.` : (diff === 0 ? 'сегодня' : (diff === 1 ? 'завтра' : `через ${diff} дн.`));
    dlHtml = `<span class="badge badge-dl">${SVG.flag} Дедлайн · ${dTxt}</span>`;
  }

  card.innerHTML = `
    <div class="chc-title">${esc(ev.title)}</div>
    <div class="chc-sub"><span>${esc(dStr)} · <strong>${esc(tStr)}</strong></span></div>
    <div class="chc-sub">
      <span class="badge"><span class="chc-dot" style="background:${ev.custom_color || cm.color}"></span>${esc(ev.column_key === 'external_google' ? (ev.calendar_name || cm.label) : cm.label)}</span>
      ${ev.calendar_name && ev.column_key !== 'external_google' ? `<span class="badge">${esc(ev.calendar_name)}</span>` : ''}
      ${!ev.writable ? '<span class="badge">чтение</span>' : ''}
      ${dlHtml}
    </div>
    ${ev.description ? `<div class="chc-desc">${esc(ev.description.slice(0, 280))}${ev.description.length > 280 ? '...' : ''}</div>` : ''}
  `;
  placeCalHoverCard(jsEv);
}

function openMobileMonthDayModal(dateStr) {
  window._MOB_DAY_MODAL_DATE = dateStr;
  const [yy, mm, dd] = dateStr.split('-').map(Number);
  const fullTitle = new Date(yy, mm - 1, dd).toLocaleDateString('ru-RU', { weekday: 'long', day: 'numeric', month: 'long' });
  const evs = _CM_DAY_MAP.get(dateStr) || [];
  const fmtT = (iso) => {
    const d = new Date(iso.length === 10 ? (iso + 'T00:00:00') : iso);
    return `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
  };
  document.getElementById('mdm-title').textContent = fullTitle;
  document.getElementById('mdm-body').innerHTML = evs.map(ev => {
    const cm = COL_META[ev.column_key] || COL_META.life;
    const col = ev.is_deadline ? 'var(--red)' : (ev.custom_color || cm.color);
    const tTxt = ev.allDay ? 'Весь день' : `${fmtT(ev.start)}${ev.end ? ' – ' + fmtT(ev.end) : ''}`;
    const isTaskEv = (ev.item_type === 'task' && !!ev.item_id);
    const doneCls = (isTaskEv && isCalTaskDone(ev.item_id)) ? 'ev-task-done' : '';
    const chkHtml = isTaskEv ? calTaskChkHtml(ev) : '';
    return `<div class="ws-ev ${!ev.writable?'is-ro':''} ${ev.is_deadline?'is-dl':''} ${doneCls}" style="--ev-c:${col};padding:8px 10px;"
                 data-eid="${esc(ev.id)}" onclick="if(event.target.closest('.cal-task-chk'))return;closeModal('mob-day-modal-bg');const o=_CM_EV_MAP.get(this.dataset.eid);if(o)openEditEventModal(o);">
      <div class="ws-ev-time"><span>${ev.is_deadline ? SVG.flag + ' ' : ''}${esc(tTxt)}</span><span>${esc(ev.calendar_name || '')}</span></div>
      <div class="ws-ev-title" style="display:flex;align-items:center;gap:7px;">${chkHtml}<span>${esc(ev.title)}</span></div>
    </div>`;
  }).join('') || '<div style="font-size:0.84rem;color:var(--sub);">Свободный день</div>';
  const addBtn = document.getElementById('mdm-add-btn');
  if (addBtn) {
    addBtn.onclick = () => {
      closeModal('mob-day-modal-bg');
      openNewEventModal(dateStr, fmtDateYmd(new Date(yy, mm - 1, dd + 1)), true);
    };
  }
  document.getElementById('mob-day-modal-bg').classList.add('show');
}

function renderCustomMonthDayHover(dateStr, isOtherMonth) {
  const card = document.getElementById('cal-hover-card');
  if (!card) return;
  const [yy, mm, dd] = dateStr.split('-').map(Number);
  const dayStart = new Date(yy, mm - 1, dd, 0, 0, 0);
  const fullDateTitle = dayStart.toLocaleDateString('ru-RU', { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric' });
  const dayEvents = _CM_DAY_MAP.get(dateStr) || [];
  const fmtT = (iso) => {
    const d = new Date(iso.length === 10 ? (iso + 'T00:00:00') : iso);
    return `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
  };
  const rowsHtml = dayEvents.map(ev => {
    const cm = COL_META[ev.column_key] || COL_META.life;
    const col = ev.is_deadline ? 'var(--red)' : (ev.custom_color || cm.color);
    const tTxt = ev.allDay ? 'Весь день' : (ev.end ? `${fmtT(ev.start)}–${fmtT(ev.end)}` : fmtT(ev.start));
    return `<div class="chc-ev-row">
      <span class="chc-dot" style="background:${col}"></span>
      <span style="color:var(--sub);min-width:74px;font-variant-numeric:tabular-nums;">${esc(tTxt)}</span>
      <span style="flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;${ev.is_deadline?'color:var(--red);font-weight:600;':''}">${esc(ev.title)}</span>
    </div>`;
  }).join('');
  card.innerHTML = `
    <div class="chc-title" style="text-transform:capitalize;">${esc(fullDateTitle)}</div>
    <div class="chc-sub">${isOtherMonth ? 'Другой месяц · ' : ''}Событий: <strong>${dayEvents.length}</strong></div>
    ${dayEvents.length ? rowsHtml : '<div style="font-size:0.78rem;color:var(--sub);">Свободный день — кликните или перетащите задачу</div>'}
  `;
}

function showCalEventHover(jsEv, fcEv) {
  const card = document.getElementById('cal-hover-card');
  if (!card || !fcEv) return;
  _HOVER_MODE = 'event';
  _HOVER_KEY = fcEv.id || '';
  const ep = fcEv.extendedProps || {};
  const cm = COL_META[ep.column_key] || COL_META.life;
  const st = fcEv.start;
  const en = fcEv.end;
  const fmtT = (d) => `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
  const dStr = st ? st.toLocaleDateString('ru-RU', { weekday: 'short', day: 'numeric', month: 'long' }) : '';
  const tStr = fcEv.allDay ? 'Весь день' : (st ? `${fmtT(st)}${en ? ' – ' + fmtT(en) : ''}` : '');

  let dlHtml = '';
  if (ep.is_deadline && st) {
    const todayMid = new Date(); todayMid.setHours(0,0,0,0);
    const evMid = new Date(st.getFullYear(), st.getMonth(), st.getDate());
    const diff = Math.round((evMid - todayMid) / 86400000);
    const dTxt = diff < 0 ? `просрочено ${Math.abs(diff)} дн.` : (diff === 0 ? 'сегодня' : (diff === 1 ? 'завтра' : `через ${diff} дн.`));
    dlHtml = `<span class="badge badge-dl">${SVG.flag} Дедлайн · ${dTxt}</span>`;
  }

  card.innerHTML = `
    <div class="chc-title">${esc(fcEv.title)}</div>
    <div class="chc-sub">
      <span>${esc(dStr)} · <strong>${esc(tStr)}</strong></span>
    </div>
    <div class="chc-sub">
      <span class="badge"><span class="chc-dot" style="background:${ep.custom_color || cm.color}"></span>${esc(cm.label)}</span>
      ${ep.calendar_name ? `<span class="badge">${esc(ep.calendar_name)}</span>` : ''}
      ${dlHtml}
    </div>
    ${ep.description ? `<div class="chc-desc">${esc(ep.description.slice(0, 280))}${ep.description.length > 280 ? '...' : ''}</div>` : ''}
  `;
  placeCalHoverCard(jsEv);
}

function bindMonthDayHover() {
  const calEl = document.getElementById('calendar-el');
  if (!calEl || calEl._monthHoverBound) return;
  calEl._monthHoverBound = true;

  calEl.addEventListener('mousemove', (e) => {
    if (!FC_INSTANCE || !FC_INSTANCE.view || FC_INSTANCE.view.type !== 'dayGridMonth' || isCalGestureActive()) return;
    if (e.target.closest('.fc-popover')) return;

    // Если курсор прямо на тексте/плашке события — показываем карточку события (eventMouseEnter), только двигаем её
    if (e.target.closest('.fc-event')) {
      if (_HOVER_MODE === 'event') placeCalHoverCard(e);
      return;
    }

    const cell = e.target.closest('td.fc-daygrid-day');
    if (!cell) { hideCalHoverCard(); return; }
    const dateStr = cell.getAttribute('data-date');
    if (!dateStr) return;

    // Если пришли сюда с события или с другой даты — всегда перерисовываем подробную инфу именно по дате!
    if (_HOVER_MODE !== 'day' || _HOVER_KEY !== dateStr) {
      _HOVER_MODE = 'day';
      _HOVER_KEY = dateStr;
      renderMonthDayHover(dateStr, cell.classList.contains('fc-day-other'));
    }
    placeCalHoverCard(e);
  });

  calEl.addEventListener('mouseleave', () => {
    hideCalHoverCard();
  });
}

function renderMonthDayHover(dateStr, isOtherMonth) {
  const card = document.getElementById('cal-hover-card');
  if (!card || !FC_INSTANCE) return;
  const [yy, mm, dd] = dateStr.split('-').map(Number);
  const dayStart = new Date(yy, mm - 1, dd, 0, 0, 0);
  const dayEnd = new Date(yy, mm - 1, dd + 1, 0, 0, 0);
  const fullDateTitle = dayStart.toLocaleDateString('ru-RU', { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric' });

  const dayEvents = FC_INSTANCE.getEvents().filter(ev => {
    const es = ev.start;
    const ee = ev.end || new Date(es.getTime() + 3600000);
    return es < dayEnd && ee > dayStart;
  }).sort((a, b) => (a.allDay === b.allDay ? (a.start - b.start) : (a.allDay ? -1 : 1)));

  const fmtT = (d) => `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
  const rowsHtml = dayEvents.map(ev => {
    const ep = ev.extendedProps || {};
    const cm = COL_META[ep.column_key] || COL_META.life;
    const col = ep.is_deadline ? 'var(--red)' : (ep.custom_color || cm.color);
    const tTxt = ev.allDay
      ? 'Весь день'
      : (ev.end ? `${fmtT(ev.start)}–${fmtT(ev.end)}` : fmtT(ev.start));
    return `<div class="chc-ev-row">
      <span class="chc-dot" style="background:${col}"></span>
      <span style="color:var(--sub);min-width:74px;font-variant-numeric:tabular-nums;">${esc(tTxt)}</span>
      <span style="flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;${ep.is_deadline?'color:var(--red);font-weight:600;':''}">${esc(ev.title)}</span>
    </div>`;
  }).join('');

  card.innerHTML = `
    <div class="chc-title" style="text-transform:capitalize;">${esc(fullDateTitle)}</div>
    <div class="chc-sub">${isOtherMonth ? 'Другой месяц · ' : ''}Событий: <strong>${dayEvents.length}</strong></div>
    ${dayEvents.length ? rowsHtml : '<div style="font-size:0.78rem;color:var(--sub);">Свободный день — кликните или перетащите задачу</div>'}
  `;
}

function refreshCalendar(force = false, bypassClient = false) {
  if (!FC_INSTANCE) return;
  if (force) invalidateClientCalCache();
  NEXT_FORCE_REFRESH = force;
  NEXT_BYPASS_CLIENT_CACHE = force || bypassClient;
  FC_INSTANCE.refetchEvents();
}

/* Floating Drop Popover (Жёсткий дедлайн чекбокс прямо после перетаскивания!) */
function showDropPopover(evObj) {
  LAST_DROPPED_EV = evObj;
  const defDays = (BOARD.settings && BOARD.settings.deadline_default_warn_days) || 7;
  document.getElementById('dp-meta').textContent = `${evObj.title} · ${fmtShortSched(evObj.start, evObj.allDay)}`;
  document.getElementById('dp-is-dl').checked = !!evObj.is_deadline;
  document.getElementById('dp-warn-days').value = evObj.warn_days || defDays;
  document.getElementById('dp-check-label').classList.toggle('checked', !!evObj.is_deadline);
  document.getElementById('dp-warn-row').classList.toggle('show', !!evObj.is_deadline);
  document.getElementById('drop-popover').classList.add('show');
}

function closeDropPopover() {
  document.getElementById('drop-popover').classList.remove('show');
}

async function onDropDeadlineToggle() {
  if (!LAST_DROPPED_EV) return;
  const isDl = document.getElementById('dp-is-dl').checked;
  const warnDays = Math.max(1, Math.min(60, Number(document.getElementById('dp-warn-days').value || 7)));
  document.getElementById('dp-check-label').classList.toggle('checked', isDl);
  document.getElementById('dp-warn-row').classList.toggle('show', isDl);

  const r = await fetch('/api/calendar/events', {
    method: 'PATCH',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      calendar_id: LAST_DROPPED_EV.calendar_id,
      gcal_event_id: LAST_DROPPED_EV.gcal_event_id,
      is_deadline: isDl,
      warn_days: warnDays,
    }),
  });
  if (r.ok) {
    const respD = await r.json().catch(() => ({}));
    const oldId = LAST_DROPPED_EV.id;
    if (respD.gcal_event_id && respD.gcal_event_id !== LAST_DROPPED_EV.gcal_event_id) {
      LAST_DROPPED_EV.gcal_event_id = respD.gcal_event_id;
      LAST_DROPPED_EV.id = LAST_DROPPED_EV.calendar_id + '::' + respD.gcal_event_id;
    }
    LAST_DROPPED_EV.is_deadline = isDl;
    LAST_DROPPED_EV.warn_days = warnDays;
    if (FC_INSTANCE) {
      const fcEv = FC_INSTANCE.getEventById(LAST_DROPPED_EV.id) || FC_INSTANCE.getEventById(oldId);
      if (fcEv) {
        const cm = COL_META[LAST_DROPPED_EV.column_key] || COL_META.life;
        fcEv.setExtendedProp('is_deadline', isDl);
        fcEv.setExtendedProp('warn_days', warnDays);
        fcEv.setProp('borderColor', isDl ? 'var(--red)' : cm.color);
        fcEv.setProp('classNames', isDl ? ['ev-deadline'] : []);
      }
    }
    patchClientCacheEvent('patch', { id: oldId, is_deadline: isDl, warn_days: warnDays });
    if (LAST_DROPPED_EV.id !== oldId) {
      patchClientCacheEvent('patch', { id: LAST_DROPPED_EV.id, is_deadline: isDl, warn_days: warnDays });
    }
    markMonthDeadlineCells();
    showToast(isDl ? `Жёсткий дедлайн включён (предупреждения за ${warnDays} дн.)` : 'Флаг дедлайна снят');
    await loadBoard();
  }
}

function openDropEventModal() {
  if (!LAST_DROPPED_EV) return;
  closeDropPopover();
  openEditEventModal({ ...LAST_DROPPED_EV, writable: true });
}

/* Calendar Event Modal */
const PERSONAL_COL_SET = new Set(['life', 'science', 'youtube', 'shopping', 'wishlist']);
let EM_IS_QUEUE_LINKED = false;

function syncEmDlUi() {
  const isDl = document.getElementById('em-is-dl').checked;
  document.getElementById('em-dl-lbl').classList.toggle('checked', isDl);
  document.getElementById('em-warn-row').classList.toggle('show', isDl);
}

function syncEmTaskColFromEventCol() {
  const c = document.getElementById('em-col').value;
  if (PERSONAL_COL_SET.has(c)) {
    document.getElementById('em-task-col').value = c;
  } else if (c === 'papers') {
    document.getElementById('em-task-col').value = 'science';
  }
}

function syncEmTaskUi() {
  const isT = document.getElementById('em-is-task').checked;
  document.getElementById('em-task-lbl').classList.toggle('checked', isT);
  document.getElementById('em-task-col-row').classList.toggle('show', isT && !EM_IS_QUEUE_LINKED);
}

function syncEmRecUi() {
  const f = document.getElementById('em-rec-freq')?.value || 'none';
  const showDays = (f === 'weekly' || f === 'biweekly');
  const dw = document.getElementById('em-rec-days-wrap');
  const uw = document.getElementById('em-rec-until-wrap');
  if (dw) dw.style.display = showDays ? 'block' : 'none';
  if (uw) uw.style.display = (f !== 'none') ? 'block' : 'none';
}

function openNewEventModal(startStr, endStr, allDay, defaultRecFreq = 'none') {
  const defDays = (BOARD.settings && BOARD.settings.deadline_default_warn_days) || 7;
  EM_IS_QUEUE_LINKED = false;
  document.getElementById('em-mode').value = 'create';
  document.getElementById('em-head').textContent = defaultRecFreq !== 'none' ? 'Новое регулярное событие' : 'Новое событие';
  document.getElementById('em-readonly-note').style.display = 'none';
  document.getElementById('em-cal-id').value = '';
  document.getElementById('em-ev-id').value = '';
  populateEmTargetCalSelect('');
  document.getElementById('em-rec-id').value = '';
  document.getElementById('em-orig-date').value = '';
  document.getElementById('em-title').value = '';
  document.getElementById('em-start').value = toLocalInputVal(startStr);
  document.getElementById('em-end').value = toLocalInputVal(endStr);
  document.getElementById('em-col').value = 'life';
  document.getElementById('em-task-col').value = 'life';
  document.getElementById('em-is-task').checked = false;
  document.getElementById('em-task-lbl').style.display = 'flex';
  document.getElementById('em-linked-queue-note').style.display = 'none';
  document.getElementById('em-allday').checked = !!allDay;
  document.getElementById('em-is-dl').checked = false;
  document.getElementById('em-warn-days').value = defDays;
  document.getElementById('em-desc').value = '';
  document.getElementById('em-rec-box').style.display = 'block';
  document.getElementById('em-rec-edit-note').style.display = 'none';
  document.getElementById('em-rec-freq').value = defaultRecFreq || 'none';
  document.getElementById('em-rec-until').value = '';
  const stDt = new Date(startStr.length === 10 ? startStr + 'T10:00:00' : startStr);
  const wdCodes = ['SU','MO','TU','WE','TH','FR','SA'];
  const curWd = !isNaN(stDt) ? wdCodes[stDt.getDay()] : 'MO';
  document.querySelectorAll('#em-rec-days .rec-day-btn').forEach(b => b.classList.toggle('active', b.dataset.d === curWd));
  syncEmRecUi();
  setEmDisabled(false);
  document.getElementById('em-del-btn').style.display = 'none';
  document.getElementById('em-del-from-btn').style.display = 'none';
  document.getElementById('em-del-all-btn').style.display = 'none';
  syncEmDlUi();
  syncEmTaskUi();
  document.getElementById('event-modal-bg').classList.add('show');
}

function openNewRecurringModal() {
  const now = new Date();
  const ymd = fmtDateYmd(now);
  openNewEventModal(`${ymd}T11:00:00`, `${ymd}T12:30:00`, false, 'weekly');
}

function openEditEventModal(ep) {
  const defDays = (BOARD.settings && BOARD.settings.deadline_default_warn_days) || 7;
  const evCol = COL_META[ep.column_key] && !ep.column_key.startsWith('external') ? ep.column_key : 'life';
  document.getElementById('em-mode').value = 'edit';
  document.getElementById('em-head').textContent = ep.writable ? 'Редактировать событие' : `Календарь: ${ep.calendar_name || 'только чтение'}`;
  document.getElementById('em-cal-id').value = ep.calendar_id || '';
  document.getElementById('em-ev-id').value = ep.gcal_event_id || '';
  populateEmTargetCalSelect(ep.calendar_id || '', !ep.writable, ep.calendar_name || '');
  document.getElementById('em-title').value = ep.title || '';
  document.getElementById('em-start').value = toLocalInputVal(ep.start);
  document.getElementById('em-end').value = toLocalInputVal(ep.end || ep.start);
  document.getElementById('em-col').value = evCol;
  document.getElementById('em-allday').checked = !!ep.allDay;
  document.getElementById('em-is-dl').checked = !!ep.is_deadline;
  document.getElementById('em-warn-days').value = ep.warn_days || defDays;
  document.getElementById('em-desc').value = ep.description || '';

  EM_IS_QUEUE_LINKED = (ep.item_type === 'culture' || ep.item_type === 'paper');
  const isLinkedTask = (ep.item_type === 'task' && !!ep.item_id);
  const linkedTaskObj = isLinkedTask ? BOARD.tasks.find(t => String(t.id) === String(ep.item_id)) : null;

  const taskBox = document.getElementById('em-task-box');
  const taskLbl = document.getElementById('em-task-lbl');
  const qNote = document.getElementById('em-linked-queue-note');
  if (!ep.writable) {
    taskBox.style.display = 'none';
  } else if (EM_IS_QUEUE_LINKED) {
    taskBox.style.display = 'block';
    taskLbl.style.display = 'none';
    document.getElementById('em-task-col-row').classList.remove('show');
    qNote.style.display = 'block';
    qNote.textContent = ep.item_type === 'paper'
      ? 'Привязано к статье из очереди чтения (articles.example.com).'
      : 'Привязано к фильму/музыке из очереди (culture.example.com).';
  } else {
    taskBox.style.display = 'block';
    taskLbl.style.display = 'flex';
    qNote.style.display = 'none';
    document.getElementById('em-is-task').checked = isLinkedTask;
    if (linkedTaskObj && PERSONAL_COL_SET.has(linkedTaskObj.column_key)) {
      document.getElementById('em-task-col').value = linkedTaskObj.column_key;
    } else {
      syncEmTaskColFromEventCol();
    }
  }

  const roNote = document.getElementById('em-readonly-note');
  if (!ep.writable) {
    roNote.style.display = 'block';
    roNote.textContent = `Внешний календарь «${ep.calendar_name || ep.source}» открыт в режиме только для чтения.`;
  } else {
    roNote.style.display = 'none';
  }
  const recId = ep.recurring_event_id || '';
  document.getElementById('em-rec-id').value = recId;
  document.getElementById('em-orig-date').value = String(ep.start || '').slice(0, 10);
  document.getElementById('em-rec-box').style.display = 'none';
  document.getElementById('em-rec-edit-note').style.display = recId ? 'block' : 'none';
  setEmDisabled(!ep.writable);
  const delBtn = document.getElementById('em-del-btn');
  const delFromBtn = document.getElementById('em-del-from-btn');
  const delAllBtn = document.getElementById('em-del-all-btn');
  if (ep.writable && recId) {
    delFromBtn.style.display = 'inline-flex';
    delBtn.textContent = 'Только этот раз';
    delBtn.style.display = 'inline-flex';
    delAllBtn.style.display = 'inline-flex';
  } else {
    delFromBtn.style.display = 'none';
    delAllBtn.style.display = 'none';
    delBtn.textContent = 'Удалить событие';
    delBtn.style.display = ep.writable ? 'inline-flex' : 'none';
  }
  syncEmDlUi();
  syncEmTaskUi();
  document.getElementById('event-modal-bg').classList.add('show');
}

function populateEmTargetCalSelect(selectedId = '', isReadOnly = false, roName = '') {
  const sel = document.getElementById('em-target-cal');
  if (!sel) return;
  const list = BOARD.writable_calendars || [];
  let opts = list.map(c => `<option value="${esc(c.id)}">${esc(c.name)}${c.role === 'teaching' ? ' (преподавание)' : ''}</option>`);
  if (selectedId && !list.some(c => c.id === selectedId)) {
    opts.push(`<option value="${esc(selectedId)}">${esc(roName || selectedId)} (только чтение)</option>`);
  }
  sel.innerHTML = opts.join('') || '<option value="">Основной</option>';
  sel.value = selectedId || (list[0]?.id || '');
  sel.disabled = !!isReadOnly;
}

function onEmTargetCalChange() {
  if (document.getElementById('em-mode')?.value !== 'create') return;
  const cid = document.getElementById('em-target-cal')?.value || '';
  const meta = (BOARD.writable_calendars || []).find(c => c.id === cid);
  if (meta && meta.role === 'teaching') {
    document.getElementById('em-col').value = 'science';
    syncEmTaskColFromEventCol();
  }
}

function setEmDisabled(dis) {
  ['em-title','em-start','em-end','em-target-cal','em-col','em-allday','em-is-dl','em-warn-days','em-desc','em-is-task','em-task-col'].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.disabled = dis;
  });
  document.getElementById('em-save-btn').style.display = dis ? 'none' : 'inline-flex';
}

async function saveEventFromModal() {
  const mode = document.getElementById('em-mode').value;
  const allDay = document.getElementById('em-allday').checked;
  const stVal = document.getElementById('em-start').value;
  const enVal = document.getElementById('em-end').value;
  const stYmd = stVal.slice(0, 10);
  const enYmd = enVal ? enVal.slice(0, 10) : '';
  const allDayEnd = (enYmd && enYmd > stYmd) ? enYmd : addDaysYmd(stYmd, 1);
  const payload = {
    title: document.getElementById('em-title').value.trim(),
    start: allDay ? stYmd : localInputToIso(stVal),
    end: allDay ? allDayEnd : localInputToIso(enVal),
    all_day: allDay,
    column_key: document.getElementById('em-col').value,
    is_deadline: document.getElementById('em-is-dl').checked,
    warn_days: Number(document.getElementById('em-warn-days').value || 7),
    description: document.getElementById('em-desc').value.trim(),
  };
  if (!EM_IS_QUEUE_LINKED) {
    payload.as_task = document.getElementById('em-is-task').checked;
    payload.task_column_key = document.getElementById('em-task-col').value;
  }
  if (!payload.title) return alert('Введите название события');

  if (mode === 'create') {
    const recFreq = document.getElementById('em-rec-freq')?.value || 'none';
    if (recFreq !== 'none') {
      const byday = [...document.querySelectorAll('#em-rec-days .rec-day-btn.active')].map(b => b.dataset.d);
      payload.recurrence = {
        freq: recFreq,
        byday,
        until: (document.getElementById('em-rec-until')?.value || '').trim(),
      };
    }
  }
  let r;
  const chosenCal = document.getElementById('em-target-cal')?.value || '';
  if (mode === 'create') {
    if (chosenCal) payload.calendar_id = chosenCal;
    r = await fetch('/api/calendar/events', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  } else {
    payload.calendar_id = document.getElementById('em-cal-id').value;
    payload.gcal_event_id = document.getElementById('em-ev-id').value;
    if (chosenCal && chosenCal !== payload.calendar_id) payload.target_calendar_id = chosenCal;
    r = await fetch('/api/calendar/events', { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  }
  if (!r.ok) { const e = await r.json(); return alert(e.detail || 'Ошибка сохранения'); }
  closeModal('event-modal-bg');
  showToast(payload.recurrence ? 'Повторяющаяся серия добавлена' : 'Событие сохранено');
  await loadBoard();
  invalidateClientCalCache();
  refreshCalendar(false, true);
  if (CUR_VIEW === 'home') loadHome(true);
}

async function deleteEventFromModal(delMode = 'single') {
  const recId = document.getElementById('em-rec-id')?.value || '';
  const origDate = document.getElementById('em-orig-date')?.value || fmtDateYmd(new Date());
  const todayYmd = fmtDateYmd(new Date());
  const cutoff = (origDate && origDate >= todayYmd) ? origDate : todayYmd;
  const confirmMsg = (recId && delMode === 'from_date')
    ? `Остановить повторяющуюся серию начиная с ${cutoff} и далее? (Прошлые события останутся в истории)`
    : ((recId && delMode === 'all') ? 'Удалить ВСЮ повторяющуюся серию вместе с прошлой историей?' : 'Удалить это событие из календаря?');
  if (!confirm(confirmMsg)) return;

  const r = await fetch('/api/calendar/events', {
    method: 'DELETE',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      calendar_id: document.getElementById('em-cal-id').value,
      gcal_event_id: document.getElementById('em-ev-id').value,
      recurring_event_id: recId,
      delete_mode: delMode,
      cutoff_date: cutoff,
    }),
  });
  if (!r.ok) { const e = await r.json(); return alert(e.detail || 'Ошибка удаления'); }
  const _delFid = document.getElementById('em-cal-id').value + '::' + document.getElementById('em-ev-id').value;
  if (recId && delMode !== 'single') {
    invalidateClientCalCache();
    refreshCalendar(false, true);
  } else {
    if (FC_INSTANCE) { const fcEv = FC_INSTANCE.getEventById(_delFid); if (fcEv) fcEv.remove(); }
    patchClientCacheEvent('delete', null, _delFid);
    markMonthDeadlineCells();
  }
  closeModal('event-modal-bg');
  showToast(delMode === 'from_date' ? `Серия остановлена с ${cutoff}` : 'Событие удалено');
  await loadBoard();
  if (CUR_VIEW === 'home') loadHome(true);
}

/* Settings Modal */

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

const UI_FONT_LABELS = {
  'system': 'System Sans', 'serif': 'Serif (системный)', 'mono': 'Mono (системный)',
  'inter': 'Inter', 'ibm-plex-sans': 'IBM Plex Sans', 'manrope': 'Manrope', 'onest': 'Onest',
  'literata': 'Literata', 'pt-serif': 'PT Serif', 'source-serif-4': 'Source Serif 4', 'jetbrains-mono': 'JetBrains Mono',
};
let UI_FONTS = { plan: 'system', dm: 'system', articles: 'system', culture: 'system', yt_script: 'system' };

async function initUiFontsPlan() {
  try {
    const lsP = localStorage.getItem('portal_font_plan') || 'system';
    const lsS = localStorage.getItem('portal_font_yt_script') || lsP;
    _applySiteFontCss('plan', lsP, lsS);
  } catch {}
  try {
    const r = await fetch('/api/ui_fonts');
    if (!r.ok) return;
    const d = await r.json();
    UI_FONTS = d.fonts || UI_FONTS;
    _applySiteFontCss('plan', UI_FONTS.plan || 'system', UI_FONTS.yt_script || UI_FONTS.plan || 'system');
  } catch {}
}

function renderSiteFontsSettings() {
  const box = document.getElementById('set-fonts-grid');
  if (!box) return;
  const rows = [
    ['plan',      'plan.example.com',       'Главная, доска, календарь, настройки'],
    ['dm',        'dm.example.com',         'Ведомости и баллы (вкл. студентов)'],
    ['articles',  'articles.example.com',   'Научные статьи и радар'],
    ['culture',   'culture.example.com',    'Кино и музыка'],
    ['yt_script', 'Сценарии (YouTube)',   'Текст сценария в просмотрщике'],
  ];
  const opts = (cur) => Object.keys(_UI_FONT_MAP).map(k =>
    `<option value="${k}" ${k===cur?'selected':''}>${esc(UI_FONT_LABELS[k] || k)}</option>`
  ).join('');
  box.innerHTML = rows.map(([k, title, sub]) => {
    const val = UI_FONTS[k] || 'system';
    const fCss = (_UI_FONT_MAP[val] || _UI_FONT_MAP.system).f;
    return `<div style="background:var(--card);border:1px solid var(--border);border-radius:7px;padding:9px 10px;">
      <div style="font-size:0.82rem;font-weight:650;">${esc(title)}</div>
      <div style="font-size:0.71rem;color:var(--sub);margin-bottom:6px;">${esc(sub)}</div>
      <select id="sf-sel-${k}" style="width:100%;font-size:0.8rem;" onchange="onSiteFontPreview('${k}', this.value)">${opts(val)}</select>
      <div id="sf-prev-${k}" style="font-family:${esc(fCss)};font-size:0.84rem;color:var(--muted);margin-top:6px;">Съешь ещё этих мягких булок · 12345</div>
    </div>`;
  }).join('');
}

function onSiteFontPreview(key, fontId) {
  _ensureGoogleFontLink(fontId);
  const pr = document.getElementById('sf-prev-' + key);
  if (pr) pr.style.fontFamily = (_UI_FONT_MAP[fontId] || _UI_FONT_MAP.system).f;
  UI_FONTS[key] = fontId;
  if (key === 'plan' || key === 'yt_script') {
    _applySiteFontCss('plan', UI_FONTS.plan || 'system', UI_FONTS.yt_script || UI_FONTS.plan || 'system');
  }
}

async function saveSiteFontsFromSettings(btn) {
  if (btn) btn.disabled = true;
  try {
    const payload = {};
    ['plan','dm','articles','culture','yt_script'].forEach(k => {
      const el = document.getElementById('sf-sel-' + k);
      payload[k] = el ? el.value : (UI_FONTS[k] || 'system');
    });
    const r = await fetch('/api/ui_fonts', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload),
    });
    if (!r.ok) return showToast('Ошибка сохранения шрифтов');
    const d = await r.json();
    UI_FONTS = d.fonts || payload;
    _applySiteFontCss('plan', UI_FONTS.plan, UI_FONTS.yt_script);
    showToast('Шрифты сохранены для всех сайтов');
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function saveYtScriptFontQuick(fontId) {
  UI_FONTS.yt_script = fontId;
  _applySiteFontCss('plan', UI_FONTS.plan || 'system', fontId);
  const r = await fetch('/api/ui_fonts', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ yt_script: fontId }),
  });
  if (r.ok) showToast(`Шрифт сценариев: ${UI_FONT_LABELS[fontId] || fontId}`);
}

async function loadGeneralSettingsPane() {
  initUiFontsPlan().then(renderSiteFontsSettings);
  const r = await fetch('/api/settings');
  const d = await r.json();
  BOARD.settings = d.settings;
  BOARD.gcal_colors = d.gcal_colors;
  const st = d.settings;

  populateHourSelects();
  document.getElementById('set-slot-min').value = String(st.cal_slot_min ?? 7);
  document.getElementById('set-slot-max').value = String(st.cal_slot_max ?? 24);
  document.getElementById('set-bottom-mode').value = st.cal_bottom_mode || 'summary';
  document.getElementById('set-expand-rows').checked = (st.cal_expand_rows !== false);
  document.getElementById('set-w-city').value = st.weather_city || 'Москва';
  document.getElementById('set-w-lat').value = st.weather_lat ?? 55.7558;
  document.getElementById('set-w-lon').value = st.weather_lon ?? 37.6173;
  document.getElementById('set-dl-days').value = st.deadline_default_warn_days || 7;
  document.getElementById('set-dl-hour').value = st.deadline_notify_hour ?? 9;
  document.getElementById('set-dl-room').value = st.deadline_matrix_room || '';
  DRAFT_ICS = JSON.parse(JSON.stringify(st.apple_ics_calendars || []));
  renderIcsList();

  window._EXT_GCALS = d.extra_google_calendars_meta || [];
  const extWrap = document.getElementById('set-ext-gcal-wrap');
  const extBody = document.getElementById('set-ext-gcal-body');
  if (window._EXT_GCALS.length) {
    extWrap.style.display = 'block';
    const colOpts = [
      ['external_google', 'Внешний (свой цвет)'],
      ['science', 'Научное (задачи)'],
      ['life', 'Бытовое'],
      ['youtube', 'Ютубное'],
      ['cinema', 'Киношное'],
      ['music', 'Музыкальное'],
      ['papers', 'Научное (статьи)'],
      ['shopping', 'Покупковое'],
      ['wishlist', 'Вишлистовое'],
    ].map(([k, l]) => `<option value="${k}">${esc(l)}</option>`).join('');
    extBody.innerHTML = window._EXT_GCALS.map((c, idx) => `<tr>
      <td><strong>${esc(c.name)}</strong><div style="font-size:0.71rem;color:var(--sub);">${esc(c.id.slice(0, 26))}${c.id.length > 26 ? '…' : ''}</div></td>
      <td><select id="ext-gc-col-${idx}" onchange="document.getElementById('ext-gc-clr-${idx}').disabled=(this.value!=='external_google')">${colOpts}</select></td>
      <td><input type="color" id="ext-gc-clr-${idx}" value="${esc(c.color || '#7fbbb3')}" style="width:38px;padding:2px;height:30px;"></td>
      <td style="text-align:center;"><input type="checkbox" id="ext-gc-wr-${idx}" ${c.writable ? 'checked' : ''} onchange="document.getElementById('ext-gc-role-${idx}').disabled=!this.checked" style="width:auto;"></td>
      <td><select id="ext-gc-role-${idx}" ${c.writable ? '' : 'disabled'}><option value="">Обычный</option><option value="teaching">Преподавательский</option></select></td>
    </tr>`).join('');
    window._EXT_GCALS.forEach((c, idx) => {
      const sel = document.getElementById('ext-gc-col-' + idx);
      const clr = document.getElementById('ext-gc-clr-' + idx);
      const rol = document.getElementById('ext-gc-role-' + idx);
      sel.value = c.column_key || 'external_google';
      clr.disabled = (sel.value !== 'external_google');
      if (rol) rol.value = c.role || '';
    });
  } else {
    extWrap.style.display = 'none';
  }

  const colorOpts = Object.entries(d.gcal_colors || {}).map(([id, nm]) => `<option value="${id}">${id} — ${esc(nm)}</option>`).join('');
  const keys = ['life','science','youtube','cinema','music','papers','shopping','wishlist'];
  document.getElementById('set-routing-body').innerHTML = keys.map(k => {
    const rt = st.column_routing[k] || {};
    return `<tr>
      <td><strong>${esc(rt.label || k)}</strong></td>
      <td><input type="text" id="rt-cal-${k}" value="${esc(rt.calendar_id || '')}" style="width:100%;"></td>
      <td><select id="rt-col-${k}">${colorOpts}</select></td>
    </tr>`;
  }).join('');
  keys.forEach(k => {
    const rt = st.column_routing[k] || {};
    document.getElementById('rt-col-' + k).value = String(rt.color_id || '7');
  });

}

function setSettingsTab(tab, prefillLlm = null) {
  if (!['general','digest','sources','llm','radar','system'].includes(tab)) tab = 'general';
  CUR_SET_TAB = tab;
  localStorage.setItem('plan_set_tab', tab);
  ['general','digest','sources','llm','radar','system'].forEach(k => {
    document.getElementById('stab-' + k)?.classList.toggle('active', k === tab);
    document.getElementById('spane-' + k)?.classList.toggle('active', k === tab);
  });
  if (tab === 'general') loadGeneralSettingsPane();
  else if (tab === 'digest') loadDigestPane();
  else if (tab === 'sources') loadSourcesPane();
  else if (tab === 'llm') loadLlmPane(prefillLlm);
  else if (tab === 'radar') loadRadarPane();
  else if (tab === 'system') loadSystemPane();
}

function openSettings(tab = 'general') {
  CUR_SET_TAB = tab;
  if (CUR_VIEW !== 'settings') switchView('settings');
  else setSettingsTab(tab);
}

function renderIcsList() {
  const box = document.getElementById('set-ics-list');
  if (!DRAFT_ICS.length) {
    box.innerHTML = '<div style="font-size:0.78rem;color:var(--sub);">Apple / ICS календари пока не добавлены.</div>';
    return;
  }
  box.innerHTML = DRAFT_ICS.map((c, idx) => `
    <div style="display:flex;gap:8px;align-items:center;background:var(--card);padding:6px 9px;border-radius:5px;border:1px solid var(--border);font-size:0.8rem;">
      <input type="checkbox" ${c.enabled !== false ? 'checked' : ''} onchange="DRAFT_ICS[${idx}].enabled=this.checked">
      <span class="leg-dot" style="background:${esc(c.color || '#88c0d0')}"></span>
      <strong>${esc(c.name)}</strong>
      <span style="flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--sub);">${esc(c.url)}</span>
      <button class="btn-red" style="padding:2px 7px;font-size:0.75rem;" onclick="DRAFT_ICS.splice(${idx},1);renderIcsList()">Удалить</button>
    </div>
  `).join('');
}

function addIcsRow() {
  const name = document.getElementById('new-ics-name').value.trim();
  const url = document.getElementById('new-ics-url').value.trim();
  const color = document.getElementById('new-ics-color').value || '#88c0d0';
  if (!url) return alert('Вставьте ссылку webcal:// или https://');
  DRAFT_ICS.push({ id: 'ics_' + Date.now(), name: name || 'Apple Calendar', url, color, enabled: true });
  document.getElementById('new-ics-name').value = '';
  document.getElementById('new-ics-url').value = '';
  renderIcsList();
}

async function saveSettings() {
  const keys = ['life','science','youtube','cinema','music','papers','shopping','wishlist'];
  const routing = {};
  keys.forEach(k => {
    routing[k] = {
      calendar_id: document.getElementById('rt-cal-' + k).value.trim(),
      color_id: document.getElementById('rt-col-' + k).value,
    };
  });
  const extraGcal = {};
  (window._EXT_GCALS || []).forEach((c, idx) => {
    const sel = document.getElementById('ext-gc-col-' + idx);
    const clr = document.getElementById('ext-gc-clr-' + idx);
    const wr = document.getElementById('ext-gc-wr-' + idx);
    const rol = document.getElementById('ext-gc-role-' + idx);
    if (sel && clr) {
      extraGcal[c.id] = {
        column_key: sel.value,
        color: clr.value || '#7fbbb3',
        writable: !!(wr && wr.checked),
        role: (wr && wr.checked && rol) ? rol.value : '',
      };
    }
  });
  const sMin = Number(document.getElementById('set-slot-min').value ?? 7);
  const sMax = Number(document.getElementById('set-slot-max').value ?? 24);
  if (sMax - sMin < 4) {
    return alert('Конец дня должен быть минимум на 4 часа позже начала дня');
  }
  const payload = {
    cal_slot_min: sMin,
    cal_slot_max: sMax,
    cal_bottom_mode: document.getElementById('set-bottom-mode').value || 'summary',
    cal_expand_rows: document.getElementById('set-expand-rows').checked,
    weather_city: document.getElementById('set-w-city').value.trim() || 'Москва',
    weather_lat: Number(document.getElementById('set-w-lat').value || 55.7558),
    weather_lon: Number(document.getElementById('set-w-lon').value || 37.6173),
    deadline_default_warn_days: Number(document.getElementById('set-dl-days').value || 7),
    deadline_notify_hour: Number(document.getElementById('set-dl-hour').value ?? 9),
    deadline_matrix_room: document.getElementById('set-dl-room').value.trim(),
    extra_google_calendars: extraGcal,
    apple_ics_calendars: DRAFT_ICS,
    column_routing: routing,
  };
  await fetch('/api/settings', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload) });
  applyCalendarDisplayPrefs(payload);
  showToast('Настройки сохранены');
  await loadBoard();
  refreshCalendar(true);
  if (CUR_VIEW === 'home') loadHome(true);
}

async function testDeadlineAlert() {
  const roomVal = (document.getElementById('set-dl-room').value || '').trim();
  const r = await fetch('/api/deadlines/test_alert', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ room: roomVal }),
  });
  if (!r.ok) {
    const e = await r.json().catch(() => ({}));
    return alert('Ошибка отправки в Matrix: ' + (e.detail || r.status));
  }
  const d = await r.json();
  showToast(`Отправлено в ${d.room} (дедлайнов в окне: ${d.deadlines_count})`);
}

/* ---------------- КНОПКА «ДЕДЛАЙНЫ», НАСТРОЙКИ ЧАСОВ И НИЖНЯЯ ПАНЕЛЬ ---------------- */
function getCalPrefs() {
  let saved = {};
  try { saved = JSON.parse(localStorage.getItem('plan_ui_cal_prefs') || '{}'); } catch {}
  const st = BOARD?.settings || {};
  const smin = Math.max(0, minClamp(Number(st.cal_slot_min ?? saved.cal_slot_min ?? 7), 16));
  const smax = Math.max(smin + 4, minClamp(Number(st.cal_slot_max ?? saved.cal_slot_max ?? 24), 24));
  const bm = String(st.cal_bottom_mode || saved.cal_bottom_mode || 'summary');
  const exp = (st.cal_expand_rows !== undefined) ? !!st.cal_expand_rows : (saved.cal_expand_rows !== undefined ? !!saved.cal_expand_rows : true);
  return {
    cal_slot_min: smin,
    cal_slot_max: smax,
    cal_bottom_mode: ['summary', 'tasks', 'pulse', 'none'].includes(bm) ? bm : 'summary',
    cal_expand_rows: exp,
  };
}
function minClamp(v, hi) { return isNaN(v) ? 0 : Math.min(hi, v); }

function applyCalendarDisplayPrefs(src) {
  const smin = Math.max(0, Math.min(16, Number(src.cal_slot_min ?? 7)));
  const smax = Math.max(smin + 4, Math.min(24, Number(src.cal_slot_max ?? 24)));
  const bm = ['summary', 'tasks', 'pulse', 'none'].includes(src.cal_bottom_mode) ? src.cal_bottom_mode : 'summary';
  const exp = (src.cal_expand_rows !== false);
  try {
    localStorage.setItem('plan_ui_cal_prefs', JSON.stringify({
      cal_slot_min: smin, cal_slot_max: smax, cal_bottom_mode: bm, cal_expand_rows: exp,
    }));
  } catch {}
  if (BOARD?.settings) {
    BOARD.settings.cal_slot_min = smin;
    BOARD.settings.cal_slot_max = smax;
    BOARD.settings.cal_bottom_mode = bm;
    BOARD.settings.cal_expand_rows = exp;
  }
  if (FC_INSTANCE) {
    const minStr = `${String(smin).padStart(2,'0')}:00:00`;
    const maxStr = `${String(smax).padStart(2,'0')}:00:00`;
    const curMin = FC_INSTANCE.getOption('slotMinTime');
    const curMax = FC_INSTANCE.getOption('slotMaxTime');
    const curExp = !!FC_INSTANCE.getOption('expandRows');
    if (curMin !== minStr || curMax !== maxStr || curExp !== exp) {
      FC_INSTANCE.batchRendering(() => {
        FC_INSTANCE.setOption('slotMinTime', minStr);
        FC_INSTANCE.setOption('slotMaxTime', maxStr);
        FC_INSTANCE.setOption('expandRows', exp);
      });
      requestAnimationFrame(() => {
        FC_INSTANCE.updateSize();
        layoutActiveStripIfNeeded(false);
        renderCalBottomStrip();
      });
    } else {
      renderCalBottomStrip();
    }
  }
}

function populateHourSelects() {
  const minSel = document.getElementById('set-slot-min');
  const maxSel = document.getElementById('set-slot-max');
  if (!minSel || !maxSel || minSel.options.length > 0) return;
  for (let h = 0; h <= 12; h++) {
    const opt = document.createElement('option');
    opt.value = String(h);
    opt.textContent = `${String(h).padStart(2,'0')}:00`;
    minSel.appendChild(opt);
  }
  for (let h = 18; h <= 24; h++) {
    const opt = document.createElement('option');
    opt.value = String(h);
    opt.textContent = `${String(h).padStart(2,'0')}:00`;
    maxSel.appendChild(opt);
  }
}

function closeDeadlinesPopover() {
  const dp = document.getElementById('dl-popover');
  if (dp) dp.classList.remove('show');
}

function toggleDeadlinesPopover(ev) {
  ev?.stopPropagation();
  const dp = document.getElementById('dl-popover');
  const btn = document.getElementById('head-dl-btn');
  if (!dp || !btn) return;
  if (dp.classList.contains('show')) {
    closeDeadlinesPopover();
    return;
  }
  const allDls = BOARD.deadlines || [];
  const inWin = allDls.filter(d => d.days_left <= d.warn_days);
  const later = allDls.filter(d => d.days_left > d.warn_days);
  const renderRow = (d, isLater) => {
    const cm = COL_META[d.column_key] || COL_META.life;
    const urg = !isLater && d.days_left <= 1;
    return `<div class="dlp-item ${isLater?'later':''}" onclick="jumpToDeadlineInCalendar('${esc(d.date)}')">
      <div class="dlp-top">
        <span style="display:inline-flex;align-items:center;gap:5px;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">
          <span class="cbs-dot" style="background:${cm.color}"></span>
          <span>${esc(d.title)}</span>
        </span>
        <span style="color:${urg?'var(--red)':'var(--amber)'};flex-shrink:0;">${esc(daysLabel(d.days_left))}</span>
      </div>
      <div class="dlp-meta">
        <span>${esc(d.date)} · ${esc(d.time)}</span>
        <span>${esc(d.column_label || cm.label)}</span>
        <span style="margin-left:auto;color:var(--accent);">В календарь →</span>
      </div>
    </div>`;
  };
  dp.innerHTML = `
    <div class="dlp-head">
      <span style="display:inline-flex;align-items:center;gap:6px;">${SVG.flag} Дедлайны (${allDls.length})</span>
      <button class="btn-ghost" onclick="closeDeadlinesPopover()">✕</button>
    </div>
    <div class="dlp-list">
      ${inWin.map(d => renderRow(d, false)).join('')}
      ${later.length ? `<div style="font-size:0.74rem;color:var(--sub);margin-top:4px;">Позже (за пределами окна предупреждений):</div>` + later.map(d => renderRow(d, true)).join('') : ''}
      ${!allDls.length ? '<div style="font-size:0.8rem;color:var(--sub);">Активных дедлайнов нет.</div>' : ''}
    </div>
  `;
  const r = btn.getBoundingClientRect();
  dp.classList.add('show');
  const pw = dp.offsetWidth || 360;
  let left = r.left;
  if (left + pw > window.innerWidth - 12) left = window.innerWidth - pw - 12;
  dp.style.left = Math.max(10, left) + 'px';
  dp.style.top = (r.bottom + 6) + 'px';
}

function jumpToDeadlineInCalendar(ymd) {
  closeDeadlinesPopover();
  const [yy, mm, dd] = String(ymd || '').slice(0, 10).split('-').map(Number);
  if (!yy || !mm || !dd) return;
  const targetDt = new Date(yy, mm - 1, dd, 12, 0, 0);
  const go = () => {
    if (!FC_INSTANCE || !FC_INSTANCE.view) return;
    const vt = FC_INSTANCE.view.type;
    if (vt === 'dayGridMonth') {
      _CM_YEAR = yy;
      _CM_MONTH = mm - 1;
      FC_INSTANCE.gotoDate(targetDt);
      renderCustomMonthCarousel();
    } else if (vt === 'timeGridRolling') {
      const calEl = document.getElementById('calendar-el');
      const harness = calEl?.querySelector('.fc-view-harness');
      const st = FC_INSTANCE.view.activeStart;
      const tot = calEl?.querySelectorAll('.fc-col-header th.fc-col-header-cell').length || 42;
      const vis = _STRIP_VIS_DAYS || 7;
      const tMid = new Date(yy, mm - 1, dd);
      const diff = Math.round((tMid - st) / 86400000);
      if (harness && _STRIP_COL_W > 0 && diff >= 0 && diff <= tot - vis) {
        harness.scrollTo({ left: diff * _STRIP_COL_W, behavior: 'smooth' });
      } else {
        _ROLL_ANCHOR_DATE = tMid;
        FC_INSTANCE.gotoDate(new Date(yy, mm - 1, dd + 3));
      }
    } else {
      FC_INSTANCE.gotoDate(targetDt);
    }
  };
  if (CUR_VIEW !== 'calendar') {
    switchView('calendar');
    setTimeout(go, 210);
  } else {
    go();
  }
}

const SHORT_COL_LBL = {
  life: 'быт.', science: 'науч.', youtube: 'ютуб', cinema: 'кино',
  music: 'муз.', papers: 'стат.', shopping: 'покуп.', wishlist: 'вишл.',
  external_google: 'внешн.', external_apple: 'Apple',
};

function fmtHoursRu(mins) {
  if (!mins || mins <= 0) return '0 ч';
  const h = mins / 60;
  return (Number.isInteger(h) ? String(h) : h.toFixed(1).replace(/\.0$/, '')) + ' ч';
}

function mergeBusyIntervals(intervals) {
  if (!intervals.length) return 0;
  intervals.sort((a, b) => a[0] - b[0]);
  let total = 0;
  let [curS, curE] = intervals[0];
  for (let i = 1; i < intervals.length; i++) {
    const [s, e] = intervals[i];
    if (s <= curE) curE = Math.max(curE, e);
    else { total += curE - curS; curS = s; curE = e; }
  }
  total += curE - curS;
  return Math.round(total / 60000);
}

function syncBottomStripScroll(scrollLeft) {
  const trk = document.getElementById('cbs-track-el');
  if (trk) trk.style.transform = `translate3d(${-Math.round(scrollLeft || 0)}px, 0, 0)`;
}

function computeDaySummary(ymd, allEvents, prefs) {
  const [yy, mm, dd] = ymd.split('-').map(Number);
  const dStart = new Date(yy, mm - 1, dd, 0, 0, 0).getTime();
  const dEnd = new Date(yy, mm - 1, dd + 1, 0, 0, 0).getTime();
  const winS = new Date(yy, mm - 1, dd, Math.max(prefs.cal_slot_min, 8), 0, 0).getTime();
  const winE = new Date(yy, mm - 1, dd, Math.min(prefs.cal_slot_max, 23), 0, 0).getTime();

  const dayEvs = [];
  const busyAll = [];
  const busyWin = [];
  const cats = {};
  let dlCount = 0;

  for (const ev of allEvents) {
    if (!ev.start) continue;
    const es = ev.start.getTime();
    const ee = ev.end ? ev.end.getTime() : (es + (ev.allDay ? 86400000 : 3600000));
    if (es >= dEnd || ee <= dStart) continue;
    dayEvs.push(ev);
    const ep = ev.extendedProps || {};
    if (ep.is_deadline) dlCount++;
    const ck = ep.column_key || 'life';
    const catKey = ck.startsWith('external') ? ck : (COL_META[ck] ? ck : 'life');
    cats[catKey] = (cats[catKey] || 0) + 1;
    if (!ev.allDay) {
      const sC = Math.max(es, dStart), eC = Math.min(ee, dEnd);
      if (eC > sC) busyAll.push([sC, eC]);
      const swC = Math.max(es, winS), ewC = Math.min(ee, winE);
      if (ewC > swC) busyWin.push([swC, ewC]);
    }
  }
  const busyMin = mergeBusyIntervals(busyAll);
  const busyWinMin = mergeBusyIntervals(busyWin);
  const winTotalMin = Math.max(0, (winE - winS) / 60000);
  const freeMin = Math.max(0, winTotalMin - busyWinMin);
  const dueTasks = (BOARD.tasks || []).filter(t => t.status === 'todo' && (t.due_date || '').slice(0, 10) === ymd);
  return { ymd, dayEvs, busyMin, freeMin, dlCount, cats, dueTasks };
}

function showDaySummaryHover(ev, ymd) {
  if (isCalGestureActive()) return;
  const prefs = getCalPrefs();
  const allEvs = FC_INSTANCE ? FC_INSTANCE.getEvents() : [];
  const info = computeDaySummary(ymd, allEvs, prefs);
  const [yy, mm, dd] = ymd.split('-').map(Number);
  const fullTitle = new Date(yy, mm - 1, dd).toLocaleDateString('ru-RU', { weekday: 'long', day: 'numeric', month: 'long' });
  const fmtT = (d) => `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;

  const evHtml = info.dayEvs.map(e => {
    const ep = e.extendedProps || {};
    const cm = COL_META[ep.column_key] || COL_META.life;
    const col = ep.is_deadline ? 'var(--red)' : (ep.custom_color || cm.color);
    const tTxt = e.allDay ? 'Весь день' : (e.end ? `${fmtT(e.start)}–${fmtT(e.end)}` : fmtT(e.start));
    return `<div class="chc-ev-row"><span class="chc-dot" style="background:${col}"></span><span style="color:var(--sub);min-width:72px;">${esc(tTxt)}</span><span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(e.title)}</span></div>`;
  }).join('');

  const taskHtml = info.dueTasks.map(t => {
    const cm = COL_META[t.column_key] || COL_META.life;
    return `<div class="chc-ev-row"><span class="chc-dot" style="background:${cm.color}"></span><span style="color:var(--sub);">Задача:</span><span>${esc(t.title)}</span></div>`;
  }).join('');

  const card = document.getElementById('cal-hover-card');
  if (!card) return;
  card.innerHTML = `
    <div class="chc-title" style="text-transform:capitalize;">${esc(fullTitle)}</div>
    <div class="chc-sub">Занято: <strong>${fmtHoursRu(info.busyMin)}</strong> · Свободно: <strong>${fmtHoursRu(info.freeMin)}</strong></div>
    ${evHtml}${taskHtml}
    ${(!evHtml && !taskHtml) ? '<div style="font-size:0.78rem;color:var(--sub);">Свободный день — кликните для создания события</div>' : ''}
  `;
  placeCalHoverCard(ev);
}

function renderCalBottomStrip() {
  const stripEl = document.getElementById('cal-bottom-strip');
  if (!stripEl) return;
  const prefs = getCalPrefs();
  const vt = FC_INSTANCE?.view?.type || '';
  if (CUR_VIEW !== 'calendar' || !FC_INSTANCE || !FC_INSTANCE.view || vt === 'dayGridMonth' || prefs.cal_bottom_mode === 'none') {
    stripEl.classList.remove('show');
    stripEl.innerHTML = '';
    return;
  }

  const calEl = document.getElementById('calendar-el');
  const allEvents = FC_INSTANCE.getEvents();
  const todayYmd = fmtDateYmd(new Date());
  const mode = prefs.cal_bottom_mode;

  if (mode === 'pulse') {
    const ths = [...(calEl?.querySelectorAll('.fc-col-header th.fc-col-header-cell[data-date]') || [])];
    let visDates = ths.map(th => th.getAttribute('data-date')).filter(Boolean);
    if (vt === 'timeGridRolling' && _STRIP_COL_W > 0) {
      const harness = calEl.querySelector('.fc-view-harness');
      const idx = Math.max(0, Math.round((harness?.scrollLeft || 0) / _STRIP_COL_W));
      visDates = visDates.slice(idx, idx + (_STRIP_VIS_DAYS || 7));
    } else if (vt === 'timeGridWeek3' && visDates.length >= 14) {
      visDates = visDates.slice(7, 14);
    }
    if (!visDates.length) visDates = [fmtDateYmd(FC_INSTANCE.getDate())];

    let totBusy = 0;
    const catMins = {};
    for (const ymd of visDates) {
      const inf = computeDaySummary(ymd, allEvents, prefs);
      totBusy += inf.busyMin;
      for (const e of inf.dayEvs) {
        if (e.allDay) continue;
        const [yy, mm, dd] = ymd.split('-').map(Number);
        const ds = new Date(yy, mm - 1, dd, 0, 0, 0).getTime();
        const de = new Date(yy, mm - 1, dd + 1, 0, 0, 0).getTime();
        const mins = Math.max(0, (Math.min(e.end ? e.end.getTime() : e.start.getTime() + 3600000, de) - Math.max(e.start.getTime(), ds)) / 60000);
        const ck = e.extendedProps?.column_key || 'life';
        catMins[ck] = (catMins[ck] || 0) + mins;
      }
    }
    const topCats = Object.entries(catMins).sort((a, b) => b[1] - a[1]).slice(0, 4);
    const dls = (BOARD.deadlines || []).filter(d => d.days_left <= d.warn_days);
    const todoCnt = (BOARD.tasks || []).filter(t => t.status === 'todo').length;

    stripEl.classList.add('show');
    stripEl.innerHTML = `<div class="cbs-pulse">
      <div class="cbs-pulse-grp">
        <span class="cbs-pulse-chip">${SVG.clock} За период: <strong>${fmtHoursRu(totBusy)}</strong></span>
        ${topCats.map(([ck, m]) => {
          const cm = COL_META[ck] || COL_META.life;
          return `<span class="cbs-pulse-chip"><span class="cbs-dot" style="background:${cm.color}"></span>${esc(cm.label)}: <strong>${fmtHoursRu(m)}</strong></span>`;
        }).join('')}
      </div>
      <div class="cbs-pulse-grp">
        ${dls.length ? `<span class="cbs-pulse-chip clickable" style="border-color:var(--red);color:var(--red);" onclick="jumpToDeadlineInCalendar('${esc(dls[0].date)}')">${SVG.flag} Дедлайнов: ${dls.length} · «${esc(dls[0].title.slice(0,22))}» (${esc(daysLabel(dls[0].days_left))})</span>` : ''}
        <span class="cbs-pulse-chip clickable" onclick="toggleFolder('tasks')">Активных задач: <strong>${todoCnt}</strong></span>
      </div>
    </div>`;
    return;
  }

  // Режимы 'summary' и 'tasks': строго 1 столбец под каждым днём
  const isStrip = (vt === 'timeGridRolling' || vt === 'timeGridWeek3');
  const ths = [...(calEl?.querySelectorAll('.fc-col-header th.fc-col-header-cell[data-date]') || [])];
  const dayDates = ths.length ? ths.map(th => th.getAttribute('data-date')) : [fmtDateYmd(FC_INSTANCE.getDate())];
  const axisW = isStrip ? (_STRIP_AXIS_W || 52) : Math.round(calEl?.querySelector('.fc-timegrid-axis')?.getBoundingClientRect().width || 52);
  const harness = calEl?.querySelector('.fc-view-harness');
  const colW = isStrip ? (_STRIP_COL_W || 110) : Math.max(120, (calEl?.clientWidth || 700) - axisW);
  const scrollL = isStrip ? (harness?.scrollLeft || 0) : 0;

  const colsHtml = dayDates.map(ymd => {
    const info = computeDaySummary(ymd, allEvents, prefs);
    const isToday = (ymd === todayYmd);
    if (mode === 'tasks') {
      const visTasks = info.dueTasks.slice(0, 3);
      const extraT = info.dueTasks.length - visTasks.length;
      return `<div class="cbs-col ${isToday?'is-today':''} ${info.dlCount?'has-dl':''}" style="width:${colW}px;"
                   onmousemove="showDaySummaryHover(event, '${ymd}')" onmouseleave="hideCalHoverCard()">
        <div class="cbs-top">
          <span class="cbs-time">${info.busyMin ? (SVG.clock + ' ' + fmtHoursRu(info.busyMin)) : 'Свободно'}</span>
          ${info.dlCount ? `<span class="cbs-dl-pill">${SVG.flag} ${info.dlCount}</span>` : `<span style="font-size:0.7rem;color:var(--sub);">${info.dueTasks.length ? info.dueTasks.length + ' зад.' : ''}</span>`}
        </div>
        <div class="cbs-tasks-list">
          ${visTasks.map(t => {
            const cm = COL_META[t.column_key] || COL_META.life;
            return `<div class="cbs-task-chip" style="--tc:${cm.color}" onclick="event.stopPropagation();hideCalHoverCard();openTaskModal(${t.id})">${esc(t.title)}</div>`;
          }).join('') || `<span style="font-size:0.7rem;color:var(--sub);opacity:0.65;">${info.dayEvs.length ? ('Событий: ' + info.dayEvs.length) : 'Нет задач'}</span>`}
          ${extraT > 0 ? `<span style="font-size:0.69rem;color:var(--sub);">+ ещё ${extraT}</span>` : ''}
        </div>
      </div>`;
    }

    // Режим 'summary'
    const catEntries = Object.entries(info.cats).sort((a, b) => b[1] - a[1]);
    const showCats = catEntries.slice(0, 3);
    const moreCats = catEntries.length - showCats.length;
    const pillsHtml = showCats.map(([ck, cnt]) => {
      const cm = COL_META[ck] || COL_META.life;
      const lbl = SHORT_COL_LBL[ck] || cm.label.toLowerCase().slice(0, 5) + '.';
      return `<span class="cbs-cat"><span class="cbs-dot" style="background:${cm.color}"></span>${cnt} ${esc(lbl)}</span>`;
    }).join('') + (moreCats > 0 ? `<span class="cbs-cat">+${moreCats}</span>` : '') +
      (info.dueTasks.length ? `<span class="cbs-cat" style="color:var(--accent);">${SVG.check} ${info.dueTasks.length}</span>` : '');

    return `<div class="cbs-col ${isToday?'is-today':''} ${info.dlCount?'has-dl':''}" style="width:${colW}px;"
                 onmousemove="showDaySummaryHover(event, '${ymd}')" onmouseleave="hideCalHoverCard()"
                 onclick="hideCalHoverCard();openNewEventModal('${ymd}T10:00:00', '${ymd}T11:00:00', false)">
      <div class="cbs-top">
        <span class="cbs-time">${info.busyMin ? (`${SVG.clock} ${fmtHoursRu(info.busyMin)} · своб. ${fmtHoursRu(info.freeMin)}`) : 'Свободный день'}</span>
        ${info.dlCount ? `<span class="cbs-dl-pill">${SVG.flag} ${info.dlCount}</span>` : ''}
      </div>
      <div class="cbs-pills">${pillsHtml || '<span style="opacity:0.55;">Нет событий</span>'}</div>
    </div>`;
  }).join('');

  stripEl.classList.add('show');
  stripEl.innerHTML = `
    <div class="cbs-gutter" style="width:${axisW}px;">${mode === 'tasks' ? 'Задачи<br>к дню' : 'Итог<br>дня'}</div>
    <div class="cbs-vp"><div class="cbs-track" id="cbs-track-el" style="width:${dayDates.length * colW}px;transform:translate3d(${-Math.round(scrollL)}px, 0, 0);">${colsHtml}</div></div>
  `;
  if (!stripEl._wheelBound) {
    stripEl._wheelBound = true;
    stripEl._rollAcc = 0;
    stripEl._rollAccTm = 0;
    stripEl.addEventListener('wheel', (e) => {
      if (!FC_INSTANCE || !FC_INSTANCE.view) return;
      const vt = FC_INSTANCE.view.type;
      const dx = normWheelDelta(e.deltaX, e.deltaMode);
      const dy = normWheelDelta(e.deltaY, e.deltaMode);
      if (vt === 'timeGridRolling') {
        const eff = (Math.abs(dx) >= Math.abs(dy) * 0.9 && Math.abs(dx) > 0) ? dx : (e.shiftKey ? dy : 0);
        if (Math.abs(eff) > 0) {
          e.preventDefault();
          stripEl._rollAcc += eff;
          clearTimeout(stripEl._rollAccTm);
          stripEl._rollAccTm = setTimeout(() => { stripEl._rollAcc = 0; }, 180);
          if (Math.abs(stripEl._rollAcc) >= 34) {
            const dir = stripEl._rollAcc > 0 ? 1 : -1;
            stripEl._rollAcc = 0;
            stepRollingByDays(dir);
          }
        }
      } else if (vt === 'timeGridWeek3') {
        const harness = document.querySelector('#calendar-el .fc-view-harness');
        if (harness && ((Math.abs(dx) > 0 && Math.abs(dx) >= Math.abs(dy) * 0.9) || e.shiftKey)) {
          e.preventDefault();
          harness.dispatchEvent(new WheelEvent('wheel', {
            deltaX: e.deltaX, deltaY: e.deltaY, deltaMode: e.deltaMode,
            shiftKey: e.shiftKey, bubbles: false, cancelable: true,
          }));
        }
      }
    }, { passive: false });
  }
}

/* ---------------- ГЛАВНАЯ СТРАНИЦА (ЧАСЫ, ПОГОДА, РАСПИСАНИЕ, ДАЙДЖЕСТ, ДАЙАНА, ПОИСК) ---------------- */
let HOME_DATA = null;
let HOME_ETAG = '';
let HOME_WEEK_START = '';
let HOME_WEEK_EVENTS = [];
let HOME_SCHED_FILTER = 'all';
let HOME_DIG_TAB = 'world';
let HOME_FRESH_TAB = 'papers';
let HOME_CMD_MODE = 'diana';
let HOME_SEARCH_CAT = 'general';

const WEATHER_SVG = {
  sun: '<svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="5"/><line x1="12" y1="1" x2="12" y2="3"/><line x1="12" y1="21" x2="12" y2="23"/><line x1="4.22" y1="4.22" x2="5.64" y2="5.64"/><line x1="18.36" y1="18.36" x2="19.78" y2="19.78"/><line x1="1" y1="12" x2="3" y2="12"/><line x1="21" y1="12" x2="23" y2="12"/><line x1="4.22" y1="19.78" x2="5.64" y2="18.36"/><line x1="18.36" y1="5.64" x2="19.78" y2="4.22"/></svg>',
  partly: '<svg class="ico" viewBox="0 0 24 24"><path d="M12 2v2"/><path d="M4.93 4.93l1.41 1.41"/><path d="M20 12h2"/><path d="M19.07 4.93l-1.41 1.41"/><path d="M15.95 12.1A4 4 0 0 0 8.5 9.5"/><path d="M17.5 19H7a4 4 0 0 1-.5-7.97A5.5 5.5 0 0 1 17 11a3.5 3.5 0 0 1 .5 8z"/></svg>',
  cloud: '<svg class="ico" viewBox="0 0 24 24"><path d="M18 10h-1.26A8 8 0 1 0 9 20h9a5 5 0 0 0 0-10z"/></svg>',
  fog: '<svg class="ico" viewBox="0 0 24 24"><path d="M18 10h-1.26A8 8 0 1 0 9 18h9a5 5 0 0 0 0-8z"/><line x1="4" y1="21" x2="20" y2="21"/></svg>',
  rain: '<svg class="ico" viewBox="0 0 24 24"><path d="M16 13a4 4 0 0 0 0-8h-1.26A7 7 0 1 0 8 15"/><line x1="8" y1="17" x2="7" y2="21"/><line x1="12" y1="17" x2="11" y2="21"/><line x1="16" y1="17" x2="15" y2="21"/></svg>',
  snow: '<svg class="ico" viewBox="0 0 24 24"><path d="M16 13a4 4 0 0 0 0-8h-1.26A7 7 0 1 0 8 15"/><circle cx="8" cy="19" r="1"/><circle cx="12" cy="20" r="1"/><circle cx="16" cy="19" r="1"/></svg>',
  storm: '<svg class="ico" viewBox="0 0 24 24"><path d="M17 13a4 4 0 0 0 0-8h-1.26A7 7 0 1 0 7 15"/><polyline points="13 13 10 18 14 18 11 22"/></svg>',
};

function ensureHomeClockTicks() {
  const g = document.getElementById('hc-ticks');
  if (!g || g.childElementCount > 0) return;
  let html = '';
  for (let i = 0; i < 12; i++) {
    const major = (i % 3 === 0);
    html += `<line x1="60" y1="${major ? 7 : 9}" x2="60" y2="14" stroke="${major ? 'var(--muted)' : 'var(--border)'}" stroke-width="${major ? 2.1 : 1.3}" stroke-linecap="round" transform="rotate(${i * 30} 60 60)"/>`;
  }
  g.innerHTML = html;
}

function updateHomeClock() {
  if (document.hidden) return;
  const now = new Date();
  let h = now.getHours(), m = now.getMinutes(), s = now.getSeconds();
  let dateLbl = now.toLocaleDateString('ru-RU', { weekday: 'long', day: 'numeric', month: 'long' });
  let localSub = '';
  try {
    const parts = new Intl.DateTimeFormat('en-GB', {
      timeZone: 'Europe/Moscow', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
    }).formatToParts(now);
    const getP = (t) => Number(parts.find(x => x.type === t)?.value || 0);
    h = getP('hour') % 24;
    m = getP('minute');
    s = getP('second');
    dateLbl = new Intl.DateTimeFormat('ru-RU', {
      timeZone: 'Europe/Moscow', weekday: 'long', day: 'numeric', month: 'long',
    }).format(now);
    if (now.getHours() !== h) {
      localSub = ` · местное ${String(now.getHours()).padStart(2,'0')}:${String(now.getMinutes()).padStart(2,'0')}`;
    }
  } catch {}

  const hrDeg = ((h % 12) + m / 60) * 30;
  const minDeg = (m + s / 60) * 6;
  const secDeg = s * 6;
  const hrEl = document.getElementById('hc-hr');
  const minEl = document.getElementById('hc-min');
  const secEl = document.getElementById('hc-sec');
  if (hrEl) hrEl.setAttribute('transform', `rotate(${hrDeg.toFixed(1)} 60 60)`);
  if (minEl) minEl.setAttribute('transform', `rotate(${minDeg.toFixed(1)} 60 60)`);
  if (secEl) secEl.setAttribute('transform', `rotate(${secDeg.toFixed(1)} 60 60)`);
  const dEl = document.getElementById('hc-digital');
  if (dEl) dEl.textContent = `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}`;
  const dtEl = document.getElementById('hc-date');
  if (dtEl) dtEl.textContent = dateLbl;
  const tzEl = document.getElementById('hc-tz');
  if (tzEl) tzEl.textContent = `МСК (UTC+3)${localSub}`;
}

async function loadHome(force = false) {
  const hdrs = (!force && HOME_ETAG) ? {'If-None-Match': HOME_ETAG} : {};
  const r = await fetch('/api/home', { headers: hdrs });
  if (r.status === 304) return;
  if (!r.ok) return;
  const et = r.headers.get('etag') || '';
  if (!force && et && et === HOME_ETAG) return;
  HOME_ETAG = et;
  HOME_DATA = await r.json();
  if (!HOME_WEEK_START || HOME_WEEK_START === HOME_DATA.week_start) {
    HOME_WEEK_START = HOME_DATA.week_start;
    HOME_WEEK_EVENTS = HOME_DATA.week_events || [];
  } else {
    loadHomeWeekOnly(HOME_WEEK_START);
  }
  renderHome();
}

async function loadHomeWeekOnly(weekStartYmd) {
  const r = await fetch('/api/home/schedule?week_start=' + encodeURIComponent(weekStartYmd));
  if (!r.ok) return;
  const d = await r.json();
  HOME_WEEK_START = d.week_start;
  HOME_WEEK_EVENTS = d.events || [];
  renderHomeSchedule();
}

function shiftHomeWeek(deltaDays) {
  if (deltaDays === 0) {
    const target = HOME_DATA?.week_start || '';
    loadHomeWeekOnly(target);
    return;
  }
  const base = HOME_WEEK_START || HOME_DATA?.week_start || fmtDateYmd(new Date());
  loadHomeWeekOnly(addDaysYmd(base, deltaDays));
}

function setHomeSchedFilter(flt) {
  HOME_SCHED_FILTER = flt;
  document.getElementById('hs-flt-all')?.classList.toggle('active', flt === 'all');
  document.getElementById('hs-flt-rec')?.classList.toggle('active', flt === 'recurring');
  renderHomeSchedule();
}

function setHomeDigTab(t) {
  HOME_DIG_TAB = t;
  ['world','habr','tech','nplus1'].forEach(k => document.getElementById('hdig-' + k)?.classList.toggle('active', k === t));
  renderHomeDigest();
}

function setHomeFreshTab(t) {
  HOME_FRESH_TAB = t;
  ['papers','culture','ai'].forEach(k => document.getElementById('hfr-' + k)?.classList.toggle('active', k === t));
  const lb = document.getElementById('home-llm-ctrl-btn');
  if (lb) lb.style.display = (t === 'ai') ? 'inline-flex' : 'none';
  renderHomeFresh();
}

function renderHome() {
  if (!HOME_DATA) return;
  renderHomeWeather();
  renderHomeSchedule();
  renderHomeTasks();
  renderHomeDigest();
  renderHomeFresh();
}

function renderHomeWeather() {
  const box = document.getElementById('home-weather-box');
  const w = HOME_DATA?.weather;
  if (!box) return;
  if (!w || !w.ok) {
    box.innerHTML = `<div style="font-size:0.79rem;color:var(--sub);">Погода (${esc(w?.city || 'Москва')}) временно недоступна</div>`;
    return;
  }
  const fmtT = (t) => (t === null || t === undefined) ? '—' : ((t > 0 ? '+' : '') + t + '°');
  const icoHtml = (k, cls = '') => (WEATHER_SVG[k] || WEATHER_SVG.cloud).replace('class="ico"', `class="ico ${cls}"`);
  box.innerHTML = `
    <div class="cw-w-now">
      <div class="cw-w-left">
        ${icoHtml(w.icon, 'cw-w-ico')}
        <div>
          <div class="cw-w-temp">${fmtT(w.temp)}</div>
          <div style="font-size:0.74rem;color:var(--sub);">${esc(w.desc)}</div>
        </div>
      </div>
      <div class="cw-w-meta">
        <div class="cw-w-city" onclick="openSettings()" title="Сменить город в настройках">${esc(w.city)}</div>
        <div>ощущ. ${fmtT(w.feels)}</div>
        <div>ветер ${w.wind} м/с · ${w.humidity}%</div>
      </div>
    </div>
    ${(w.slots || []).length ? `<div class="cw-w-slots">${w.slots.map(sl => `
      <div class="cw-slot">
        <div class="cw-slot-l">${esc(sl.label)}</div>
        <div class="cw-slot-v">${icoHtml(sl.icon, 'ico-sm')} ${fmtT(sl.temp)}</div>
      </div>
    `).join('')}</div>` : ''}
    ${(w.days || []).length ? `<div class="cw-w-days">${w.days.map(d => `
      <div class="cw-day" title="${esc(d.date)}${d.pop ? ' · осадки ' + d.pop + '%' : ''}">
        <div class="cw-day-wd">${esc(d.wd)}</div>
        <div style="margin:2px 0;color:var(--accent);">${icoHtml(d.icon, 'ico-sm')}</div>
        <div class="cw-day-t">${fmtT(d.tmax)} <span style="color:var(--sub);">${fmtT(d.tmin)}</span></div>
      </div>
    `).join('')}</div>` : ''}
  `;
}

function renderHomeSchedule() {
  const grid = document.getElementById('home-sched-grid');
  const lbl = document.getElementById('hs-week-lbl');
  if (!grid || !HOME_WEEK_START) return;

  const [sy, sm, sd] = HOME_WEEK_START.split('-').map(Number);
  const monDt = new Date(sy, sm - 1, sd);
  const sunDt = new Date(sy, sm - 1, sd + 6);
  const mSh = ['янв','фев','мар','апр','май','июн','июл','авг','сен','окт','ноя','дек'];
  const wds = ['Пн','Вт','Ср','Чт','Пт','Сб','Вс'];
  if (lbl) {
    lbl.textContent = (monDt.getMonth() === sunDt.getMonth())
      ? `${monDt.getDate()} – ${sunDt.getDate()} ${mSh[sunDt.getMonth()]}`
      : `${monDt.getDate()} ${mSh[monDt.getMonth()]} – ${sunDt.getDate()} ${mSh[sunDt.getMonth()]}`;
  }

  const todayYmd = fmtDateYmd(new Date());
  const nowMs = Date.now();
  const evs = (HOME_WEEK_EVENTS || []).filter(e => HOME_SCHED_FILTER === 'all' || e.is_recurring || e.recurring_event_id);
  window._HOME_EV_MAP = new Map();
  evs.forEach(e => window._HOME_EV_MAP.set(e.id, e));

  let html = '';
  for (let i = 0; i < 7; i++) {
    const d = new Date(sy, sm - 1, sd + i);
    const ymd = fmtDateYmd(d);
    const dStart = new Date(d.getFullYear(), d.getMonth(), d.getDate(), 0, 0, 0).getTime();
    const dEnd = new Date(d.getFullYear(), d.getMonth(), d.getDate() + 1, 0, 0, 0).getTime();
    const isToday = (ymd === todayYmd);

    const dayEvs = evs.filter(e => {
      const es = Date.parse(e.start.length === 10 ? e.start + 'T00:00:00' : e.start);
      const ee = Date.parse((e.end || e.start).length === 10 ? (e.end || e.start) + 'T00:00:00' : (e.end || e.start));
      if (isNaN(es)) return false;
      const effE = isNaN(ee) || ee <= es ? (es + (e.allDay ? 86400000 : 3600000)) : ee;
      return es < dEnd && effE > dStart;
    }).sort((a, b) => {
      if (!!a.allDay !== !!b.allDay) return a.allDay ? -1 : 1;
      return String(a.start).localeCompare(String(b.start));
    });

    const bodyHtml = dayEvs.map(e => {
      const cm = COL_META[e.column_key] || COL_META.life;
      const col = e.is_deadline ? 'var(--red)' : (e.custom_color || cm.color);
      const tStr = e.allDay ? 'весь день' : `${String(e.start).slice(11, 16)}–${String(e.end || '').slice(11, 16)}`;
      const endMs = Date.parse((e.end || e.start).length === 10 ? addDaysYmd(e.start, 1) + 'T00:00:00' : (e.end || e.start));
      const isPast = isToday && !e.allDay && !isNaN(endMs) && endMs < nowMs;
      const recBadge = (e.is_recurring || e.recurring_event_id) ? '<span title="Регулярное" style="color:var(--accent);">↻</span>' : '';
      return `<div class="ws-ev ${!e.writable?'is-ro':''} ${e.is_deadline?'is-dl':''} ${isPast?'is-past':''}" style="--ev-c:${col}"
                   data-eid="${esc(e.id)}" onclick="openHomeEventById(this.dataset.eid)">
        <div class="ws-ev-time"><span>${e.is_deadline ? SVG.flag + ' ' : ''}${esc(tStr)}</span>${recBadge}</div>
        <div class="ws-ev-title">${esc(e.title)}</div>
      </div>`;
    }).join('') || '<div class="ws-empty">Свободно</div>';

    const dtDisp = `${String(d.getDate()).padStart(2,'0')}.${String(d.getMonth()+1).padStart(2,'0')}`;
    const isEmptyDay = dayEvs.length === 0;
    html += `<div class="ws-col ${isToday?'is-today':''} ${isEmptyDay?'ws-is-empty':''}">
      <div class="ws-col-hdr" onclick="jumpToDeadlineInCalendar('${ymd}')" title="Открыть ${dtDisp} в календаре">
        <span style="color:var(--sub);font-weight:600;">${wds[i]}</span>
        <span class="${isToday ? 'dh-dt dh-today' : 'dh-dt'}">${dtDisp}</span>
        ${isEmptyDay ? '<span class="ws-hdr-empty">Свободно</span>' : ''}
      </div>
      <div class="ws-col-body">${bodyHtml}</div>
    </div>`;
  }
  grid.innerHTML = html;
}

function openHomeEventById(eid) {
  const ev = window._HOME_EV_MAP?.get(eid);
  if (ev) openEditEventModal(ev);
}

function renderHomeTasks() {
  const box = document.getElementById('home-tasks-box');
  if (!box || !HOME_DATA) return;
  const dls = (HOME_DATA.deadlines || []).filter(d => d.days_left <= d.warn_days).slice(0, 4);
  const tasks = (HOME_DATA.focus_tasks || []).slice(0, 8);

  const dlHtml = dls.map(d => `
    <div class="h-row" style="border-left:3px solid var(--red);cursor:pointer;" onclick="jumpToDeadlineInCalendar('${esc(d.date)}')">
      <div class="h-row-top">
        <span class="h-row-title">${esc(d.title)}</span>
        <span style="font-size:0.74rem;color:${d.days_left<=1?'var(--red)':'var(--amber)'};font-weight:650;white-space:nowrap;">${esc(daysLabel(d.days_left))}</span>
      </div>
      <div class="h-row-sub"><span>${SVG.flag} ${esc(d.date)} · ${esc(d.time)}</span><span>${esc(d.column_label)}</span></div>
    </div>
  `).join('');

  const taskHtml = tasks.map(t => {
    const cm = COL_META[t.column_key] || COL_META.life;
    return `<div class="h-row" style="border-left:3px solid ${cm.color};">
      <div class="t-top">
        <button class="chk-btn" title="Отметить выполненной" onclick="homeToggleTaskDone(${t.id})">${SVG.check}</button>
        <div class="t-body">
          <div class="t-title" onclick="openTaskModal(${t.id})">${esc(t.title)}</div>
          <div class="h-row-sub">
            <span>${esc(cm.label)}</span>
            ${t.priority === 3 ? '<span style="color:var(--red);">высокий</span>' : ''}
            ${t.due_date ? `<span style="color:${t.due_date < fmtDateYmd(new Date()) ? 'var(--red);font-weight:600' : 'var(--accent)'};">до ${esc(t.due_date)}</span>` : ''}
            ${t.person ? `<span>для: ${esc(t.person)}</span>` : ''}
          </div>
        </div>
      </div>
    </div>`;
  }).join('');

  const _stH = box.scrollTop;
  box.innerHTML = (dlHtml + taskHtml) || '<div style="font-size:0.8rem;color:var(--sub);padding:8px;">Нет активных задач и дедлайнов.</div>';
  if (_stH > 0) box.scrollTop = _stH;
}

async function homeToggleTaskDone(tid) {
  await fetch('/api/tasks/' + tid, { method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ status: 'done' }) });
  showToast('Задача выполнена');
  await loadBoard(true);
  await loadHome(true);
}

function renderHomeDigest() {
  const box = document.getElementById('home-digest-box');
  const dEl = document.getElementById('home-dig-date');
  const ctrlBtn = document.getElementById('home-dig-ctrl-btn');
  const dig = HOME_DATA?.digest;
  if (!box) return;
  if (dEl) dEl.textContent = dig?.date ? `(${dig.date})` : '';
  if (ctrlBtn) {
    const pSlots = HOME_DATA?.digest_paused_slots || [];
    const sNames = { morning: 'Утро', midday: 'arXiv', evening: 'Вечер' };
    if (HOME_DATA?.digest_paused || pSlots.length >= 3) {
      ctrlBtn.className = 'dig-pause-pill';
      ctrlBtn.innerHTML = `${SVG.pause} Все на паузе`;
    } else if (pSlots.length > 0) {
      ctrlBtn.className = 'dig-pause-pill';
      ctrlBtn.innerHTML = `${SVG.pause} Пауза: ${esc(pSlots.map(k => sNames[k] || k).join(', '))}`;
    } else {
      ctrlBtn.className = 'btn-ghost';
      ctrlBtn.innerHTML = `${SVG.gear} Расписание`;
    }
  }
  const likedSet = new Set(HOME_DATA?.liked_urls || []);
  const ytSet = new Set(HOME_DATA?.yt_urls || []);
  const list = dig?.sections?.[HOME_DIG_TAB] || [];
  if (!list.length) {
    box.innerHTML = '<div style="font-size:0.82rem;color:var(--sub);padding:8px;">В этой рубрике сегодня нет материалов.</div>';
    return;
  }
  const _stDig = (box.dataset.digTab === HOME_DIG_TAB) ? box.scrollTop : 0;
  box.dataset.digTab = HOME_DIG_TAB;
  window._HOME_DIG_LIST = list;
  box.innerHTML = list.map((it, idx) => {
    const isLiked = likedSet.has(it.url);
    const isYt = ytSet.has(it.url);
    return `
    <div class="h-row" id="hdig-row-${idx}">
      <div class="h-row-top" style="cursor:pointer;" onclick="document.getElementById('hdig-row-${idx}').classList.toggle('open')">
        <span class="h-row-title">${esc(stripEmoji(it.title))}</span>
        <div style="display:inline-flex;align-items:center;gap:4px;flex-shrink:0;">
          <span style="font-size:0.72rem;color:var(--sub);white-space:nowrap;">${esc(it.score || '')}</span>
          <button class="yt-btn ${isYt ? 'saved' : ''}" title="${isYt ? 'Добавлено в материалы YouTube' : 'В материалы для YouTube (YouTube-студия + клиппинг)'}" onclick="event.stopPropagation();addHomeDigestToYt(${idx}, this)">${SVG.film}</button>
          <button class="like-btn ${isLiked ? 'liked' : ''}" title="${isLiked ? 'Сохранено в Obsidian -> liked_news' : 'Сохранить в Obsidian -> liked_news (как эталон вкуса)'}" onclick="event.stopPropagation();likeHomeDigestItem(${idx}, this)">${SVG.star}</button>
        </div>
      </div>
      <div class="h-dig-body">
        <div>${esc(it.summary)}</div>
        ${it.why ? `<div style="margin-top:4px;font-size:0.76rem;color:var(--sub);"><em>${esc(it.why)}</em></div>` : ''}
        <div style="margin-top:7px;display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
          <a class="h-link" href="${esc(it.url)}" target="_blank">Открыть источник ↗</a>
          <div style="display:inline-flex;gap:6px;flex-wrap:wrap;">
            <button style="padding:3px 9px;font-size:0.76rem;${isYt ? 'border-color:var(--red);color:var(--red);' : ''}" onclick="event.stopPropagation();addHomeDigestToYt(${idx}, this)">${SVG.film} <span>${isYt ? 'В YouTube' : 'Для YouTube'}</span></button>
            <button style="padding:3px 9px;font-size:0.76rem;${isLiked ? 'border-color:var(--accent);color:var(--accent);' : ''}" onclick="event.stopPropagation();likeHomeDigestItem(${idx}, this)">${isLiked ? SVG.star.replace('class="ico ico-sm"', 'class="ico ico-sm" style="fill:currentColor;"') : SVG.star} <span>${isLiked ? 'В liked_news' : 'В liked_news'}</span></button>
          </div>
        </div>
      </div>
    </div>`;
  }).join('');
  box.scrollTop = _stDig;
}

async function addHomeDigestToYt(idx, btnEl) {
  const it = (window._HOME_DIG_LIST || [])[idx];
  if (!it || !it.url) return;
  if (btnEl) btnEl.disabled = true;
  try {
    const r = await fetch('/api/home/yt_material', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ url: it.url, title: stripEmoji(it.title), summary: it.summary, source: 'digest' }),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return showToast(e.detail || 'Ошибка добавления'); }
    const d = await r.json();
    if (HOME_DATA) HOME_DATA.yt_urls = [...new Set([...(HOME_DATA.yt_urls || []), it.url])];
    renderHomeDigest();
    showToast(d.already ? 'Уже в материалах YouTube' : 'Добавлено в YouTube-студию (клиппинг скачается в фоне)');
  } finally {
    if (btnEl) btnEl.disabled = false;
  }
}

async function likeHomeDigestItem(idx, btnEl) {
  const it = (window._HOME_DIG_LIST || [])[idx];
  if (!it || !it.url) return;
  if (btnEl) btnEl.disabled = true;
  try {
    const r = await fetch('/api/home/like_news', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ url: it.url, title: it.title, summary: it.summary }),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return showToast(e.detail || 'Ошибка сохранения'); }
    const d = await r.json();
    if (HOME_DATA) {
      HOME_DATA.liked_urls = [...new Set([...(HOME_DATA.liked_urls || []), it.url])];
    }
    renderHomeDigest();
    showToast(d.already ? 'Уже сохранено в liked_news' : 'Отправлено в Obsidian -> liked_news (Web Clipper в фоне)');
  } finally {
    if (btnEl) btnEl.disabled = false;
  }
}

/* ---------------- GUI УПРАВЛЕНИЕ КАСКАДОМ ИИ-МОДЕЛЕЙ ---------------- */
let LLM_DRAFT = null;
let LLM_QUOTA = {};
let LLM_READY = {};
let LLM_STATS = null;
const _RAW_LLM_DAYS = localStorage.getItem('plan_llm_stat_days');
let LLM_STAT_DAYS = (_RAW_LLM_DAYS !== null && _RAW_LLM_DAYS !== '') ? Number(_RAW_LLM_DAYS) : 7;
let LLM_STAT_TAB = localStorage.getItem('plan_llm_stat_tab') || 'models';
let LLM_STAT_SORT = localStorage.getItem('plan_llm_stat_sort') || 'cascade';
let LLM_STAT_SORT_DIR = localStorage.getItem('plan_llm_stat_sort_dir') || 'asc';
let LLM_STAT_RECENT_LIMIT = Math.max(10, Math.min(1000, Number(localStorage.getItem('plan_llm_recent_limit') || 50)));
let LLM_EXPANDED_IDS = new Set();

function llmPeriodLabel(d) {
  if (d === 1) return 'сутки';
  if (d === 7) return 'неделю';
  if (d === 30) return 'месяц';
  return 'весь период';
}

function llmPeriodShort(d) {
  if (d === 1) return '24ч';
  if (d === 7) return '7д';
  if (d === 30) return '30д';
  return 'всё';
}

function openLlmModal(prefill = null) {
  CUR_SET_TAB = 'llm';
  if (CUR_VIEW !== 'settings') {
    switchView('settings');
    if (prefill) setTimeout(() => loadLlmPane(prefill), 200);
  } else {
    setSettingsTab('llm', prefill);
  }
}

async function loadLlmPane(prefill = null) {
  const body = document.getElementById('llm-modal-body');
  if (!body) return;
  body.innerHTML = '<div class="set-card" style="font-size:0.84rem;color:var(--sub);">Загрузка каскада, квот и статистики...</div>';
  try {
    const r = await fetch(`/api/llm/cascade?days=${encodeURIComponent(LLM_STAT_DAYS)}&recent_limit=${encodeURIComponent(LLM_STAT_RECENT_LIMIT)}`);
    if (!r.ok) { body.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка HTTP ${r.status}</div>`; return; }
    const d = await r.json();
    LLM_DRAFT = JSON.parse(JSON.stringify(d.config));
    LLM_QUOTA = d.quota || {};
    LLM_READY = d.providers_ready || {};
    LLM_STATS = d.stats || null;
    renderLlmModal(prefill);
  } catch (e) {
    body.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка загрузки каскада: ${esc(e.message)}</div>`;
  }
}

async function loadLlmStatsOnly(days = LLM_STAT_DAYS, showDoneToast = false) {
  LLM_STAT_DAYS = (days === 0 || days === '0') ? 0 : Number(days || 7);
  localStorage.setItem('plan_llm_stat_days', String(LLM_STAT_DAYS));
  try {
    const r = await fetch(`/api/llm/stats?days=${encodeURIComponent(LLM_STAT_DAYS)}&recent_limit=${encodeURIComponent(LLM_STAT_RECENT_LIMIT)}`);
    if (!r.ok) return;
    LLM_STATS = await r.json();
    renderLlmStatsPanel();
    refreshInlineCascadeStats();
    if (showDoneToast) showToast('Статистика обновлена');
  } catch {}
}

function setLlmStatTab(tab) {
  LLM_STAT_TAB = ['models', 'charts', 'areas', 'recent'].includes(tab) ? tab : 'models';
  localStorage.setItem('plan_llm_stat_tab', LLM_STAT_TAB);
  renderLlmStatsPanel();
}

function setLlmStatSort(field, forceDefaultDir = false) {
  const valid = ['cascade', 'ok', 'cost', 'avg_cost', 'avg_sec', 'success_rate', 'fails'];
  if (!valid.includes(field)) field = 'cascade';
  if (!forceDefaultDir && LLM_STAT_SORT === field) {
    LLM_STAT_SORT_DIR = (LLM_STAT_SORT_DIR === 'asc') ? 'desc' : 'asc';
  } else {
    LLM_STAT_SORT = field;
    LLM_STAT_SORT_DIR = (field === 'cascade') ? 'asc' : 'desc';
  }
  localStorage.setItem('plan_llm_stat_sort', LLM_STAT_SORT);
  localStorage.setItem('plan_llm_stat_sort_dir', LLM_STAT_SORT_DIR);
  renderLlmStatsPanel();
}

function toggleLlmStatSortDir() {
  LLM_STAT_SORT_DIR = (LLM_STAT_SORT_DIR === 'asc') ? 'desc' : 'asc';
  localStorage.setItem('plan_llm_stat_sort_dir', LLM_STAT_SORT_DIR);
  renderLlmStatsPanel();
}

function applyLlmRecentLimit(val) {
  const n = Math.max(10, Math.min(1000, Math.round(Number(val) || 50)));
  LLM_STAT_RECENT_LIMIT = n;
  localStorage.setItem('plan_llm_recent_limit', String(n));
  loadLlmStatsOnly(LLM_STAT_DAYS);
}

function fmtUsd(v) {
  const n = Number(v || 0);
  if (n <= 0) return '$0';
  if (n < 0.0001) return '$' + n.toFixed(5);
  if (n < 0.01) return '$' + n.toFixed(4);
  if (n < 1) return '$' + n.toFixed(3);
  return '$' + n.toFixed(2);
}

function fmtTok(n) {
  const v = Number(n || 0);
  if (v < 1000) return String(v);
  if (v < 1000000) return (v / 1000).toFixed(1) + 'k';
  return (v / 1000000).toFixed(2) + 'M';
}

function fmtErrBreakdown(errs) {
  const map = { day: 'лимит дня', minute: 'RPM', busy: '503', gone: '404', vpn: 'VPN', empty: 'пусто', other: 'сбой' };
  const entries = Object.entries(errs || {}).filter(([, c]) => c > 0);
  if (!entries.length) return '';
  return entries.sort((a, b) => b[1] - a[1]).map(([k, c]) => `${map[k] || k}: ${c}`).join(' · ');
}

function buildMiniModelStatHtml(m) {
  const st = LLM_STATS?.by_model_map?.[m.id + '|' + m.provider];
  const pSh = llmPeriodShort(LLM_STATS ? LLM_STATS.days : LLM_STAT_DAYS);
  if (!st || (st.ok_period + st.fail_period) === 0) {
    return `<span>за ${pSh}: 0 запр.</span>`;
  }
  const errBit = st.fail_period > 0 ? ` <span style="color:var(--amber);">(+${st.fail_period} отк.)</span>` : '';
  const bits = [`${pSh}: <strong style="color:var(--text);">${st.ok_period}</strong>${errBit}`];
  if (st.ok_period > 0 && st.avg_sec > 0) bits.push(`~${st.avg_sec.toFixed(1)}с`);
  if (st.success_rate !== null && st.fail_period > 0) {
    const col = st.success_rate >= 80 ? 'var(--muted)' : 'var(--amber)';
    bits.push(`<span style="color:${col};">усп. ${st.success_rate}%</span>`);
  }
  if (m.provider === 'openrouter_paid') {
    bits.push(`${fmtUsd(st.avg_cost_usd)}/запр`);
    bits.push(`<span style="color:var(--amber);">${fmtUsd(st.cost_period)}</span>`);
  } else {
    bits.push('беспл.');
  }
  return bits.join(' · ');
}

function buildMiniGoogleKeyStatHtml(modelId, keyStr) {
  const st = LLM_STATS?.by_model_map?.[modelId + '|google'];
  const ks = st?.by_key?.[String(keyStr)];
  const pSh = llmPeriodShort(LLM_STATS ? LLM_STATS.days : LLM_STAT_DAYS);
  if (!ks || (ks.ok_period + ks.fail_period) === 0) return '';
  const errBit = ks.fail_period > 0 ? ` <span style="color:var(--amber);">(-${ks.fail_period})</span>` : '';
  return `${pSh}: ${ks.ok_period}${errBit}`;
}

function refreshInlineCascadeStats() {
  document.querySelectorAll('.llm-mini-stat[data-mkey]').forEach(el => {
    const mk = el.dataset.mkey || '';
    const sep = mk.lastIndexOf('|');
    if (sep <= 0) return;
    el.innerHTML = buildMiniModelStatHtml({ id: mk.slice(0, sep), provider: mk.slice(sep + 1) });
  });
  document.querySelectorAll('.llm-key-stat[data-kkey]').forEach(el => {
    const parts = (el.dataset.kkey || '').split('|');
    if (parts.length === 3) el.innerHTML = buildMiniGoogleKeyStatHtml(parts[0], parts[2]);
  });
}

async function removeModelFromCascade(modelId, btn) {
  if (!modelId) return;
  if (!confirm(`Убрать «${modelId}» из каскада llm_router.py?`)) return;
  if (btn) btn.disabled = true;
  try {
    const r = await fetch('/api/llm/cascade/remove', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ model_id: modelId }),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return showToast(e.detail || 'Ошибка удаления'); }
    showToast(`Модель ${modelId} убрана из каскада`);
    await loadHome(true);
  } finally {
    if (btn) btn.disabled = false;
  }
}

function openLlmModalPrefill(modelId, platform) {
  const prov = platform === 'Google Gemini API'
    ? 'google'
    : (platform === 'Z.ai' ? 'zai' : (String(modelId || '').endsWith(':free') ? 'openrouter' : 'openrouter_paid'));
  openLlmModal({ id: modelId, provider: prov });
}

function _quotaNoteForModel(m, keyIdx = 0) {
  const entries = Object.entries(LLM_QUOTA || {}).filter(([lbl]) => {
    const ll = lbl.toLowerCase();
    const matchMod = ll.includes((m.title || '').toLowerCase()) || ll.includes((m.id || '').toLowerCase());
    if (!matchMod) return false;
    return keyIdx ? ll.includes(`google #${keyIdx}`) : true;
  });
  if (!entries.length) return '';
  const kinds = [...new Set(entries.map(([, v]) => v.kind))];
  const until = (entries[0][1]?.until_msk || '').slice(11, 16);
  const kTxt = kinds.includes('gone') ? '404' : (kinds.includes('day') ? 'лимит дня' : (kinds.includes('busy') ? '503 пауза' : 'RPM'));
  return keyIdx ? `${kTxt} до ${until || '?'}` : `${kTxt} (${entries.length} кл., до ${until || '?'})`;
}

function ensureModelKeys(m) {
  if (m.provider !== 'google') return null;
  if (!m.keys || typeof m.keys !== 'object') m.keys = {};
  for (const ks of ['1', '2', '3', '4']) {
    if (!m.keys[ks] || typeof m.keys[ks] !== 'object') {
      m.keys[ks] = { enabled: true, elite: !!m.elite, reserve: !!m.reserve };
    }
  }
  return m.keys;
}

function toggleGoogleKeysExpand(idx) {
  const m = LLM_DRAFT?.models?.[idx];
  if (!m) return;
  const k = m.id + ':' + idx;
  if (LLM_EXPANDED_IDS.has(k)) LLM_EXPANDED_IDS.delete(k);
  else LLM_EXPANDED_IDS.add(k);
  renderLlmModal();
}

function setGoogleModelFlagAll(idx, field, val) {
  const m = LLM_DRAFT?.models?.[idx];
  if (!m) return;
  m[field] = !!val;
  if (m.provider === 'google') {
    const ks = ensureModelKeys(m);
    for (const k of ['1', '2', '3', '4']) ks[k][field] = !!val;
  }
  renderLlmModal();
}

function setGoogleKeyFlag(idx, keyNum, field, val) {
  const m = LLM_DRAFT?.models?.[idx];
  if (!m) return;
  const ks = ensureModelKeys(m);
  ks[String(keyNum)][field] = !!val;
  if (field === 'elite') m.elite = ['1','2','3','4'].some(k => ks[k].elite);
  if (field === 'reserve') m.reserve = ['1','2','3','4'].every(k => ks[k].reserve);
  renderLlmModal();
}

function applyGoogleKeysPreset(idx, mode) {
  const m = LLM_DRAFT?.models?.[idx];
  if (!m) return;
  const ks = ensureModelKeys(m);
  if (mode === 'split_4') {
    for (const k of ['1', '2', '3']) ks[k].reserve = true;
    ks['4'].reserve = false;
  } else if (mode === 'sync_1') {
    for (const k of ['2', '3', '4']) ks[k] = { ...ks['1'] };
  }
  m.elite = ['1','2','3','4'].some(k => ks[k].elite);
  m.reserve = ['1','2','3','4'].every(k => ks[k].reserve);
  renderLlmModal();
}

function getSortedLlmModelRows(rawRows) {
  const rows = [...(rawRows || [])];
  const mul = LLM_STAT_SORT_DIR === 'asc' ? 1 : -1;
  const key = LLM_STAT_SORT;

  const isActive = (r) => (r.ok_period + r.fail_period) > 0;
  const metricVal = (r) => {
    if (key === 'cascade') return r.cascade_pos;
    if (key === 'ok') return r.ok_period;
    if (key === 'cost') return r.cost_period;
    if (key === 'avg_cost') return r.avg_cost_usd;
    if (key === 'avg_sec') return r.ok_period > 0 ? r.avg_sec : null;
    if (key === 'success_rate') return r.success_rate;
    if (key === 'fails') return r.fail_period;
    return r.cascade_pos;
  };

  rows.sort((a, b) => {
    if (key === 'cascade') {
      if (a.cascade_pos !== b.cascade_pos) return (a.cascade_pos - b.cascade_pos) * mul;
      return (b.ok_period - a.ok_period);
    }
    const aAct = isActive(a), bAct = isActive(b);
    if (aAct !== bAct) return aAct ? -1 : 1;
    const va = metricVal(a), vb = metricVal(b);
    if (va === null && vb === null) return a.cascade_pos - b.cascade_pos;
    if (va === null) return 1;
    if (vb === null) return -1;
    if (va !== vb) return (va - vb) * mul;
    if (a.ok_period !== b.ok_period) return b.ok_period - a.ok_period;
    return a.cascade_pos - b.cascade_pos;
  });
  return rows;
}

function renderLlmStatsHtml() {
  const st = LLM_STATS;
  if (!st) {
    return '<div class="set-card" style="font-size:0.83rem;color:var(--sub);">Статистика пока не загружена.</div>';
  }
  const s = st.summary || {};
  const dDays = (st.days === 0) ? 0 : (st.days || LLM_STAT_DAYS);
  const pLbl = llmPeriodLabel(dDays);
  const provShort = { google: 'Google', openrouter: 'OR free', openrouter_paid: 'OR $1/д', zai: 'Z.ai' };
  const errLbl = { day: 'Лимит дня', minute: 'RPM', busy: '503', gone: '404', vpn: 'VPN', empty: 'Пусто', other: 'Сбой' };

  const budgetPct = Math.min(100, Math.round(Number(s.cost_today_utc || 0) * 100));
  const budgetCol = budgetPct >= 90 ? 'var(--red)' : (budgetPct >= 65 ? 'var(--amber)' : 'var(--green)');

  const thSort = (field, label) => {
    const active = LLM_STAT_SORT === field;
    const arr = active ? (LLM_STAT_SORT_DIR === 'asc' ? ' ▲' : ' ▼') : '';
    return `<th class="llm-th-sort ${active ? 'active' : ''}" onclick="setLlmStatSort('${field}')" title="Сортировать по: ${esc(label)}">${esc(label)}${arr}</th>`;
  };

  let tabContent = '';
  if (LLM_STAT_TAB === 'models') {
    const rows = getSortedLlmModelRows(st.by_model || []);
    const sortBar = `
      <div class="llm-st-subbar">
        <span>Показаны данные строго за <strong>${esc(pLbl)}</strong> (всего моделей: ${rows.length}). Клик по столбцу меняет сортировку.</span>
        <div style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">
          <span>Сортировка:</span>
          <select style="padding:3px 7px;font-size:0.78rem;" onchange="setLlmStatSort(this.value, true)">
            <option value="cascade" ${LLM_STAT_SORT==='cascade'?'selected':''}>Очередь в каскаде</option>
            <option value="ok" ${LLM_STAT_SORT==='ok'?'selected':''}>Кол-во запросов</option>
            <option value="cost" ${LLM_STAT_SORT==='cost'?'selected':''}>Потрачено за период</option>
            <option value="avg_cost" ${LLM_STAT_SORT==='avg_cost'?'selected':''}>Средняя цена 1 запроса</option>
            <option value="avg_sec" ${LLM_STAT_SORT==='avg_sec'?'selected':''}>Среднее время ответа</option>
            <option value="success_rate" ${LLM_STAT_SORT==='success_rate'?'selected':''}>% успеха</option>
            <option value="fails" ${LLM_STAT_SORT==='fails'?'selected':''}>Кол-во отказов</option>
          </select>
          <button type="button" style="padding:3px 8px;font-size:0.76rem;" onclick="toggleLlmStatSortDir()" title="Поменять направление сортировки">${LLM_STAT_SORT_DIR === 'asc' ? '▲ Возр.' : '▼ Убыв.'}</button>
        </div>
      </div>`;

    if (!rows.length) {
      tabContent = sortBar + `<div style="font-size:0.82rem;color:var(--sub);padding:10px 2px;">За ${esc(pLbl)} запросов к моделям не было.</div>`;
    } else {
      tabContent = sortBar + `<div class="llm-st-tbl-wrap"><table class="llm-st-tbl">
        <thead><tr>
          ${thSort('cascade', 'Модель')}
          ${thSort('ok', 'Запросов')}
          ${thSort('success_rate', 'Успех')}
          ${thSort('avg_sec', 'Ср. время')}
          ${thSort('avg_cost', 'Ср. цена')}
          ${thSort('cost', 'Потрачено')}
          <th>Области</th>
        </tr></thead>
        <tbody>
          ${rows.map(m => {
            const hasP = (m.ok_period + m.fail_period) > 0;
            const isPaid = m.provider === 'openrouter_paid';
            const srCol = m.success_rate === null ? 'var(--sub)' : (m.success_rate >= 85 ? 'var(--green)' : (m.success_rate >= 55 ? 'var(--amber)' : 'var(--red)'));
            const errTxt = fmtErrBreakdown(m.err_breakdown);
            const areasHtml = (m.areas || []).slice(0, 6).map(a =>
              `<span class="llm-area-pill" title="${a.cost > 0 ? 'Потрачено: ' + fmtUsd(a.cost) : ''}">${esc(a.area)} <strong>${a.cnt}</strong></span>`
            ).join(' ') + ((m.areas || []).length > 6 ? ` <span style="font-size:0.71rem;color:var(--sub);">+${m.areas.length - 6}</span>` : '');
            const keyChips = m.by_key
              ? Object.entries(m.by_key).filter(([, kv]) => (kv.ok_period + kv.fail_period) > 0)
                  .map(([k, kv]) => `#${k}: ${kv.ok_period}${kv.fail_period ? ` (-${kv.fail_period})` : ''}`).join(' · ')
              : '';
            const posPrefix = m.in_cascade ? `<span style="color:var(--sub);font-size:0.72rem;min-width:18px;">${m.cascade_pos}.</span>` : '';
            return `<tr class="${hasP ? '' : 'is-unused'}">
              <td>
                <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap;">
                  ${posPrefix}
                  <strong>${esc(m.model_title)}</strong>
                  <span class="llm-prov llm-prov-${esc(m.provider)}">${esc(provShort[m.provider] || m.provider)}</span>
                  ${!m.in_cascade ? '<span style="font-size:0.68rem;color:var(--sub);">(вне каскада)</span>' : ''}
                </div>
                <div style="font-family:monospace;font-size:0.7rem;color:var(--sub);">${esc(m.model_id)}</div>
                ${keyChips ? `<div style="font-size:0.69rem;color:var(--sub);margin-top:2px;">Ключи: ${esc(keyChips)}</div>` : ''}
              </td>
              <td style="white-space:nowrap;">
                <strong>${m.ok_period}</strong>
                ${m.fail_period ? `<div style="font-size:0.7rem;color:var(--amber);">+${m.fail_period} отк.</div>` : ''}
              </td>
              <td style="white-space:nowrap;">
                <span style="font-weight:650;color:${srCol};">${m.success_rate !== null ? m.success_rate + '%' : '—'}</span>
                ${errTxt ? `<div style="font-size:0.69rem;color:var(--sub);white-space:normal;max-width:135px;">${esc(errTxt)}</div>` : ''}
              </td>
              <td style="white-space:nowrap;" title="${m.max_sec ? 'Макс. ' + m.max_sec + 'с' : ''}">
                ${m.ok_period ? `<strong>${m.avg_sec.toFixed(1)}с</strong>` : '—'}
                ${m.avg_tok_s > 0 ? `<div style="font-size:0.69rem;color:var(--sub);">${m.avg_tok_s} t/s</div>` : ''}
              </td>
              <td style="white-space:nowrap;">
                ${m.ok_period ? (isPaid ? `<strong style="color:var(--amber);">${fmtUsd(m.avg_cost_usd)}</strong>` : '<span style="color:var(--green);">Беспл.</span>') : '—'}
                ${m.ok_period ? `<div style="font-size:0.69rem;color:var(--sub);">${fmtTok(m.avg_tokens_in)}→${fmtTok(m.avg_tokens_out)}</div>` : ''}
              </td>
              <td style="white-space:nowrap;">
                ${isPaid ? `<strong>${fmtUsd(m.cost_period)}</strong>` : '<span style="color:var(--sub);">$0</span>'}
              </td>
              <td style="min-width:185px;">
                <div style="display:flex;flex-wrap:wrap;gap:4px;">${areasHtml || '<span style="color:var(--sub);">—</span>'}</div>
              </td>
            </tr>`;
          }).join('')}
        </tbody>
      </table></div>`;
    }
  } else if (LLM_STAT_TAB === 'charts') {
    tabContent = renderLlmChartsHtml(st, pLbl);
  } else if (LLM_STAT_TAB === 'areas') {
    const aRows = st.by_area || [];
    if (!aRows.length) {
      tabContent = `<div style="font-size:0.82rem;color:var(--sub);padding:10px 2px;">За ${esc(pLbl)} вызовов не было.</div>`;
    } else {
      tabContent = `<div class="llm-st-tbl-wrap"><table class="llm-st-tbl">
        <thead><tr>
          <th>Область задач</th>
          <th>Запросов</th>
          <th>Ср. время</th>
          <th>Токены (вх → вых)</th>
          <th>Потрачено</th>
          <th>Модели в этой области</th>
        </tr></thead>
        <tbody>
          ${aRows.map(a => `<tr>
            <td><strong>${esc(a.area)}</strong></td>
            <td style="white-space:nowrap;"><strong>${a.ok}</strong>${a.fail ? ` <span style="font-size:0.72rem;color:var(--amber);">(${a.fail} отк.)</span>` : ''}</td>
            <td style="white-space:nowrap;">${a.ok ? `${a.avg_sec.toFixed(1)}с` : '—'}</td>
            <td style="white-space:nowrap;">${fmtTok(a.prompt_tokens)} → ${fmtTok(a.completion_tokens)}</td>
            <td style="white-space:nowrap;">${a.cost_usd > 0 ? `<strong style="color:var(--amber);">${fmtUsd(a.cost_usd)}</strong>` : '<span style="color:var(--green);">$0</span>'}</td>
            <td><div style="display:flex;flex-wrap:wrap;gap:4px;">${(a.top_models || []).map(tm =>
              `<span class="llm-area-pill">${esc(tm.title)} <strong>${tm.cnt}</strong>${tm.cost > 0 ? ` (${fmtUsd(tm.cost)})` : ''}</span>`
            ).join('')}</div></td>
          </tr>`).join('')}
        </tbody>
      </table></div>`;
    }
  } else {
    const recRows = st.recent || [];
    const recTot = Number(st.recent_total || recRows.length);
    const recBar = `
      <div class="llm-st-subbar">
        <span>Показано <strong>${recRows.length}</strong> из <strong>${recTot}</strong> вызовов за <strong>${esc(pLbl)}</strong></span>
        <div style="display:inline-flex;align-items:center;gap:5px;flex-wrap:wrap;">
          <span>Лимит:</span>
          ${[35, 100, 200, 500].map(n => `<button type="button" class="h-tab ${LLM_STAT_RECENT_LIMIT===n?'active':''}" onclick="applyLlmRecentLimit(${n})">${n}</button>`).join('')}
          <input type="number" id="llm-rec-lim-inp" min="10" max="1000" value="${LLM_STAT_RECENT_LIMIT}" style="width:72px;padding:3px 6px;font-size:0.78rem;" onkeydown="if(event.key==='Enter'){event.preventDefault();applyLlmRecentLimit(this.value);}">
          <button type="button" style="padding:3px 8px;font-size:0.76rem;" onclick="applyLlmRecentLimit(document.getElementById('llm-rec-lim-inp').value)">Показать</button>
        </div>
      </div>`;
    if (!recRows.length) {
      tabContent = recBar + `<div style="font-size:0.82rem;color:var(--sub);padding:10px 2px;">За ${esc(pLbl)} вызовов не зафиксировано.</div>`;
    } else {
      tabContent = recBar + `<div class="llm-st-tbl-wrap"><table class="llm-st-tbl">
        <thead><tr>
          <th>Время (МСК)</th>
          <th>Область</th>
          <th>Задача</th>
          <th>Модель</th>
          <th>Статус</th>
          <th>Время</th>
          <th>Токены</th>
          <th>Цена</th>
        </tr></thead>
        <tbody>
          ${recRows.map(r => `<tr>
            <td style="white-space:nowrap;color:var(--sub);">${esc(r.time_msk)}</td>
            <td style="white-space:nowrap;"><span class="llm-area-pill">${esc(r.area)}</span></td>
            <td style="max-width:250px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${esc(r.task_name)}">${esc(r.task_name)}</td>
            <td style="white-space:nowrap;"><strong>${esc(r.model_title)}</strong>${r.key_idx ? ` <span style="color:var(--sub);font-size:0.71rem;">#${r.key_idx}</span>` : ''}</td>
            <td style="white-space:nowrap;">${r.ok ? '<span class="llm-st-pill-ok">OK</span>' : `<span class="llm-st-pill-err">${esc(errLbl[r.err_kind] || r.err_kind || 'Сбой')}</span>`}</td>
            <td style="white-space:nowrap;">${r.elapsed_sec.toFixed(1)}с</td>
            <td style="white-space:nowrap;">${r.ok ? `${fmtTok(r.prompt_tokens)}→${fmtTok(r.completion_tokens)}` : '—'}</td>
            <td style="white-space:nowrap;">${r.ok ? (r.provider === 'openrouter_paid' ? `<strong style="color:var(--amber);">${fmtUsd(r.cost_usd)}</strong>` : '<span style="color:var(--sub);">беспл.</span>') : '—'}</td>
          </tr>`).join('')}
        </tbody>
      </table></div>`;
    }
  }

  return `
    <div class="set-card">
      <h3>
        <span style="display:inline-flex;align-items:center;gap:7px;">${SVG.bar} Статистика работы и расходов ИИ-моделей</span>
        <div style="display:flex;gap:6px;flex-wrap:wrap;align-items:center;">
          <div class="h-tabs">
            <button type="button" class="h-tab ${dDays===1?'active':''}" onclick="loadLlmStatsOnly(1)">Сутки</button>
            <button type="button" class="h-tab ${dDays===7?'active':''}" onclick="loadLlmStatsOnly(7)">Неделя</button>
            <button type="button" class="h-tab ${dDays===30?'active':''}" onclick="loadLlmStatsOnly(30)">Месяц</button>
            <button type="button" class="h-tab ${dDays===0?'active':''}" onclick="loadLlmStatsOnly(0)">Весь период</button>
          </div>
          <div class="h-tabs">
            <button type="button" class="h-tab ${LLM_STAT_TAB==='models'?'active':''}" onclick="setLlmStatTab('models')">По моделям</button>
            <button type="button" class="h-tab ${LLM_STAT_TAB==='charts'?'active':''}" onclick="setLlmStatTab('charts')">Графики</button>
            <button type="button" class="h-tab ${LLM_STAT_TAB==='areas'?'active':''}" onclick="setLlmStatTab('areas')">По областям</button>
            <button type="button" class="h-tab ${LLM_STAT_TAB==='recent'?'active':''}" onclick="setLlmStatTab('recent')">Последние (${st.recent_total || (st.recent||[]).length})</button>
          </div>
          <button type="button" style="padding:4px 8px;font-size:0.78rem;" onclick="loadLlmStatsOnly(LLM_STAT_DAYS, true)" title="Обновить статистику">${SVG.refresh}</button>
          <button type="button" class="btn-ghost" style="color:var(--red);font-size:0.76rem;" onclick="clearLlmStatsNow()" title="Очистить накопленную историю вызовов">Сбросить</button>
        </div>
      </h3>

      <div class="sys-kpi-grid" style="margin-bottom:12px;">
        <div class="sys-kpi">
          <div class="sys-kpi-l">Запросов за ${esc(pLbl)}</div>
          <div class="sys-kpi-v">${s.ok_period || 0}</div>
          <div style="font-size:0.72rem;color:var(--sub);">отказов: ${s.fail_period || 0} · токен.: ${fmtTok(s.prompt_tokens_period)}→${fmtTok(s.completion_tokens_period)}</div>
        </div>
        <div class="sys-kpi">
          <div class="sys-kpi-l">Потрачено за ${esc(pLbl)}</div>
          <div class="sys-kpi-v" style="color:${(s.cost_period||0) > 0 ? 'var(--amber)' : 'var(--green)'};">${fmtUsd(s.cost_period)}</div>
          <div class="llm-st-bar"><div style="width:${budgetPct}%;background:${budgetCol};"></div></div>
          <div style="font-size:0.71rem;color:var(--sub);margin-top:4px;">Сегодня (с 03:00 МСК): ${fmtUsd(s.cost_today_utc)} / $1.00</div>
        </div>
        <div class="sys-kpi">
          <div class="sys-kpi-l">Средний ответ за ${esc(pLbl)}</div>
          <div class="sys-kpi-v">${s.ok_period ? s.avg_sec.toFixed(1) + ' сек' : '—'}</div>
          <div style="font-size:0.72rem;color:var(--sub);">${s.avg_tok_s > 0 ? `скорость ~${s.avg_tok_s} tok/s` : 'нет замеров'}</div>
        </div>
        <div class="sys-kpi">
          <div class="sys-kpi-l">Надёжность за ${esc(pLbl)}</div>
          <div class="sys-kpi-v" style="color:${s.success_rate === null ? 'var(--text)' : (s.success_rate >= 85 ? 'var(--green)' : 'var(--amber)')};">${s.success_rate !== null ? s.success_rate + '%' : '—'}</div>
          <div style="font-size:0.72rem;color:var(--sub);">${s.top_model_title ? `лидер: ${esc(s.top_model_title)} (${s.top_model_cnt})` : 'нет данных'}</div>
        </div>
      </div>

      ${tabContent}
    </div>
  `;
}

let LLM_CAROUSEL_IDX = { tl: 0, hr: 0, box: 0, hm: 0 };

function goLlmCarousel(key, nextIdx, count) {
  if (count <= 1) return;
  const idx = ((nextIdx % count) + count) % count;
  LLM_CAROUSEL_IDX[key] = idx;
  const box = document.querySelector(`[data-llm-sc="${key}"]`);
  if (!box) return;
  const track = box.querySelector('.sc-track');
  if (track) track.style.transform = `translate3d(-${idx * 100}%, 0, 0)`;
  box.querySelectorAll('.sc-dot').forEach((d, i) => d.classList.toggle('active', i === idx));
  box.querySelectorAll('.sc-pill').forEach((p, i) => p.classList.toggle('active', i === idx));
  const sel = box.querySelector('.sc-sel');
  if (sel) sel.value = String(idx);
}

function stepLlmCarousel(key, dir, count) {
  const cur = Number(LLM_CAROUSEL_IDX[key] || 0);
  goLlmCarousel(key, cur + dir, count);
}

function wrapLlmCarousel(key, slides, showPills = false, showSelect = false) {
  const count = slides.length;
  if (!count) return '<div style="font-size:0.78rem;color:var(--sub);padding:8px 0;">Нет данных за период</div>';
  if (count === 1) return slides[0].html;
  const curIdx = Math.max(0, Math.min(count - 1, Number(LLM_CAROUSEL_IDX[key] || 0)));
  LLM_CAROUSEL_IDX[key] = curIdx;
  const pillsHtml = showPills
    ? `<div class="h-tabs" style="margin-bottom:8px;">${slides.map((s, i) =>
        `<button type="button" class="h-tab sc-pill ${i === curIdx ? 'active' : ''}" onclick="goLlmCarousel('${key}', ${i}, ${count})">${esc(s.label)}</button>`
      ).join('')}</div>`
    : '';
  const selHtml = showSelect
    ? `<span class="sc-sel-wrap"><select class="sc-sel" onchange="goLlmCarousel('${key}', Number(this.value), ${count})">${slides.map((s, i) =>
        `<option value="${i}" ${i === curIdx ? 'selected' : ''}>${esc(s.label)}</option>`
      ).join('')}</select><svg class="sc-sel-chev" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg></span>`
    : '';
  return `
    ${pillsHtml}
    <div class="sc-vp">
      <div class="sc-track" style="transform:translate3d(-${curIdx * 100}%, 0, 0);">
        ${slides.map(s => `<div class="sc-slide">${s.html}</div>`).join('')}
      </div>
    </div>
    <div class="sc-foot">
      <div class="sc-dots">
        ${slides.map((s, i) => `<span class="sc-dot ${i === curIdx ? 'active' : ''}" style="${s.color ? '--dot-c:' + s.color : ''}" title="${esc(s.label)}" onclick="goLlmCarousel('${key}', ${i}, ${count})"></span>`).join('')}
      </div>
      <div class="sc-arrows">
        ${selHtml}
        <button type="button" class="sc-arr-btn" title="Назад" onclick="stepLlmCarousel('${key}', -1, ${count})"><svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="15 18 9 12 15 6"/></svg></button>
        <button type="button" class="sc-arr-btn" title="Вперёд" onclick="stepLlmCarousel('${key}', 1, ${count})"><svg class="ico ico-sm" viewBox="0 0 24 24"><polyline points="9 18 15 12 9 6"/></svg></button>
      </div>
    </div>
  `;
}

function renderLlmChartsHtml(st, pLbl) {
  const ch = st?.charts;
  if (!ch) return '<div style="font-size:0.82rem;color:var(--sub);padding:10px 2px;">Нет данных для построения графиков.</div>';
  const hourly = ch.hourly || [];
  const timeline = ch.timeline || [];
  const topAreas = ch.top_areas || [];
  const boxplot503 = ch.boxplot_503 || [];
  const heatmap = ch.heatmap || [];
  const totAny = (st.summary?.ok_period || 0) + (st.summary?.fail_period || 0);
  if (!totAny) {
    return `<div style="font-size:0.82rem;color:var(--sub);padding:12px 4px;">За ${esc(pLbl)} вызовов ещё не было — графики появятся автоматически по мере работы моделей.</div>`;
  }

  const AREA_PAL = [
    'var(--accent)', 'var(--blue)', 'var(--green)', 'var(--purple)',
    'var(--amber)', 'var(--red)', 'var(--aqua)', 'var(--yt-partial)', 'var(--muted)', 'var(--sub)'
  ];
  const areaColorMap = {};
  topAreas.forEach((a, i) => { areaColorMap[a] = AREA_PAL[i % AREA_PAL.length]; });

  // --- 1. Динамика запросов и расходов ($) за выбранный период (общая + по моделям) ---
  const buildTimelineSvg = (ptsArr) => {
    const arr = ptsArr || [];
    if (!arr.length) return '<div style="font-size:0.78rem;color:var(--sub);">Нет данных</div>';
    const W = 560, H = 195, pL = 34, pR = 48, pT = 16, pB = 26;
    const plotW = W - pL - pR, plotH = H - pT - pB;
    const maxCnt = Math.max(1, ...arr.map(x => (x.ok || 0) + (x.fail || 0)));
    const maxCost = Math.max(0.0001, ...arr.map(x => Number(x.cost || 0)));
    const hasCost = arr.some(x => Number(x.cost || 0) > 0);
    const stepW = plotW / arr.length;
    const bw = Math.max(3, Math.min(26, stepW * 0.68));

    let grid = '';
    for (let g = 0; g <= 3; g++) {
      const y = pT + plotH - (g / 3) * plotH;
      const v = Math.round((g / 3) * maxCnt);
      grid += `<line x1="${pL}" y1="${y.toFixed(1)}" x2="${W - pR}" y2="${y.toFixed(1)}" stroke="var(--border)" stroke-width="0.7" opacity="0.55"/>`;
      grid += `<text x="${pL - 5}" y="${(y + 3).toFixed(1)}" text-anchor="end" font-size="9" fill="var(--sub)">${v}</text>`;
      if (hasCost) {
        const cv = (g / 3) * maxCost;
        grid += `<text x="${W - pR + 4}" y="${(y + 3).toFixed(1)}" text-anchor="start" font-size="8.5" fill="var(--amber)">${fmtUsd(cv)}</text>`;
      }
    }

    let bars = '';
    const pts = [];
    const lblStep = arr.length > 24 ? Math.ceil(arr.length / 8) : (arr.length > 12 ? 3 : 1);
    arr.forEach((pt, idx) => {
      const cx = pL + idx * stepW + stepW / 2;
      const x = cx - bw / 2;
      const okH = (pt.ok / maxCnt) * plotH;
      const failH = (pt.fail / maxCnt) * plotH;
      const yOk = pT + plotH - okH;
      const yFail = yOk - failH;
      const tip = `${pt.label} · Успешно: ${pt.ok}, отказов: ${pt.fail}${pt.cost > 0 ? ', траты: ' + fmtUsd(pt.cost) : ''}${pt.avg_sec > 0 ? ', ср.: ' + pt.avg_sec + 'с' : ''}`;
      if (pt.ok > 0) bars += `<rect x="${x.toFixed(1)}" y="${yOk.toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(1.5, okH).toFixed(1)}" rx="2" fill="var(--blue)" opacity="0.86"><title>${esc(tip)}</title></rect>`;
      if (pt.fail > 0) bars += `<rect x="${x.toFixed(1)}" y="${yFail.toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(1.5, failH).toFixed(1)}" rx="1.5" fill="var(--red)" opacity="0.72"><title>${esc(tip)}</title></rect>`;
      if (hasCost) {
        const cy = pT + plotH - (Number(pt.cost || 0) / maxCost) * plotH;
        pts.push({ x: cx, y: cy, cost: pt.cost, tip });
      }
      if (idx % lblStep === 0 || idx === arr.length - 1) {
        bars += `<text x="${cx.toFixed(1)}" y="${H - 8}" text-anchor="middle" font-size="8.5" fill="var(--sub)">${esc(pt.label)}</text>`;
      }
    });

    let lineHtml = '';
    if (hasCost && pts.length) {
      const poly = pts.map(p => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(' ');
      lineHtml += `<polyline fill="none" stroke="var(--amber)" stroke-width="2" points="${poly}"/>`;
      pts.forEach(p => {
        if (p.cost > 0) lineHtml += `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="3" fill="var(--amber)"><title>${esc(p.tip)}</title></circle>`;
      });
    }
    return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block;">${grid}${bars}${lineHtml}</svg>`;
  };

  // --- 2. Гистограмма количества запросов по часам суток (МСК), разделённая по областям ---
  const buildHourlyAreasSvg = (hrsArr) => {
    const arr = hrsArr || [];
    const W = 560, H = 195, pL = 32, pR = 12, pT = 16, pB = 26;
    const plotW = W - pL - pR, plotH = H - pT - pB;
    const maxTot = Math.max(1, ...arr.map(h => h.ok + h.fail));
    const stepW = plotW / 24;
    const bw = Math.max(9, stepW * 0.68);

    let grid = '';
    for (let g = 0; g <= 3; g++) {
      const y = pT + plotH - (g / 3) * plotH;
      grid += `<line x1="${pL}" y1="${y.toFixed(1)}" x2="${W - pR}" y2="${y.toFixed(1)}" stroke="var(--border)" stroke-width="0.7" opacity="0.55"/>`;
      grid += `<text x="${pL - 5}" y="${(y + 3).toFixed(1)}" text-anchor="end" font-size="9" fill="var(--sub)">${Math.round((g / 3) * maxTot)}</text>`;
    }

    let stacks = '';
    arr.forEach((h, i) => {
      const cx = pL + i * stepW + stepW / 2;
      const x = cx - bw / 2;
      const totH = h.ok + h.fail;
      let curY = pT + plotH;
      const areaMap = h.by_area || {};
      const ordered = topAreas.map(a => [a, Number(areaMap[a] || 0)]).filter(e => e[1] > 0);
      ordered.forEach(([aName, cnt]) => {
        const segH = (cnt / maxTot) * plotH;
        curY -= segH;
        const col = areaColorMap[aName] || 'var(--sub)';
        const tip = `${String(h.hour).padStart(2,'0')}:00 МСК · ${aName}: ${cnt} запр. (всего в этот час: ${totH}, усп.: ${h.ok}, отк.: ${h.fail})`;
        stacks += `<rect x="${x.toFixed(1)}" y="${curY.toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(1.5, segH).toFixed(1)}" fill="${col}" opacity="0.88"><title>${esc(tip)}</title></rect>`;
      });
      if (i % 2 === 0) stacks += `<text x="${cx.toFixed(1)}" y="${H - 8}" text-anchor="middle" font-size="8.5" fill="var(--sub)">${String(h.hour).padStart(2,'0')}</text>`;
    });
    return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block;">${grid}${stacks}</svg>`;
  };

  // --- 3. Относительная доступность моделей по часам (ТОЛЬКО 503 · Ящик с усами · Карусель) ---
  const buildModelBoxplotSvg = (m) => {
    const W = 940, rowH = 16, pL = 56, pR = 122, pT = 22, pB = 24;
    const plotW = W - pL - pR;
    const plotH = 24 * rowH;
    const H = pT + plotH + pB;
    const xOf = (pct) => pL + (Math.max(0, Math.min(100, pct)) / 100) * plotW;

    let grid = '';
    for (const pct of [0, 25, 50, 75, 100]) {
      const x = xOf(pct);
      grid += `<line x1="${x.toFixed(1)}" y1="${pT}" x2="${x.toFixed(1)}" y2="${pT + plotH}" stroke="var(--border)" stroke-width="${pct===0||pct===100?1:0.7}" stroke-dasharray="${pct===0||pct===100?'':'3,3'}" opacity="0.65"/>`;
      grid += `<text x="${x.toFixed(1)}" y="${pT - 7}" text-anchor="middle" font-size="9.5" fill="var(--sub)">${pct}%</text>`;
      grid += `<text x="${x.toFixed(1)}" y="${H - 6}" text-anchor="middle" font-size="9.5" fill="var(--sub)">${pct}%</text>`;
    }

    let rowsSvg = '';
    (m.hours || []).forEach((hb, i) => {
      const cy = pT + i * rowH + rowH / 2;
      if (i % 2 === 1) {
        rowsSvg += `<rect x="${pL}" y="${(pT + i * rowH).toFixed(1)}" width="${plotW}" height="${rowH}" fill="var(--hover-bg)"/>`;
      }
      rowsSvg += `<text x="${pL - 8}" y="${(cy + 3.2).toFixed(1)}" text-anchor="end" font-size="9.5" fill="${hb.days ? 'var(--muted)' : 'var(--sub)'}" opacity="${hb.days ? '1' : '0.45'}">${String(hb.h).padStart(2,'0')}:00</text>`;

      if (!hb.days) return;
      const tot = hb.ok + hb.busy;
      const med = hb.median;
      const col = med >= 85 ? 'var(--green)' : (med >= 45 ? 'var(--amber)' : 'var(--red)');
      const tip = hb.days > 1
        ? `${m.title} · ${String(hb.h).padStart(2,'0')}:00 МСК · Дней: ${hb.days} · Медиана: ${hb.median}% (Q25–Q75: ${hb.q25}%–${hb.q75}%, мин–макс: ${hb.min}%–${hb.max}%, средн.: ${hb.mean}%) · Всего: ${hb.ok} усп. / ${hb.busy} перегрузок 503`
        : `${m.title} · ${String(hb.h).padStart(2,'0')}:00 МСК · 1 день · Успех (без 503): ${hb.median}% (${hb.ok} усп. / ${hb.busy} перегрузок 503)`;

      rowsSvg += `<g><title>${esc(tip)}</title>`;
      if (hb.days === 1 || hb.min === hb.max) {
        const xm = xOf(med);
        rowsSvg += `<line x1="${pL}" y1="${cy.toFixed(1)}" x2="${xm.toFixed(1)}" y2="${cy.toFixed(1)}" stroke="${col}" stroke-width="2" opacity="0.25"/>`;
        rowsSvg += `<circle cx="${xm.toFixed(1)}" cy="${cy.toFixed(1)}" r="4.3" fill="${col}" stroke="var(--bg)" stroke-width="1.2"/>`;
      } else {
        const xMin = xOf(hb.min), xQ25 = xOf(hb.q25), xMed = xOf(hb.median), xQ75 = xOf(hb.q75), xMax = xOf(hb.max), xMean = xOf(hb.mean);
        // Усы min..max и засечки
        rowsSvg += `<line x1="${xMin.toFixed(1)}" y1="${cy.toFixed(1)}" x2="${xMax.toFixed(1)}" y2="${cy.toFixed(1)}" stroke="${col}" stroke-width="1.5" opacity="0.85"/>`;
        rowsSvg += `<line x1="${xMin.toFixed(1)}" y1="${(cy - 3.8).toFixed(1)}" x2="${xMin.toFixed(1)}" y2="${(cy + 3.8).toFixed(1)}" stroke="${col}" stroke-width="1.5"/>`;
        rowsSvg += `<line x1="${xMax.toFixed(1)}" y1="${(cy - 3.8).toFixed(1)}" x2="${xMax.toFixed(1)}" y2="${(cy + 3.8).toFixed(1)}" stroke="${col}" stroke-width="1.5"/>`;
        // Ящик Q25..Q75
        const boxW = Math.max(3, xQ75 - xQ25);
        rowsSvg += `<rect x="${(xQ75 - xQ25 < 3 ? xMed - 1.5 : xQ25).toFixed(1)}" y="${(cy - 5).toFixed(1)}" width="${boxW.toFixed(1)}" height="10" rx="2" fill="${col}" fill-opacity="0.34" stroke="${col}" stroke-width="1.4"/>`;
        // Линия медианы + точка среднего
        rowsSvg += `<line x1="${xMed.toFixed(1)}" y1="${(cy - 5.5).toFixed(1)}" x2="${xMed.toFixed(1)}" y2="${(cy + 5.5).toFixed(1)}" stroke="var(--text)" stroke-width="2.2"/>`;
        rowsSvg += `<circle cx="${xMean.toFixed(1)}" cy="${cy.toFixed(1)}" r="2.6" fill="var(--bg)" stroke="var(--text)" stroke-width="1.3"/>`;
      }
      const rTxt = `${hb.ok}/${tot} · ${hb.days}д`;
      rowsSvg += `<text x="${W - pR + 8}" y="${(cy + 3.2).toFixed(1)}" text-anchor="start" font-size="9" fill="var(--sub)">${esc(rTxt)}</text>`;
      rowsSvg += `</g>`;
    });

    return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block;">${grid}${rowsSvg}</svg>`;
  };

  const provShort = { google: 'Google', openrouter: 'OR free', openrouter_paid: 'OR $1/д', zai: 'Z.ai' };
  const boxSlides = boxplot503.map(m => {
    const rCol = m.overall_rate >= 85 ? 'var(--green)' : (m.overall_rate >= 45 ? 'var(--amber)' : 'var(--red)');
    return {
      label: m.title,
      color: rCol,
      html: `
        <div class="llm-chart-hdr" style="margin-bottom:6px;">
          <span style="display:inline-flex;align-items:center;gap:7px;flex-wrap:wrap;">
            <strong style="color:var(--text);">${esc(m.title)}</strong>
            <span class="llm-prov llm-prov-${esc(m.provider)}">${esc(provShort[m.provider] || m.provider)}</span>
            <span style="font-weight:500;color:${rCol};">без 503: ${m.overall_rate}%</span>
            <span style="font-weight:400;font-size:0.75rem;color:var(--sub);">(${m.total_ok} усп. / ${m.total_busy} перегрузок 503)</span>
          </span>
          <span style="font-size:0.72rem;font-weight:400;color:var(--sub);">Ось X: доля усп. ответов в час (только 503) · ящик Q25–Q75, черта — медиана, ○ — среднее</span>
        </div>
        ${buildModelBoxplotSvg(m)}
      `,
    };
  });

  // --- 4. Тепловая карта (Модель x Час МСК) + карусель по причинам ошибок ---
  const hmModes = [
    { key: 'all',    label: 'Общая доступность', color: 'var(--green)',  desc: 'Доля успешных среди всех попыток (число = успешных, × = 0 усп.)' },
    { key: 'busy',   label: 'Перегрузка (503)',  color: 'var(--amber)',  desc: 'Число ошибок 503 / перегрузка (зелёный ✓ — отвечала без 503)' },
    { key: 'day',    label: 'Дневной лимит',     color: 'var(--purple)', desc: 'Число отказов по суточному лимиту 429 / $1 (✓ — без лимита)' },
    { key: 'minute', label: 'Минутный RPM',      color: 'var(--amber)',  desc: 'Число отказов по минутному RPM (✓ — без RPM)' },
    { key: 'vpn',    label: 'VPN',               color: 'var(--blue)',   desc: 'Число обрывов Throne VPN / геоблока Google (✓ — VPN стабилен)' },
    { key: 'other',  label: 'Прочие сбои',       color: 'var(--red)',    desc: 'Число прочих сбоев: 404, пустой ответ, таймаут/сеть' },
  ];

  const buildHeatmapSlideHtml = (modeObj) => {
    if (!heatmap.length) return '<div style="font-size:0.78rem;color:var(--sub);">Нет данных</div>';
    const hrsHdr = Array.from({ length: 24 }, (_, h) => `<th>${String(h).padStart(2,'0')}</th>`).join('');
    const errCountFor = (c, mk) => {
      const e = c.errs || {};
      if (mk === 'other') return (e.other || 0) + (e.gone || 0) + (e.empty || 0);
      return Number(e[mk] || 0);
    };

    const bodyRows = heatmap.map(m => {
      const tds = (m.cells || []).map(c => {
        const tot = c.ok + c.fail;
        if (!tot) {
          return `<td class="llm-hm-cell" style="background:var(--panel);opacity:0.32;" title="${esc(m.title)} · ${String(c.h).padStart(2,'0')}:00 МСК · нет вызовов"></td>`;
        }
        const errDetails = fmtErrBreakdown(c.errs);
        if (modeObj.key === 'all') {
          const rate = c.rate ?? 0;
          let bg = 'color-mix(in srgb, var(--red) 48%, var(--panel))';
          if (rate >= 85) bg = 'color-mix(in srgb, var(--green) 52%, var(--panel))';
          else if (rate >= 45) bg = 'color-mix(in srgb, var(--amber) 48%, var(--panel))';
          const tip = `${m.title} · ${String(c.h).padStart(2,'0')}:00 МСК · ${c.ok}/${tot} (${rate}% успех${c.avg_sec ? ', ~' + c.avg_sec + 'с' : ''})${errDetails ? ' · ' + errDetails : ''}`;
          return `<td class="llm-hm-cell" style="background:${bg};" title="${esc(tip)}">${c.ok > 0 ? c.ok : '×'}</td>`;
        }

        const ec = errCountFor(c, modeObj.key);
        if (ec === 0) {
          const hasOk = c.ok > 0;
          const bg = hasOk ? 'color-mix(in srgb, var(--green) 24%, var(--panel))' : 'var(--panel)';
          const tip = `${m.title} · ${String(c.h).padStart(2,'0')}:00 МСК · ${modeObj.label}: 0 (усп.: ${c.ok}, всего отк.: ${c.fail})`;
          return `<td class="llm-hm-cell" style="background:${bg};color:var(--sub);opacity:${hasOk?'0.85':'0.4'};" title="${esc(tip)}">${hasOk ? '·' : ''}</td>`;
        }
        const share = ec / Math.max(1, c.ok + ec);
        const mixPct = Math.round(28 + share * 50);
        const bg = `color-mix(in srgb, ${modeObj.color} ${mixPct}%, var(--panel))`;
        const tip = `${m.title} · ${String(c.h).padStart(2,'0')}:00 МСК · ${modeObj.label}: ${ec} (усп.: ${c.ok}, доля этой ошибки: ${Math.round(share * 100)}%)`;
        return `<td class="llm-hm-cell" style="background:${bg};" title="${esc(tip)}">${ec}</td>`;
      }).join('');
      return `<tr><td class="hm-lbl" title="${esc(m.title)}">${esc(m.title)}</td>${tds}</tr>`;
    }).join('');

    return `
      <div style="font-size:0.74rem;color:var(--sub);margin-bottom:6px;">${esc(modeObj.desc)}</div>
      <div style="overflow-x:auto;"><table class="llm-hm-tbl"><thead><tr><th style="text-align:left;">Модель \\ Час (МСК)</th>${hrsHdr}</tr></thead><tbody>${bodyRows}</tbody></table></div>
    `;
  };

  const hmSlides = hmModes.map(mo => ({
    label: mo.label,
    color: mo.color,
    html: buildHeatmapSlideHtml(mo),
  }));

  const legAreasFor = (hrsArr) => {
    const used = new Set();
    (hrsArr || []).forEach(h => Object.entries(h.by_area || {}).forEach(([k, v]) => { if (v > 0) used.add(k); }));
    const list = topAreas.filter(a => used.has(a));
    return (list.length ? list : topAreas).map(a =>
      `<span class="llm-leg-item"><span class="llm-leg-dot" style="background:${areaColorMap[a]}"></span>${esc(a)}</span>`
    ).join('');
  };

  const tlLegendCommon = `<div class="llm-chart-leg" style="margin:0;">
    <span class="llm-leg-item"><span class="llm-leg-dot" style="background:var(--blue)"></span>Успешно</span>
    <span class="llm-leg-item"><span class="llm-leg-dot" style="background:var(--red)"></span>Отказы</span>
    <span class="llm-leg-item"><span class="llm-leg-dot" style="background:var(--amber)"></span>Цена ($)</span>
  </div>`;

  const tlSlides = [
    {
      label: 'Все модели',
      color: 'var(--accent)',
      html: `
        <div class="llm-chart-hdr" style="margin-bottom:6px;">
          <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">
            <strong style="color:var(--text);">Все модели</strong>
            <span style="font-weight:400;font-size:0.74rem;color:var(--sub);">(${st.summary?.ok_period || 0} усп. / ${st.summary?.fail_period || 0} отк.${(st.summary?.cost_period || 0) > 0 ? ' · ' + fmtUsd(st.summary.cost_period) : ''})</span>
          </span>
          ${tlLegendCommon}
        </div>
        ${buildTimelineSvg(timeline)}
      `,
    },
    ...(ch.timeline_by_model || []).map(m => ({
      label: m.title,
      color: m.provider === 'openrouter_paid' ? 'var(--amber)' : 'var(--blue)',
      html: `
        <div class="llm-chart-hdr" style="margin-bottom:6px;">
          <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">
            <strong style="color:var(--text);">${esc(m.title)}</strong>
            <span class="llm-prov llm-prov-${esc(m.provider)}">${esc(provShort[m.provider] || m.provider)}</span>
            <span style="font-weight:400;font-size:0.74rem;color:var(--sub);">(${m.ok} усп. / ${m.fail} отк.${m.cost > 0 ? ' · ' + fmtUsd(m.cost) : ''})</span>
          </span>
          ${tlLegendCommon}
        </div>
        ${buildTimelineSvg(m.points)}
      `,
    })),
  ];

  const hrSlides = [
    {
      label: 'Все модели',
      color: 'var(--accent)',
      html: `
        <div class="llm-chart-hdr" style="margin-bottom:5px;">
          <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">
            <strong style="color:var(--text);">Все модели</strong>
            <span style="font-weight:400;font-size:0.74rem;color:var(--sub);">(${totAny} запр.)</span>
          </span>
        </div>
        <div class="llm-chart-leg">${legAreasFor(hourly)}</div>
        ${buildHourlyAreasSvg(hourly)}
      `,
    },
    ...(ch.hourly_by_model || []).map(m => ({
      label: m.title,
      color: m.provider === 'openrouter_paid' ? 'var(--amber)' : 'var(--green)',
      html: `
        <div class="llm-chart-hdr" style="margin-bottom:5px;">
          <span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">
            <strong style="color:var(--text);">${esc(m.title)}</strong>
            <span class="llm-prov llm-prov-${esc(m.provider)}">${esc(provShort[m.provider] || m.provider)}</span>
            <span style="font-weight:400;font-size:0.74rem;color:var(--sub);">(${m.ok + m.fail} запр.: ${m.ok} усп. / ${m.fail} отк.)</span>
          </span>
        </div>
        <div class="llm-chart-leg">${legAreasFor(m.hours)}</div>
        ${buildHourlyAreasSvg(m.hours)}
      `,
    })),
  ];

  return `
    <div class="llm-charts-grid">
      <div class="llm-chart-box" data-llm-sc="tl">
        <div class="llm-chart-hdr" style="margin-bottom:4px;">
          <span>Динамика запросов и расходов за ${esc(pLbl)}</span>
        </div>
        ${wrapLlmCarousel('tl', tlSlides, false, true)}
      </div>

      <div class="llm-chart-box" data-llm-sc="hr">
        <div class="llm-chart-hdr" style="margin-bottom:4px;">
          <span>Количество запросов по часам (МСК) — по областям</span>
        </div>
        ${wrapLlmCarousel('hr', hrSlides, false, true)}
      </div>
    </div>

    <div class="llm-chart-box" style="margin-bottom:12px;" data-llm-sc="box">
      <div class="llm-chart-hdr" style="margin-bottom:4px;">
        <span>Относительная доступность моделей по часам (только 503 · Ящик с усами)</span>
        <span style="font-size:0.73rem;font-weight:400;color:var(--sub);">моделей: ${boxSlides.length}</span>
      </div>
      ${wrapLlmCarousel('box', boxSlides, false, true)}
    </div>

    <div class="llm-chart-box" data-llm-sc="hm">
      <div class="llm-chart-hdr" style="margin-bottom:6px;">
        <span>Тепловая карта доступности и причин ошибок (Модель × Час МСК)</span>
      </div>
      ${wrapLlmCarousel('hm', hmSlides, true)}
    </div>
  `;
}

function renderLlmStatsPanel() {
  const el = document.getElementById('llm-stats-panel');
  if (el) el.innerHTML = renderLlmStatsHtml();
}

async function clearLlmStatsNow() {
  if (!confirm('Очистить всю накопленную статистику вызовов и расходов ИИ-моделей?')) return;
  const r = await fetch('/api/llm/stats/clear', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ days: LLM_STAT_DAYS, recent_limit: LLM_STAT_RECENT_LIMIT }),
  });
  if (r.ok) {
    const d = await r.json();
    LLM_STATS = d.stats || null;
    renderLlmStatsPanel();
    refreshInlineCascadeStats();
    showToast('Статистика ИИ-моделей очищена');
  }
}

function renderLlmModal(prefill = null) {
  if (!LLM_DRAFT) return;
  const models = LLM_DRAFT.models || [];
  const paid = LLM_DRAFT.watched_paid || [];
  const gCnt = LLM_READY.google || 4;
  const provLbl = { google: `Google ×${gCnt}`, openrouter: 'OpenRouter (free)', openrouter_paid: 'OR (платный $1/д)', zai: 'Z.ai (без VPN)' };

  const rowsHtml = models.map((m, idx) => {
    const isGoogle = (m.provider === 'google');
    const qNote = _quotaNoteForModel(m, 0);
    let keysMeta = null;
    let isExp = false;
    let elCnt = m.elite ? 1 : 0;
    let resCnt = m.reserve ? 1 : 0;
    let enCnt = m.enabled ? 1 : 0;
    let keysBtnLbl = '';

    if (isGoogle) {
      keysMeta = ensureModelKeys(m);
      isExp = LLM_EXPANDED_IDS.has(m.id + ':' + idx);
      const arrK = ['1','2','3','4'].map(k => keysMeta[k]);
      elCnt = arrK.filter(x => x.enabled && x.elite).length;
      resCnt = arrK.filter(x => x.enabled && x.reserve).length;
      enCnt = arrK.filter(x => x.enabled).length;
      const mixed = (enCnt > 0 && enCnt < 4) || (elCnt > 0 && elCnt < enCnt) || (resCnt > 0 && resCnt < enCnt);
      keysBtnLbl = mixed ? `Ключи (${resCnt} рез / ${Math.max(0, enCnt - resCnt)} общ) ${isExp?'▴':'▾'}` : `Ключи (4) ${isExp?'▴':'▾'}`;
    }

    const rowElite = isGoogle ? (elCnt > 0) : !!m.elite;
    const rowRes = isGoogle ? (resCnt === enCnt && enCnt > 0) : !!m.reserve;

    const keysPanelHtml = (isGoogle && isExp) ? `
      <div class="llm-keys-box">
        <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap;margin-bottom:2px;">
          <span style="font-size:0.73rem;color:var(--sub);">Индивидуальная настройка ключей Google AI Studio для <strong>${esc(m.title)}</strong>:</span>
          <div style="display:flex;gap:5px;flex-wrap:wrap;">
            <button type="button" style="padding:2px 7px;font-size:0.71rem;" onclick="applyGoogleKeysPreset(${idx}, 'split_4')">#1–#3 Резерв · #4 Общий</button>
            <button type="button" style="padding:2px 7px;font-size:0.71rem;" onclick="applyGoogleKeysPreset(${idx}, 'sync_1')">Как ключ #1</button>
          </div>
        </div>
        ${['1','2','3','4'].map(k => {
          const kc = keysMeta[k];
          const kq = _quotaNoteForModel(m, Number(k));
          const kStatHtml = buildMiniGoogleKeyStatHtml(m.id, k);
          return `<div class="llm-key-row ${kc.enabled ? '' : 'is-off'}">
            <div style="display:inline-flex;align-items:center;gap:7px;flex-wrap:wrap;">
              <input type="checkbox" ${kc.enabled?'checked':''} style="width:auto;" onchange="setGoogleKeyFlag(${idx}, '${k}', 'enabled', this.checked)">
              <strong>Google #${k}</strong>
              ${kq ? `<span class="llm-q-warn" style="display:inline-flex;align-items:center;gap:3px;">${SVG.hourglass} ${esc(kq)}</span>` : '<span style="font-size:0.71rem;color:var(--green);">свободен</span>'}
              <span class="llm-key-stat" data-kkey="${esc(m.id + '|google|' + k)}">${kStatHtml}</span>
            </div>
            <div class="llm-flags">
              <label><input type="checkbox" ${kc.elite?'checked':''} style="width:auto;" onchange="setGoogleKeyFlag(${idx}, '${k}', 'elite', this.checked)"> Элита</label>
              <label><input type="checkbox" ${kc.reserve?'checked':''} style="width:auto;" onchange="setGoogleKeyFlag(${idx}, '${k}', 'reserve', this.checked)"> Резерв</label>
            </div>
          </div>`;
        }).join('')}
      </div>
    ` : '';

    return `<div class="llm-row-wrap ${m.enabled ? '' : 'is-off'} ${rowElite ? 'is-elite' : ''} ${rowRes ? 'is-reserve' : ''}" data-llm-idx="${idx}">
      <div class="llm-row">
        <span class="llm-pos">${idx + 1}.</span>
        <div class="llm-ord">
          <button type="button" data-llm-mv="${idx}:-1" ${idx===0?'disabled':''} onclick="moveLlmModel(${idx},-1,this)" title="Выше">▲</button>
          <button type="button" data-llm-mv="${idx}:1" ${idx===models.length-1?'disabled':''} onclick="moveLlmModel(${idx},1,this)" title="Ниже">▼</button>
        </div>
        <input type="checkbox" ${m.enabled?'checked':''} style="width:auto;" title="Вкл/выкл в каскаде" onchange="LLM_DRAFT.models[${idx}].enabled=this.checked;renderLlmModal()">
        <div class="llm-info">
          <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
            <strong>${esc(m.title)}</strong>
            <span class="llm-prov llm-prov-${esc(m.provider)}">${esc(provLbl[m.provider] || m.provider)}</span>
            ${isGoogle ? `<button type="button" class="llm-keys-btn" onclick="toggleGoogleKeysExpand(${idx})">${esc(keysBtnLbl)}</button>` : ''}
            ${(!isGoogle && rowRes) ? '<span class="llm-res-tag">Резерв</span>' : ''}
            ${qNote ? `<span class="llm-q-warn" style="display:inline-flex;align-items:center;gap:3px;">${SVG.hourglass} ${esc(qNote)}</span>` : ''}
          </div>
          <div class="llm-id">${esc(m.id)}</div>
          <div class="llm-mini-stat" data-mkey="${esc(m.id + '|' + m.provider)}">${buildMiniModelStatHtml(m)}</div>
        </div>
        <div class="llm-flags">
          <label title="Допускается для сложных задач без слопа (PDF, статьи, охотник)"><input type="checkbox" ${rowElite?'checked':''} style="width:auto;" onchange="setGoogleModelFlagAll(${idx}, 'elite', this.checked)"> Элита</label>
          <label title="Беречь только для науки/сложных задач и Дайаны (не тратить на новости и кино)"><input type="checkbox" ${rowRes?'checked':''} style="width:auto;" onchange="setGoogleModelFlagAll(${idx}, 'reserve', this.checked)"> Резерв</label>
          <label title="Поддержка картинок (Vision)"><input type="checkbox" ${m.vision?'checked':''} style="width:auto;" onchange="LLM_DRAFT.models[${idx}].vision=this.checked"> Vision</label>
          <button type="button" class="btn-ghost" title="Переименовать / изменить ID" onclick="editLlmModelPrompt(${idx})">${SVG.edit}</button>
          <button type="button" class="btn-ghost" style="color:var(--red);" title="Удалить из каскада" onclick="LLM_DRAFT.models.splice(${idx},1);renderLlmModal()">✕</button>
        </div>
      </div>
      ${keysPanelHtml}
    </div>`;
  }).join('');

  const qCount = Object.keys(LLM_QUOTA || {}).length;
  document.getElementById('llm-modal-body').innerHTML = `
    <div class="llm-layout">
      <div class="set-card">
        <h3>
          <span>Каскад моделей (<code>llm_router.py</code>)</span>
          <div style="display:flex;gap:6px;flex-wrap:wrap;">
            <button type="button" onclick="copyLlmCascadeForAi()" title="Скопировать текущую очерёдность моделей, ключи и платный стек для ИИ">${SVG.copy} Скопировать для ИИ</button>
            ${qCount ? `<button type="button" onclick="clearLlmQuotasNow()">Сбросить квоты (${qCount})</button>` : ''}
            <button type="button" class="btn-active" onclick="saveLlmCascadeNow(this)">Сохранить каскад</button>
          </div>
        </h3>
        <div style="font-size:0.78rem;color:var(--sub);margin-bottom:10px;line-height:1.45;">
          <strong>Элита</strong> — используется в строгих задачах (PDF, научные статьи, охотник). При включённой опции «Только бесплатная элита» в охотнике модели <code>OR $1/д</code> тратятся только при выпуске сводки, в час фоллбэка PDF и в Дайане.
          <strong>Резерв</strong> — бережётся только для науки/сложных задач и Дайаны (пропускается для новостей, кино и <code>culture_web</code>).
          У Google-моделей можно нажать <strong>Ключи</strong> и задать флаги отдельно для #1–#4.
        </div>
        <div>${rowsHtml}</div>
      </div>

      <div>
        <div class="set-card">
          <h3>+ Добавить модель в каскад</h3>
          <div class="field">
            <label>Провайдер</label>
            <select id="llm-add-prov">
              <option value="openrouter">OpenRouter (free)</option>
              <option value="openrouter_paid">OpenRouter (платный $1/д)</option>
              <option value="google">Google AI Studio (×${gCnt})</option>
              <option value="zai">Z.ai (без VPN)</option>
            </select>
          </div>
          <div class="field"><label>Model ID</label><input type="text" id="llm-add-id" placeholder="напр. z-ai/glm-5.3:free"></div>
          <div class="field"><label>Короткое имя (необяз.)</label><input type="text" id="llm-add-title" placeholder="Авто из ID"></div>
          <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
            <div class="llm-flags">
              <label><input type="checkbox" id="llm-add-elite" style="width:auto;"> Элита</label>
              <label><input type="checkbox" id="llm-add-reserve" style="width:auto;"> Резерв</label>
              <label><input type="checkbox" id="llm-add-vision" style="width:auto;"> Vision</label>
            </div>
            <button type="button" class="btn-active" onclick="addLlmModelFromForm()">+ Добавить</button>
          </div>
        </div>

        <div class="set-card">
          <h3>Платный стек (для ИИ-радара · ${paid.length})</h3>
          <div style="font-size:0.76rem;color:var(--sub);margin-bottom:8px;">
            Утренний радар проверяет цены и доступность этих моделей на OpenRouter и учитывает их в рекомендациях.
          </div>
          <div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:9px;">
            ${paid.map((pid, idx) => `<span class="badge" style="gap:6px;padding:3px 8px;"><code>${esc(pid)}</code><span style="cursor:pointer;color:var(--red);font-weight:700;" title="Убрать" onclick="LLM_DRAFT.watched_paid.splice(${idx},1);renderLlmModal()">×</span></span>`).join('')}
          </div>
          <div style="display:flex;gap:6px;">
            <input type="text" id="llm-paid-inp" placeholder="vendor/model-id" style="flex:1;min-width:0;" onkeydown="if(event.key==='Enter'){event.preventDefault();addWatchedPaidModel();}">
            <button type="button" onclick="addWatchedPaidModel()">+ Добавить</button>
          </div>
        </div>
      </div>
    </div>
    <div id="llm-stats-panel" style="margin-top:14px;">${renderLlmStatsHtml()}</div>
  `;

  if (prefill && prefill.id) {
    const pSel = document.getElementById('llm-add-prov');
    const idInp = document.getElementById('llm-add-id');
    if (pSel && prefill.provider) pSel.value = prefill.provider;
    if (idInp) { idInp.value = prefill.id; idInp.focus(); }
  }
}

function moveLlmModel(idx, dir, btnEl = null) {
  const arr = LLM_DRAFT?.models;
  if (!arr) return;
  const ni = idx + dir;
  if (ni < 0 || ni >= arr.length) return;
  const beforeEl = btnEl || document.querySelector(`#llm-modal-body [data-llm-mv="${idx}:${dir}"]`);
  const beforeTop = beforeEl ? beforeEl.getBoundingClientRect().top : null;
  const kA = arr[idx].id + ':' + idx;
  const kB = arr[ni].id + ':' + ni;
  const expA = LLM_EXPANDED_IDS.has(kA);
  const expB = LLM_EXPANDED_IDS.has(kB);
  LLM_EXPANDED_IDS.delete(kA);
  LLM_EXPANDED_IDS.delete(kB);
  [arr[idx], arr[ni]] = [arr[ni], arr[idx]];
  if (expA) LLM_EXPANDED_IDS.add(arr[ni].id + ':' + ni);
  if (expB) LLM_EXPANDED_IDS.add(arr[idx].id + ':' + idx);
  renderLlmModal();
  const afterBtn = document.querySelector(`#llm-modal-body [data-llm-mv="${ni}:${dir}"]`);
  if (beforeTop !== null && afterBtn) {
    const deltaY = afterBtn.getBoundingClientRect().top - beforeTop;
    if (Math.abs(deltaY) > 0.5) window.scrollBy(0, deltaY);
  }
  const movedRow = document.querySelector(`#llm-modal-body .llm-row-wrap[data-llm-idx="${ni}"]`);
  if (movedRow) {
    movedRow.classList.add('llm-moved-flash');
    setTimeout(() => movedRow.classList.remove('llm-moved-flash'), 280);
  }
}

function editLlmModelPrompt(idx) {
  const m = LLM_DRAFT?.models?.[idx];
  if (!m) return;
  const newId = prompt('Model ID:', m.id);
  if (newId === null || !newId.trim()) return;
  const newTitle = prompt('Отображаемое название:', m.title);
  if (newTitle === null) return;
  m.id = newId.trim();
  m.title = newTitle.trim() || m.id;
  renderLlmModal();
}

function addLlmModelFromForm() {
  const prov = document.getElementById('llm-add-prov')?.value || 'openrouter';
  const mid = (document.getElementById('llm-add-id')?.value || '').trim();
  let title = (document.getElementById('llm-add-title')?.value || '').trim();
  if (!mid) return alert('Укажите Model ID');
  if (!title) {
    const base = mid.includes('/') ? mid.split('/').pop() : mid;
    title = prov === 'openrouter' ? base.replace(/:free$/i, ' (OR free)') : (prov === 'openrouter_paid' ? `${base} ($1/д)` : base);
  }
  const el = !!document.getElementById('llm-add-elite')?.checked;
  const res = !!document.getElementById('llm-add-reserve')?.checked;
  const vis = !!document.getElementById('llm-add-vision')?.checked;
  const obj = {
    id: mid, title, provider: prov, elite: el, reserve: res, vision: vis, enabled: true,
    extra: prov === 'zai' ? { thinking: { type: 'disabled' } } : {},
  };
  if (prov === 'google') {
    obj.keys = { '1': {enabled:true,elite:el,reserve:res}, '2': {enabled:true,elite:el,reserve:res}, '3': {enabled:true,elite:el,reserve:res}, '4': {enabled:true,elite:el,reserve:res} };
  }
  LLM_DRAFT.models.push(obj);
  renderLlmModal();
}

function addWatchedPaidModel() {
  const inp = document.getElementById('llm-paid-inp');
  const v = (inp?.value || '').trim();
  if (!v) return;
  if (!LLM_DRAFT.watched_paid.includes(v)) LLM_DRAFT.watched_paid.push(v);
  renderLlmModal();
}

async function clearLlmQuotasNow() {
  const r = await fetch('/api/llm/quota/clear', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}' });
  if (r.ok) {
    LLM_QUOTA = {};
    renderLlmModal();
    showToast('Блокировки квот очищены');
  }
}

async function copyLlmCascadeForAi() {
  if (!LLM_DRAFT) return;
  const provMap = { google: `Google ×${LLM_READY.google || 4}`, openrouter: 'OpenRouter (free)', openrouter_paid: 'OR ($1/д)', zai: 'Z.ai (без VPN)' };
  const lines = ['### Мой актуальный каскад API (llm_router.py):'];
  (LLM_DRAFT.models || []).forEach((m, i) => {
    const tags = [];
    if (m.vision) tags.push('Vision');
    if (!m.enabled) tags.push('ВЫКЛ');
    let kInfo = '';
    if (m.provider === 'google' && m.keys) {
      const desc = ['1','2','3','4'].map(k => {
        const kc = m.keys[k] || {};
        if (!kc.enabled) return `#${k}:ВЫКЛ`;
        const kf = [kc.elite?'Элита':'', kc.reserve?'Резерв':'Общ'].filter(Boolean).join('+');
        return `#${k}(${kf})`;
      }).join(', ');
      kInfo = ` · ключи: ${desc}`;
    } else {
      if (m.elite) tags.unshift('Элита');
      if (m.reserve) tags.push('Резерв');
    }
    const tagStr = tags.length ? ` [${tags.join(', ')}]` : '';
    lines.push(`${i + 1}. **${m.title}** (\`${m.id}\`, ${provMap[m.provider] || m.provider})${tagStr}${kInfo}`);
  });
  lines.push('', '### Отслеживаемый платный стек (OpenRouter):');
  (LLM_DRAFT.watched_paid || []).forEach(p => lines.push(`- \`${p}\``));
  const outTxt = lines.join('\n');
  try {
    await navigator.clipboard.writeText(outTxt);
  } catch {
    const ta = document.createElement('textarea');
    ta.value = outTxt; document.body.appendChild(ta); ta.select();
    document.execCommand('copy'); ta.remove();
  }
  showToast('Очерёдность моделей и стек скопированы — можно вставить в чат с ИИ');
}

async function saveLlmCascadeNow(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/api/llm/cascade', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(LLM_DRAFT),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка сохранения'); }
    await loadLlmStatsOnly(LLM_STAT_DAYS);
    showToast('Каскад ИИ-моделей сохранён (применён сразу для всех сервисов)');
  } finally { btn.disabled = false; }
}

/* ---------------- ВКЛАДКА «ИИ-РАДАР И ПРОФИЛЬ» ---------------- */
let RADAR_DRAFT = null;
let RADAR_BENCHES = [];
let RADAR_BENCH_ST = {};
let RADAR_TEST_ST = {};
let _RADAR_POLL_TM = 0;

function renderRadarMd(md) {
  let s = esc(stripEmoji(md || ''));
  s = s.replace(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g, '<a href="$2" target="_blank" style="color:var(--accent);">$1</a>');
  s = s.replace(/^###\s+(.+)$/gm, '<div style="font-weight:700;margin:10px 0 4px;color:var(--accent);font-size:0.92rem;">$1</div>');
  s = s.replace(/^##\s+(.+)$/gm, '<div style="font-weight:750;margin:12px 0 6px;color:var(--text);font-size:0.98rem;">$1</div>');
  s = s.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
  s = s.replace(/\*([^*\n]+)\*/g, '<em>$1</em>');
  s = s.replace(/`([^`\n]+)`/g, '<code style="background:var(--card);padding:0 4px;border-radius:3px;">$1</code>');
  return s.replace(/\n/g, '<br>');
}

async function loadRadarPane() {
  const box = document.getElementById('radar-pane-body');
  if (!box) return;
  box.innerHTML = '<div class="set-card" style="font-size:0.84rem;color:var(--sub);">Загрузка профиля ИИ-радара...</div>';
  try {
    const r = await fetch('/api/radar/profile');
    if (!r.ok) { box.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка HTTP ${r.status}</div>`; return; }
    const d = await r.json();
    RADAR_DRAFT = JSON.parse(JSON.stringify(d.profile));
    RADAR_BENCHES = d.benchmarks || [];
    RADAR_BENCH_ST = d.bench_state || {};
    RADAR_TEST_ST = d.test_state || {};
    renderRadarPane();
    if (RADAR_BENCH_ST.running || RADAR_TEST_ST.running) scheduleRadarPoll();
  } catch (e) {
    box.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка загрузки: ${esc(e.message)}</div>`;
  }
}

function scheduleRadarPoll() {
  clearTimeout(_RADAR_POLL_TM);
  _RADAR_POLL_TM = setTimeout(async () => {
    if (CUR_VIEW !== 'settings' || CUR_SET_TAB !== 'radar') return;
    try {
      if (RADAR_BENCH_ST.running) {
        const rb = await fetch('/api/radar/benchmarks/status');
        if (rb.ok) {
          const db = await rb.json();
          RADAR_BENCH_ST = db.bench_state || {};
          RADAR_BENCHES = db.benchmarks || [];
        }
      }
      if (RADAR_TEST_ST.running) {
        const rt = await fetch('/api/radar/test_run/status');
        if (rt.ok) {
          const dt = await rt.json();
          RADAR_TEST_ST = dt.test_state || {};
        }
      }
      renderRadarPane();
      if (RADAR_BENCH_ST.running || RADAR_TEST_ST.running) scheduleRadarPoll();
      else showToast('Обновление радара завершено');
    } catch {}
  }, 3000);
}

function renderRadarPane() {
  const box = document.getElementById('radar-pane-body');
  if (!box || !RADAR_DRAFT) return;
  const agents = RADAR_DRAFT.agents || [];
  const browserM = RADAR_DRAFT.browser_models || [];
  const locals = RADAR_DRAFT.local_models || [];
  const tools = RADAR_DRAFT.tools || [];
  const subWatch = RADAR_DRAFT.subscriptions_watch || [];
  const kindLbl = { agent: 'агент', browser: 'браузер', local: 'локальная', cascade: 'каскад' };

  const previewHtml = (RADAR_TEST_ST.running || RADAR_TEST_ST.markdown || RADAR_TEST_ST.error) ? `
    <div class="set-card">
      <h3>
        <span>Предпросмотр утреннего ИИ-радара ${RADAR_TEST_ST.updated_at ? `<span style="font-weight:400;font-size:0.78rem;color:var(--sub);">(${esc(RADAR_TEST_ST.updated_at)})</span>` : ''}</span>
        ${!RADAR_TEST_ST.running ? `<button type="button" class="btn-ghost" onclick="RADAR_TEST_ST.markdown='';RADAR_TEST_ST.error='';renderRadarPane()">Скрыть</button>` : '<span style="font-size:0.8rem;color:var(--amber);">Идёт прогон (30–90 сек)...</span>'}
      </h3>
      ${RADAR_TEST_ST.error ? `<div style="color:var(--red);font-size:0.82rem;">${esc(RADAR_TEST_ST.error)}</div>` : ''}
      ${RADAR_TEST_ST.markdown ? `<div class="rp-preview">${renderRadarMd(RADAR_TEST_ST.markdown)}</div>` : ''}
    </div>` : '';

  const agentsHtml = agents.map((a, i) => `
    <div class="rp-item-card">
      <div class="rp-grid-agent">
        <div class="field" style="margin:0;"><label>Роль / Агент</label><input type="text" value="${esc(a.role)}" oninput="RADAR_DRAFT.agents[${i}].role=this.value"></div>
        <div class="field" style="margin:0;"><label>Модель (ID)</label><input type="text" value="${esc(a.model)}" style="font-family:monospace;font-size:0.79rem;" oninput="RADAR_DRAFT.agents[${i}].model=this.value"></div>
        <div class="field" style="margin:0;"><label>Канал / тариф</label><input type="text" value="${esc(a.provider_note)}" oninput="RADAR_DRAFT.agents[${i}].provider_note=this.value"></div>
        <div class="field" style="margin:0;"><label>Машина</label><input type="text" value="${esc(a.machine)}" oninput="RADAR_DRAFT.agents[${i}].machine=this.value"></div>
      </div>
      <div class="rp-grid-agent" style="margin-bottom:0;">
        <div class="field" style="margin:0;"><label>Для чего использую</label><input type="text" value="${esc(a.purpose)}" oninput="RADAR_DRAFT.agents[${i}].purpose=this.value"></div>
        <div class="field" style="margin:0;"><label>Ключевые бенчмарки роли</label>
          <div style="display:flex;gap:6px;">
            <input type="text" value="${esc(a.benchmarks)}" oninput="RADAR_DRAFT.agents[${i}].benchmarks=this.value" style="flex:1;min-width:0;">
            <button type="button" class="btn-ghost" style="color:var(--red);" title="Удалить роль" onclick="RADAR_DRAFT.agents.splice(${i},1);renderRadarPane()">✕</button>
          </div>
        </div>
      </div>
    </div>
  `).join('');

  const browserHtml = browserM.map((b, i) => `
    <div class="rp-item-card">
      <div class="rp-grid-agent" style="margin-bottom:0;">
        <div class="field" style="margin:0;"><label>Подписка / среда</label><input type="text" value="${esc(b.role)}" oninput="RADAR_DRAFT.browser_models[${i}].role=this.value"></div>
        <div class="field" style="margin:0;"><label>Модель</label><input type="text" value="${esc(b.model)}" style="font-family:monospace;font-size:0.79rem;" oninput="RADAR_DRAFT.browser_models[${i}].model=this.value"></div>
        <div class="field" style="margin:0;"><label>Задачи</label><input type="text" value="${esc(b.purpose)}" oninput="RADAR_DRAFT.browser_models[${i}].purpose=this.value"></div>
        <div class="field" style="margin:0;"><label>Бенчмарки</label>
          <div style="display:flex;gap:6px;">
            <input type="text" value="${esc(b.benchmarks)}" oninput="RADAR_DRAFT.browser_models[${i}].benchmarks=this.value" style="flex:1;min-width:0;">
            <button type="button" class="btn-ghost" style="color:var(--red);" onclick="RADAR_DRAFT.browser_models.splice(${i},1);renderRadarPane()">✕</button>
          </div>
        </div>
      </div>
    </div>
  `).join('');

  const localsHtml = locals.map((l, i) => `
    <div class="rp-item-card">
      <div class="rp-grid-local">
        <div class="field" style="margin:0;"><label>Машина</label>
          <select onchange="RADAR_DRAFT.local_models[${i}].machine=this.value">
            <option value="MacBook Pro (24 ГБ)" ${l.machine.includes('24')||l.machine.toLowerCase().includes('mac')?'selected':''}>MacBook Pro (24 ГБ)</option>
            <option value="Omarchy (16 ГБ)" ${l.machine.includes('16')||l.machine.toLowerCase().includes('omarchy')?'selected':''}>Omarchy (16 ГБ)</option>
          </select>
        </div>
        <div class="field" style="margin:0;"><label>Модель / HF repo</label><input type="text" value="${esc(l.model)}" style="font-family:monospace;font-size:0.79rem;" oninput="RADAR_DRAFT.local_models[${i}].model=this.value"></div>
        <div class="field" style="margin:0;"><label>Квант / размер / движок</label><input type="text" value="${esc(l.quant)}" oninput="RADAR_DRAFT.local_models[${i}].quant=this.value"></div>
        <button type="button" class="btn-ghost" style="color:var(--red);height:32px;" title="Удалить" onclick="RADAR_DRAFT.local_models.splice(${i},1);renderRadarPane()">✕</button>
      </div>
      <div class="field" style="margin:0;"><label>Роль и ограничения</label><input type="text" value="${esc(l.role)}" oninput="RADAR_DRAFT.local_models[${i}].role=this.value"></div>
    </div>
  `).join('');

  const benchRowsHtml = RADAR_BENCHES.map(b => `
    <tr>
      <td style="white-space:nowrap;">
        <strong>${esc(b.display_name)}</strong>
        <div style="font-size:0.7rem;color:var(--sub);">${esc(kindLbl[b.kind] || b.kind)}${b.updated_msk ? ' · обн. ' + esc(b.updated_msk) : ' · ещё не загружен'}</div>
      </td>
      <td style="font-size:0.75rem;color:var(--muted);max-width:440px;">
        ${b.manual_note ? `<div style="color:var(--accent);margin-bottom:3px;"><strong>Эталон:</strong> ${esc(b.manual_note)}</div>` : ''}
        ${b.bench_text ? `<div style="word-break:break-word;">${esc(stripEmoji(b.bench_text.slice(0, 520)))}</div>` : (!b.manual_note ? `<div style="color:var(--sub);">Нет автоданных — можно вписать вручную</div>` : '')}
      </td>
      <td style="white-space:nowrap;text-align:right;">
        <button type="button" class="btn-ghost" title="Задать/исправить эталонные цифры вручную" onclick="editRadarBenchNote(${jsArg(b.model_key)}, ${jsArg(b.model_id)}, ${jsArg(b.display_name)}, ${jsArg(b.kind)}, ${jsArg(b.manual_note || '')})">${SVG.edit}</button>
      </td>
    </tr>
  `).join('');

  box.innerHTML = `
    <div class="set-card" style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;padding:12px 15px;">
      <div>
        <strong style="font-size:0.96rem;">Контекст для умного ИИ-радара</strong>
        <div style="font-size:0.77rem;color:var(--sub);">Утренний радар сравнивает новинки именно с этими ролями, локальными моделями и их бенчмарками (<code>tier="math"</code>).</div>
      </div>
      <div style="display:flex;gap:7px;flex-wrap:wrap;">
        <button type="button" ${RADAR_BENCH_ST.running?'disabled':''} onclick="refreshRadarBenchNow(this)">${SVG.refresh} ${RADAR_BENCH_ST.running?'Обновляю бенчмарки...':'Обновить бенчмарки стека'}</button>
        <button type="button" ${RADAR_TEST_ST.running?'disabled':''} onclick="runRadarTestNow(this)">${SVG.play} ${RADAR_TEST_ST.running?'Идёт прогон...':'Тестовый прогон'}</button>
        <button type="button" class="btn-active" onclick="saveRadarProfileNow(this)">Сохранить профиль</button>
      </div>
    </div>

    ${previewHtml}

    <div class="set-card">
      <h3>
        <span>Агенты и роли (OpenCode / облако · ${agents.length})</span>
        <button type="button" onclick="RADAR_DRAFT.agents.push({role:'',model:'',provider_note:'',machine:'MacBook Pro',purpose:'',benchmarks:''});renderRadarPane()">+ Роль</button>
      </h3>
      ${agentsHtml}
    </div>

    <div class="set-card">
      <h3>
        <span>Браузерные подписки и AI Studio (${browserM.length})</span>
        <button type="button" onclick="RADAR_DRAFT.browser_models.push({role:'',model:'',purpose:'',benchmarks:''});renderRadarPane()">+ Подписка</button>
      </h3>
      ${browserHtml}
    </div>

    <div class="set-card">
      <h3>
        <span>Установленные локальные модели (MacBook 24 ГБ / Omarchy 16 ГБ · ${locals.length})</span>
        <button type="button" onclick="RADAR_DRAFT.local_models.push({machine:'Omarchy (16 ГБ)',model:'',quant:'',role:''});renderRadarPane()">+ Локальная модель</button>
      </h3>
      ${localsHtml}
    </div>

    <div class="set-grid-2">
      <div class="set-card">
        <h3>Отслеживаемые ИИ-инструменты (${tools.length})</h3>
        <div style="font-size:0.76rem;color:var(--sub);margin-bottom:8px;">Радар ищет свежие релизы и важные обновления этих инструментов в отдельном блоке дайджеста.</div>
        <div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:8px;">
          ${tools.map((t, i) => `<span class="badge" style="gap:5px;padding:3px 8px;"><span>${esc(t)}</span><span style="cursor:pointer;color:var(--red);font-weight:700;" onclick="RADAR_DRAFT.tools.splice(${i},1);renderRadarPane()">×</span></span>`).join('')}
        </div>
        <div style="display:flex;gap:6px;">
          <input type="text" id="rp-tool-inp" placeholder="Напр. llama.cpp, OpenCode..." style="flex:1;min-width:0;" onkeydown="if(event.key==='Enter'){event.preventDefault();addRadarTool();}">
          <button type="button" onclick="addRadarTool()">+ Добавить</button>
        </div>
      </div>

      <div class="set-card">
        <h3>Подписки, условия и скидки (${subWatch.length})</h3>
        <div style="font-size:0.76rem;color:var(--sub);margin-bottom:8px;">Сервисы и агрегаторы, по которым радар ищет изменения ToS/OAuth, скидки, промо-акции и новые тарифы.</div>
        <div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:8px;">
          ${subWatch.map((s, i) => `<span class="badge" style="gap:5px;padding:3px 8px;"><span>${esc(s)}</span><span style="cursor:pointer;color:var(--red);font-weight:700;" onclick="RADAR_DRAFT.subscriptions_watch.splice(${i},1);renderRadarPane()">×</span></span>`).join('')}
        </div>
        <div style="display:flex;gap:6px;">
          <input type="text" id="rp-sub-inp" placeholder="Напр. OpenRouter, Synthetic, Antigravity..." style="flex:1;min-width:0;" onkeydown="if(event.key==='Enter'){event.preventDefault();addRadarSubWatch();}">
          <button type="button" onclick="addRadarSubWatch()">+ Добавить</button>
        </div>
      </div>

      <div class="set-card">
        <h3>Правила и предпочтения для вердикта</h3>
        <div class="field" style="margin:0;">
          <textarea rows="5" oninput="RADAR_DRAFT.preferences=this.value">${esc(RADAR_DRAFT.preferences || '')}</textarea>
        </div>
      </div>
    </div>

    <div class="set-card">
      <h3>
        <span>Кэш бенчмарков моего стека (${RADAR_BENCHES.length})</span>
        ${RADAR_BENCH_ST.finished_at ? `<span style="font-size:0.75rem;color:var(--sub);font-weight:400;">Посл. автосбор: ${esc(RADAR_BENCH_ST.finished_at)} · с данными: ${RADAR_BENCH_ST.with_data || 0}/${RADAR_BENCH_ST.total || RADAR_BENCHES.length}${RADAR_BENCH_ST.aa_loaded ? ` · AA API: ${RADAR_BENCH_ST.aa_loaded}` : ''}</span>` : ''}
      </h3>
      ${RADAR_BENCH_ST.warning ? `<div style="color:var(--amber);font-size:0.79rem;margin-bottom:7px;padding:7px 9px;background:color-mix(in srgb, var(--amber) 9%, transparent);border:1px solid var(--amber);border-radius:6px;">${esc(RADAR_BENCH_ST.warning)}</div>` : ''}
      ${RADAR_BENCH_ST.error ? `<div style="color:var(--red);font-size:0.79rem;margin-bottom:6px;">${esc(RADAR_BENCH_ST.error)}</div>` : ''}
      <div class="llm-st-tbl-wrap"><table class="llm-st-tbl">
        <thead><tr><th>Модель</th><th>Кэш метрик (AA / HF / SearXNG) + ручной эталон</th><th style="text-align:right;">Правка</th></tr></thead>
        <tbody>${benchRowsHtml}</tbody>
      </table></div>
    </div>
  `;
}

function addRadarTool() {
  const inp = document.getElementById('rp-tool-inp');
  const v = (inp?.value || '').trim();
  if (!v) return;
  if (!RADAR_DRAFT.tools.includes(v)) RADAR_DRAFT.tools.push(v);
  renderRadarPane();
}

function addRadarSubWatch() {
  const inp = document.getElementById('rp-sub-inp');
  const v = (inp?.value || '').trim();
  if (!v) return;
  if (!Array.isArray(RADAR_DRAFT.subscriptions_watch)) RADAR_DRAFT.subscriptions_watch = [];
  if (!RADAR_DRAFT.subscriptions_watch.includes(v)) RADAR_DRAFT.subscriptions_watch.push(v);
  renderRadarPane();
}

async function saveRadarProfileNow(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/api/radar/profile', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(RADAR_DRAFT),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка сохранения'); }
    const d = await r.json();
    RADAR_DRAFT = d.profile;
    RADAR_BENCHES = d.benchmarks || [];
    renderRadarPane();
    showToast('Профиль ИИ-радара сохранён');
  } finally { btn.disabled = false; }
}

async function refreshRadarBenchNow(btn) {
  btn.disabled = true;
  const r = await fetch('/api/radar/benchmarks/refresh', { method: 'POST' });
  if (r.ok) {
    const d = await r.json();
    RADAR_BENCH_ST = d.bench_state || { running: true };
    renderRadarPane();
    scheduleRadarPoll();
    showToast('Сбор бенчмарков стека запущен в фоне');
  } else {
    btn.disabled = false;
  }
}

async function runRadarTestNow(btn) {
  btn.disabled = true;
  const r = await fetch('/api/radar/test_run', { method: 'POST' });
  if (r.ok) {
    const d = await r.json();
    RADAR_TEST_ST = d.test_state || { running: true };
    renderRadarPane();
    scheduleRadarPoll();
    showToast('Тестовый прогон радара запущен (DRY_RUN, без отправки в Matrix)');
  } else {
    btn.disabled = false;
  }
}

async function editRadarBenchNote(mk, mid, disp, kind, curNote) {
  const val = prompt(`Эталонные бенчмарки/заметка для ${disp} (будет подставляться в радар и не затрётся автообновлением):`, curNote || '');
  if (val === null) return;
  const r = await fetch('/api/radar/benchmarks/note', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ model_key: mk, model_id: mid, display_name: disp, kind, manual_note: val }),
  });
  if (r.ok) {
    const d = await r.json();
    RADAR_BENCHES = d.benchmarks || [];
    renderRadarPane();
    showToast('Эталонная заметка сохранена');
  }
}

/* ---------------- ВКЛАДКА «ИСТОЧНИКИ ДАЙДЖЕСТА (sources.yaml)» ---------------- */
let SRC_DRAFT = null;
let SRC_CUR_SEC = 'world_news';

async function loadSourcesPane() {
  const box = document.getElementById('sources-pane-body');
  if (!box) return;
  box.innerHTML = '<div class="set-card" style="font-size:0.84rem;color:var(--sub);">Загрузка sources.yaml...</div>';
  try {
    const r = await fetch('/api/digest/sources');
    if (!r.ok) { box.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка HTTP ${r.status} при загрузке sources.yaml</div>`; return; }
    SRC_DRAFT = await r.json();
    const ids = (SRC_DRAFT.sections || []).map(s => s.id);
    if (SRC_CUR_SEC !== '__general__' && !ids.includes(SRC_CUR_SEC)) SRC_CUR_SEC = ids[0] || '__general__';
    renderSourcesPane();
  } catch (e) {
    box.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка отрисовки sources.yaml: ${esc(e.message)}</div>`;
  }
}

function renderSourcesPane() {
  const box = document.getElementById('sources-pane-body');
  if (!box || !SRC_DRAFT) return;
  const secs = SRC_DRAFT.sections || [];
  const shortLbl = { world_news: 'Новости', habr: 'Хабр', tech: 'Техника', nplus1: 'N+1', arxiv: 'arXiv', cinema: 'Кино', music: 'Музыка' };

  const navBtns = secs.map(s =>
    `<button type="button" class="h-tab ${SRC_CUR_SEC===s.id?'active':''}" onclick="SRC_CUR_SEC='${esc(s.id)}';renderSourcesPane()">${esc(shortLbl[s.id] || s.id)} <span style="opacity:0.75;">(${s.type==='rss' ? (s.feeds||[]).length : (s.arxiv_queries||[]).length})</span></button>`
  ).join('') + `<button type="button" class="h-tab ${SRC_CUR_SEC==='__general__'?'active':''}" onclick="SRC_CUR_SEC='__general__';renderSourcesPane()">Общий профиль</button>`;

  let mainHtml = '';
  if (SRC_CUR_SEC === '__general__') {
    mainHtml = `<div class="set-card">
      <h3>Общий профиль читателя (<code>general_profile</code>)</h3>
      <div class="field"><textarea id="src-gen-prof" rows="6" oninput="SRC_DRAFT.general_profile=this.value">${esc(SRC_DRAFT.general_profile || '')}</textarea></div>
    </div>`;
  } else {
    const sIdx = secs.findIndex(x => x.id === SRC_CUR_SEC);
    const sec = secs[sIdx];
    if (sec) {
      const slotRu = { morning: 'Утренний', midday: 'Дневной', evening: 'Вечерний' };
      const secIcons = { world_news: SVG.newspaper, habr: SVG.code, tech: SVG.gear, nplus1: SVG.flask, arxiv: SVG.book, cinema: SVG.film, music: SVG.music };
      const sIco = secIcons[sec.id] || SVG.rss;
      const paramsHtml = `
        <div class="set-card">
          <h3>
            <span style="display:inline-flex;align-items:center;gap:7px;">${sIco} <span>${esc(stripEmoji(sec.title))}</span></span>
            <span class="badge">Выпуск: ${esc(slotRu[sec.slot] || sec.slot)} · ${esc(sec.tier === 'math' ? 'tier: math' : 'tier: general')}</span>
          </h3>
          <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:9px;margin-bottom:10px;">
            <div class="field" style="margin-bottom:0;"><label>Окно (дней)</label><input type="number" min="1" max="730" value="${sec.window_days}" onchange="SRC_DRAFT.sections[${sIdx}].window_days=Number(this.value||7)"></div>
            <div class="field" style="margin-bottom:0;"><label>Мин. в выпуск</label><input type="number" min="1" max="30" value="${sec.min_items}" onchange="SRC_DRAFT.sections[${sIdx}].min_items=Number(this.value||4)"></div>
            <div class="field" style="margin-bottom:0;"><label>Макс. в выпуск</label><input type="number" min="1" max="30" value="${sec.max_items}" onchange="SRC_DRAFT.sections[${sIdx}].max_items=Number(this.value||7)"></div>
            <div class="field" style="margin-bottom:0;"><label>Макс. кандидатов</label><input type="number" min="5" max="200" value="${sec.max_candidates}" onchange="SRC_DRAFT.sections[${sIdx}].max_candidates=Number(this.value||60)"></div>
          </div>
          <div style="display:flex;gap:16px;flex-wrap:wrap;margin-bottom:8px;font-size:0.82rem;">
            <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;"><input type="checkbox" ${sec.detailed_summary?'checked':''} style="width:auto;" onchange="SRC_DRAFT.sections[${sIdx}].detailed_summary=this.checked"> Подробное саммари</label>
            <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;"><input type="checkbox" ${sec.mark_all_seen?'checked':''} style="width:auto;" onchange="SRC_DRAFT.sections[${sIdx}].mark_all_seen=this.checked"> Помечать всех кандидатов просмотренными</label>
          </div>
          <details>
            <summary style="cursor:pointer;font-size:0.81rem;color:var(--muted);font-weight:600;">Редактировать промпт рубрики (profile)</summary>
            <textarea rows="6" style="width:100%;margin-top:8px;" oninput="SRC_DRAFT.sections[${sIdx}].profile=this.value">${esc(sec.profile || '')}</textarea>
          </details>
        </div>`;

      if (sec.type === 'rss') {
        const feeds = sec.feeds || [];
        const ex = sec.exclude || [];
        const feedsHtml = feeds.map((f, fIdx) => `
          <div class="src-feed-row">
            <div class="llm-ord">
              <button type="button" ${fIdx===0?'disabled':''} onclick="moveSrcFeed(${sIdx},${fIdx},-1)">▲</button>
              <button type="button" ${fIdx===feeds.length-1?'disabled':''} onclick="moveSrcFeed(${sIdx},${fIdx},1)">▼</button>
            </div>
            <div class="src-urls">
              <div><strong>${esc(f.name)}</strong></div>
              <div class="src-u-txt">${(f.urls || []).map(u => esc(u)).join(' · резерв: ')}</div>
            </div>
            <button type="button" style="padding:3px 8px;font-size:0.75rem;" onclick="testSrcFeedUrl(${jsArg((f.urls||[])[0] || '')}, this)">Проверить</button>
            <button type="button" class="btn-ghost" onclick="editSrcFeedPrompt(${sIdx},${fIdx})">${SVG.edit}</button>
            <button type="button" class="btn-ghost" style="color:var(--red);" onclick="SRC_DRAFT.sections[${sIdx}].feeds.splice(${fIdx},1);renderSourcesPane()">✕</button>
          </div>
        `).join('') || '<div style="font-size:0.8rem;color:var(--sub);">Источников пока нет.</div>';

        mainHtml = paramsHtml + `
          <div class="set-card">
            <h3>Источники RSS и Telegram (${feeds.length})</h3>
            <div style="margin-bottom:10px;">${feedsHtml}</div>
            <div style="padding:10px 11px;background:var(--card);border:1px solid var(--border);border-radius:7px;margin-bottom:11px;">
              <div style="font-size:0.81rem;font-weight:650;margin-bottom:6px;">+ Добавить RSS или @telegram-канал</div>
              <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:6px;">
                <input type="text" id="src-add-name" placeholder="Название (напр. Разбор)" style="flex:1;min-width:130px;">
                <input type="text" id="src-add-url" placeholder="https://.../rss или @channel" style="flex:2;min-width:200px;">
                <input type="text" id="src-add-fb" placeholder="Резерв (необяз.)" style="flex:1;min-width:140px;">
              </div>
              <div style="display:flex;justify-content:flex-end;gap:6px;">
                <button type="button" onclick="testSrcFeedUrl(document.getElementById('src-add-url').value, this)">Проверить</button>
                <button type="button" class="btn-active" onclick="addSrcFeedNow(${sIdx})">+ Добавить</button>
              </div>
            </div>

            <div style="font-size:0.81rem;font-weight:600;color:var(--muted);margin-bottom:6px;">Стоп-слова для фильтрации (exclude)</div>
            <div style="display:flex;flex-wrap:wrap;gap:5px;margin-bottom:7px;">
              ${ex.map((w, wIdx) => `<span class="badge" style="gap:5px;"><span>${esc(w)}</span><span style="cursor:pointer;color:var(--red);" onclick="SRC_DRAFT.sections[${sIdx}].exclude.splice(${wIdx},1);renderSourcesPane()">×</span></span>`).join('') || '<span style="font-size:0.78rem;color:var(--sub);">Нет стоп-слов</span>'}
            </div>
            <div style="display:flex;gap:6px;">
              <input type="text" id="src-ex-inp" placeholder="Новое стоп-слово..." style="flex:1;" onkeydown="if(event.key==='Enter'){event.preventDefault();addSrcExclude(${sIdx});}">
              <button type="button" onclick="addSrcExclude(${sIdx})">+ Стоп-слово</button>
            </div>
          </div>`;
      } else {
        const qs = sec.arxiv_queries || [];
        const fbs = sec.fallback_rss || [];
        mainHtml = paramsHtml + `
          <div class="set-card">
            <h3>Поисковые запросы arXiv API (${qs.length})</h3>
            ${qs.map((q, qIdx) => `
              <div class="src-feed-row">
                <span style="font-family:monospace;font-size:0.76rem;flex:1;word-break:break-all;">${esc(q)}</span>
                <button type="button" class="btn-ghost" onclick="const v=prompt('Запрос arXiv:', ${jsArg(q)});if(v!==null&&v.trim()){SRC_DRAFT.sections[${sIdx}].arxiv_queries[${qIdx}]=v.trim();renderSourcesPane();}">${SVG.edit}</button>
                <button type="button" class="btn-ghost" style="color:var(--red);" onclick="SRC_DRAFT.sections[${sIdx}].arxiv_queries.splice(${qIdx},1);renderSourcesPane()">✕</button>
              </div>
            `).join('')}
            <div style="display:flex;gap:6px;margin-top:8px;">
              <input type="text" id="src-ax-q" placeholder='(cat:cs.GT OR cat:econ.TH) AND abs:"..."' style="flex:1;">
              <button type="button" class="btn-active" onclick="const v=document.getElementById('src-ax-q').value.trim();if(v){SRC_DRAFT.sections[${sIdx}].arxiv_queries.push(v);renderSourcesPane();}">+ Добавить</button>
            </div>
            <div style="font-size:0.81rem;font-weight:600;color:var(--muted);margin:12px 0 6px;">Резервные RSS (${fbs.length})</div>
            ${fbs.map((u, uIdx) => `<div class="src-feed-row"><span class="src-u-txt" style="flex:1;">${esc(u)}</span><button type="button" class="btn-ghost" style="color:var(--red);" onclick="SRC_DRAFT.sections[${sIdx}].fallback_rss.splice(${uIdx},1);renderSourcesPane()">✕</button></div>`).join('')}
          </div>`;
      }
    }
  }

  box.innerHTML = `
    <div class="set-card" style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;padding:11px 14px;">
      <div class="h-tabs">${navBtns}</div>
      <div style="display:flex;gap:6px;flex-wrap:wrap;align-items:center;">
        <span style="font-size:0.75rem;color:var(--sub);">Ручной запуск:</span>
        <select id="src-run-slot" style="padding:4px 8px;font-size:0.79rem;">
          <option value="morning">Утренний</option>
          <option value="midday">Дневной arXiv</option>
          <option value="evening">Вечерний</option>
          <option value="hunt">Охотник</option>
        </select>
        <button type="button" onclick="runDigestNowFromUi(this)">${SVG.play} Запустить</button>
        <button type="button" class="btn-active" onclick="saveSourcesNow(this)">Сохранить sources.yaml</button>
      </div>
    </div>
    ${mainHtml}
  `;
  const curSecObj = secs.find(x => x.id === SRC_CUR_SEC);
  const runSel = document.getElementById('src-run-slot');
  if (runSel && curSecObj && curSecObj.slot) runSel.value = curSecObj.slot;
}

function moveSrcFeed(sIdx, fIdx, dir) {
  const arr = SRC_DRAFT?.sections?.[sIdx]?.feeds;
  if (!arr) return;
  const ni = fIdx + dir;
  if (ni < 0 || ni >= arr.length) return;
  [arr[fIdx], arr[ni]] = [arr[ni], arr[fIdx]];
  renderSourcesPane();
}

function editSrcFeedPrompt(sIdx, fIdx) {
  const f = SRC_DRAFT?.sections?.[sIdx]?.feeds?.[fIdx];
  if (!f) return;
  const nm = prompt('Название источника:', f.name || '');
  if (nm === null) return;
  const urlsS = prompt('URL или @канал (несколько резервных через запятую):', (f.urls || []).join(', '));
  if (urlsS === null) return;
  const urls = urlsS.split(',').map(x => x.trim()).filter(Boolean);
  if (!urls.length) return;
  f.name = nm.trim() || urls[0];
  f.urls = urls;
  renderSourcesPane();
}

function addSrcFeedNow(sIdx) {
  const name = (document.getElementById('src-add-name')?.value || '').trim();
  const u1 = (document.getElementById('src-add-url')?.value || '').trim();
  const u2 = (document.getElementById('src-add-fb')?.value || '').trim();
  if (!u1) return alert('Укажите URL RSS или @telegram-канал');
  const urls = [u1, ...(u2 ? [u2] : [])];
  SRC_DRAFT.sections[sIdx].feeds.push({ name: name || u1, urls });
  renderSourcesPane();
}

function addSrcExclude(sIdx) {
  const v = (document.getElementById('src-ex-inp')?.value || '').trim();
  if (!v) return;
  if (!SRC_DRAFT.sections[sIdx].exclude) SRC_DRAFT.sections[sIdx].exclude = [];
  if (!SRC_DRAFT.sections[sIdx].exclude.includes(v)) SRC_DRAFT.sections[sIdx].exclude.push(v);
  renderSourcesPane();
}

async function testSrcFeedUrl(url, btn) {
  const u = (url || '').trim();
  if (!u) return alert('Укажите URL или @канал для проверки');
  if (btn) btn.disabled = true;
  try {
    const r = await fetch('/api/digest/sources/test_feed', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ url: u }),
    });
    const d = await r.json().catch(()=>({}));
    if (d.ok) showToast(`${d.kind}: «${d.title}» (${d.count} записей)`);
    else alert('Источник недоступен: ' + (d.error || 'ошибка'));
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function saveSourcesNow(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/api/digest/sources', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(SRC_DRAFT),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка сохранения'); }
    const d = await r.json();
    SRC_DRAFT = d.sources;
    renderSourcesPane();
    showToast('sources.yaml сохранён');
  } finally { btn.disabled = false; }
}

async function runDigestNowFromUi(btn) {
  const slot = document.getElementById('src-run-slot')?.value || 'morning';
  if (!confirm(`Запустить «${slot}» в фоне прямо сейчас?`)) return;
  btn.disabled = true;
  try {
    const r = await fetch('/api/digest/run', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ slot }),
    });
    if (r.ok) showToast(`Запущен ${slot} в фоне — ход работы виден в логах`);
    else showToast('Ошибка запуска');
  } finally { btn.disabled = false; }
}

/* ---------------- ВКЛАДКА «СИСТЕМА И СЕРВЕР B» ---------------- */
let SYS_LOG_UNIT = 'obsidian-bot.service';

async function loadSystemPane() {
  const box = document.getElementById('sys-pane-body');
  if (!box) return;
  box.innerHTML = '<div class="set-card" style="font-size:0.84rem;color:var(--sub);">Опрашиваю Сервер B...</div>';
  const r = await fetch('/api/system/status');
  if (!r.ok) { box.innerHTML = '<div class="set-card" style="color:var(--red);">Не удалось получить состояние Сервера B</div>'; return; }
  const d = await r.json();
  const m = d.metrics || {};
  const c = d.counts || {};
  const vpn = d.vpn || {};

  box.innerHTML = `
    <div class="sys-kpi-grid">
      <div class="sys-kpi"><div class="sys-kpi-l">CPU Температура</div><div class="sys-kpi-v" style="color:${(m.cpu_temp||0)>70?'var(--red)':'var(--text)'};">${m.cpu_temp ?? '—'} °C</div></div>
      <div class="sys-kpi"><div class="sys-kpi-l">ОЗУ (доступно)</div><div class="sys-kpi-v">${m.mem_avail_mb ? (m.mem_avail_mb/1024).toFixed(1) + ' ГБ' : '—'}</div><div style="font-size:0.72rem;color:var(--sub);">из ${(m.mem_total_mb/1024).toFixed(1)} ГБ</div></div>
      <div class="sys-kpi"><div class="sys-kpi-l">Диск свободно</div><div class="sys-kpi-v">${m.disk_free_gb ?? '—'} ГБ</div><div style="font-size:0.72rem;color:var(--sub);">из ${m.disk_total_gb ?? '—'} ГБ</div></div>
      <div class="sys-kpi"><div class="sys-kpi-l">Питание / Аптайм</div><div class="sys-kpi-v">${m.uptime_days ?? '—'} сут</div><div style="font-size:0.72rem;color:var(--sub);">${esc(m.battery || 'от сети')}</div></div>
      <div class="sys-kpi"><div class="sys-kpi-l">Очереди в БД</div><div class="sys-kpi-v">${c.tasks_todo || 0} зад.</div><div style="font-size:0.72rem;color:var(--sub);">стат. ${c.papers_queued||0} · PDF ${c.pdfs_pending||0} · liked ${c.liked_news||0}</div></div>
    </div>

    <div class="set-grid-2">
      <div class="set-card">
        <h3><span>Пользовательские сервисы</span><button type="button" style="padding:3px 9px;font-size:0.76rem;" onclick="loadSystemPane()">Обновить</button></h3>
        <div style="display:flex;flex-direction:column;gap:6px;">
          ${(d.services || []).map(s => `
            <div class="sys-srv-row">
              <span><span class="sys-dot ${s.active?'ok':'bad'}"></span><strong>${esc(s.unit)}</strong> <span style="color:var(--sub);font-size:0.75rem;">(${esc(s.state)})</span></span>
              <button type="button" style="padding:3px 8px;font-size:0.75rem;" onclick="restartSystemService('${esc(s.unit)}', this)">Рестарт</button>
            </div>
          `).join('')}
        </div>
      </div>

      <div>
        <div class="set-card">
          <h3>Throne VPN и быстрые действия</h3>
          <div style="font-size:0.81rem;color:var(--muted);margin-bottom:9px;">
            Текущий профиль ID: <strong>${vpn.current_pid ?? '—'}</strong> · Последний Gemini ID: <strong>${vpn.last_gemini_pid ?? '—'}</strong><br>
            <span style="color:var(--sub);">Чёрный список узлов: ${(vpn.bad_pids || []).length ? esc(vpn.bad_pids.join(', ')) : 'пуст'}</span>
          </div>
          <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:10px;">
            <button type="button" onclick="runVpnAction('default', this)">VPN → Default</button>
            <button type="button" onclick="runVpnAction('gemini', this)">Подобрать для Gemini</button>
            <button type="button" onclick="runVpnAction('clear_bad', this)">Очистить ч/с VPN</button>
          </div>
          <div style="display:flex;gap:6px;flex-wrap:wrap;padding-top:9px;border-top:1px solid var(--border);">
            <button type="button" onclick="syncObsidianNow(this)">Синхр. Obsidian сейчас</button>
            <button type="button" class="btn-red" onclick="logoutPortalSso()">Выйти из сессии (SSO)</button>
          </div>
        </div>

        <div class="set-card">
          <h3>Docker-контейнеры (${(d.containers||[]).length})</h3>
          <div style="display:flex;flex-wrap:wrap;gap:6px;">
            ${(d.containers || []).map(ct => `<span class="badge" title="${esc(ct.status)}"><span class="sys-dot ${ct.up?'ok':'bad'}" style="margin-right:3px;"></span>${esc(ct.name)}</span>`).join('') || '<span style="font-size:0.8rem;color:var(--sub);">Нет данных Docker</span>'}
          </div>
        </div>
      </div>
    </div>

    <div class="set-card">
      <h3>
        <span>Живые логи (<code>journalctl</code>)</span>
        <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap;">
          <select id="sys-log-sel" onchange="SYS_LOG_UNIT=this.value;loadSystemLogs()">
            ${['obsidian-bot.service','plan-web.service','grades-web.service','papers-web.service','culture-web.service','digest-hunter.service','digest-night-cards.service','db-maintenance.service','digest@morning.service','digest@midday.service','digest@evening.service','watchdog.service'].map(u => `<option value="${u}" ${u===SYS_LOG_UNIT?'selected':''}>${u}</option>`).join('')}
          </select>
          <button type="button" onclick="loadSystemLogs()">Обновить логи</button>
        </div>
      </h3>
      <pre class="sys-log-pre" id="sys-log-pre">Загрузка логов...</pre>
    </div>
  `;
  loadSystemLogs();
}

async function loadSystemLogs() {
  const pre = document.getElementById('sys-log-pre');
  if (!pre) return;
  pre.textContent = 'Загрузка...';
  const r = await fetch('/api/system/logs?unit=' + encodeURIComponent(SYS_LOG_UNIT) + '&lines=60');
  if (!r.ok) { pre.textContent = 'Ошибка загрузки логов'; return; }
  const d = await r.json();
  pre.textContent = d.logs || '(пусто)';
  pre.scrollTop = pre.scrollHeight;
}

async function restartSystemService(unit, btn) {
  if (!confirm(`Перезапустить ${unit}?`)) return;
  btn.disabled = true;
  try {
    const r = await fetch('/api/system/restart', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ unit }),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка рестарта'); }
    showToast(`Сервис ${unit} перезапущен`);
    setTimeout(loadSystemPane, unit === 'plan-web.service' ? 2000 : 500);
  } finally { btn.disabled = false; }
}

async function runVpnAction(action, btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/api/system/vpn', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ action }),
    });
    const d = await r.json().catch(()=>({}));
    showToast(d.msg || (d.ok ? 'Готово' : 'Ошибка VPN'));
    loadSystemPane();
  } finally { btn.disabled = false; }
}

async function logoutPortalSso() {
  if (!confirm('Выйти из единой сессии plan / articles / culture на этом устройстве?')) return;
  await fetch('/_auth/logout', { method: 'POST' });
  window.location.reload();
}

/* ---------------- GUI РАСПИСАНИЕ И ПРОЦЕДУРЫ (24H ТАЙМЛАЙН СУТОК) ---------------- */
let DIGEST_DRAFT = null;
let DIGEST_TIMERS = {};
let DIGEST_QUOTA_RESETS = { openrouter_msk: '03:00', google_msk: '11:00' };
let PROC_DAY = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat'][new Date().getDay()] || 'Mon';
let PROC_SELECTED = 'night_cards';
let PROC_SHOW_RESETS = true;
const PROC_PX_PER_HR = 32;
const DIG_DAYS = [['Mon','Пн'],['Tue','Вт'],['Wed','Ср'],['Thu','Чт'],['Fri','Пт'],['Sat','Сб'],['Sun','Вс']];
const DIG_SLOTS = [
  ['morning', 'Утренний дайджест', 'Новости, Хабр, Техника, N+1, ИИ-радар, Дедлайны'],
  ['midday',  'Дневной arXiv', 'arXiv, любимые авторы и цитирования'],
  ['evening', 'Вечерний культурный', 'Кино, Музыка и радар «Жду выхода»'],
];

function openDigestModal() {
  openSettings('digest');
}

async function loadDigestPane() {
  const body = document.getElementById('digest-modal-body');
  if (!body) return;
  body.innerHTML = '<div class="set-card" style="font-size:0.84rem;color:var(--sub);">Загрузка таймеров Сервера B...</div>';
  try {
    const r = await fetch('/api/digest/schedule');
    if (!r.ok) { body.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка HTTP ${r.status}</div>`; return; }
    const d = await r.json();
    DIGEST_DRAFT = JSON.parse(JSON.stringify(d.config));
    DIGEST_DRAFT.deadline_notify_hour = Number(d.deadline_notify_hour ?? 9);
    DIGEST_TIMERS = d.timers || {};
    DIGEST_QUOTA_RESETS = d.quota_resets || { openrouter_msk: '03:00', google_msk: '11:00' };
    renderDigestModal(DIGEST_TIMERS);
  } catch (e) {
    body.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка загрузки расписания: ${esc(e.message)}</div>`;
  }
}

function hmToMin(hm) {
  const m = String(hm || '00:00').match(/^(\d{1,2}):(\d{2})/);
  if (!m) return 0;
  return Math.max(0, Math.min(1439, Number(m[1]) * 60 + Number(m[2])));
}

function minToHm(mins) {
  const v = Math.max(0, Math.min(1439, Math.round(mins)));
  const hh = Math.floor(v / 60);
  const mm = v % 60;
  return `${String(hh).padStart(2,'0')}:${String(mm).padStart(2,'0')}`;
}

function ensureDigestDraftShape(cfg) {
  if (!cfg.hunter) {
    cfg.hunter = { enabled: !!cfg.hunter_enabled, free_elite_only: true, interval_min: 30, window_start: '19:00', window_end: '17:00', all_day: false, pdf_fallback_hour: 6 };
  }
  if (!cfg.routines) {
    cfg.routines = {
      night_cards: { enabled: true, time: '04:00', days: ['Mon','Tue','Wed','Thu','Fri','Sat','Sun'] },
      db_maintenance: { enabled: true, time: '03:30', days: ['Mon','Tue','Wed','Thu','Fri','Sat','Sun'], vacuum_day: 'Sun' },
    };
  }
  if (cfg.deadline_notify_hour === undefined) cfg.deadline_notify_hour = 9;
}

function getProceduresForDay(cfg, dayKey) {
  ensureDigestDraftShape(cfg);
  const r = cfg.routines;
  const h = cfg.hunter;
  const sl = cfg.slots;
  const mDay = sl.morning.days[dayKey] || { on: true, time: '08:30' };
  const dDay = sl.midday.days[dayKey] || { on: false, time: '13:30' };
  const eDay = sl.evening.days[dayKey] || { on: true, time: '19:30' };

  const ncOn = !!r.night_cards.enabled && (r.night_cards.days || []).includes(dayKey) && !cfg.paused;
  const dbOn = !!r.db_maintenance.enabled && (r.db_maintenance.days || []).includes(dayKey);
  const isVacToday = dbOn && r.db_maintenance.vacuum_day === dayKey;

  return [
    {
      id: 'db_maintenance', title: isVacToday ? 'Очистка БД + VACUUM' : 'Очистка БД и кэшей',
      time: r.db_maintenance.time || '03:30', durMin: isVacToday ? 35 : 25, stepMin: 15,
      active: dbOn, heavy: true, color: 'var(--aqua)', icon: SVG.refresh, unit: 'db-maintenance.timer',
      tag: isVacToday ? 'VACUUM' : 'БД',
    },
    {
      id: 'night_cards', title: 'Карточки и Радар «Жду выхода»',
      time: r.night_cards.time || '04:00', durMin: 28, stepMin: 15,
      active: ncOn, heavy: true, color: 'var(--purple)', icon: SVG.sparkles, unit: 'digest-night-cards.timer',
      tag: 'Lite + ИИ',
    },
    {
      id: 'pdf_fallback', title: 'Фоллбэк PDF (платная элита)',
      time: `${String(Number(h.pdf_fallback_hour ?? 6)).padStart(2,'0')}:00`, durMin: 56, stepMin: 60,
      active: !!h.enabled && !cfg.paused, heavy: false, color: 'var(--amber)', icon: SVG.fileCheck, unit: '',
      tag: '$1/д окно',
    },
    {
      id: 'morning', title: 'Утренний дайджест',
      time: mDay.time, durMin: 28, stepMin: 15,
      active: !!sl.morning.enabled && !sl.morning.paused && !!mDay.on, heavy: true, color: 'var(--accent)', icon: SVG.newspaper, unit: 'digest@morning.timer',
      tag: sl.morning.paused ? 'отпуск' : (mDay.on ? 'выпуск' : 'выкл в этот день'),
    },
    {
      id: 'deadlines', title: 'Напоминания о дедлайнах',
      time: `${String(Number(cfg.deadline_notify_hour ?? 9)).padStart(2,'0')}:00`, durMin: 28, stepMin: 60,
      active: true, heavy: false, color: 'var(--red)', icon: SVG.flag, unit: '',
      tag: 'Matrix',
    },
    {
      id: 'midday', title: 'Дневной arXiv',
      time: dDay.time, durMin: 28, stepMin: 15,
      active: !!sl.midday.enabled && !sl.midday.paused && !!dDay.on, heavy: true, color: 'var(--green)', icon: SVG.book, unit: 'digest@midday.timer',
      tag: sl.midday.paused ? 'отпуск' : (dDay.on ? 'arXiv' : 'не в этот день'),
    },
    {
      id: 'evening', title: 'Вечерний культурный',
      time: eDay.time, durMin: 28, stepMin: 15,
      active: !!sl.evening.enabled && !sl.evening.paused && !!eDay.on, heavy: true, color: 'var(--blue)', icon: SVG.film, unit: 'digest@evening.timer',
      tag: sl.evening.paused ? 'отпуск' : (eDay.on ? 'кино/муз' : 'выкл в этот день'),
    },
  ];
}

function layoutProcEvents(procs) {
  const vis = procs.map(p => ({ ...p, startM: hmToMin(p.time), endM: Math.min(1440, hmToMin(p.time) + Math.max(28, p.durMin)) }));
  vis.sort((a, b) => (a.startM - b.startM) || (b.durMin - a.durMin));
  const placed = [];
  const conflicts = [];

  for (let i = 0; i < vis.length; i++) {
    const cur = vis[i];
    const overlapping = placed.filter(o => o.startM < cur.endM && o.endM > cur.startM);
    const usedCols = new Set(overlapping.map(o => o.col));
    let c = 0;
    while (usedCols.has(c)) c++;
    cur.col = c;
    placed.push(cur);

    if (cur.active && cur.heavy) {
      overlapping.forEach(o => {
        if (o.active && o.heavy) {
          conflicts.push(`«${o.title}» (${o.time}) и «${cur.title}» (${cur.time})`);
        }
      });
    }
  }
  placed.forEach(p => {
    const group = placed.filter(o => o.startM < p.endM && o.endM > p.startM);
    p.colsTotal = Math.max(1, ...group.map(o => o.col + 1));
  });
  return { placed, conflicts };
}

function setProcTime(procId, newMins) {
  if (!DIGEST_DRAFT) return;
  ensureDigestDraftShape(DIGEST_DRAFT);
  const clamped = Math.max(0, Math.min(1425, newMins));
  const hm = minToHm(clamped);
  const hr = Math.floor(clamped / 60);
  if (procId === 'morning' || procId === 'midday' || procId === 'evening') {
    DIGEST_DRAFT.slots[procId].days[PROC_DAY].time = hm;
  } else if (procId === 'night_cards' || procId === 'db_maintenance') {
    DIGEST_DRAFT.routines[procId].time = hm;
  } else if (procId === 'pdf_fallback') {
    DIGEST_DRAFT.hunter.pdf_fallback_hour = hr;
  } else if (procId === 'deadlines') {
    DIGEST_DRAFT.deadline_notify_hour = hr;
  }
}

function startProcDrag(ev, procId, stepMin) {
  if (ev.button !== 0) return;
  ev.preventDefault();
  const blockEl = ev.currentTarget;
  const colEl = blockEl.closest('.proc-events-col');
  if (!colEl) return;
  const startY = ev.clientY;
  const origTop = parseFloat(blockEl.style.top) || 0;
  const origMins = Math.round((origTop / PROC_PX_PER_HR) * 60);
  const maxMins = (stepMin >= 60) ? 23 * 60 : (23 * 60 + 45);
  let moved = false;
  let lastSnapped = origMins;

  const onMove = (e) => {
    const dy = e.clientY - startY;
    if (!moved && Math.abs(dy) >= 4) {
      moved = true;
      blockEl.classList.add('dragging');
    }
    if (!moved) return;
    const rawMins = origMins + (dy / PROC_PX_PER_HR) * 60;
    const snapped = Math.max(0, Math.min(maxMins, Math.round(rawMins / stepMin) * stepMin));
    lastSnapped = snapped;
    blockEl.style.top = ((snapped / 60) * PROC_PX_PER_HR).toFixed(1) + 'px';
    const tEl = blockEl.querySelector('.proc-ev-time');
    if (tEl) tEl.textContent = minToHm(snapped);
  };

  const onUp = () => {
    window.removeEventListener('pointermove', onMove);
    window.removeEventListener('pointerup', onUp);
    blockEl.classList.remove('dragging');
    PROC_SELECTED = procId;
    if (moved) {
      setProcTime(procId, lastSnapped);
      showToast(`Новое время: ${minToHm(lastSnapped)} (нажмите «Сохранить», чтобы применить таймеры)`);
    }
    renderDigestModal(DIGEST_TIMERS);
  };

  window.addEventListener('pointermove', onMove);
  window.addEventListener('pointerup', onUp);
}

function startHunterEdgeDrag(ev, edge) {
  if (ev.button !== 0 || !DIGEST_DRAFT?.hunter) return;
  ev.preventDefault();
  ev.stopPropagation();
  const colEl = ev.currentTarget.closest('.proc-hunter-col');
  if (!colEl) return;
  const rect = colEl.getBoundingClientRect();
  let lastHr = null;

  const onMove = (e) => {
    const relY = Math.max(0, Math.min(rect.height - 1, e.clientY - rect.top));
    const hr = Math.max(0, Math.min(23, Math.floor(relY / PROC_PX_PER_HR)));
    if (hr === lastHr) return;
    lastHr = hr;
    DIGEST_DRAFT.hunter.all_day = false;
    if (edge === 'start') {
      DIGEST_DRAFT.hunter.window_start = `${String(hr).padStart(2,'0')}:00`;
    } else {
      DIGEST_DRAFT.hunter.window_end = `${String(hr).padStart(2,'0')}:00`;
    }
    PROC_SELECTED = 'hunter';
    renderDigestModal(DIGEST_TIMERS);
  };
  const onUp = () => {
    window.removeEventListener('pointermove', onMove);
    window.removeEventListener('pointerup', onUp);
    if (lastHr !== null) showToast(`Окно охотника: ${DIGEST_DRAFT.hunter.window_start} – ${DIGEST_DRAFT.hunter.window_end}`);
  };
  window.addEventListener('pointermove', onMove);
  window.addEventListener('pointerup', onUp);
}

function renderProcInspectorHtml(cfg, timers) {
  const tInfo = (u) => {
    const st = timers[u];
    if (!st || !st.active) return 'выключен';
    return st.next ? ('след.: ' + st.next.replace(/\s+[A-Z]{2,5}$/, '')) : 'активен';
  };

  if (PROC_SELECTED === 'morning' || PROC_SELECTED === 'midday' || PROC_SELECTED === 'evening') {
    const meta = DIG_SLOTS.find(x => x[0] === PROC_SELECTED) || DIG_SLOTS[0];
    const [sk, title, sub] = meta;
    const sl = cfg.slots[sk];
    const isP = !!sl.paused;
    const firstOn = DIG_DAYS.map(([dk]) => sl.days[dk]).find(x => x.on)?.time || sl.days.Mon.time;
    return `<div class="ds-slot-card ${isP ? 'is-paused' : ''}" style="margin-bottom:0;">
      <div class="ds-slot-head">
        <div>
          <label style="display:inline-flex;align-items:center;gap:7px;font-weight:650;font-size:0.92rem;color:var(--text);cursor:pointer;margin:0;">
            <input type="checkbox" ${sl.enabled ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.slots['${sk}'].enabled=this.checked;renderDigestModal(DIGEST_TIMERS)">
            <span>${esc(title)}</span>
          </label>
          <div style="font-size:0.75rem;color:var(--sub);margin-top:2px;">${esc(sub)} · <span style="color:var(--muted);">${esc(tInfo('digest@' + sk + '.timer'))}</span></div>
        </div>
        <div style="display:flex;gap:6px;flex-wrap:wrap;">
          <button type="button" style="padding:3px 9px;font-size:0.76rem;" onclick="runProcedureNow('${sk}', this)">${SVG.play} Сейчас</button>
          <button type="button" class="${isP ? 'btn-active' : 'btn-red'}" style="padding:3px 9px;font-size:0.76rem;" onclick="toggleSlotPauseNow('${sk}', ${isP ? 'false' : 'true'}, this)">
            ${isP ? (SVG.play + ' Возобновить') : (SVG.pause + ' Отпуск')}
          </button>
        </div>
      </div>
      <div style="display:flex;gap:6px;align-items:center;margin-bottom:8px;flex-wrap:wrap;">
        <span style="font-size:0.76rem;color:var(--sub);">Одинаковое время всем дням:</span>
        <input type="time" id="ds-all-tm-${sk}" value="${esc(firstOn)}" style="padding:3px 6px;font-size:0.79rem;width:112px;" ${isP ? 'disabled' : ''}>
        <button type="button" style="padding:3px 8px;font-size:0.75rem;" onclick="applyTimeToAllSlotDays('${sk}')" ${isP ? 'disabled' : ''}>Применить</button>
      </div>
      <div class="ds-days-grid" style="${(sl.enabled && !isP) ? '' : 'opacity:0.42;pointer-events:none;'}">
        ${DIG_DAYS.map(([dk, dlbl]) => {
          const dc = sl.days[dk];
          return `<div class="ds-day-box ${dc.on ? '' : 'off'}" style="${dk===PROC_DAY?'border-color:var(--accent);':''}">
            <label><input type="checkbox" ${dc.on ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.slots['${sk}'].days['${dk}'].on=this.checked;renderDigestModal(DIGEST_TIMERS)"> ${dlbl}</label>
            <input type="time" value="${esc(dc.time)}" onchange="DIGEST_DRAFT.slots['${sk}'].days['${dk}'].time=this.value;renderDigestModal(DIGEST_TIMERS)">
          </div>`;
        }).join('')}
      </div>
    </div>`;
  }

  if (PROC_SELECTED === 'hunter') {
    const h = cfg.hunter;
    return `<div class="ds-slot-card" style="margin-bottom:0;">
      <div class="ds-slot-head">
        <div>
          <label style="display:inline-flex;align-items:center;gap:7px;font-weight:650;font-size:0.92rem;color:var(--text);cursor:pointer;margin:0;">
            <input type="checkbox" ${h.enabled ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.hunter.enabled=this.checked;DIGEST_DRAFT.hunter_enabled=this.checked;renderDigestModal(DIGEST_TIMERS)">
            <span>Охотник за флагманами (<code>digest-hunter.timer</code>)</span>
          </label>
          <div style="font-size:0.75rem;color:var(--sub);margin-top:2px;">Таймер: <span style="color:var(--muted);">${esc(tInfo('digest-hunter.timer'))}</span></div>
        </div>
        <button type="button" style="padding:3px 9px;font-size:0.76rem;" onclick="runProcedureNow('hunt', this)">${SVG.play} Сейчас</button>
      </div>
      <div style="${h.enabled ? '' : 'opacity:0.45;pointer-events:none;'}">
        <div style="display:flex;flex-direction:column;gap:7px;margin:6px 0 9px;font-size:0.81rem;">
          <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;">
            <input type="checkbox" ${h.free_elite_only !== false ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.hunter.free_elite_only=this.checked">
            <span>Только бесплатная элита (не тратить <code>$1/д</code> в охотнике)</span>
          </label>
          <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;">
            <input type="checkbox" ${h.all_day ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.hunter.all_day=this.checked;renderDigestModal(DIGEST_TIMERS)">
            <span>Круглосуточно (24/7)</span>
          </label>
        </div>
        <div class="ds-hunter-grid">
          <div class="field" style="margin-bottom:0;">
            <label>Частота</label>
            <select onchange="DIGEST_DRAFT.hunter.interval_min=Number(this.value||30);renderDigestModal(DIGEST_TIMERS)">
              <option value="10" ${Number(h.interval_min)===10?'selected':''}>Каждые 10 мин</option>
              <option value="15" ${Number(h.interval_min)===15?'selected':''}>Каждые 15 мин</option>
              <option value="20" ${Number(h.interval_min)===20?'selected':''}>Каждые 20 мин</option>
              <option value="30" ${Number(h.interval_min)===30?'selected':''}>Каждые 30 мин</option>
              <option value="60" ${Number(h.interval_min)===60?'selected':''}>Каждый час</option>
            </select>
          </div>
          <div class="field" style="margin-bottom:0;${h.all_day?'opacity:0.45;pointer-events:none;':''}">
            <label>Окно: С (МСК)</label>
            <input type="time" value="${esc(h.window_start || '19:00')}" onchange="DIGEST_DRAFT.hunter.window_start=this.value;renderDigestModal(DIGEST_TIMERS)">
          </div>
          <div class="field" style="margin-bottom:0;${h.all_day?'opacity:0.45;pointer-events:none;':''}">
            <label>Окно: До (включ. час)</label>
            <input type="time" value="${esc(h.window_end || '17:00')}" onchange="DIGEST_DRAFT.hunter.window_end=this.value;renderDigestModal(DIGEST_TIMERS)">
          </div>
        </div>
      </div>
    </div>`;
  }

  if (PROC_SELECTED === 'night_cards') {
    const r = cfg.routines.night_cards;
    return `<div class="ds-slot-card" style="margin-bottom:0;">
      <div class="ds-slot-head">
        <div>
          <label style="display:inline-flex;align-items:center;gap:7px;font-weight:650;font-size:0.92rem;color:var(--text);cursor:pointer;margin:0;">
            <input type="checkbox" ${r.enabled ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.routines.night_cards.enabled=this.checked;DIGEST_DRAFT.hunter.dedicated_04=this.checked;renderDigestModal(DIGEST_TIMERS)">
            <span>Карточки и Радар «Жду выхода»</span>
          </label>
          <div style="font-size:0.75rem;color:var(--sub);margin-top:2px;"><code>digest-night-cards.timer</code> · <span style="color:var(--muted);">${esc(tInfo('digest-night-cards.timer'))}</span></div>
        </div>
        <button type="button" style="padding:3px 9px;font-size:0.76rem;" onclick="runProcedureNow('night-cards', this)">${SVG.play} Сейчас</button>
      </div>
      <div style="font-size:0.78rem;color:var(--sub);margin-bottom:9px;">
        Скрининг ожидаемых релизов (Lite), проверка кандидатов сильной моделью и обогащение новых карточек кино/музыки/статей.
      </div>
      <div class="field"><label>Время запуска (МСК)</label><input type="time" value="${esc(r.time || '04:00')}" onchange="DIGEST_DRAFT.routines.night_cards.time=this.value;renderDigestModal(DIGEST_TIMERS)"></div>
      <div class="field" style="margin-bottom:0;">
        <label>Дни недели</label>
        <div class="rec-days">
          ${DIG_DAYS.map(([dk, dlbl]) => {
            const on = (r.days || []).includes(dk);
            return `<button type="button" class="rec-day-btn ${on?'active':''}" onclick="toggleRoutineDay('night_cards','${dk}')">${dlbl}</button>`;
          }).join('')}
        </div>
      </div>
    </div>`;
  }

  if (PROC_SELECTED === 'db_maintenance') {
    const r = cfg.routines.db_maintenance;
    return `<div class="ds-slot-card" style="margin-bottom:0;">
      <div class="ds-slot-head">
        <div>
          <label style="display:inline-flex;align-items:center;gap:7px;font-weight:650;font-size:0.92rem;color:var(--text);cursor:pointer;margin:0;">
            <input type="checkbox" ${r.enabled ? 'checked' : ''} style="width:auto;" onchange="DIGEST_DRAFT.routines.db_maintenance.enabled=this.checked;renderDigestModal(DIGEST_TIMERS)">
            <span>Очистка БД и кэшей</span>
          </label>
          <div style="font-size:0.75rem;color:var(--sub);margin-top:2px;"><code>db-maintenance.timer</code> · <span style="color:var(--muted);">${esc(tInfo('db-maintenance.timer'))}</span></div>
        </div>
        <button type="button" style="padding:3px 9px;font-size:0.76rem;" onclick="runProcedureNow('maintenance', this)">${SVG.play} Сейчас</button>
      </div>
      <div style="font-size:0.78rem;color:var(--sub);margin-bottom:9px;">
        Чистит устаревший <code>pool</code>, скрытые карточки за окном поиска (с защитой от дублей), <code>batch_cache</code>, логи радара, <code>WAL checkpoint</code> и еженедельный <code>VACUUM</code>.
      </div>
      <div class="field-row">
        <div class="field"><label>Время запуска (МСК)</label><input type="time" value="${esc(r.time || '03:30')}" onchange="DIGEST_DRAFT.routines.db_maintenance.time=this.value;renderDigestModal(DIGEST_TIMERS)"></div>
        <div class="field"><label>День еженедельного VACUUM</label>
          <select onchange="DIGEST_DRAFT.routines.db_maintenance.vacuum_day=this.value;renderDigestModal(DIGEST_TIMERS)">
            ${DIG_DAYS.map(([dk, dlbl]) => `<option value="${dk}" ${r.vacuum_day===dk?'selected':''}>${dlbl}</option>`).join('')}
          </select>
        </div>
      </div>
      <div class="field" style="margin-bottom:0;">
        <label>Дни недели</label>
        <div class="rec-days">
          ${DIG_DAYS.map(([dk, dlbl]) => {
            const on = (r.days || []).includes(dk);
            return `<button type="button" class="rec-day-btn ${on?'active':''}" onclick="toggleRoutineDay('db_maintenance','${dk}')">${dlbl}</button>`;
          }).join('')}
        </div>
      </div>
    </div>`;
  }

  if (PROC_SELECTED === 'pdf_fallback') {
    const h = cfg.hunter;
    const hrsOpts = Array.from({ length: 24 }, (_, hr) => `<option value="${hr}" ${Number(h.pdf_fallback_hour ?? 6) === hr ? 'selected' : ''}>${String(hr).padStart(2,'0')}:00 – ${String(hr).padStart(2,'0')}:59 МСК</option>`).join('');
    return `<div class="ds-slot-card" style="margin-bottom:0;">
      <div class="ds-slot-head"><strong>Час фоллбэка PDF на платную элиту</strong></div>
      <div style="font-size:0.79rem;color:var(--sub);margin-bottom:10px;">
        В течение выбранного часа, если бесплатные флагманы перегружены 503/429, охотник разрешает разобрать ожидающие PDF через платную элиту (<code>$1/д</code>).
      </div>
      <div class="field" style="margin-bottom:0;"><label>Окно фоллбэка</label>
        <select onchange="DIGEST_DRAFT.hunter.pdf_fallback_hour=Number(this.value);renderDigestModal(DIGEST_TIMERS)">${hrsOpts}</select>
      </div>
    </div>`;
  }

  const hrsDl = Array.from({ length: 24 }, (_, hr) => `<option value="${hr}" ${Number(cfg.deadline_notify_hour ?? 9) === hr ? 'selected' : ''}>${String(hr).padStart(2,'0')}:00 МСК</option>`).join('');
  return `<div class="ds-slot-card" style="margin-bottom:0;">
    <div class="ds-slot-head">
      <strong>Напоминания о жёстких дедлайнах (Matrix)</strong>
      <button type="button" style="padding:3px 9px;font-size:0.76rem;" onclick="testDeadlineAlert()">Проверить</button>
    </div>
    <div style="font-size:0.79rem;color:var(--sub);margin-bottom:10px;">
      Каждый день после этого часа <code>plan-web.service</code> присылает в Matrix сводку по дедлайнам в окне предупреждения.
    </div>
    <div class="field" style="margin-bottom:0;"><label>Час напоминания (МСК)</label>
      <select onchange="DIGEST_DRAFT.deadline_notify_hour=Number(this.value);renderDigestModal(DIGEST_TIMERS)">${hrsDl}</select>
    </div>
  </div>`;
}

function toggleRoutineDay(rKey, dk) {
  const arr = DIGEST_DRAFT?.routines?.[rKey]?.days;
  if (!Array.isArray(arr)) return;
  const idx = arr.indexOf(dk);
  if (idx >= 0) arr.splice(idx, 1);
  else arr.push(dk);
  renderDigestModal(DIGEST_TIMERS);
}

async function runProcedureNow(slot, btn) {
  if (slot !== 'maintenance' && !confirm(`Запустить процедуру «${slot}» прямо сейчас?`)) return;
  if (btn) btn.disabled = true;
  try {
    const r = await fetch('/api/digest/run', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ slot }),
    });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) return showToast(d.detail || 'Ошибка запуска');
    showToast(d.summary ? `Очистка выполнена: ${d.summary}` : `Процедура «${slot}» запущена в фоне`);
  } finally {
    if (btn) btn.disabled = false;
  }
}

function renderDigestModal(timers) {
  const cfg = DIGEST_DRAFT;
  if (!cfg) return;
  ensureDigestDraftShape(cfg);
  DIGEST_TIMERS = timers || DIGEST_TIMERS;
  window._LAST_DIG_TIMERS = DIGEST_TIMERS;

  const pausedList = DIG_SLOTS.filter(([sk]) => !!cfg.slots[sk]?.paused);
  const allPaused = pausedList.length === DIG_SLOTS.length;
  const somePaused = pausedList.length > 0 && !allPaused;

  const procs = getProceduresForDay(cfg, PROC_DAY);
  const { placed, conflicts } = layoutProcEvents(procs);
  const totalH = 24 * PROC_PX_PER_HR;

  // Отрисовка вертикальной полосы охотника (с поддержкой перехода через полночь!)
  const h = cfg.hunter;
  const hOn = !!h.enabled && !allPaused;
  const sh = Number(String(h.window_start || '19:00').slice(0, 2));
  const eh = Number(String(h.window_end || '17:00').slice(0, 2));
  let hunterSegsHtml = '';
  if (h.all_day) {
    hunterSegsHtml = `<div class="proc-hunter-seg ${PROC_SELECTED==='hunter'?'selected':''} ${hOn?'':'is-off'}" style="top:1px;height:${totalH - 2}px;" onclick="PROC_SELECTED='hunter';renderDigestModal(DIGEST_TIMERS)">
      <div class="proc-hunter-lbl">24/7<br>${h.interval_min}м</div>
    </div>`;
  } else if (sh <= eh) {
    const topPx = sh * PROC_PX_PER_HR;
    const hPx = Math.max(PROC_PX_PER_HR, (eh - sh + 1) * PROC_PX_PER_HR);
    hunterSegsHtml = `<div class="proc-hunter-seg ${PROC_SELECTED==='hunter'?'selected':''} ${hOn?'':'is-off'}" style="top:${topPx}px;height:${hPx}px;" onclick="PROC_SELECTED='hunter';renderDigestModal(DIGEST_TIMERS)">
      <div class="proc-h-handle top" title="Потяните, чтобы сменить начало окна" onpointerdown="startHunterEdgeDrag(event,'start')"></div>
      <div class="proc-hunter-lbl">${String(sh).padStart(2,'0')}–${String(eh).padStart(2,'0')}<br>${h.interval_min}м</div>
      <div class="proc-h-handle bot" title="Потяните, чтобы сменить конец окна" onpointerdown="startHunterEdgeDrag(event,'end')"></div>
    </div>`;
  } else {
    const top1 = 0, h1 = (eh + 1) * PROC_PX_PER_HR;
    const top2 = sh * PROC_PX_PER_HR, h2 = (24 - sh) * PROC_PX_PER_HR;
    hunterSegsHtml = `
      <div class="proc-hunter-seg ${PROC_SELECTED==='hunter'?'selected':''} ${hOn?'':'is-off'}" style="top:${top1}px;height:${h1}px;border-top-left-radius:0;border-top-right-radius:0;" onclick="PROC_SELECTED='hunter';renderDigestModal(DIGEST_TIMERS)">
        <div class="proc-hunter-lbl">до ${String(eh).padStart(2,'0')}:59<br>${h.interval_min}м</div>
        <div class="proc-h-handle bot" title="Потяните, чтобы сменить конец окна" onpointerdown="startHunterEdgeDrag(event,'end')"></div>
      </div>
      <div class="proc-hunter-seg ${PROC_SELECTED==='hunter'?'selected':''} ${hOn?'':'is-off'}" style="top:${top2}px;height:${h2}px;border-bottom-left-radius:0;border-bottom-right-radius:0;" onclick="PROC_SELECTED='hunter';renderDigestModal(DIGEST_TIMERS)">
        <div class="proc-h-handle top" title="Потяните, чтобы сменить начало окна" onpointerdown="startHunterEdgeDrag(event,'start')"></div>
        <div class="proc-hunter-lbl">с ${String(sh).padStart(2,'0')}:00<br>${h.interval_min}м</div>
      </div>`;
  }

  let gridLinesHtml = '';
  let hourLblsHtml = '';
  for (let hr = 0; hr < 24; hr++) {
    const y = hr * PROC_PX_PER_HR;
    hourLblsHtml += `<div class="proc-hr-lbl" style="top:${y + 6}px;">${String(hr).padStart(2,'0')}:00</div>`;
    if (hr > 0) gridLinesHtml += `<div class="proc-h-line" style="top:${y}px;"></div>`;
    gridLinesHtml += `<div class="proc-h-half" style="top:${y + PROC_PX_PER_HR / 2}px;"></div>`;
  }

  // Ориентиры сброса квот (OpenRouter 03:00 МСК, Google AI Studio 10:00/11:00 МСК)
  let refsHtml = '';
  if (PROC_SHOW_RESETS) {
    const orY = (hmToMin(DIGEST_QUOTA_RESETS.openrouter_msk || '03:00') / 60) * PROC_PX_PER_HR;
    const ggY = (hmToMin(DIGEST_QUOTA_RESETS.google_msk || '11:00') / 60) * PROC_PX_PER_HR;
    refsHtml += `<div class="proc-ref-line" style="top:${orY}px;"><span class="proc-ref-lbl">Сброс OpenRouter $1/д (${esc(DIGEST_QUOTA_RESETS.openrouter_msk || '03:00')})</span></div>`;
    refsHtml += `<div class="proc-ref-line" style="top:${ggY}px;border-top-color:var(--blue);"><span class="proc-ref-lbl" style="color:var(--blue);">Сброс квот Google AI (${esc(DIGEST_QUOTA_RESETS.google_msk || '11:00')})</span></div>`;
  }

  // Линия текущего времени МСК
  let nowMin = 0;
  try {
    const parts = new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Moscow', hour: '2-digit', minute: '2-digit', hour12: false }).formatToParts(new Date());
    nowMin = Number(parts.find(x => x.type === 'hour')?.value || 0) * 60 + Number(parts.find(x => x.type === 'minute')?.value || 0);
  } catch {}
  const nowY = (nowMin / 60) * PROC_PX_PER_HR;

  const eventsHtml = placed.map(p => {
    const topPx = (p.startM / 60) * PROC_PX_PER_HR;
    const hPx = Math.max(22, (p.durMin / 60) * PROC_PX_PER_HR);
    const wPct = (100 / p.colsTotal);
    const lPct = p.col * wPct;
    return `<div class="proc-ev ${PROC_SELECTED===p.id?'selected':''} ${p.active?'':'is-off'}"
      style="--pc:${p.color};top:${topPx.toFixed(1)}px;height:${hPx.toFixed(1)}px;left:calc(${lPct.toFixed(2)}% + 4px);width:calc(${wPct.toFixed(2)}% - 8px);"
      title="Перетащите по вертикали для переноса времени · клик — настройки"
      onpointerdown="startProcDrag(event, '${p.id}', ${p.stepMin})">
      ${p.icon}
      <span class="proc-ev-time">${esc(p.time)}</span>
      <span class="proc-ev-title">${esc(p.title)}</span>
      <span class="proc-ev-tag">${esc(p.tag)}</span>
    </div>`;
  }).join('');

  const allListItems = [
    { id: 'hunter', title: 'Охотник за флагманами', color: 'var(--blue)', icon: SVG.sparkles,
      time: h.all_day ? '24/7' : `${h.window_start}–${h.window_end}`, active: hOn, unit: 'digest-hunter.timer' },
    ...procs,
  ];

  const listHtml = allListItems.map(it => {
    const tSt = it.unit ? DIGEST_TIMERS[it.unit] : null;
    const stTxt = tSt ? (tSt.active ? 'активен' : 'выкл') : (it.active ? 'активен' : 'выкл');
    return `<div class="proc-list-item ${PROC_SELECTED===it.id?'selected':''} ${it.active?'':'is-off'}" style="--pc:${it.color}" onclick="PROC_SELECTED='${it.id}';renderDigestModal(DIGEST_TIMERS)">
      <span style="display:inline-flex;align-items:center;gap:7px;min-width:0;">${it.icon}<strong style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(it.title)}</strong></span>
      <span style="display:inline-flex;align-items:center;gap:7px;flex-shrink:0;font-variant-numeric:tabular-nums;">
        <span style="font-weight:650;">${esc(it.time)}</span>
        <span class="badge" style="font-size:0.69rem;${it.active?'color:var(--green);border-color:var(--green);':''}">${stTxt}</span>
      </span>
    </div>`;
  }).join('');

  const hdrTitle = allPaused
    ? 'Все выпуски дайджеста приостановлены'
    : (somePaused ? `Частичный отпуск (${pausedList.map(([,t]) => t).join(', ')})` : 'Процедуры и выпуски работают по расписанию');
  const wdInfo = DIGEST_TIMERS['watchdog.timer']?.active ? 'watchdog.timer активен (каждые 5 мин)' : 'watchdog.timer не активен';

  document.getElementById('digest-modal-body').innerHTML = `
    <div class="ds-banner ${(allPaused || somePaused) ? 'paused' : ''}">
      <div>
        <div style="font-weight:650;font-size:0.9rem;color:${(allPaused || somePaused) ? 'var(--amber)' : 'var(--green)'};"><span class="sys-dot ${(allPaused || somePaused) ? '' : 'ok'}" style="${(allPaused || somePaused) ? 'background:var(--amber);' : ''}"></span>${esc(hdrTitle)}</div>
        <div style="font-size:0.75rem;color:var(--sub);margin-top:2px;">Перетаскивай блоки по вертикальной шкале суток (шаг 15 мин) или кликай для настройки · ${esc(wdInfo)}</div>
      </div>
      <div style="display:flex;gap:6px;flex-wrap:wrap;">
        ${(allPaused || somePaused) ? `<button class="btn-active" onclick="toggleDigestPauseNow(false, this)">${SVG.play} Возобновить все</button>` : ''}
        ${!allPaused ? `<button class="btn-red" onclick="toggleDigestPauseNow(true, this)">${SVG.pause} Отпуск на все</button>` : ''}
        <button class="btn-active" id="ds-save-btn" onclick="saveDigestScheduleNow(this)">Сохранить и применить таймеры</button>
      </div>
    </div>

    ${conflicts.length ? `<div class="proc-warn-strip">${SVG.flag} <span>Пересечение тяжёлых процедур в выбранный день: ${esc(conflicts.join('; '))}</span></div>` : ''}

    <div class="proc-layout">
      <div class="proc-cal-wrap">
        <div class="proc-cal-head">
          <div class="h-tabs">
            ${DIG_DAYS.map(([dk, dlbl]) => `<button type="button" class="h-tab ${PROC_DAY===dk?'active':''}" onclick="PROC_DAY='${dk}';renderDigestModal(DIGEST_TIMERS)">${dlbl}</button>`).join('')}
          </div>
          <label style="display:inline-flex;align-items:center;gap:5px;font-size:0.75rem;color:var(--sub);cursor:pointer;">
            <input type="checkbox" ${PROC_SHOW_RESETS?'checked':''} style="width:auto;" onchange="PROC_SHOW_RESETS=this.checked;renderDigestModal(DIGEST_TIMERS)"> Сбросы квот
          </label>
        </div>

        <div class="proc-hdr-row">
          <div style="text-align:right;padding-right:5px;">МСК</div>
          <div style="text-align:center;">Охотник</div>
          <div style="padding-left:6px;">Запланированные процедуры (${esc(DIG_DAYS.find(x=>x[0]===PROC_DAY)?.[1] || PROC_DAY)})</div>
        </div>

        <div class="proc-grid" style="height:${totalH}px;">
          <div class="proc-hours-col" style="height:${totalH}px;">${hourLblsHtml}</div>
          <div class="proc-hunter-col" style="height:${totalH}px;">${gridLinesHtml}${hunterSegsHtml}</div>
          <div class="proc-events-col" style="height:${totalH}px;">
            ${gridLinesHtml}
            ${refsHtml}
            <div class="proc-now-line" style="top:${nowY.toFixed(1)}px;"><span class="proc-now-dot"></span></div>
            ${eventsHtml}
          </div>
        </div>
      </div>

      <div>
        <div class="set-card" style="padding:12px 14px;">
          <h3 style="margin-bottom:8px;">Инспектор процедуры</h3>
          ${renderProcInspectorHtml(cfg, DIGEST_TIMERS)}
        </div>
        <div class="set-card" style="padding:12px 14px;">
          <h3 style="margin-bottom:8px;">Все процедуры Сервера B</h3>
          ${listHtml}
        </div>
      </div>
    </div>
  `;
}

function applyTimeToAllSlotDays(sk) {
  const tm = document.getElementById('ds-all-tm-' + sk)?.value;
  if (!tm || !DIGEST_DRAFT?.slots?.[sk]) return;
  DIG_DAYS.forEach(([dk]) => { DIGEST_DRAFT.slots[sk].days[dk].time = tm; });
  renderDigestModal(DIGEST_TIMERS);
}

async function toggleSlotPauseNow(slotKey, wantPaused, btn) {
  btn.disabled = true;
  const lbls = { morning: 'Утренний выпуск', midday: 'Дневной arXiv', evening: 'Вечерний культурный' };
  try {
    const r = await fetch('/api/digest/pause', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ slot: slotKey, paused: !!wantPaused }),
    });
    const d = await r.json();
    DIGEST_DRAFT = JSON.parse(JSON.stringify(d.config));
    DIGEST_DRAFT.deadline_notify_hour = Number(d.deadline_notify_hour ?? DIGEST_DRAFT.deadline_notify_hour ?? 9);
    renderDigestModal(d.timers || {});
    showToast(wantPaused ? `${lbls[slotKey]} отправлен в отпуск` : `${lbls[slotKey]} возобновлён`);
    await loadHome(true);
  } finally { btn.disabled = false; }
}

async function toggleDigestPauseNow(wantPaused, btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/api/digest/pause', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ paused: !!wantPaused }),
    });
    const d = await r.json();
    DIGEST_DRAFT = JSON.parse(JSON.stringify(d.config));
    DIGEST_DRAFT.deadline_notify_hour = Number(d.deadline_notify_hour ?? DIGEST_DRAFT.deadline_notify_hour ?? 9);
    renderDigestModal(d.timers || {});
    showToast(wantPaused ? 'Все выпуски приостановлены' : 'Все выпуски возобновлены');
    await loadHome(true);
  } finally { btn.disabled = false; }
}

async function saveDigestScheduleNow(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/api/digest/schedule', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(DIGEST_DRAFT),
    });
    const d = await r.json();
    DIGEST_DRAFT = JSON.parse(JSON.stringify(d.config));
    DIGEST_DRAFT.deadline_notify_hour = Number(d.deadline_notify_hour ?? 9);
    renderDigestModal(d.timers || {});
    if (d.errors && d.errors.length) {
      alert('Сохранено с предупреждениями:\n' + d.errors.join('\n'));
    } else {
      showToast('Расписание процедур и systemd-таймеры обновлены');
    }
    await loadHome(true);
  } finally { btn.disabled = false; }
}

function renderMiniMd(md) {
  let s = esc(md || '');
  s = s.replace(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/g, '<a href="$2" target="_blank" style="color:var(--accent);">$1</a>');
  s = s.replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
  s = s.replace(/\*([^*\n]+)\*/g, '<em>$1</em>');
  s = s.replace(/`([^`\n]+)`/g, '<code style="background:var(--card);padding:0 4px;border-radius:3px;">$1</code>');
  s = s.replace(/^###\s+(.+)$/gm, '<div style="font-weight:650;margin:4px 0;color:var(--accent);">$1</div>');
  return s.replace(/\n/g, '<br>');
}

function renderHomeFresh() {
  const box = document.getElementById('home-fresh-box');
  const fr = HOME_DATA?.fresh;
  if (!box || !fr) return;
  const _stFr = (box.dataset.frTab === HOME_FRESH_TAB) ? box.scrollTop : 0;
  box.dataset.frTab = HOME_FRESH_TAB;
  const _restoreFr = () => { box.scrollTop = _stFr; };
  const today = fmtDateYmd(new Date());

  if (HOME_FRESH_TAB === 'papers') {
    const list = fr.papers || [];
    box.innerHTML = list.map(p => `
      <div class="h-row">
        <a class="h-row-title" href="${esc(p.link || 'https://articles.example.com')}" target="_blank">${esc(p.title)}</a>
        <div class="h-row-sub">
          ${p.created_at === today ? '<span style="color:var(--accent);font-weight:600;">сегодня</span>' : `<span>${esc(p.created_at || p.pub_date || '')}</span>`}
          <span>${esc((p.authors || '').slice(0, 42))}</span>
          ${p.deep_dive_state === 'ready' ? '<span style="color:var(--green);">PDF готов</span>' : ''}
        </div>
      </div>
    `).join('') + `<div style="text-align:right;margin-top:2px;"><a class="h-link" href="https://articles.example.com">Все статьи →</a></div>`;
    _restoreFr();
    return;
  }

  if (HOME_FRESH_TAB === 'culture') {
    const hits = (fr.radar_hits || []).map(r => `
      <div class="h-row" style="border-left:3px solid var(--green);">
        <div class="h-row-title">${r.event_type === 'released_online' ? 'Вышло в сети: ' : 'Новость: '}${esc(r.title)}</div>
        <div class="h-row-sub"><span>${esc(r.check_date)}</span><span>${esc(r.creator || '')}</span></div>
      </div>
    `).join('');
    const list = (fr.culture || []).map(c => `
      <div class="h-row">
        <a class="h-row-title" href="https://culture.example.com" target="_blank">${esc(c.title)}</a>
        <div class="h-row-sub">
          <span>${c.media_type === 'music' ? 'Музыка' : 'Кино'}</span>
          ${c.creator ? `<span>${esc(c.creator)}</span>` : ''}
          ${c.kp_rating ? `<span>КП ${esc(c.kp_rating)}</span>` : ''}
          ${c.created_at === today ? '<span style="color:var(--accent);font-weight:600;">сегодня</span>' : `<span>${esc(c.created_at || '')}</span>`}
        </div>
      </div>
    `).join('');
    box.innerHTML = (hits + list) + `<div style="text-align:right;margin-top:2px;"><a class="h-link" href="https://culture.example.com">Вся культура →</a></div>`;
    _restoreFr();
    return;
  }

  // Вкладка «ИИ-модели» — только новинки и изменения за последние дни
  const kindMeta = {
    new:   { lbl: 'новая', cls: 'ai-chg-new' },
    local: { lbl: 'локальная', cls: 'ai-chg-local' },
    gone:  { lbl: 'убрана', cls: 'ai-chg-gone' },
    warn:  { lbl: 'изменение', cls: 'ai-chg-warn' },
  };
  const mods = fr.ai_models || [];
  if (!mods.length) {
    box.innerHTML = '<div style="font-size:0.84rem;color:var(--sub);padding:10px 4px;">За последние 7 дней новых моделей и изменений в каталогах не было.</div>';
    return;
  }
  box.innerHTML = mods.map(m => {
    const km = kindMeta[m.kind] || kindMeta.new;
    const titleEl = m.url
      ? `<a class="h-row-title" href="${esc(m.url)}" target="_blank">${esc(m.name)}</a>`
      : `<span class="h-row-title">${esc(m.name)}</span>`;
    return `<div class="h-row">
      <div class="h-row-top">
        ${titleEl}
        <span class="ai-chg-badge ${km.cls}">${km.lbl}</span>
      </div>
      <div class="h-row-sub">
        <span>${esc(m.platform)}</span>
        ${m.is_free && m.kind !== 'local' && m.kind !== 'gone' ? '<span style="color:var(--green);">free</span>' : ''}
        ${m.detail ? `<span>${esc(m.detail)}</span>` : ''}
        ${m.date === today ? '<span style="color:var(--accent);font-weight:600;">сегодня</span>' : (m.date ? `<span>${esc(m.date)}</span>` : '')}
        ${((m.kind === 'gone' || m.kind === 'warn') && m.in_cascade) ? `<button type="button" class="btn-red" style="margin-left:auto;padding:1px 8px;font-size:0.72rem;" data-n="${esc(m.model_id || m.name)}" onclick="removeModelFromCascade(this.dataset.n, this)">Убрать из каскада</button>` : ''}
        ${(m.kind === 'new' && ['OpenRouter','Google Gemini API','Z.ai'].includes(m.platform)) ? (m.in_cascade ? `<span style="margin-left:auto;font-size:0.74rem;color:var(--green);">${SVG.check} В каскаде</span>` : `<span class="h-link" style="margin-left:auto;color:var(--accent);" data-n="${esc(m.model_id || m.name)}" data-p="${esc(m.platform)}" onclick="openLlmModalPrefill(this.dataset.n, this.dataset.p)">+ В каскад</span>`) : ''}
      </div>
    </div>`;
  }).join('');
  _restoreFr();
}

/* Командный центр (в обход Matrix) */
function setHomeCmdMode(m) {
  HOME_CMD_MODE = m;
  ['diana','culture','arxiv','liked_news','task'].forEach(k => {
    document.getElementById('cmode-' + k)?.classList.toggle('active', k === m);
  });
  ['culture','arxiv','task'].forEach(k => {
    document.getElementById('cmd-extra-' + k)?.classList.toggle('show', k === m);
  });
  const ph = {
    diana: 'Например: Дайана, поставь каждую среду в 15:30 семинар по алгоритмам (или !наука / !общее / вопрос)...',
    culture: 'Название фильма, сериала, альбома или исполнителя...',
    arxiv: 'Ссылка или ID arXiv (например: 2611.17312) + комментарий...',
    liked_news: 'Вставь ссылку на интересную статью/новость для сохранения в Obsidian -> liked_news...',
    task: 'Название задачи или покупки...',
  };
  const inp = document.getElementById('home-cmd-inp');
  if (inp) inp.placeholder = ph[m] || ph.diana;
}

async function submitHomeCommand() {
  const inp = document.getElementById('home-cmd-inp');
  const btn = document.getElementById('home-cmd-btn');
  const out = document.getElementById('home-cmd-out');
  const text = (inp?.value || '').trim();
  if (!text) return;

  const payload = { mode: HOME_CMD_MODE, text };
  if (HOME_CMD_MODE === 'culture') {
    payload.media_type = document.getElementById('cmd-c-type').value;
    payload.status = document.getElementById('cmd-c-st').value;
    payload.recommender = document.getElementById('cmd-c-rec').value.trim();
  } else if (HOME_CMD_MODE === 'arxiv') {
    payload.arxiv_flag = document.getElementById('cmd-a-flag').value;
  } else if (HOME_CMD_MODE === 'task') {
    payload.column_key = document.getElementById('cmd-t-col').value;
    payload.due_date = document.getElementById('cmd-t-due').value.trim();
    payload.person = document.getElementById('cmd-t-person').value.trim();
  }

  btn.disabled = true;
  btn.textContent = (HOME_CMD_MODE === 'task' || HOME_CMD_MODE === 'culture') ? '...' : 'Дайана думает...';
  out.classList.remove('err');
  out.classList.add('show');
  out.innerHTML = '<span style="color:var(--sub);">Выполняю запрос...</span>';

  try {
    const r = await fetch('/api/home/command', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload),
    });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) {
      out.classList.add('err');
      out.textContent = d.detail || 'Ошибка выполнения команды';
      return;
    }
    const msgs = d.messages || ['Готово.'];
    out.innerHTML = `<div style="display:flex;justify-content:flex-end;margin-bottom:4px;"><span class="h-link" onclick="document.getElementById('home-cmd-out').classList.remove('show')">Скрыть ✕</span></div>` +
      msgs.map(m => renderMiniMd(m)).join('<hr style="border:none;border-top:1px solid var(--border);margin:8px 0;">');
    inp.value = '';
    if (HOME_CMD_MODE === 'culture') document.getElementById('cmd-c-rec').value = '';
    if (HOME_CMD_MODE === 'task') { document.getElementById('cmd-t-person').value = ''; document.getElementById('cmd-t-due').value = ''; }
    invalidateClientCalCache();
    await loadBoard(true);
    await loadHome(true);
  } catch (e) {
    out.classList.add('err');
    out.textContent = 'Сетевая ошибка: ' + e.message;
  } finally {
    btn.disabled = false;
    btn.textContent = 'Отправить';
  }
}

/* Быстрый поиск SearXNG + внешние ссылки */
function setHomeSearchCat(c) {
  HOME_SEARCH_CAT = c;
  document.getElementById('hsrch-general')?.classList.toggle('active', c === 'general');
  document.getElementById('hsrch-science')?.classList.toggle('active', c === 'science');
}

function openExtSearch(eng) {
  const q = (document.getElementById('home-search-inp')?.value || '').trim();
  const enc = encodeURIComponent(q);
  const urls = {
    google: q ? `https://www.google.com/search?q=${enc}` : 'https://www.google.com',
    arxiv: q ? `https://arxiv.org/search/?query=${enc}&searchtype=all` : 'https://arxiv.org',
    scholar: q ? `https://scholar.google.com/scholar?q=${enc}` : 'https://scholar.google.com',
    wiki: q ? `https://ru.wikipedia.org/w/index.php?search=${enc}` : 'https://ru.wikipedia.org',
  };
  window.open(urls[eng] || urls.google, '_blank');
}

function clearHomeSearch() {
  const box = document.getElementById('home-search-res');
  if (box) { box.classList.remove('show'); box.innerHTML = ''; }
  const cl = document.getElementById('hsrch-clear');
  if (cl) cl.style.display = 'none';
}

async function runHomeSearch() {
  const q = (document.getElementById('home-search-inp')?.value || '').trim();
  const box = document.getElementById('home-search-res');
  const btn = document.getElementById('home-search-btn');
  if (!q || !box) return;
  btn.disabled = true;
  box.classList.add('show');
  box.innerHTML = '<div style="font-size:0.79rem;color:var(--sub);">Ищу через SearXNG...</div>';
  try {
    const r = await fetch(`/api/home/search?q=${encodeURIComponent(q)}&cat=${encodeURIComponent(HOME_SEARCH_CAT)}`);
    if (!r.ok) { const e = await r.json().catch(()=>({})); box.innerHTML = `<div style="color:var(--red);font-size:0.8rem;">${esc(e.detail || 'Ошибка поиска')}</div>`; return; }
    const d = await r.json();
    const list = d.results || [];
    document.getElementById('hsrch-clear').style.display = 'inline-flex';
    box.innerHTML = list.map(it => `
      <div class="h-row">
        <a class="h-row-title" href="${esc(it.url)}" target="_blank">${esc(it.title)}</a>
        ${it.content ? `<div style="font-size:0.75rem;color:var(--muted);margin-top:2px;">${esc(it.content)}</div>` : ''}
        <div class="h-row-sub"><span>${esc(it.engine)}</span><span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(it.url.replace(/^https?:\/\//,'').slice(0,55))}</span></div>
      </div>
    `).join('') || '<div style="font-size:0.8rem;color:var(--sub);">Ничего не найдено.</div>';
  } finally {
    btn.disabled = false;
  }
}

async function lookupWeatherCity(btn) {
  const city = (document.getElementById('set-w-city')?.value || '').trim();
  if (!city) return;
  btn.disabled = true;
  try {
    const r = await fetch('/api/home/geocode?city=' + encodeURIComponent(city));
    const d = await r.json().catch(() => ({}));
    if (!r.ok) return alert(d.detail || 'Город не найден');
    document.getElementById('set-w-city').value = d.city;
    document.getElementById('set-w-lat').value = d.lat;
    document.getElementById('set-w-lon').value = d.lon;
    showToast(`Найдено: ${d.city}${d.country ? ', ' + d.country : ''} (${d.lat}, ${d.lon})`);
  } finally {
    btn.disabled = false;
  }
}

/* ---------------- YOUTUBE-СТУДИЯ (КАНБАН + МАТЕРИАЛЫ + ФАЙЛЫ VIDEOS/) ---------------- */
let YT_DATA = null;
let YT_FILES = null;
let YT_SUBTAB = localStorage.getItem('plan_yt_subtab') || 'kanban';
let YT_MOB_STAGE = localStorage.getItem('plan_yt_mob_stage') || 'idea';
let YT_MAT_FILTER = 'all';
let YT_MAT_HIDE_USED = false;
let YT_MAT_SEARCH = '';
let YT_FILE_FILTER = localStorage.getItem('plan_yt_file_filter') || 'all';
let YT_FILE_SEARCH = '';
let YT_CUR_FILE = null;
let YT_FILE_EDIT_MODE = false;
let YT_FILES_SIDEBAR_HIDDEN = localStorage.getItem('plan_yt_files_hidden') === '1';
let YT_FONT_SCALE = Math.max(75, Math.min(160, Number(localStorage.getItem('plan_yt_font_scale') || 100)));
let YT_HIDE_NOTES = localStorage.getItem('plan_yt_hide_notes') === '1';
let YT_STATS_OPEN = localStorage.getItem('plan_yt_stats_open') === '1';
let YT_LOC_FILTER = '';
let YT_HIDE_FILMED = false;
let YT_SCENES_OPEN = localStorage.getItem('plan_yt_scenes_open') === '1';
let YT_SIDE_TAB = localStorage.getItem('plan_yt_side_tab') || 'scenes';
let YT_SCENE_ACTIVE_IDX = null;
let YT_PROD_DATA = null;
let YT_PROD_PATH = '';
let YT_PROD_CAT_FILTER = '';
let YT_PROD_HIDE_DONE = false;
let YT_PROD_SEARCH = '';
let YT_PROD_ACTIVE_KEY = '';
let YT_PROD_REF_CURSOR = {};
let YT_TOOLS_HIDDEN = localStorage.getItem('plan_yt_tools_hidden') !== null
  ? localStorage.getItem('plan_yt_tools_hidden') === '1'
  : (window.innerWidth < 1000);
let YT_CUR_PROJ_ID = null;
let YT_LIKED_ITEMS = [];

const YT_STAGE_COLORS = {
  idea: 'var(--sub)', script: 'var(--blue)', filming: 'var(--amber)',
  editing: 'var(--purple)', polish: 'var(--accent)', done: 'var(--green)',
};

function normYtHeading(s) {
  return String(s || '').toLowerCase().replace(/<[^>]+>/g, '').replace(/[^a-zа-яё0-9]+/g, ' ').trim();
}

function splitYtFrontmatter(md) {
  const raw = String(md || '');
  const m = raw.match(/^(---\r?\n[\s\S]*?\r?\n---\r?\n?)([\s\S]*)$/);
  return m ? { fm: m[1], body: m[2] } : { fm: '', body: raw };
}

function ytHlClass(kind, status) {
  if (status === 'done') return 'yt-hl-done';
  if (status === 'partial') return 'yt-hl-partial';
  return kind === 's' ? 'yt-hl-s-todo' : 'yt-hl-m-todo';
}

function parseYtHighlightsStats(md) {
  const { body } = splitYtFrontmatter(md);
  const noCode = body.replace(/```[\s\S]*?```/g, ' ').replace(/`[^`\n]+`/g, ' ');
  const re = /==((?:(?!==|\r?\n\r?\n)[\s\S])+?)==(?:%%([ms])(?::(todo|done|partial))?%%)?/g;
  const st = { total: 0, m_todo: 0, s_todo: 0, done: 0, partial: 0 };
  let m;
  while ((m = re.exec(noCode)) !== null) {
    st.total++;
    const k = m[2] || 'm';
    const s = m[3] || 'todo';
    if (s === 'done') st.done++;
    else if (s === 'partial') st.partial++;
    else if (k === 's') st.s_todo++;
    else st.m_todo++;
  }
  return st;
}

function updateYtHighlightInMd(md, targetIdx, newKind, newStatus) {
  const { fm, body } = splitYtFrontmatter(md);
  let curIdx = 0;
  const re = /(```[\s\S]*?```|`[^`\n]+`)|==((?:(?!==|\r?\n\r?\n)[\s\S])+?)==(?:%%([ms])(?::(todo|done|partial))?%%)?/g;
  const newBody = body.replace(re, (full, codePart, inner) => {
    if (codePart) return codePart;
    const idx = curIdx++;
    if (idx !== targetIdx) return full;
    const suf = (newKind === 'm' && newStatus === 'todo') ? '' : `%%${newKind}:${newStatus}%%`;
    return `==${inner}==${suf}`;
  });
  return fm + newBody;
}

let _YT_HL_HIDE_TM = 0;
let _YT_HL_SHOW_TM = 0;
let _YT_HL_PENDING_EL = null;
let _YT_HL_POP_CTX = null;

function onYtHlPopEnter() {
  clearTimeout(_YT_HL_HIDE_TM);
  clearTimeout(_YT_HL_SHOW_TM);
  _YT_HL_PENDING_EL = null;
}

function scheduleYtHlPopHide() {
  clearTimeout(_YT_HL_HIDE_TM);
  _YT_HL_HIDE_TM = setTimeout(() => {
    document.getElementById('yt-hl-pop')?.classList.remove('show');
    _YT_HL_POP_CTX = null;
  }, 320);
}

function onYtHlEnter(ev, el) {
  hideYtLocTipNow();
  if (_YT_HL_POP_CTX && _YT_HL_POP_CTX.el === el) {
    clearTimeout(_YT_HL_HIDE_TM);
    clearTimeout(_YT_HL_SHOW_TM);
    _YT_HL_PENDING_EL = null;
    return;
  }
  clearTimeout(_YT_HL_SHOW_TM);
  _YT_HL_PENDING_EL = el;
  const isOpen = !!document.getElementById('yt-hl-pop')?.classList.contains('show');
  _YT_HL_SHOW_TM = setTimeout(() => {
    if (_YT_HL_PENDING_EL === el) {
      _YT_HL_PENDING_EL = null;
      showYtHlPop(null, el);
    }
  }, isOpen ? 260 : 300);
}

function onYtHlLeave(el) {
  if (_YT_HL_PENDING_EL === el) {
    clearTimeout(_YT_HL_SHOW_TM);
    _YT_HL_PENDING_EL = null;
  }
  scheduleYtHlPopHide();
}

function showYtHlPop(ev, el) {
  const idx = Number(el.dataset.hlIdx);
  if (isNaN(idx) || !YT_CUR_FILE) return;
  clearTimeout(_YT_HL_HIDE_TM);
  clearTimeout(_YT_HL_SHOW_TM);
  _YT_HL_PENDING_EL = null;
  const kind = el.dataset.hlKind || 'm';
  const status = el.dataset.hlStatus || 'todo';
  _YT_HL_POP_CTX = { idx, el, kind, status };

  const pop = document.getElementById('yt-hl-pop');
  pop.innerHTML = `
    <div style="font-size:0.7rem;color:var(--sub);margin-bottom:5px;display:flex;justify-content:space-between;">
      <span>Заметка #${idx + 1}</span>
      <span>${kind === 's' ? 'Съёмка' : 'Монтаж'}</span>
    </div>
    <div class="ythp-row" style="margin-bottom:6px;">
      <button type="button" class="ythp-btn ${status==='todo'?'active':''}" style="--btn-c:${kind==='s'?'var(--red)':'var(--accent)'}" onclick="setYtHlState(${idx},'${kind}','todo')">
        <span class="yt-leg-dot" style="background:${kind==='s'?'var(--red)':'var(--accent)'}"></span>Ожидает
      </button>
      <button type="button" class="ythp-btn ${status==='done'?'active':''}" style="--btn-c:var(--green)" onclick="setYtHlState(${idx},'${kind}','done')">
        <span class="yt-leg-dot" style="background:var(--green)"></span>Готово
      </button>
      <button type="button" class="ythp-btn ${status==='partial'?'active':''}" style="--btn-c:var(--yt-partial)" onclick="setYtHlState(${idx},'${kind}','partial')">
        <span class="yt-leg-dot" style="background:var(--yt-partial)"></span>Не то
      </button>
    </div>
    <div class="ythp-row" style="padding-top:5px;border-top:1px solid var(--border);">
      <span style="font-size:0.7rem;color:var(--sub);margin-right:2px;">Тип:</span>
      <button type="button" class="ythp-btn ${kind==='m'?'active':''}" style="--btn-c:var(--accent)" onclick="setYtHlState(${idx},'m','${status}')">Монтаж</button>
      <button type="button" class="ythp-btn ${kind==='s'?'active':''}" style="--btn-c:var(--red)" onclick="setYtHlState(${idx},'s','${status}')">Съёмка</button>
    </div>
  `;
  const r = el.getBoundingClientRect();
  pop.classList.add('show');
  const pw = pop.offsetWidth || 255;
  const ph = pop.offsetHeight || 86;
  let left = r.left;
  let top = r.top - ph - 6;
  if (top < 10) top = r.bottom + 6;
  if (left + pw > window.innerWidth - 10) left = window.innerWidth - pw - 10;
  pop.style.left = Math.max(8, left) + 'px';
  pop.style.top = Math.max(8, top) + 'px';
}

function refreshYtLegendDom() {
  if (!YT_CUR_FILE) return;
  const st = parseYtHighlightsStats(YT_CUR_FILE.content);
  const txtShort = `${st.done}/${st.total}` + (st.partial ? ` (~${st.partial})` : '');
  const txtFull = `Вставлено: ${st.done}/${st.total}` + (st.partial ? ` · не то: ${st.partial}` : '');
  document.querySelectorAll('.yt-hl-prog-short').forEach(el => { el.textContent = txtShort; });
  document.querySelectorAll('.yt-hl-prog-full').forEach(el => { el.textContent = txtFull; });
}

function toggleYtToolsSidebar() {
  YT_TOOLS_HIDDEN = !YT_TOOLS_HIDDEN;
  localStorage.setItem('plan_yt_tools_hidden', YT_TOOLS_HIDDEN ? '1' : '0');
  const scEl = document.querySelector('#view-youtube .yt-md-scroll');
  const prevTop = scEl ? scEl.scrollTop : 0;
  renderYoutubeStudio();
  const scEl2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scEl2) scEl2.scrollTop = prevTop;
}

async function setYtHlState(idx, newKind, newStatus) {
  if (!YT_CUR_FILE) return;
  const nextMd = updateYtHighlightInMd(YT_CUR_FILE.content, idx, newKind, newStatus);
  YT_CUR_FILE.content = nextMd;

  const markEl = document.querySelector(`#view-youtube .yt-md-render mark[data-hl-idx="${idx}"]`);
  if (markEl) {
    markEl.dataset.hlKind = newKind;
    markEl.dataset.hlStatus = newStatus;
    markEl.className = 'yt-hl ' + ytHlClass(newKind, newStatus);
    showYtHlPop(null, markEl);
  }
  refreshYtLegendDom();
  const syncEl = document.getElementById('yt-sync-ind');
  if (syncEl) syncEl.textContent = 'сохраняю...';

  const r = await fetch('/api/youtube/file', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: YT_CUR_FILE.rel_path, content: nextMd, fast: true }),
  });
  if (syncEl) syncEl.textContent = r.ok ? 'сохранено (Git sync ~8с)' : 'ошибка сохранения';
}

function renderYtMarkdown(md, interactive = true) {
  let { body: s } = splitYtFrontmatter(md);
  const tokens = [];
  const stash = (html) => { const i = tokens.length; tokens.push(html); return `@@YTTK_${i}@@`; };

  // 1. Защищаем блоки кода
  const codeBlocks = [];
  s = s.replace(/```[\s\S]*?```/g, (m) => { const i = codeBlocks.length; codeBlocks.push(m); return `@@YTCB_${i}@@`; });
  s = s.replace(/`[^`\n]+`/g, (m) => { const i = codeBlocks.length; codeBlocks.push(m); return `@@YTCB_${i}@@`; });

  // 2. Хайлайты ==...== с необязательным суффиксом %%m:done%% / %%s:todo%%
  let hlIdx = 0;
  s = s.replace(/(\([ \t]*)?==((?:(?!==|\r?\n\r?\n)[\s\S])+?)==(?:%%([ms])(?::(todo|done|partial))?%%)?([ \t]*\))?/g, (full, p1, inner, kRaw, sRaw, p2) => {
    const idx = hlIdx++;
    const kind = kRaw || 'm';
    const status = sRaw || 'todo';
    const cls = ytHlClass(kind, status);
    const cleanInner = esc(inner.trim()).replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g, '<a href="$2" target="_blank" rel="noopener" onclick="event.stopPropagation()">$1</a>').replace(/\r?\n/g, '<br>');
    const evAttrs = interactive
      ? ` data-hl-idx="${idx}" data-hl-kind="${kind}" data-hl-status="${status}" onmouseenter="onYtHlEnter(event,this)" onmouseleave="onYtHlLeave(this)" onclick="showYtHlPop(event,this)"`
      : '';
    const markHtml = `<mark class="yt-hl ${cls}"${evAttrs}>${cleanInner}</mark>`;
    if (p1 && p2) {
      return stash(`<span class="yt-note-wrap"><span class="yt-note-paren">(</span>${markHtml}<span class="yt-note-paren">)</span></span>`);
    }
    return (p1 || '') + stash(markHtml) + (p2 || '');
  });

  // 3. Ссылки Obsidian [[...]] (кроме ![[...]] вложений) — ДО локаций, чтобы работали внутри них
  s = s.replace(/(^|[^!])\[\[([^\]]+)\]\]/g, (full, prefix, inner) => {
    const barIdx = inner.indexOf('|');
    const rawTarget = (barIdx >= 0 ? inner.slice(0, barIdx) : inner).trim();
    const alias = (barIdx >= 0 ? inner.slice(barIdx + 1) : '').trim();
    if (!rawTarget) return full;
    if (rawTarget.startsWith('#')) {
      const parts = rawTarget.split('#').map(x => x.trim()).filter(Boolean);
      const heading = parts[parts.length - 1] || '';
      const label = alias || heading;
      return prefix + stash(`<a href="#" class="yt-wiki-link" data-heading="${esc(heading)}" onclick="event.preventDefault();scrollYtToHeading(this.dataset.heading, this)">${esc(label)}</a>`);
    }
    const parts = rawTarget.split('#').map(x => x.trim()).filter(Boolean);
    const note = parts[0] || '';
    const heading = parts.length > 1 ? parts[parts.length - 1] : '';
    const label = alias || (heading ? `${note} › ${heading}` : note);
    return prefix + stash(`<a href="#" class="yt-wiki-link ext" data-note="${esc(note)}" data-heading="${esc(heading)}" onclick="event.preventDefault();openYtWikiModal(this.dataset.note, this.dataset.heading)">${esc(label)}</a>`);
  });

  // 4. Блоки и фрагменты локаций %%loc:Имя|done=0|code=...|note=...%% ... %%/loc%%
  const locTokens = [];
  let locIdx = 0;
  s = s.replace(/%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/g, (full, nameRaw, metaRaw, innerRaw) => {
    const idx = locIdx++;
    const locName = nameRaw.trim();
    const meta = parseYtLocMeta(metaRaw);
    const isDone = meta.done;
    const codeTxt = meta.code;
    const noteTxt = meta.note;
    const colorVar = ytLocColorVar(locName);
    const innerTrim = innerRaw.replace(/^\r?\n/, '').replace(/\r?\n$/, '');
    const isBlock = innerTrim.includes('\n') || /^\s*(?:#{1,6}\s|>\s|[-*+]\s|\d+\.\s)/.test(innerTrim) || innerRaw.startsWith('\n');
    const innerWithCode = innerTrim.replace(/@@YTCB_(\d+)@@/g, (_, i) => codeBlocks[Number(i)] || '');
    let innerHtml = '';
    if (window.marked) {
      try { innerHtml = isBlock ? marked.parse(innerWithCode) : marked.parseInline(innerWithCode); }
      catch { innerHtml = renderMiniMd(innerWithCode); }
    } else {
      innerHtml = renderMiniMd(innerWithCode);
    }
    innerHtml = innerHtml.replace(/@@YTTK_(\d+)@@/g, (_, i) => tokens[Number(i)] || '');
    const evAttrs = interactive
      ? ` data-loc-idx="${idx}" data-loc-name="${esc(locName)}" data-loc-done="${isDone?1:0}" data-loc-code="${esc(codeTxt)}" data-loc-note="${esc(noteTxt)}" onclick="onYtLocClick(event,this)"`
      : '';
    const li = locTokens.length;
    if (isBlock) {
      const noteShort = noteTxt ? ` · ${noteTxt.slice(0, 54)}${noteTxt.length > 54 ? '…' : ''}` : '';
      const codeHtml = codeTxt ? `<code style="background:transparent;padding:0;font-size:0.68rem;color:var(--text);">${esc(codeTxt)}</code><span style="opacity:0.5;">·</span>` : '';
      const miniBadge = `<div class="yt-loc-badge-mini" title="Кликните по блоку для отметки «Снято» или правки">${codeHtml}<span>${esc(locName)}</span>${isDone ? '<span style="color:var(--green);">✓ снято</span>' : ''}${noteShort ? `<span style="opacity:0.82;font-weight:450;">${esc(noteShort)}</span>` : ''}</div>`;
      locTokens.push(`<div class="yt-loc yt-loc-block ${isDone?'is-filmed':''}" style="--lc:${colorVar}"${evAttrs}>${miniBadge}${innerHtml}</div>`);
      return `\n\n@@YTLOC_${li}@@\n\n`;
    }
    locTokens.push(`<span class="yt-loc yt-loc-inline ${isDone?'is-filmed':''}" style="--lc:${colorVar}"${evAttrs}>${innerHtml}</span>`);
    return `@@YTLOC_${li}@@`;
  });

  // 5. Остальные комментарии Obsidian %%...%% скрываем
  s = s.replace(/%%[\s\S]*?%%/g, '');

  // 6. Возвращаем код и прогоняем через marked
  s = s.replace(/@@YTCB_(\d+)@@/g, (_, i) => codeBlocks[Number(i)] || '');
  let html = '';
  if (window.marked) {
    try { html = marked.parse(s); } catch { html = renderMiniMd(s); }
  } else {
    html = renderMiniMd(s);
  }
  html = html.replace(/<p>\s*@@YTLOC_(\d+)@@\s*<\/p>/g, (_, i) => locTokens[Number(i)] || '');
  html = html.replace(/@@YTLOC_(\d+)@@/g, (_, i) => locTokens[Number(i)] || '');
  html = html.replace(/@@YTTK_(\d+)@@/g, (_, i) => tokens[Number(i)] || '');

  // 6. Проставляем нормализованные якоря data-hnorm на заголовки h1..h6
  html = html.replace(/<(h[1-6])([^>]*)>([\s\S]*?)<\/\1>/gi, (m, tag, attrs, body) => {
    return `<${tag}${attrs} data-hnorm="${esc(normYtHeading(body))}">${body}</${tag}>`;
  });
  return html;
}

function scrollYtToHeading(heading, anchorEl = null) {
  const targetNorm = normYtHeading(heading);
  if (!targetNorm) return;
  const scope = (anchorEl && anchorEl.closest('.yt-md-render')) || document.querySelector('#view-youtube .yt-md-render');
  if (!scope) return;
  const hs = [...scope.querySelectorAll('h1,h2,h3,h4,h5,h6')];
  let hit = hs.find(h => h.dataset.hnorm === targetNorm) || hs.find(h => (h.dataset.hnorm || '').includes(targetNorm) || targetNorm.includes(h.dataset.hnorm || ''));
  if (!hit) return showToast(`Заголовок «${heading}» не найден в тексте`);
  hit.scrollIntoView({ behavior: 'smooth', block: 'start' });
  hit.classList.remove('yt-h-flash');
  void hit.offsetWidth;
  hit.classList.add('yt-h-flash');
  setTimeout(() => hit.classList.remove('yt-h-flash'), 1400);
}

async function openYtWikiModal(noteName, heading = '', forceFull = false) {
  const fromPath = YT_CUR_FILE ? YT_CUR_FILE.rel_path : '';
  if (heading && !forceFull) {
    try {
      const rs = await fetch(`/api/youtube/prod/section?note=${encodeURIComponent(noteName)}&from_path=${encodeURIComponent(fromPath)}&heading=${encodeURIComponent(heading)}`);
      if (rs.ok) {
        const sd = await rs.json();
        if (sd && sd.found && sd.kind === 'item') {
          renderYtProdSectionModal(sd, noteName, heading);
          return;
        }
      }
    } catch {}
  }
  const r = await fetch(`/api/youtube/resolve?note=${encodeURIComponent(noteName)}&from_path=${encodeURIComponent(fromPath)}`);
  if (!r.ok) { const e = await r.json().catch(()=>({})); return showToast(e.detail || `Заметка «${noteName}» не найдена`); }
  const d = await r.json();
  document.getElementById('yt-cm-head').textContent = heading ? `${d.name} › ${heading}` : d.name;
  document.getElementById('yt-cm-meta').innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
      <span><code>${esc(d.rel_path)}</code> · ${d.words} сл. речи · ~${d.est_min} мин${d.notes_count ? ` · заметок: ${d.notes_count}` : ''}</span>
      <button type="button" style="padding:2px 8px;font-size:0.74rem;" onclick="closeModal('yt-clip-modal-bg');openYtVaultFile(${jsArg(d.rel_path)})">Открыть в редакторе</button>
    </div>`;
  const bodyEl = document.getElementById('yt-cm-body');
  bodyEl.style.setProperty('--yt-font-scale', String(YT_FONT_SCALE / 100));
  bodyEl.innerHTML = renderYtMarkdown(d.content, false);
  document.getElementById('yt-clip-modal-bg').classList.add('show');
  if (heading) {
    requestAnimationFrame(() => scrollYtToHeading(heading, bodyEl));
  }
}

function renderYtProdSectionModal(sd, noteName, heading) {
  document.getElementById('yt-cm-head').textContent = `${sd.category} › ${sd.heading}`;
  document.getElementById('yt-cm-meta').innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;">
      <span><code>${esc(sd.rel_path)}</code></span>
      <div style="display:inline-flex;gap:6px;">
        <button type="button" style="padding:2px 8px;font-size:0.74rem;" onclick="openYtWikiModal(${jsArg(noteName)}, ${jsArg(heading)}, true)">Показать весь файл</button>
        <button type="button" style="padding:2px 8px;font-size:0.74rem;" onclick="closeModal('yt-clip-modal-bg');openYtVaultFile(${jsArg(sd.rel_path)})">Открыть в редакторе</button>
      </div>
    </div>`;
  const cbs = sd.checkboxes || [];
  const cbHtml = cbs.length ? `
    <div style="margin-bottom:10px;padding:8px 10px;background:var(--bg);border:1px solid var(--border);border-radius:7px;">
      <div style="font-size:0.72rem;color:var(--sub);margin-bottom:5px;font-weight:600;">Чекбоксы пункта ${esc(sd.heading)}:</div>
      ${cbs.map(cb => `
        <div class="yt-prod-cb-row ${cb.checked?'done':''}">
          <button type="button" class="chk-btn ${cb.checked?'checked':''}" style="width:16px;height:16px;min-width:16px;margin-top:2px;" onclick="toggleYtProdCheckboxFromModal(${jsArg(sd.rel_path)}, ${cb.line_idx}, ${jsArg(noteName)}, ${jsArg(heading)})">${SVG.check}</button>
          <span class="yt-prod-cb-txt">${linkifyYtProdText(cb.text || '(без текста)')}</span>
          ${cb.done_date ? `<span class="yt-prod-cb-dt">${esc(cb.done_date)}</span>` : ''}
        </div>
      `).join('')}
    </div>` : `
    <div style="margin-bottom:10px;">
      <button type="button" style="padding:4px 10px;font-size:0.76rem;" onclick="toggleYtProdItemFromModal(${jsArg(sd.rel_path)}, ${jsArg(sd.category)}, ${jsArg(sd.heading)}, ${jsArg(noteName)}, ${jsArg(heading)})">${SVG.check} Отметить выполненным</button>
    </div>`;
  const nonCbLines = (sd.body || '').split('\n').filter(ln => !/^[ \t]*[-*][ \t]+\[[ xX]\]/.test(ln)).join('\n').trim();
  const bodyEl = document.getElementById('yt-cm-body');
  bodyEl.style.setProperty('--yt-font-scale', String(YT_FONT_SCALE / 100));
  bodyEl.innerHTML = cbHtml + (nonCbLines ? renderYtMarkdown(nonCbLines, false) : '');
  document.getElementById('yt-clip-modal-bg').classList.add('show');
}

async function toggleYtProdCheckboxFromModal(relPath, lineIdx, noteName, heading) {
  const r = await fetch('/api/youtube/prod/toggle', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: relPath, line_idx: lineIdx }),
  });
  if (!r.ok) return showToast('Ошибка обновления чекбокса');
  const d = await r.json();
  if (YT_PROD_PATH === relPath && d.prod) { YT_PROD_DATA = d.prod; renderYoutubeStudio(); }
  await openYtWikiModal(noteName, heading, false);
}

async function toggleYtProdItemFromModal(relPath, category, code, noteName, heading) {
  const r = await fetch('/api/youtube/prod/toggle', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: relPath, category, code }),
  });
  if (!r.ok) return showToast('Ошибка обновления пункта');
  const d = await r.json();
  if (YT_PROD_PATH === relPath && d.prod) { YT_PROD_DATA = d.prod; renderYoutubeStudio(); }
  await openYtWikiModal(noteName, heading, false);
}

function stepYtFont(delta) {
  YT_FONT_SCALE = Math.max(75, Math.min(160, YT_FONT_SCALE + delta));
  localStorage.setItem('plan_yt_font_scale', String(YT_FONT_SCALE));
  applyYtFontScaleDom();
}

function resetYtFont() {
  YT_FONT_SCALE = 100;
  localStorage.setItem('plan_yt_font_scale', '100');
  applyYtFontScaleDom();
}

function applyYtFontScaleDom() {
  document.querySelectorAll('.yt-md-render, .yt-editor-ta').forEach(el => {
    el.style.setProperty('--yt-font-scale', String(YT_FONT_SCALE / 100));
  });
  const lbl = document.getElementById('yt-zoom-lbl');
  if (lbl) lbl.textContent = YT_FONT_SCALE + '%';
}

const YT_LOC_FALLBACK_COLORS = ['accent', 'yt-partial', 'green', 'blue', 'red', 'aqua', 'amber', 'purple'];

function getYtLocationsList() {
  return (YT_DATA && Array.isArray(YT_DATA.locations) && YT_DATA.locations.length)
    ? YT_DATA.locations
    : [
        { name: 'За столом', color: 'accent' }, { name: 'Стеллаж', color: 'yt-partial' },
        { name: 'Кухня', color: 'green' }, { name: 'Улица', color: 'blue' },
        { name: 'Войсовер', color: 'red' }, { name: 'Зелёнка', color: 'aqua' },
        { name: 'Стена', color: 'amber' }, { name: 'Скринкаст', color: 'purple' },
      ];
}

function ytLocColorVar(locName) {
  const low = String(locName || '').trim().toLowerCase();
  const hit = getYtLocationsList().find(x => x.name.toLowerCase() === low);
  if (hit) return `var(--${hit.color})`;
  let h = 0;
  for (let i = 0; i < low.length; i++) h = (h * 31 + low.charCodeAt(i)) >>> 0;
  return `var(--${YT_LOC_FALLBACK_COLORS[h % YT_LOC_FALLBACK_COLORS.length]})`;
}

function buildMdPlainIndex(body, hideNotes = false, collapsedBqs = null) {
  const normChars = [];
  const rawStarts = [];
  const rawEnds = [];
  let i = 0;
  const n = body.length;
  let lastWasSpace = true;
  let bqIdx = -1;
  let inBq = false;
  const cSet = collapsedBqs || new Set();

  const pushChar = (ch, rStart, rEnd) => {
    const isWs = /\s/.test(ch);
    if (isWs) {
      if (!lastWasSpace) {
        normChars.push(' ');
        rawStarts.push(rStart);
        rawEnds.push(rEnd);
        lastWasSpace = true;
      }
      return;
    }
    normChars.push(ch.toLowerCase());
    rawStarts.push(rStart);
    rawEnds.push(rEnd);
    lastWasSpace = false;
  };

  while (i < n) {
    // Пропускаем комментарии %%...%%
    if (body[i] === '%' && body[i + 1] === '%') {
      const end = body.indexOf('%%', i + 2);
      if (end !== -1) { i = end + 2; continue; }
    }
    // Если заметки скрыты — пропускаем (==...==) и ==...== целиком
    if (hideNotes) {
      const mPar = body.slice(i).match(/^\([ \t]*==(?:(?!==|\r?\n\r?\n)[\s\S])+?==(?:%%[ms](?::(?:todo|done|partial))?%%)?[ \t]*\)/);
      if (mPar) { i += mPar[0].length; continue; }
      const mHl = body.slice(i).match(/^==(?:(?!==|\r?\n\r?\n)[\s\S])+?==(?:%%[ms](?::(?:todo|done|partial))?%%)?/);
      if (mHl) { i += mHl[0].length; continue; }
    }
    // Пропускаем маркеры ==
    if (body[i] === '=' && body[i + 1] === '=') { i += 2; continue; }
    // Ссылки Obsidian [[target|alias]] -> в видимом тексте только alias (или последний сегмент target)
    if (body[i] === '[' && body[i + 1] === '[' && body[i - 1] !== '!') {
      const end = body.indexOf(']]', i + 2);
      if (end !== -1 && !body.slice(i + 2, end).includes('\n')) {
        const inner = body.slice(i + 2, end);
        const bar = inner.indexOf('|');
        let vis = '';
        if (bar >= 0) vis = inner.slice(bar + 1).trim();
        else {
          const parts = inner.split('#').map(x => x.trim()).filter(Boolean);
          vis = inner.startsWith('#') ? (parts[parts.length - 1] || '') : (parts.length > 1 ? `${parts[0]} › ${parts[parts.length - 1]}` : (parts[0] || ''));
        }
        for (const ch of vis) pushChar(ch, i, end + 2);
        i = end + 2;
        continue;
      }
    }
    // Markdown ссылки [label](url) -> видимый текст только label
    if (body[i] === '[' && body[i - 1] !== '!') {
      const mL = body.slice(i).match(/^\[([^\]\n]+)\]\(([^)\n]+)\)/);
      if (mL) {
        for (const ch of mL[1]) pushChar(ch, i, i + mL[0].length);
        i += mL[0].length;
        continue;
      }
    }
    // HTML теги (<mark>, <span>, ...) пропускаем
    if (body[i] === '<') {
      const mTag = body.slice(i).match(/^<\/?[a-zA-Z][^>\n]*>/);
      if (mTag) { i += mTag[0].length; continue; }
    }
    // Маркеры в начале строки (вкл. цепочки > - , > ### , >> ) и пропуск скрытых/свёрнутых цитат
    if (i === 0 || body[i - 1] === '\n') {
      const mBq = body.slice(i).match(/^[ \t]*(?:>[ \t]*)+/);
      if (mBq) {
        if (!inBq) { bqIdx++; inBq = true; }
        if (hideNotes || cSet.has(bqIdx)) {
          const nl = body.indexOf('\n', i);
          i = (nl === -1) ? n : (nl + 1);
          continue;
        }
        i += mBq[0].length;
        const mSub = body.slice(i).match(/^(?:#{1,6}[ \t]+|[-*+][ \t]+|\d+\.[ \t]+)/);
        if (mSub) i += mSub[0].length;
        continue;
      }
      inBq = false;
      const mLead = body.slice(i).match(/^(?:#{1,6}[ \t]+|[-*+][ \t]+|\d+\.[ \t]+)/);
      if (mLead) { i += mLead[0].length; continue; }
    }
    // Маркеры ** / __ / ~~ / ` / одиночная *
    if ((body[i] === '*' && body[i + 1] === '*') || (body[i] === '_' && body[i + 1] === '_') || (body[i] === '~' && body[i + 1] === '~')) {
      i += 2; continue;
    }
    if (body[i] === '*' || body[i] === '`') { i += 1; continue; }

    pushChar(body[i], i, i + 1);
    i++;
  }
  return { plain: normChars.join(''), rawStarts, rawEnds };
}

function normPlainStr(s) {
  return String(s || '').replace(/\u00a0/g, ' ').replace(/\s+/g, ' ').trim().toLowerCase();
}

function findSelectionRawRange(body, selText, prefixCtx, suffixCtx, allowOverlapLoc = false) {
  let needle = normPlainStr(selText);
  if (needle.length < 3) return null;
  const cBqs = _loadYtBqCollapsed();
  const idxMap = buildMdPlainIndex(body, YT_HIDE_NOTES, cBqs);
  const hay = idxMap.plain;

  const findHits = (q) => {
    const res = [];
    let p = 0;
    while (q && (p = hay.indexOf(q, p)) !== -1) { res.push(p); p += 1; }
    return res;
  };
  let hits = findHits(needle);
  if (!hits.length && needle.includes('==')) {
    needle = normPlainStr(needle.replace(/==/g, ''));
    hits = findHits(needle);
  }
  if (!hits.length) return null;

  let best = hits[0];
  if (hits.length > 1) {
    const pref = normPlainStr(prefixCtx);
    const suff = normPlainStr(suffixCtx);
    let bestScore = -1;
    for (const h of hits) {
      let sc = 0;
      const before = hay.slice(Math.max(0, h - 45), h);
      const after = hay.slice(h + needle.length, h + needle.length + 45);
      for (let k = 1; k <= Math.min(pref.length, before.length); k++) {
        if (pref[pref.length - k] === before[before.length - k]) sc++; else break;
      }
      for (let k = 0; k < Math.min(suff.length, after.length); k++) {
        if (suff[k] === after[k]) sc++; else break;
      }
      if (sc > bestScore) { bestScore = sc; best = h; }
    }
  }

  let rawStart = idxMap.rawStarts[best];
  let rawEnd = idxMap.rawEnds[best + needle.length - 1];
  // Расширяем границу, если захватили закрывающий суффикс хайлайта ==...==%%m:done%%
  const tailM = body.slice(rawEnd).match(/^==(?:%%[ms](?::(?:todo|done|partial))?%%)?/);
  if (tailM) rawEnd += tailM[0].length;
  if (rawStart >= 2 && body.slice(rawStart - 2, rawStart) === '==') rawStart -= 2;
  if (rawStart >= 2 && body.slice(rawStart - 2, rawStart) === '**' && body.slice(rawEnd, rawEnd + 2) === '**') {
    rawStart -= 2; rawEnd += 2;
  }

  // Не разрываем инлайн-теги HTML (<mark ...>...</mark>, <span>) даже через перенос строки
  const preWin = body.slice(Math.max(0, rawStart - 240), rawStart);
  const beforeTagM = preWin.match(/(?:<[a-zA-Z][^>\n]*>\s*)+$/);
  if (beforeTagM) rawStart -= beforeTagM[0].length;
  const postWin = body.slice(rawEnd, Math.min(body.length, rawEnd + 120));
  const afterTagM = postWin.match(/^(?:\s*<\/[a-zA-Z][^>\n]*>)+/);
  if (afterTagM) rawEnd += afterTagM[0].length;

  // Привязываем начало к старту строки, если перед выделением только префикс блока (### , > , - )
  const lineStart = body.lastIndexOf('\n', rawStart - 1) + 1;
  let lineEnd = body.indexOf('\n', rawEnd);
  if (lineEnd === -1) lineEnd = body.length;
  const beforeOnLine = body.slice(lineStart, rawStart);
  if (/^[ \t]*(?:(?:>[ \t]*)+)?(?:#{1,6}[ \t]+|[-*+][ \t]+|\d+\.[ \t]+)?$/.test(beforeOnLine)) {
    rawStart = lineStart;
  }
  // Привязываем конец к концу строки, если остались лишь пробелы/знаки препинания
  const afterOnLine = body.slice(rawEnd, lineEnd);
  if (/^[ \t.,!?;:)\]]*$/.test(afterOnLine)) {
    rawEnd = lineEnd;
  }

  // Проверяем, не пересекает ли диапазон существующие %%loc:...%% блоки
  if (!allowOverlapLoc) {
    const existingRe = /%%loc:[^%\n]+%%[\s\S]*?%%\/loc%%/g;
    let em;
    while ((em = existingRe.exec(body)) !== null) {
      const es = em.index, ee = em.index + em[0].length;
      if (rawStart < ee && rawEnd > es) {
        return { overlap: true };
      }
    }
  }
  return { rawStart, rawEnd, overlap: false };
}

let _YT_SEL_DRAFT = null; // { rawStart, rawEnd, locName, note, mode: 'create'|'edit', locIdx }

function closeYtLocAssignPop() {
  document.getElementById('yt-loc-assign-pop')?.classList.remove('show');
  _YT_SEL_DRAFT = null;
}

function openYtLocForCurrentSelection(forceManual = false) {
  if (CUR_VIEW !== 'youtube' || YT_SUBTAB !== 'files' || !YT_CUR_FILE || YT_FILE_EDIT_MODE) return;
  const sel = window.getSelection();
  if (!sel || sel.isCollapsed) {
    if (forceManual) showToast('Сначала выдели текст сценария мышкой');
    return;
  }
  const renderEl = document.querySelector('#view-youtube .yt-md-render');
  if (!renderEl || (!renderEl.contains(sel.anchorNode) && !renderEl.contains(sel.focusNode))) {
    if (forceManual) showToast('Выделение должно быть внутри текста сценария');
    return;
  }
  const selText = sel.toString().trim();
  if (selText.length < 3) {
    if (forceManual) showToast('Выдели хотя бы 3 символа');
    return;
  }
  const rng = sel.getRangeAt(0);
  const rect = rng.getBoundingClientRect();
  if (!rect || (rect.width === 0 && rect.height === 0)) return;

  let prefixCtx = '', suffixCtx = '';
  try {
    const rPre = document.createRange();
    rPre.setStart(renderEl, 0);
    if (renderEl.contains(rng.startContainer)) rPre.setEnd(rng.startContainer, rng.startOffset);
    prefixCtx = rPre.toString().slice(-50);
    const rPost = document.createRange();
    if (renderEl.contains(rng.endContainer)) {
      rPost.setStart(rng.endContainer, rng.endOffset);
      rPost.setEnd(renderEl, renderEl.childNodes.length);
      suffixCtx = rPost.toString().slice(0, 50);
    }
  } catch {}

  const { body } = splitYtFrontmatter(YT_CUR_FILE.content);
  const match = findSelectionRawRange(body, selText, prefixCtx, suffixCtx);
  if (!match) {
    if (forceManual) showToast('Не удалось сопоставить выделение с исходным Markdown (проверь границы тегов/ссылок)');
    return;
  }
  if (match.overlap) {
    showToast('Выделение пересекает уже назначенную локацию — кликните по ней для правки');
    return;
  }

  const locs = getYtLocationsList();
  _YT_SEL_DRAFT = {
    mode: 'create', rawStart: match.rawStart, rawEnd: match.rawEnd,
    locName: locs[0]?.name || 'За столом', code: '', note: '', preview: selText.slice(0, 65),
  };
  renderYtLocAssignPop(rect);
}

document.addEventListener('mouseup', (ev) => {
  if (ev.button !== 0) return;
  if (CUR_VIEW !== 'youtube' || YT_SUBTAB !== 'files' || !YT_CUR_FILE || YT_FILE_EDIT_MODE) return;
  if (ev.target.closest('#yt-loc-assign-pop, #yt-loc-tip, #yt-hl-pop, #yt-ctx-menu, #yt-prod-add-pop, .yt-loc-badge-mini, .yt-wiki-link, .yt-tools-side, .yt-scenes-side, .yt-file-list')) return;
  setTimeout(() => openYtLocForCurrentSelection(false), 20);
});

document.addEventListener('keydown', (e) => {
  if (e.altKey && !e.ctrlKey && !e.metaKey && (e.code === 'KeyL' || e.code === 'KeyP' || e.code === 'KeyR')) {
    if (CUR_VIEW !== 'youtube' || YT_SUBTAB !== 'files' || !YT_CUR_FILE || YT_FILE_EDIT_MODE) return;
    const tag = (document.activeElement?.tagName || '').toLowerCase();
    if (tag === 'input' || tag === 'textarea' || tag === 'select') return;
    e.preventDefault();
    if (e.code === 'KeyL') openYtLocForCurrentSelection(true);
    else openYtProdAddFromSelection();
  }
});

function renderYtLocAssignPop(anchorRect) {
  const pop = document.getElementById('yt-loc-assign-pop');
  if (!pop || !_YT_SEL_DRAFT) return;
  const locs = getYtLocationsList();
  const isEdit = _YT_SEL_DRAFT.mode === 'edit';
  pop.innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;">
      <strong style="font-size:0.82rem;">${isEdit ? 'Изменить локацию съёмки' : 'Назначить локацию съёмки'}</strong>
      <button type="button" class="btn-ghost" style="padding:1px 5px;" onclick="closeYtLocAssignPop()">✕</button>
    </div>
    ${_YT_SEL_DRAFT.preview ? `<div style="font-size:0.71rem;color:var(--sub);margin-bottom:7px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">«${esc(_YT_SEL_DRAFT.preview)}»</div>` : ''}
    <div class="yt-loc-pills">
      ${locs.map(l => `
        <button type="button" class="yt-loc-pill ${_YT_SEL_DRAFT.locName===l.name?'active':''}" style="--lc:var(--${l.color})" onclick="_YT_SEL_DRAFT.locName=${jsArg(l.name)};renderYtLocAssignPop()">
          <span class="yt-leg-dot" style="background:var(--${l.color})"></span>${esc(l.name)}
        </button>
      `).join('')}
    </div>
    <div style="display:flex;gap:5px;margin-bottom:8px;">
      <input type="text" id="yt-new-loc-inp" placeholder="+ Своя локация..." style="flex:1;padding:4px 7px;font-size:0.76rem;" onkeydown="if(event.key==='Enter'){event.preventDefault();addCustomYtLocation();}">
      <button type="button" style="padding:3px 8px;font-size:0.74rem;" onclick="addCustomYtLocation()">Добавить</button>
    </div>
    <div class="field" style="margin-bottom:7px;">
      <label style="font-size:0.73rem;">Кодовое название сцены (для карты сцен)</label>
      <input type="text" id="yt-loc-code-inp" value="${esc(_YT_SEL_DRAFT.code || '')}" placeholder="напр. intro, malum_discordiae, lisa_system" style="padding:4px 8px;font-size:0.78rem;font-family:ui-monospace,SFMono-Regular,monospace;"
        oninput="_YT_SEL_DRAFT.code=this.value" onkeydown="if(event.key==='Enter'){event.preventDefault();commitYtLocAssign();}">
    </div>
    <div class="field" style="margin-bottom:8px;">
      <label style="font-size:0.73rem;">Комментарий (как снимать, свет, ракурс)</label>
      <input type="text" id="yt-loc-note-inp" value="${esc(_YT_SEL_DRAFT.note || '')}" placeholder="Необязательно..." style="padding:5px 8px;font-size:0.79rem;"
        oninput="_YT_SEL_DRAFT.note=this.value" onkeydown="if(event.key==='Enter'){event.preventDefault();commitYtLocAssign();}">
    </div>
    <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;">
      ${isEdit ? `<button type="button" class="btn-red" style="padding:4px 9px;font-size:0.75rem;" onclick="removeYtLocByIdx(${_YT_SEL_DRAFT.locIdx})">Убрать локацию</button>` : '<span></span>'}
      <div style="display:flex;gap:6px;">
        <button type="button" style="padding:4px 9px;font-size:0.76rem;" onclick="closeYtLocAssignPop()">Отмена</button>
        <button type="button" class="btn-active" style="padding:4px 11px;font-size:0.76rem;" onclick="commitYtLocAssign()">${isEdit ? 'Сохранить' : 'Назначить'}</button>
      </div>
    </div>
  `;
  pop.classList.add('show');
  if (anchorRect) {
    const pw = pop.offsetWidth || 345;
    const ph = pop.offsetHeight || 220;
    let left = anchorRect.left;
    let top = anchorRect.bottom + 8;
    if (top + ph > window.innerHeight - 10) top = Math.max(10, anchorRect.top - ph - 8);
    if (left + pw > window.innerWidth - 10) left = window.innerWidth - pw - 10;
    pop.style.left = Math.max(8, left) + 'px';
    pop.style.top = Math.max(8, top) + 'px';
  }
}

async function addCustomYtLocation() {
  const inp = document.getElementById('yt-new-loc-inp');
  const name = (inp?.value || '').replace(/[|%\r\n]+/g, ' ').trim();
  if (!name) return;
  const locs = [...getYtLocationsList()];
  if (!locs.some(x => x.name.toLowerCase() === name.toLowerCase())) {
    const col = YT_LOC_FALLBACK_COLORS[locs.length % YT_LOC_FALLBACK_COLORS.length];
    locs.push({ name, color: col });
    const r = await fetch('/api/youtube/locations', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ locations: locs }),
    });
    if (r.ok && YT_DATA) YT_DATA.locations = (await r.json()).locations;
  }
  if (_YT_SEL_DRAFT) _YT_SEL_DRAFT.locName = name;
  renderYtLocAssignPop();
}

function parseYtLocMeta(metaRaw) {
  const out = { done: false, code: '', note: '' };
  String(metaRaw || '').split('|').forEach(part => {
    if (!part) return;
    const eq = part.indexOf('=');
    if (eq === -1) return;
    const k = part.slice(0, eq).trim().toLowerCase();
    const v = part.slice(eq + 1).replace(/¦/g, '|').trim();
    if (k === 'done') out.done = (v === '1');
    else if (k === 'code') out.code = v;
    else if (k === 'note') out.note = v;
  });
  return out;
}

function formatYtLocOpenTag(locName, doneFlag, noteTxt, codeTxt = '') {
  const safeName = String(locName || '').replace(/[|%\r\n]+/g, ' ').trim();
  const safeCode = String(codeTxt || '').replace(/%/g, '').replace(/\|/g, '¦').replace(/\r?\n/g, ' ').trim();
  const safeNote = String(noteTxt || '').replace(/%/g, '').replace(/\|/g, '¦').replace(/\r?\n/g, ' ').trim();
  return `%%loc:${safeName}|done=${doneFlag ? 1 : 0}${safeCode ? '|code=' + safeCode : ''}${safeNote ? '|note=' + safeNote : ''}%%`;
}

async function _persistYtMdKeepingScroll(nextMd) {
  if (!YT_CUR_FILE) return;
  const scEl = document.querySelector('#view-youtube .yt-md-scroll');
  const prevTop = scEl ? scEl.scrollTop : 0;
  const scMap = document.querySelector('#view-youtube .yt-scenes-scroll');
  const prevMapTop = scMap ? scMap.scrollTop : 0;
  YT_CUR_FILE.content = nextMd;
  renderYoutubeStudio();
  const scEl2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scEl2) scEl2.scrollTop = prevTop;
  const scMap2 = document.querySelector('#view-youtube .yt-scenes-scroll');
  if (scMap2) scMap2.scrollTop = prevMapTop;
  const syncEl = document.getElementById('yt-sync-ind');
  if (syncEl) syncEl.textContent = 'сохраняю...';
  const r = await fetch('/api/youtube/file', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: YT_CUR_FILE.rel_path, content: nextMd, fast: true }),
  });
  const syncEl2 = document.getElementById('yt-sync-ind');
  if (syncEl2) syncEl2.textContent = r.ok ? 'сохранено (Git sync ~8с)' : 'ошибка сохранения';
}

async function commitYtLocAssign() {
  if (!YT_CUR_FILE || !_YT_SEL_DRAFT) return;
  const { fm, body } = splitYtFrontmatter(YT_CUR_FILE.content);
  const codeVal = document.getElementById('yt-loc-code-inp')?.value ?? _YT_SEL_DRAFT.code ?? '';
  const noteVal = document.getElementById('yt-loc-note-inp')?.value ?? _YT_SEL_DRAFT.note ?? '';
  let nextBody = body;

  if (_YT_SEL_DRAFT.mode === 'create') {
    const { rawStart, rawEnd } = _YT_SEL_DRAFT;
    const frag = body.slice(rawStart, rawEnd);
    const openTag = formatYtLocOpenTag(_YT_SEL_DRAFT.locName, 0, noteVal, codeVal);
    const atLineStart = (rawStart === 0 || body[rawStart - 1] === '\n');
    const atLineEnd = (rawEnd >= body.length || body[rawEnd] === '\n');
    const isWholeBlock = (atLineStart && atLineEnd) || frag.includes('\n');
    const wrapped = isWholeBlock ? `${atLineStart ? '' : '\n'}${openTag}\n${frag.trim()}\n%%/loc%%${atLineEnd ? '' : '\n'}` : `${openTag}${frag}%%/loc%%`;
    nextBody = body.slice(0, rawStart) + wrapped + body.slice(rawEnd);
  } else {
    let curIdx = 0;
    const targetIdx = _YT_SEL_DRAFT.locIdx;
    nextBody = body.replace(/%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/g, (full, nOld, metaRaw, inner) => {
      const idx = curIdx++;
      if (idx !== targetIdx) return full;
      const meta = parseYtLocMeta(metaRaw);
      const openTag = formatYtLocOpenTag(_YT_SEL_DRAFT.locName, meta.done, noteVal, codeVal);
      return `${openTag}${inner}%%/loc%%`;
    });
  }

  closeYtLocAssignPop();
  hideYtLocTipNow();
  try { window.getSelection()?.removeAllRanges(); } catch {}
  await _persistYtMdKeepingScroll(fm + nextBody);
  showToast('Локация сохранена');
}

async function removeYtLocByIdx(targetIdx) {
  if (!YT_CUR_FILE) return;
  const { fm, body } = splitYtFrontmatter(YT_CUR_FILE.content);
  let curIdx = 0;
  const nextBody = body.replace(/%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/g, (full, nOld, metaRaw, inner) => {
    const idx = curIdx++;
    if (idx !== targetIdx) return full;
    return inner.replace(/^\r?\n/, '').replace(/\r?\n$/, '');
  });
  if (YT_SCENE_ACTIVE_IDX === targetIdx) YT_SCENE_ACTIVE_IDX = null;
  closeYtLocAssignPop();
  hideYtLocTipNow();
  await _persistYtMdKeepingScroll(fm + nextBody);
  showToast('Разметка локации снята');
}

let _YT_LOC_CUR = null;

function hideYtLocTipNow() {
  _YT_LOC_CUR = null;
  document.getElementById('yt-loc-tip')?.classList.remove('show');
}

function onYtLocClick(ev, el) {
  if (ev.target.closest('.yt-hl, .yt-wiki-link, a, button, summary')) return;
  const sel = window.getSelection();
  if (sel && !sel.isCollapsed && sel.toString().trim().length >= 2) return;
  ev.stopPropagation();
  if (_YT_LOC_CUR === el && document.getElementById('yt-loc-tip')?.classList.contains('show')) {
    hideYtLocTipNow();
    return;
  }
  showYtLocTipNow(el, ev);
}

function showYtLocTipNow(el, ev) {
  const idx = Number(el.dataset.locIdx);
  if (isNaN(idx)) return;
  _YT_LOC_CUR = el;
  const locName = el.dataset.locName || '';
  const codeTxt = el.dataset.locCode || '';
  const noteTxt = el.dataset.locNote || '';
  const isDone = el.dataset.locDone === '1';
  const colVar = ytLocColorVar(locName);
  const clone = el.cloneNode(true);
  clone.querySelectorAll('.yt-note-wrap, .yt-hl, .yt-loc-badge-mini').forEach(x => x.remove());
  const words = (clone.textContent || '').trim().split(/\s+/).filter(Boolean).length;
  const mins = words > 0 ? (words / 130).toFixed(1) : '0.0';

  const tip = document.getElementById('yt-loc-tip');
  tip.innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:5px;">
      <span style="display:inline-flex;align-items:center;gap:6px;font-weight:650;min-width:0;">
        <span class="yt-leg-dot" style="background:${colVar}"></span>
        ${codeTxt ? `<code style="font-size:0.74rem;padding:0 4px;">${esc(codeTxt)}</code>` : ''}
        <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(locName)}</span>
      </span>
      <span style="font-size:0.71rem;color:var(--sub);">${words} сл. · ~${mins}м</span>
    </div>
    <div style="font-size:0.79rem;color:${noteTxt?'var(--text)':'var(--sub)'};margin-bottom:7px;line-height:1.4;">${noteTxt ? esc(noteTxt) : '<em>Комментарий к съёмке не добавлен</em>'}</div>
    <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;padding-top:6px;border-top:1px solid var(--border);">
      <button type="button" class="${isDone?'btn-green':''}" style="padding:2px 8px;font-size:0.73rem;${isDone?'background:color-mix(in srgb,var(--green) 20%,var(--card));font-weight:650;':''}" onclick="toggleYtLocDone(${idx})">${SVG.check} ${isDone ? 'Снято' : 'Отметить снятым'}</button>
      <div style="display:inline-flex;gap:5px;">
        <button type="button" style="padding:2px 8px;font-size:0.73rem;" onclick="openYtLocEditPop(${idx})">Изменить</button>
        <button type="button" class="btn-red" style="padding:2px 7px;font-size:0.73rem;" onclick="removeYtLocByIdx(${idx})">Убрать</button>
      </div>
    </div>
  `;
  const r = el.getBoundingClientRect();
  tip.classList.add('show');
  const tw = tip.offsetWidth || 310;
  const th = tip.offsetHeight || 110;
  let left = ev ? ev.clientX + 12 : r.left;
  let top = r.top - th - 6;
  if (top < 10) top = Math.min(window.innerHeight - th - 10, (ev ? ev.clientY + 14 : r.bottom + 6));
  if (left + tw > window.innerWidth - 10) left = window.innerWidth - tw - 10;
  tip.style.left = Math.max(8, left) + 'px';
  tip.style.top = Math.max(8, top) + 'px';
}

function countYtSpokenWords(raw) {
  let t = String(raw || '').replace(/```[\s\S]*?```/g, ' ');
  t = t.replace(/%%[\s\S]*?%%/g, ' ');
  t = t.replace(/^[ \t]*>.*$/gm, ' ');
  t = t.replace(/\([ \t]*==(?:(?!==|\r?\n\r?\n)[\s\S])+?==[ \t]*\)/g, ' ');
  t = t.replace(/==(?:(?!==|\r?\n\r?\n)[\s\S])+?==/g, ' ');
  t = t.replace(/\[\[[^\]|]+\|([^\]]+)\]\]/g, '$1').replace(/\[\[([^\]]+)\]\]/g, '$1');
  t = t.replace(/<[^>]+>/g, ' ').replace(/https?:\/\/\S+/g, ' ');
  const m = t.match(/[A-Za-zА-Яа-яЁё0-9]+/g);
  return m ? m.length : 0;
}

function parseYtLocationsStats(md) {
  const { body } = splitYtFrontmatter(md);
  const totalWords = countYtSpokenWords(body);
  const re = /%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/g;
  const byMap = {};
  let totalFrags = 0, filmedFrags = 0, markedWords = 0, filmedWords = 0;
  let m;
  while ((m = re.exec(body)) !== null) {
    const name = m[1].trim();
    const meta = parseYtLocMeta(m[2]);
    const done = meta.done;
    const w = countYtSpokenWords(m[3]);
    totalFrags++;
    markedWords += w;
    if (done) { filmedFrags++; filmedWords += w; }
    const ent = byMap[name] || (byMap[name] = { name, colorVar: ytLocColorVar(name), frags: 0, filmedFrags: 0, words: 0, filmedWords: 0 });
    ent.frags++;
    ent.words += w;
    if (done) { ent.filmedFrags++; ent.filmedWords += w; }
  }
  const list = Object.values(byMap).sort((a, b) => (b.words - a.words) || (b.frags - a.frags));
  list.forEach(x => {
    x.mins = +(x.words / 130).toFixed(1);
    x.filmedMins = +(x.filmedWords / 130).toFixed(1);
    x.pct = x.words > 0 ? Math.round((x.filmedWords / x.words) * 100) : (x.frags > 0 ? Math.round((x.filmedFrags / x.frags) * 100) : 0);
  });
  const pctFilmed = markedWords > 0 ? Math.round((filmedWords / markedWords) * 100) : (totalFrags > 0 ? Math.round((filmedFrags / totalFrags) * 100) : 0);
  const pctMarked = totalWords > 0 ? Math.min(100, Math.round((markedWords / totalWords) * 100)) : 0;
  return {
    totalWords, markedWords, filmedWords,
    unmarkedWords: Math.max(0, totalWords - markedWords),
    totalFrags, filmedFrags, pctFilmed, pctMarked, list,
  };
}

function toggleYtStatsPanel() {
  YT_STATS_OPEN = !YT_STATS_OPEN;
  localStorage.setItem('plan_yt_stats_open', YT_STATS_OPEN ? '1' : '0');
  const scEl = document.querySelector('#view-youtube .yt-md-scroll');
  const prevTop = scEl ? scEl.scrollTop : 0;
  renderYoutubeStudio();
  const scEl2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scEl2) scEl2.scrollTop = prevTop;
}

function parseYtScenesList(md) {
  const { body } = splitYtFrontmatter(md);
  const re = /(```[\s\S]*?```)|^(#{1,6})[ \t]+([^\n]+?)[ \t]*$|%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/gm;
  let headingStack = [];
  const pushHeading = (lvl, rawTitle) => {
    const cleanT = String(rawTitle || '').replace(/%%[\s\S]*?%%/g, '').replace(/==([^=\n]+)==/g, '$1').replace(/\[\[[^\]|]+\|([^\]]+)\]\]/g, '$1').replace(/\[\[([^\]]+)\]\]/g, '$1').replace(/<[^>]+>/g, '').trim();
    if (!cleanT) return;
    headingStack = headingStack.filter(x => x.lvl < lvl);
    headingStack.push({ lvl, title: cleanT });
  };
  const scenes = [];
  let idx = 0;
  let m;
  while ((m = re.exec(body)) !== null) {
    if (m[1]) continue;
    if (m[2]) { pushHeading(m[2].length, m[3]); continue; }
    const locName = m[4].trim();
    const meta = parseYtLocMeta(m[5]);
    const inner = m[6] || '';
    const innerHeadRe = /^(#{1,6})[ \t]+([^\n]+?)[ \t]*$/gm;
    let hm;
    while ((hm = innerHeadRe.exec(inner)) !== null) {
      pushHeading(hm[1].length, hm[2]);
    }
    const w = countYtSpokenWords(inner);
    scenes.push({
      idx: idx++,
      locName,
      colorVar: ytLocColorVar(locName),
      done: meta.done,
      code: meta.code,
      note: meta.note,
      words: w,
      mins: +(w / 130).toFixed(1),
      headingPath: headingStack.map(x => x.title).join(' › '),
    });
  }
  return scenes;
}

function toggleYtScenesPanel() {
  YT_SCENES_OPEN = !YT_SCENES_OPEN;
  localStorage.setItem('plan_yt_scenes_open', YT_SCENES_OPEN ? '1' : '0');
  const scEl = document.querySelector('#view-youtube .yt-md-scroll');
  const prevTop = scEl ? scEl.scrollTop : 0;
  renderYoutubeStudio();
  const scEl2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scEl2) scEl2.scrollTop = prevTop;
}

function jumpToYtScene(idx) {
  YT_SCENE_ACTIVE_IDX = idx;
  const targetLoc = document.querySelector(`#view-youtube .yt-md-render [data-loc-idx="${idx}"]`);
  const needsUnfilter = targetLoc && (
    (YT_LOC_FILTER && YT_LOC_FILTER !== targetLoc.dataset.locName) ||
    (YT_HIDE_FILMED && targetLoc.dataset.locDone === '1')
  );
  if (needsUnfilter) {
    YT_LOC_FILTER = '';
    YT_HIDE_FILMED = false;
  }
  const scMap = document.querySelector('#view-youtube .yt-scenes-scroll');
  const prevMapTop = scMap ? scMap.scrollTop : 0;
  const scMd = document.querySelector('#view-youtube .yt-md-scroll');
  const prevMdTop = scMd ? scMd.scrollTop : 0;
  renderYoutubeStudio();
  const scMap2 = document.querySelector('#view-youtube .yt-scenes-scroll');
  if (scMap2) scMap2.scrollTop = prevMapTop;
  const scMd2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scMd2 && !needsUnfilter) scMd2.scrollTop = prevMdTop;

  const el = document.querySelector(`#view-youtube .yt-md-render [data-loc-idx="${idx}"]`);
  if (!el) return;
  el.scrollIntoView({ behavior: 'smooth', block: 'center' });
  el.classList.remove('yt-h-flash');
  void el.offsetWidth;
  el.classList.add('yt-h-flash');
  setTimeout(() => el.classList.remove('yt-h-flash'), 1300);
}

async function editYtLocCodePrompt(targetIdx, curCode) {
  if (!YT_CUR_FILE) return;
  const val = prompt('Кодовое название сцены (пусто — убрать):', curCode || '');
  if (val === null) return;
  const { fm, body } = splitYtFrontmatter(YT_CUR_FILE.content);
  let curIdx = 0;
  const nextBody = body.replace(/%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/g, (full, nOld, metaRaw, inner) => {
    const idx = curIdx++;
    if (idx !== targetIdx) return full;
    const meta = parseYtLocMeta(metaRaw);
    const openTag = formatYtLocOpenTag(nOld, meta.done, meta.note, val);
    return `${openTag}${inner}%%/loc%%`;
  });
  await _persistYtMdKeepingScroll(fm + nextBody);
  showToast('Код сцены обновлён');
}

async function toggleYtLocDone(targetIdx) {
  if (!YT_CUR_FILE) return;
  const { fm, body } = splitYtFrontmatter(YT_CUR_FILE.content);
  let curIdx = 0;
  let newDone = false;
  const nextBody = body.replace(/%%loc:([^|%\n]+?)((?:\|[^%\n]*?)?)%%([\s\S]*?)%%\/loc%%/g, (full, nOld, metaRaw, inner) => {
    const idx = curIdx++;
    if (idx !== targetIdx) return full;
    const meta = parseYtLocMeta(metaRaw);
    newDone = !meta.done;
    const openTag = formatYtLocOpenTag(nOld, newDone, meta.note, meta.code);
    return `${openTag}${inner}%%/loc%%`;
  });
  hideYtLocTipNow();
  await _persistYtMdKeepingScroll(fm + nextBody);
  showToast(newDone ? 'Фрагмент отмечен как снятый' : 'Отметка «Снято» снята');
}

function openYtLocEditPop(idx, anchorEl = null) {
  hideYtLocTipNow();
  const el = anchorEl || document.querySelector(`#view-youtube .yt-md-render [data-loc-idx="${idx}"]`);
  if (!el) return;
  const locEl = el.closest('[data-loc-idx]') || el;
  _YT_SEL_DRAFT = {
    mode: 'edit', locIdx: idx,
    locName: locEl.dataset.locName || 'За столом',
    code: locEl.dataset.locCode || '',
    note: locEl.dataset.locNote || '',
    preview: '',
  };
  renderYtLocAssignPop(locEl.getBoundingClientRect());
}

document.addEventListener('mousedown', (e) => {
  const pop = document.getElementById('yt-loc-assign-pop');
  if (pop && pop.classList.contains('show') && !e.target.closest('#yt-loc-assign-pop')) {
    closeYtLocAssignPop();
  }
  const tip = document.getElementById('yt-loc-tip');
  if (tip && tip.classList.contains('show') && !e.target.closest('#yt-loc-tip') && !e.target.closest('.yt-loc')) {
    hideYtLocTipNow();
  }
  const ctx = document.getElementById('yt-ctx-menu');
  if (ctx && ctx.classList.contains('show') && !e.target.closest('#yt-ctx-menu')) {
    closeYtCtxMenu();
  }
  const ppop = document.getElementById('yt-prod-add-pop');
  if (ppop && ppop.classList.contains('show') && !e.target.closest('#yt-prod-add-pop')) {
    closeYtProdAddPop();
  }
});

function setYtLocFilter(val) {
  YT_LOC_FILTER = (YT_LOC_FILTER === val && val !== '') ? '' : val;
  renderYoutubeStudio();
}

function toggleYtHideFilmed(checked) {
  YT_HIDE_FILMED = !!checked;
  applyYtLocFilterDom();
}

function applyYtLocFilterDom() {
  const root = document.querySelector('#view-youtube .yt-md-render');
  if (!root) return;
  const flt = YT_LOC_FILTER || '';
  const hideDone = !!YT_HIDE_FILMED;
  const children = [...root.children];
  if (!flt && !hideDone) {
    children.forEach(el => el.classList.remove('yt-filt-hidden'));
    root.querySelectorAll('.yt-loc-inline').forEach(sp => sp.classList.remove('yt-filt-hidden'));
    return;
  }

  const locMatches = (el) => {
    const nm = el.dataset.locName || '';
    const dn = el.dataset.locDone === '1';
    if (hideDone && dn) return false;
    if (flt === '__unmarked__') return false;
    if (flt && nm !== flt) return false;
    return true;
  };

  let headingStack = [];
  const revealHeadings = () => {
    headingStack.forEach(h => h.el.classList.remove('yt-filt-hidden'));
  };

  for (const el of children) {
    const tag = el.tagName;
    if (/^H[1-6]$/.test(tag)) {
      const lvl = Number(tag[1]);
      headingStack = headingStack.filter(x => x.lvl < lvl);
      headingStack.push({ lvl, el });
      el.classList.toggle('yt-filt-hidden', flt !== '');
      continue;
    }
    if (el.classList.contains('yt-loc-block')) {
      const ok = locMatches(el);
      el.classList.toggle('yt-filt-hidden', !ok);
      if (ok) revealHeadings();
      continue;
    }
    const inlines = [...el.querySelectorAll('.yt-loc-inline')];
    if (inlines.length) {
      let anyOk = false;
      inlines.forEach(sp => {
        const ok = locMatches(sp);
        sp.classList.toggle('yt-filt-hidden', !ok);
        if (ok) anyOk = true;
      });
      const showPar = anyOk || (flt === '__unmarked__');
      el.classList.toggle('yt-filt-hidden', !showPar);
      if (showPar) revealHeadings();
      continue;
    }
    const showUnmarked = (!flt || flt === '__unmarked__');
    el.classList.toggle('yt-filt-hidden', !showUnmarked);
    if (showUnmarked && flt === '__unmarked__') revealHeadings();
  }
}

function toggleYtHideNotes(btn) {
  YT_HIDE_NOTES = !YT_HIDE_NOTES;
  localStorage.setItem('plan_yt_hide_notes', YT_HIDE_NOTES ? '1' : '0');
  const box = document.querySelector('#view-youtube .yt-md-render');
  if (box) box.classList.toggle('yt-hide-notes', YT_HIDE_NOTES);
  if (btn) {
    btn.classList.toggle('btn-active', YT_HIDE_NOTES);
    btn.textContent = YT_HIDE_NOTES ? 'Показать заметки' : 'Скрыть заметки';
  }
}

async function loadYoutubeStudio(force = false) {
  if (!force && YT_DATA) { renderYoutubeStudio(); }
  try {
    const r = await fetch('/api/youtube/state');
    if (!r.ok) return;
    YT_DATA = await r.json();
    if (YT_SUBTAB === 'files' && (!YT_FILES || force)) {
      await loadYoutubeVaultFiles();
    }
    if (YT_SUBTAB === 'files' && !YT_CUR_FILE && YT_DATA.active_file) {
      await openYtVaultFile(YT_DATA.active_file, true);
      return;
    }
    renderYoutubeStudio();
  } catch (e) {
    const root = document.getElementById('yt-root');
    if (root) root.innerHTML = `<div class="set-card" style="color:var(--red);">Ошибка загрузки YouTube-студии: ${esc(e.message)}</div>`;
  }
}

async function loadYoutubeVaultFiles() {
  const r = await fetch('/api/youtube/vault_files');
  if (r.ok) YT_FILES = (await r.json()).files || [];
}

async function setYtSubtab(tab) {
  YT_SUBTAB = ['kanban', 'materials', 'files'].includes(tab) ? tab : 'kanban';
  localStorage.setItem('plan_yt_subtab', YT_SUBTAB);
  if (YT_SUBTAB === 'files' && !YT_FILES) await loadYoutubeVaultFiles();
  if (YT_SUBTAB === 'files' && !YT_CUR_FILE && YT_DATA && YT_DATA.active_file) {
    await openYtVaultFile(YT_DATA.active_file, true);
    return;
  }
  renderYoutubeStudio();
}

function renderYoutubeStudio() {
  const root = document.getElementById('yt-root');
  if (!root || !YT_DATA) return;
  const projects = YT_DATA.projects || [];
  const materials = YT_DATA.materials || [];
  const inboxCnt = materials.filter(m => !m.project_id && !m.used).length;
  const activeProjCnt = projects.filter(p => p.stage !== 'done').length;

  let bodyHtml = '';
  if (YT_SUBTAB === 'kanban') bodyHtml = renderYtKanbanHtml(projects, materials);
  else if (YT_SUBTAB === 'materials') bodyHtml = renderYtMaterialsHtml(projects, materials);
  else bodyHtml = renderYtFilesHtml(projects);

  root.innerHTML = `
    <div class="yt-top">
      <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;">
        <div class="h-tabs">
          <button type="button" class="h-tab ${YT_SUBTAB==='kanban'?'active':''}" onclick="setYtSubtab('kanban')">Канбан проектов (${activeProjCnt})</button>
          <button type="button" class="h-tab ${YT_SUBTAB==='materials'?'active':''}" onclick="setYtSubtab('materials')">Материалы и Идеи (${materials.length}${inboxCnt ? ' · нов. ' + inboxCnt : ''})</button>
          <button type="button" class="h-tab ${YT_SUBTAB==='files'?'active':''}" onclick="setYtSubtab('files')">Файлы videos/ (Obsidian)</button>
        </div>
      </div>
      <div style="display:flex;gap:7px;flex-wrap:wrap;align-items:center;">
        <button type="button" onclick="openYtLikedModal()">${SVG.star} Из liked_news</button>
        <button type="button" onclick="syncYtVideoBan('import', this)" title="Подтянуть новые карточки из ~/vault-git/videos/videoBan.md">${SVG.refresh} Из videoBan</button>
        <button type="button" onclick="syncYtVideoBan('export', this)" title="Записать текущий канбан в ~/vault-git/videos/videoBan.md и запушить в GitHub">${SVG.upload} В videoBan</button>
        <button type="button" class="btn-active" onclick="quickNewYtProjectPrompt()">+ Новый проект</button>
      </div>
    </div>
    ${bodyHtml}
  `;
  if (YT_SUBTAB === 'files' && !YT_FILE_EDIT_MODE) {
    enhanceYtBlockquotes();
    applyYtLocFilterDom();
  }
}

function _ytBqStoreKey() {
  return 'plan_yt_bq_collapsed:' + (YT_CUR_FILE ? YT_CUR_FILE.rel_path : '');
}

function _loadYtBqCollapsed() {
  try { return new Set(JSON.parse(localStorage.getItem(_ytBqStoreKey()) || '[]')); }
  catch { return new Set(); }
}

function enhanceYtBlockquotes() {
  const root = document.querySelector('#view-youtube .yt-md-render');
  if (!root || !YT_CUR_FILE) return;
  const collapsed = _loadYtBqCollapsed();
  const bqs = [...root.querySelectorAll('blockquote')];
  bqs.forEach((bq, idx) => {
    if (bq.closest('details.yt-bq-note')) return;
    const rawTxt = (bq.textContent || '').replace(/\s+/g, ' ').trim();
    const preview = rawTxt ? ('— ' + rawTxt.slice(0, 62) + (rawTxt.length > 62 ? '…' : '')) : '';
    const det = document.createElement('details');
    det.className = 'yt-bq-note';
    det.open = !collapsed.has(idx);
    const sum = document.createElement('summary');
    sum.setAttribute('data-preview', preview);
    sum.innerHTML = '<svg class="yt-bq-chev" viewBox="0 0 24 24"><polyline points="9 18 15 12 9 6"/></svg>';
    const body = document.createElement('div');
    body.className = 'yt-bq-body';
    bq.parentNode.insertBefore(det, bq);
    while (bq.firstChild) body.appendChild(bq.firstChild);
    bq.remove();
    det.appendChild(sum);
    det.appendChild(body);
    det.addEventListener('toggle', () => {
      const set = _loadYtBqCollapsed();
      if (det.open) set.delete(idx); else set.add(idx);
      try { localStorage.setItem(_ytBqStoreKey(), JSON.stringify([...set])); } catch {}
    });
  });
}

function setYtFileFilter(flt) {
  YT_FILE_FILTER = flt;
  localStorage.setItem('plan_yt_file_filter', flt);
  renderYoutubeStudio();
}

async function toggleYtActiveFile(relPath) {
  if (!YT_DATA) return;
  const next = (YT_DATA.active_file === relPath) ? '' : relPath;
  const r = await fetch('/api/youtube/active_file', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: next }),
  });
  if (!r.ok) return showToast('Не удалось обновить актуальный файл');
  const d = await r.json();
  YT_DATA.active_file = d.active_file || '';
  renderYoutubeStudio();
  showToast(YT_DATA.active_file ? 'Отмечен как актуальный — будет открываться по умолчанию' : 'Снята отметка «актуальный»');
}

function renderYtKanbanHtml(projects, materials) {
  const stages = YT_DATA.stages || [];
  const matCountByProj = {};
  materials.forEach(m => {
    const pids = (m.project_ids && m.project_ids.length) ? m.project_ids : (m.project_id ? [m.project_id] : []);
    pids.forEach(pid => { matCountByProj[pid] = (matCountByProj[pid] || 0) + 1; });
  });

  const mobStageTabs = `<div class="yt-mob-stages">${stages.map(st => {
    const cnt = projects.filter(p => p.stage === st.key).length;
    return `<button type="button" class="h-tab ${YT_MOB_STAGE===st.key?'active':''}" style="white-space:nowrap;flex-shrink:0;" onclick="YT_MOB_STAGE='${st.key}';localStorage.setItem('plan_yt_mob_stage','${st.key}');renderYoutubeStudio()">${esc(st.label)} (${cnt})</button>`;
  }).join('')}</div>`;
  return mobStageTabs + `<div class="yt-kanban">
    ${stages.map(st => {
      const col = YT_STAGE_COLORS[st.key] || 'var(--accent)';
      const cards = projects.filter(p => p.stage === st.key);
      const addBox = st.key === 'idea'
        ? `<div class="col-add" style="padding:7px;">
            <div class="col-add-row">
              <input type="text" id="yt-quick-idea" placeholder="Быстрая идея видео..." onkeydown="if(event.key==='Enter')quickAddYtIdea()">
              <button type="button" onclick="quickAddYtIdea()">+</button>
            </div>
          </div>`
        : '';
      return `<div class="yt-col ${YT_MOB_STAGE===st.key?'mob-active':''}" style="--yc:${col}"
        ondragover="event.preventDefault();this.classList.add('drag-over')"
        ondragleave="this.classList.remove('drag-over')"
        ondrop="onYtKanbanDrop(event,'${st.key}',this)">
        <div class="yt-col-head">
          <span>${esc(st.label)}</span>
          <span class="cnt">${cards.length}</span>
        </div>
        ${addBox}
        <div class="yt-col-body">
          ${cards.map(p => {
            const mCnt = matCountByProj[p.id] || 0;
            const sCnt = (p.script_files || []).length;
            const chk = p.checklist || [];
            const chkDone = chk.filter(x => x.done).length;
            return `<div class="yt-pcard" style="--yc:${col}" draggable="true"
              ondragstart="event.dataTransfer.setData('text/yt-proj', String(${p.id}))"
              onclick="openYtProjectModal(${p.id})">
              <div class="yt-pcard-title">${esc(p.title)}</div>
              ${p.summary ? `<div class="yt-pcard-sum">${esc(p.summary)}</div>` : ''}
              <div class="yt-pcard-meta">
                ${p.priority === 3 ? '<span class="badge badge-prio-3">Высокий</span>' : ''}
                ${sCnt ? `<span class="badge" title="Привязанные сценарии/файлы">${SVG.book} ${sCnt}</span>` : ''}
                ${mCnt ? `<span class="badge" title="Привязанные материалы">${SVG.link} ${mCnt}</span>` : ''}
                ${chk.length ? `<span class="badge" style="${chkDone===chk.length?'color:var(--green);border-color:var(--green);':''}">${SVG.check} ${chkDone}/${chk.length}</span>` : ''}
                ${p.target_date ? `<span class="badge badge-sched">${SVG.cal} ${esc(p.target_date)}</span>` : ''}
              </div>
            </div>`;
          }).join('') || '<div style="font-size:0.76rem;color:var(--sub);padding:8px 4px;opacity:0.7;">Пусто — перетащи сюда карточку</div>'}
        </div>
      </div>`;
    }).join('')}
  </div>`;
}

function renderYtMaterialsHtml(projects, materials) {
  const projMap = {};
  projects.forEach(p => { projMap[p.id] = p; });
  const matPids = (m) => (m.project_ids && m.project_ids.length) ? m.project_ids : (m.project_id ? [m.project_id] : []);
  const q = (YT_MAT_SEARCH || '').trim().toLowerCase();
  const inboxCnt = materials.filter(m => matPids(m).length === 0).length;

  let list = materials.filter(m => {
    const pids = matPids(m);
    if (YT_MAT_HIDE_USED && m.used) return false;
    if (YT_MAT_FILTER === 'inbox' && pids.length > 0) return false;
    if (typeof YT_MAT_FILTER === 'number' && !pids.includes(YT_MAT_FILTER)) return false;
    if (q && !`${m.title} ${m.summary} ${m.notes} ${m.tags} ${m.url}`.toLowerCase().includes(q)) return false;
    return true;
  });

  const activeProjs = projects.filter(p => p.stage !== 'done');
  const doneProjs = projects.filter(p => p.stage === 'done');
  const projOpts = `<option value="">— Неразобранное (входящие) —</option>` +
    activeProjs.map(p => `<option value="${p.id}">${esc(p.title)}</option>`).join('') +
    (doneProjs.length ? `<optgroup label="Готово">` + doneProjs.map(p => `<option value="${p.id}">${esc(p.title)}</option>`).join('') + `</optgroup>` : '');

  const sideItem = (val, label, cnt, droppable = true) => {
    const isAct = (YT_MAT_FILTER === val);
    const valJs = typeof val === 'number' ? String(val) : `'${val}'`;
    const dropAttrs = droppable
      ? `ondragover="event.preventDefault();this.classList.add('drag-over')" ondragleave="this.classList.remove('drag-over')" ondrop="onYtMatDropOnProj(event, ${val === 'inbox' ? 'null' : (typeof val === 'number' ? val : 'null')}, this)"`
      : '';
    return `<div class="yt-side-item ${isAct?'active':''}" ${dropAttrs} onclick="YT_MAT_FILTER=${valJs};renderYoutubeStudio()">
      <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(label)}</span>
      <span class="cnt">${cnt}</span>
    </div>`;
  };

  return `<div class="yt-mat-shell">
    <aside class="yt-mat-side">
      <div style="font-size:0.73rem;color:var(--sub);padding:2px 6px 5px;font-weight:600;">ФИЛЬТР И РАСПРЕДЕЛЕНИЕ</div>
      ${sideItem('all', 'Все материалы', materials.length, false)}
      ${sideItem('inbox', 'Неразобранные', inboxCnt, true)}
      <div style="font-size:0.71rem;color:var(--sub);padding:8px 6px 3px;font-weight:600;border-top:1px solid var(--border);margin-top:4px;">ПРОЕКТЫ (перетащи сюда)</div>
      ${activeProjs.map(p => sideItem(p.id, p.title, materials.filter(m => matPids(m).includes(p.id)).length, true)).join('') || '<div style="font-size:0.75rem;color:var(--sub);padding:4px 6px;">Нет активных проектов</div>'}
    </aside>

    <div>
      <div class="set-card" style="padding:11px 13px;margin-bottom:11px;">
        <div style="display:flex;gap:7px;flex-wrap:wrap;margin-bottom:7px;">
          <input type="text" id="yt-add-m-title" placeholder="Название статьи / идеи / тезиса..." style="flex:1.4;min-width:190px;" onkeydown="if(event.key==='Enter')addYtMaterialFromForm()">
          <input type="text" id="yt-add-m-url" placeholder="Ссылка https://... (необяз., клиппинг скачается в фоне)" style="flex:1.4;min-width:200px;" onkeydown="if(event.key==='Enter')addYtMaterialFromForm()">
          <select id="yt-add-m-proj" style="max-width:220px;">${projOpts}</select>
          <button type="button" class="btn-active" onclick="addYtMaterialFromForm()">+ Добавить</button>
        </div>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
          <input type="text" value="${esc(YT_MAT_SEARCH)}" placeholder="Поиск по материалам..." style="flex:1;min-width:180px;" oninput="YT_MAT_SEARCH=this.value;renderYoutubeStudio()">
          <label style="display:inline-flex;align-items:center;gap:5px;font-size:0.79rem;color:var(--sub);cursor:pointer;">
            <input type="checkbox" ${YT_MAT_HIDE_USED?'checked':''} style="width:auto;" onchange="YT_MAT_HIDE_USED=this.checked;renderYoutubeStudio()"> Скрыть использованные
          </label>
        </div>
      </div>

      ${list.map(m => {
        const pids = matPids(m);
        const domain = m.url ? m.url.replace(/^https?:\/\/(?:www\.)?/, '').split('/')[0] : '';
        const srcRu = { digest: 'дайджест', liked_news: 'liked_news', clip: 'клиппинг', manual: 'вручную' }[m.source] || m.source;
        const availProjs = projects.filter(p => !pids.includes(p.id));
        const chipsHtml = pids.map(pid => {
          const po = projMap[pid];
          return po ? `<span class="yt-proj-chip"><span style="cursor:pointer;" onclick="openYtProjectModal(${pid})">${esc(po.title.slice(0,30))}</span><span style="cursor:pointer;color:var(--red);font-weight:700;" title="Отвязать от проекта" onclick="removeYtMaterialProject(${m.id}, ${pid})">×</span></span>` : '';
        }).join('');
        return `<div class="yt-mat-card ${m.used?'is-used':''}" draggable="true" ondragstart="event.dataTransfer.setData('text/yt-mat', String(${m.id}))">
          <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:10px;flex-wrap:wrap;">
            <div style="flex:1;min-width:220px;">
              <div style="display:flex;align-items:center;gap:7px;">
                <button type="button" class="chk-btn ${m.used?'checked':''}" title="Отметить как использованный в сценарии" onclick="toggleYtMatUsed(${m.id}, ${m.used?0:1})">${SVG.check}</button>
                ${m.url ? `<a class="h-row-title" href="${esc(m.url)}" target="_blank">${esc(m.title)}</a>` : `<span class="h-row-title">${esc(m.title)}</span>`}
              </div>
              ${m.summary ? `<div style="font-size:0.81rem;color:var(--muted);margin:6px 0 4px;line-height:1.45;">${esc(m.summary.slice(0, 360))}${m.summary.length > 360 ? '…' : ''}</div>` : ''}
              ${m.notes ? `<div style="font-size:0.78rem;color:var(--accent);margin-bottom:4px;">Заметка: ${esc(m.notes)}</div>` : ''}
              <div class="t-meta">
                ${chipsHtml}
                <span class="badge">${esc(srcRu)}</span>
                ${domain ? `<span class="badge">${esc(domain)}</span>` : ''}
                ${m.vault_rel_path ? `<span class="badge" style="color:var(--green);border-color:var(--green);cursor:pointer;" onclick="openYtClipViewer(${jsArg(m.vault_rel_path)}, ${jsArg(m.title)})">${SVG.book} Читать клиппинг</span>` : ''}
                <span style="font-size:0.73rem;color:var(--sub);">${esc((m.created_at||'').slice(0,10))}</span>
              </div>
            </div>
            <div style="display:flex;flex-direction:column;gap:5px;align-items:flex-end;">
              <select style="max-width:215px;padding:4px 7px;font-size:0.78rem;" onchange="if(this.value){addYtMaterialProject(${m.id}, Number(this.value));this.value='';}">
                <option value="">+ Привязать к проекту...</option>
                ${availProjs.map(p => `<option value="${p.id}">${esc(p.title)}</option>`).join('')}
              </select>
              <div style="display:flex;gap:5px;">
                ${pids.length === 0 ? `<button type="button" style="padding:3px 8px;font-size:0.74rem;" title="Создать новую карточку в «Идея» и привязать этот материал" onclick="promoteYtMatToProject(${m.id})">+ В идею</button>` : ''}
                <button type="button" style="padding:3px 7px;font-size:0.74rem;" title="Добавить заметку" onclick="editYtMatNote(${m.id}, ${jsArg(m.notes||'')})">${SVG.edit}</button>
                <button type="button" class="btn-ghost" style="color:var(--red);padding:3px 6px;" title="Удалить материал" onclick="deleteYtMat(${m.id})">✕</button>
              </div>
            </div>
          </div>
        </div>`;
      }).join('') || '<div class="set-card" style="font-size:0.84rem;color:var(--sub);">Материалов по этому фильтру пока нет. Добавляй статьи кнопкой «Для YouTube» прямо из дайджеста на Главной, кнопкой «Из liked_news» сверху или формой выше.</div>'}
    </div>
  </div>`;
}

function renderYtFilesHtml(projects) {
  const files = YT_FILES || [];
  const activeRel = (YT_DATA && YT_DATA.active_file) || '';
  const isMainFile = (f) => (f.projects || []).some(pr => pr.is_main);
  const mainCnt = files.filter(isMainFile).length;
  const q = (YT_FILE_SEARCH || '').trim().toLowerCase();
  const filtered = files.filter(f => {
    if (YT_FILE_FILTER === 'main' && !isMainFile(f)) return false;
    if (YT_FILE_FILTER === 'unlinked' && f.projects.length > 0) return false;
    if (YT_FILE_FILTER === 'linked' && f.projects.length === 0) return false;
    if (YT_FILE_FILTER === 'nonempty' && f.words === 0) return false;
    if (YT_FILE_FILTER === 'done' && !f.folder.startsWith('done')) return false;
    if (q && !`${f.rel_path} ${f.name} ${f.preview}`.toLowerCase().includes(q)) return false;
    return true;
  });

  const isCurActive = !!(YT_CUR_FILE && activeRel === YT_CUR_FILE.rel_path);
  const curActiveBtn = YT_CUR_FILE
    ? `<button type="button" class="${isCurActive?'btn-active':''}" style="padding:3px 9px;font-size:0.75rem;" title="${isCurActive?'Открывается по умолчанию (клик — снять)':'Сделать актуальным — будет открываться по умолчанию'}" onclick="toggleYtActiveFile(${jsArg(YT_CUR_FILE.rel_path)})">${isCurActive ? SVG.star.replace('class="ico ico-sm"', 'class="ico ico-sm" style="fill:currentColor;"') : SVG.star} <span>${isCurActive ? 'Актуальный' : 'В актуальные'}</span></button>`
    : '';
  const curFileMeta = YT_CUR_FILE ? files.find(x => x.rel_path === YT_CUR_FILE.rel_path) : null;
  const singleProj = (curFileMeta && (curFileMeta.projects || []).length === 1) ? curFileMeta.projects[0] : null;
  const makeMainBtn = (singleProj && !singleProj.is_main)
    ? `<button type="button" style="padding:3px 8px;font-size:0.75rem;" title="Назначить основным сценарием проекта «${esc(singleProj.title)}»" onclick="setYtMainScript(${singleProj.id}, ${jsArg(YT_CUR_FILE.rel_path)}).then(()=>loadYoutubeVaultFiles()).then(renderYoutubeStudio)">Сделать основным</button>`
    : '';

  const toggleSideBtn = `<button type="button" style="padding:3px 9px;font-size:0.75rem;flex-shrink:0;" onclick="YT_FILES_SIDEBAR_HIDDEN=!YT_FILES_SIDEBAR_HIDDEN;localStorage.setItem('plan_yt_files_hidden',YT_FILES_SIDEBAR_HIDDEN?'1':'0');renderYoutubeStudio()">${YT_FILES_SIDEBAR_HIDDEN ? 'Файлы' : 'Скрыть файлы'}</button>`;
  const toggleToolsBtn = `<button type="button" class="${!YT_TOOLS_HIDDEN?'btn-active':''}" style="padding:3px 9px;font-size:0.75rem;flex-shrink:0;" onclick="toggleYtToolsSidebar()">Инструменты</button>`;
  const zoomCtrl = `<span class="yt-zoom-grp" title="Масштаб текста сценария"><button type="button" onclick="stepYtFont(-10)">A−</button><span id="yt-zoom-lbl" onclick="resetYtFont()" title="Сбросить на 100%">${YT_FONT_SCALE}%</span><button type="button" onclick="stepYtFont(10)">A+</button></span>`;
  const hideNotesBtn = `<button type="button" class="${YT_HIDE_NOTES?'btn-active':''}" style="padding:3px 9px;font-size:0.75rem;" onclick="toggleYtHideNotes(this)">${YT_HIDE_NOTES ? 'Показать заметки' : 'Скрыть заметки'}</button>`;
  const viewerHtml = YT_CUR_FILE
    ? (() => {
      const st = parseYtHighlightsStats(YT_CUR_FILE.content);
      const lst = parseYtLocationsStats(YT_CUR_FILE.content);
      const scenes = parseYtScenesList(YT_CUR_FILE.content);
      const curProjLinks = (curFileMeta && curFileMeta.projects) || [];

      const showScenes = (YT_SCENES_OPEN && !YT_FILE_EDIT_MODE);
      const effProdPath = getActiveYtProdPath();
      const prodLoaded = (YT_PROD_DATA && YT_PROD_PATH === effProdPath) ? YT_PROD_DATA : null;
      const prodPct = (prodLoaded && prodLoaded.total_items > 0) ? Math.round((prodLoaded.done_items / prodLoaded.total_items) * 100) : 0;

      let sideInnerHtml = '';
      if (showScenes) {
        if (YT_SIDE_TAB === 'prod') {
          sideInnerHtml = renderYtProdSidebarContent(prodLoaded, effProdPath);
        } else {
          let lastH = null;
          const scenesBodyHtml = scenes.map(sc => {
            const hHtml = (sc.headingPath && sc.headingPath !== lastH)
              ? `<div class="yt-sc-hdr">${esc(sc.headingPath)}</div>`
              : '';
            lastH = sc.headingPath || lastH;
            const isAct = (YT_SCENE_ACTIVE_IDX === sc.idx);
            const codeDisp = sc.code || `сцена #${sc.idx + 1}`;
            return `${hHtml}<div class="yt-sc-item ${sc.done?'done':''} ${isAct?'active':''}" style="--lc:${sc.colorVar}">
              <div class="yt-sc-row" onclick="jumpToYtScene(${sc.idx})">
                <button type="button" class="chk-btn ${sc.done?'checked':''}" style="width:15px;height:15px;min-width:15px;margin-top:0;" title="${sc.done?'Снять отметку':'Отметить снятой'}" onclick="event.stopPropagation();toggleYtLocDone(${sc.idx})">${SVG.check}</button>
                <span class="yt-sc-code ${sc.code?'':'empty'}" title="${esc(codeDisp)}">${esc(codeDisp)}</span>
                <span class="yt-sc-loc">${esc(sc.locName)}</span>
                <span class="yt-sc-min">~${sc.mins}м</span>
              </div>
              ${isAct ? `<div class="yt-sc-detail">
                <div style="color:${sc.note?'var(--text)':'var(--sub)'};">${sc.note ? esc(sc.note) : '<em>Комментарий к съёмке не добавлен</em>'}</div>
                <div style="font-size:0.68rem;color:var(--sub);margin-top:3px;">${sc.words} сл. (~${sc.mins} мин)</div>
                <div class="yt-sc-acts">
                  <button type="button" onclick="editYtLocCodePrompt(${sc.idx}, ${jsArg(sc.code)})">Код</button>
                  <button type="button" onclick="openYtLocEditPop(${sc.idx})">Изменить</button>
                  <button type="button" class="btn-red" onclick="removeYtLocByIdx(${sc.idx})">Убрать</button>
                </div>
              </div>` : ''}
            </div>`;
          }).join('') || '<div style="font-size:0.76rem;color:var(--sub);padding:10px 4px;line-height:1.45;">Пока нет размеченных сцен. Выдели фрагмент текста и назначь ему локацию съёмки.</div>';
          sideInnerHtml = `<div class="yt-scenes-scroll">${scenesBodyHtml}</div>`;
        }
      }
      const scenesSideHtml = showScenes ? `
        <aside class="yt-scenes-side">
          <div class="yt-scenes-head">
            <div class="yt-side-tabs">
              <button type="button" class="yt-side-tab ${YT_SIDE_TAB==='scenes'?'active':''}" onclick="openYtSideTab('scenes')">Сцены (${lst.filmedFrags}/${scenes.length})</button>
              <button type="button" class="yt-side-tab ${YT_SIDE_TAB==='prod'?'active':''}" onclick="openYtSideTab('prod')">Произв.${prodLoaded ? ` (${prodLoaded.done_items}/${prodLoaded.total_items})` : ''}</button>
            </div>
            <button type="button" class="btn-ghost" style="padding:1px 5px;" title="Свернуть боковую панель" onclick="toggleYtScenesPanel()">✕</button>
          </div>
          ${sideInnerHtml}
        </aside>` : '';

      const floatLegendHtml = (!YT_FILE_EDIT_MODE && st.total > 0) ? `
        <div class="yt-float-legend" title="Легенда выделений ==...==">
          <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--accent)"></span>Монтаж</span>
          <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--red)"></span>Съёмка</span>
          <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--green)"></span>Готово</span>
          <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--yt-partial)"></span>Не то</span>
          <div style="border-top:1px solid var(--border);margin-top:2px;padding-top:4px;color:var(--text);font-weight:650;">
            <span class="yt-hl-prog-short">${st.done}/${st.total}${st.partial ? ' (~' + st.partial + ')' : ''}</span>
          </div>
        </div>` : '';

      const toolsSideHtml = `
        <aside class="yt-tools-side">
          <div class="yt-ts-sec">
            <div class="yt-ts-lbl"><span>Отображение</span><span id="yt-sync-ind" style="font-weight:400;text-transform:none;letter-spacing:0;"></span></div>
            <div class="yt-ts-row">
              ${zoomCtrl}
              ${curActiveBtn}
            </div>
            <div class="yt-ts-row">
              <select style="width:100%;font-size:0.75rem;padding:3px 8px;" title="Шрифт текста сценария" onchange="saveYtScriptFontQuick(this.value)">
                ${Object.entries(_UI_FONT_MAP).map(([fk]) => `<option value="${fk}" ${(UI_FONTS?.yt_script||'system')===fk?'selected':''}>Шрифт: ${esc((UI_FONT_LABELS[fk]||fk))}</option>`).join('')}
              </select>
            </div>
            ${!YT_FILE_EDIT_MODE ? `<div class="yt-ts-row">${hideNotesBtn}</div>` : ''}
          </div>

          <div class="yt-ts-sec">
            <div class="yt-ts-lbl"><span>Проект</span></div>
            ${curProjLinks.length ? `<div class="yt-ts-row">${curProjLinks.map(pr => `<span class="badge" style="${pr.is_main?'color:var(--green);border-color:var(--green);':'color:var(--accent);border-color:var(--accent);'}cursor:pointer;" onclick="openYtProjectModal(${pr.id})">${pr.is_main?'осн. · ':''}${esc(pr.title.slice(0,28))}</span>`).join('')}</div>` : ''}
            <select style="width:100%;font-size:0.77rem;padding:4px 8px;" onchange="if(this.value){linkFileToYtProject(Number(this.value), ${jsArg(YT_CUR_FILE.rel_path)});this.value='';}">
              <option value="">+ Привязать к проекту...</option>
              ${projects.map(p => `<option value="${p.id}">${esc(p.title)}</option>`).join('')}
            </select>
            <div class="yt-ts-row">
              ${makeMainBtn}
              <button type="button" style="padding:3px 9px;font-size:0.75rem;" onclick="createProjectFromVaultFile(${jsArg(YT_CUR_FILE.rel_path)}, ${jsArg(YT_CUR_FILE.name)})">+ Новый проект</button>
            </div>
          </div>

          ${!YT_FILE_EDIT_MODE ? `
            <div class="yt-ts-sec">
              <div class="yt-ts-lbl">
                <span>Производство</span>
                ${prodLoaded ? `<strong style="color:${prodPct===100?'var(--green)':'var(--text)'};text-transform:none;letter-spacing:0;">${prodPct}% (${prodLoaded.done_items}/${prodLoaded.total_items})</strong>` : ''}
              </div>
              <select style="width:100%;font-size:0.75rem;padding:4px 8px;" title="Файл производства для текущего сценария" onchange="selectYtProdFileForCurrent(this.value)">
                <option value="">— Выбрать файл производства —</option>
                ${files.map(f => `<option value="${esc(f.rel_path)}" ${effProdPath===f.rel_path?'selected':''}>${esc(f.name)}${f.folder ? ' (' + esc(f.folder) + ')' : ''}</option>`).join('')}
              </select>
              ${prodLoaded ? `
                <div class="yt-lstat-bar" style="height:5px;margin-top:0;"><div style="width:${prodPct}%;"></div></div>
                <button type="button" class="btn-active" style="width:100%;justify-content:center;padding:4px 9px;font-size:0.75rem;" onmousedown="event.preventDefault()" onclick="openYtProdAddFromSelection()" title="Добавить пункт в файл производства и вставить ссылку в сценарий (ПКМ или Alt+P)">+ В производство (ПКМ / Alt+P)</button>
                <div class="yt-ts-row">
                  <button type="button" class="${(YT_SCENES_OPEN && YT_SIDE_TAB==='prod')?'btn-active':''}" style="flex:1;justify-content:center;padding:4px 8px;font-size:0.74rem;" onclick="toggleYtProdSidebar()">${(YT_SCENES_OPEN && YT_SIDE_TAB==='prod') ? 'Скрыть чеклист' : 'Панель чеклистов'}</button>
                  <button type="button" style="padding:4px 8px;font-size:0.74rem;" title="Открыть файл производства" onclick="openYtVaultFile(${jsArg(effProdPath)})">Файл</button>
                </div>
              ` : `
                <button type="button" style="width:100%;justify-content:center;padding:4px 9px;font-size:0.75rem;" onclick="createYtProdFilePrompt()">+ Создать файл производства</button>
                <div style="font-size:0.71rem;color:var(--sub);line-height:1.4;">Выбери или создай .md файл со своими <code># Категориями</code> — ссылки и чекбоксы подтянутся автоматически.</div>
              `}
            </div>

            <div class="yt-ts-sec yt-side-legend-sec">
              <div class="yt-ts-lbl">
                <span>Заметки ==...==</span>
                ${st.total ? `<span class="yt-hl-prog-full" style="text-transform:none;letter-spacing:0;color:var(--text);">Вставлено: ${st.done}/${st.total}${st.partial ? ' · не то: ' + st.partial : ''}</span>` : ''}
              </div>
              <div class="yt-side-legend">
                <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--accent)"></span>Монтаж</span>
                <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--red)"></span>Съёмка</span>
                <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--green)"></span>Готово</span>
                <span class="yt-leg-it"><span class="yt-leg-dot" style="background:var(--yt-partial)"></span>Не то</span>
              </div>
            </div>

            <div class="yt-ts-sec">
              <div class="yt-ts-lbl">
                <span>Съёмка и локации</span>
                ${lst.totalFrags ? `<strong style="color:${lst.pctFilmed===100?'var(--green)':'var(--text)'};text-transform:none;letter-spacing:0;">${lst.pctFilmed}% (${lst.filmedFrags}/${lst.totalFrags})</strong>` : ''}
              </div>
              ${lst.totalFrags ? `
                <div>
                  <div class="yt-lstat-bar" style="height:5px;margin-top:0;"><div style="width:${lst.pctFilmed}%;"></div></div>
                  <div style="font-size:0.7rem;color:var(--sub);margin-top:4px;">
                    Размечено: <strong style="color:var(--text);">${lst.pctMarked}%</strong> · ${lst.filmedWords}/${lst.markedWords} сл. (~${(lst.filmedWords/130).toFixed(1)}/${(lst.markedWords/130).toFixed(1)}м)
                  </div>
                </div>
                <button type="button" style="width:100%;justify-content:center;padding:4px 9px;font-size:0.75rem;" onmousedown="event.preventDefault()" onclick="openYtLocForCurrentSelection(true)" title="Назначить локацию выделенному фрагменту текста (клавиши Option+L / Alt+L)">+ Локация к выделению (Alt+L)</button>
                <button type="button" class="${YT_SCENES_OPEN?'btn-active':''}" style="width:100%;justify-content:center;padding:4px 9px;font-size:0.76rem;" onclick="toggleYtScenesPanel()">${SVG.tasks} ${YT_SCENES_OPEN ? 'Скрыть карту сцен' : 'Открыть карту сцен'} (${scenes.length})</button>
                <label style="display:inline-flex;align-items:center;gap:6px;font-size:0.77rem;color:var(--muted);cursor:pointer;">
                  <input type="checkbox" ${YT_HIDE_FILMED?'checked':''} style="width:auto;" onchange="toggleYtHideFilmed(this.checked)"> Скрыть снятые фрагменты
                </label>
                <div style="display:flex;flex-direction:column;gap:5px;">
                  <div class="yt-ts-loc-item ${!YT_LOC_FILTER?'active':''}" style="--lc:var(--accent)" onclick="setYtLocFilter('')">
                    <div class="yt-ts-loc-top"><strong>Весь текст</strong><span class="yt-ts-loc-sub">${lst.totalWords} сл. (~${(lst.totalWords/130).toFixed(1)}м)</span></div>
                  </div>
                  ${lst.list.map(x => `
                    <div class="yt-ts-loc-item ${YT_LOC_FILTER===x.name?'active':''}" style="--lc:${x.colorVar}" onclick="setYtLocFilter(${jsArg(x.name)})" title="Показать только фрагменты этой локации">
                      <div class="yt-ts-loc-top">
                        <span style="display:inline-flex;align-items:center;gap:5px;font-weight:650;color:var(--text);"><span class="yt-leg-dot" style="background:${x.colorVar}"></span>${esc(x.name)}</span>
                        <strong style="color:${x.pct===100?'var(--green)':'var(--text)'};">${x.pct}%</strong>
                      </div>
                      <div class="yt-ts-loc-sub">${x.filmedFrags}/${x.frags} фрагм. · ${x.words} сл. (~${x.mins}м)</div>
                      <div class="yt-lstat-bar"><div style="width:${x.pct}%;"></div></div>
                    </div>
                  `).join('')}
                  <div class="yt-ts-loc-item ${YT_LOC_FILTER==='__unmarked__'?'active':''}" style="--lc:var(--sub)" onclick="setYtLocFilter('__unmarked__')">
                    <div class="yt-ts-loc-top"><strong>Без локации</strong><span class="yt-ts-loc-sub">${lst.unmarkedWords} сл. (~${(lst.unmarkedWords/130).toFixed(1)}м)</span></div>
                  </div>
                </div>
              ` : `<div style="font-size:0.75rem;color:var(--sub);line-height:1.45;">Выдели любой абзац или фрагмент текста мышкой, чтобы назначить локацию съёмки и комментарий.</div>`}
            </div>
          ` : ''}
        </aside>
      `;

      return `
        <div class="yt-viewer-head">
          <div class="yt-viewer-title-wrap">
            ${toggleSideBtn}
            <div class="yt-viewer-title-info">
              <strong title="${esc(YT_CUR_FILE.rel_path)}">${esc(YT_CUR_FILE.name)}</strong>
              <span class="yt-viewer-meta">${YT_CUR_FILE.words} сл. · ~${YT_CUR_FILE.est_min} мин${YT_CUR_FILE.notes_count ? ` · заметок: ${YT_CUR_FILE.notes_count}` : ''}</span>
            </div>
          </div>
          <div style="display:flex;gap:6px;align-items:center;flex-shrink:0;">
            <div class="h-tabs">
              <button type="button" class="h-tab ${!YT_FILE_EDIT_MODE?'active':''}" onclick="YT_FILE_EDIT_MODE=false;renderYoutubeStudio()">Просмотр</button>
              <button type="button" class="h-tab ${YT_FILE_EDIT_MODE?'active':''}" onclick="YT_FILE_EDIT_MODE=true;renderYoutubeStudio()">Редактор</button>
            </div>
            ${toggleToolsBtn}
          </div>
        </div>
        <div class="yt-viewer-body ${YT_TOOLS_HIDDEN?'tools-hidden':''} ${showScenes?'scenes-open':''}">
          <div class="yt-canvas">
            ${YT_FILE_EDIT_MODE
              ? `<div class="yt-ed-wrap">
                   <textarea id="yt-file-ed-ta" class="yt-editor-ta" style="--yt-font-scale:${YT_FONT_SCALE/100};">${esc(YT_CUR_FILE.content)}</textarea>
                   <div style="display:flex;justify-content:flex-end;gap:8px;margin-top:9px;flex-shrink:0;">
                     <button type="button" onclick="YT_FILE_EDIT_MODE=false;renderYoutubeStudio()">Отмена</button>
                     <button type="button" class="btn-active" onclick="saveCurrentYtVaultFile(this)">Сохранить в Obsidian (Git push)</button>
                   </div>
                 </div>`
              : `${floatLegendHtml}<div class="yt-md-scroll"><div class="yt-md-render ${YT_HIDE_NOTES?'yt-hide-notes':''}" oncontextmenu="onYtMdContextMenu(event)" style="--yt-font-scale:${YT_FONT_SCALE/100};">${YT_CUR_FILE.content.trim() ? renderYtMarkdown(YT_CUR_FILE.content, true) : '<span style="color:var(--sub);">Файл пока пустой — переключись на «Редактор», чтобы начать писать сценарий.</span>'}</div></div>`}
          </div>
          ${scenesSideHtml}
          ${toolsSideHtml}
        </div>
      `;
    })()
    : `<div style="margin:auto;text-align:center;color:var(--sub);font-size:0.86rem;padding:40px 10px;">${YT_FILES_SIDEBAR_HIDDEN ? `<div style="margin-bottom:10px;">${toggleSideBtn}</div>` : ''}Выбери любой файл из <code>~/vault-git/videos/</code> слева, чтобы посмотреть сценарий, оценить хронометраж или отредактировать.</div>`;

  return `<div class="yt-files-shell ${YT_FILES_SIDEBAR_HIDDEN ? 'sidebar-hidden' : ''}">
    <div class="yt-file-list">
      <div style="display:flex;gap:6px;margin-bottom:8px;">
        <input type="text" value="${esc(YT_FILE_SEARCH)}" placeholder="Поиск по файлам videos/..." style="flex:1;" oninput="YT_FILE_SEARCH=this.value;renderYoutubeStudio()">
        <button type="button" onclick="loadYoutubeVaultFiles().then(renderYoutubeStudio)" title="Обновить список">${SVG.refresh}</button>
      </div>
      <div class="h-tabs" style="margin-bottom:9px;">
        <button type="button" class="h-tab ${YT_FILE_FILTER==='main'?'active':''}" onclick="setYtFileFilter('main')">Основные (${mainCnt})</button>
        <button type="button" class="h-tab ${YT_FILE_FILTER==='all'?'active':''}" onclick="setYtFileFilter('all')">Все (${files.length})</button>
        <button type="button" class="h-tab ${YT_FILE_FILTER==='unlinked'?'active':''}" onclick="setYtFileFilter('unlinked')">Без проекта</button>
        <button type="button" class="h-tab ${YT_FILE_FILTER==='nonempty'?'active':''}" onclick="setYtFileFilter('nonempty')">С текстом</button>
        <button type="button" class="h-tab ${YT_FILE_FILTER==='done'?'active':''}" onclick="setYtFileFilter('done')">done/</button>
      </div>
      ${filtered.map(f => {
        const isOpen = YT_CUR_FILE && YT_CUR_FILE.rel_path === f.rel_path;
        const isCur = activeRel && activeRel === f.rel_path;
        return `<div class="yt-file-row ${isOpen?'active':''} ${isCur?'is-current':''}" onclick="openYtVaultFile(${jsArg(f.rel_path)})">
          <div style="display:flex;justify-content:space-between;align-items:baseline;gap:6px;">
            <strong style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;display:inline-flex;align-items:center;gap:4px;">${isCur ? SVG.star.replace('class="ico ico-sm"', 'class="ico ico-sm" style="color:var(--accent);fill:currentColor;"') : ''}${esc(f.name)}</strong>
            <span style="font-size:0.71rem;color:var(--sub);white-space:nowrap;">${f.words ? `~${f.est_min}м` : 'пусто'} · ${f.size_kb} КБ</span>
          </div>
          <div class="t-meta" style="margin-top:4px;">
            ${isCur ? '<span class="badge" style="color:var(--accent);border-color:var(--accent);">актуальный</span>' : ''}
            ${f.folder ? `<span class="badge">${esc(f.folder)}/</span>` : ''}
            ${f.projects.map(pr => `<span class="badge" style="${pr.is_main?'color:var(--green);border-color:var(--green);':'color:var(--accent);border-color:var(--accent);'}">${pr.is_main?'основной · ':''}${esc(pr.title.slice(0,22))}</span>`).join('')}
          </div>
        </div>`;
      }).join('') || '<div style="font-size:0.8rem;color:var(--sub);padding:8px;">Файлов не найдено</div>'}
    </div>
    <div class="yt-viewer">${viewerHtml}</div>
  </div>`;
}

async function quickAddYtIdea() {
  const inp = document.getElementById('yt-quick-idea');
  const title = (inp?.value || '').trim();
  if (!title) return;
  const r = await fetch('/api/youtube/projects', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ title, stage: 'idea' }),
  });
  if (r.ok) { showToast('Идея добавлена'); await loadYoutubeStudio(true); }
}

async function quickNewYtProjectPrompt() {
  const title = prompt('Название нового видеопроекта:');
  if (!title || !title.trim()) return;
  const r = await fetch('/api/youtube/projects', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ title: title.trim(), stage: 'idea' }),
  });
  if (r.ok) {
    const d = await r.json();
    await loadYoutubeStudio(true);
    if (d.project) openYtProjectModal(d.project.id);
  }
}

async function onYtKanbanDrop(ev, stageKey, colEl) {
  ev.preventDefault();
  colEl.classList.remove('drag-over');
  const pid = Number(ev.dataTransfer.getData('text/yt-proj'));
  if (!pid) return;
  const r = await fetch('/api/youtube/projects/' + pid, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ stage: stageKey }),
  });
  if (r.ok) {
    const lbl = (YT_DATA?.stages || []).find(s => s.key === stageKey)?.label || stageKey;
    showToast(`Перенесено в «${lbl}»`);
    await loadYoutubeStudio(true);
  }
}

async function onYtMatDropOnProj(ev, projId, el) {
  ev.preventDefault();
  el.classList.remove('drag-over');
  const mid = Number(ev.dataTransfer.getData('text/yt-mat'));
  if (!mid) return;
  if (projId) await addYtMaterialProject(mid, projId);
  else await assignYtMaterialProject(mid, '');
}

async function addYtMaterialProject(matId, projId) {
  const r = await fetch('/api/youtube/materials/' + matId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ add_project_id: Number(projId) }),
  });
  if (r.ok) { showToast('Материал привязан к проекту'); await loadYoutubeStudio(true); }
}

async function removeYtMaterialProject(matId, projId) {
  const r = await fetch('/api/youtube/materials/' + matId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ remove_project_id: Number(projId) }),
  });
  if (r.ok) { showToast('Отвязано от проекта'); await loadYoutubeStudio(true); }
}

async function addYtMaterialFromForm() {
  const title = (document.getElementById('yt-add-m-title')?.value || '').trim();
  const url = (document.getElementById('yt-add-m-url')?.value || '').trim();
  const projVal = document.getElementById('yt-add-m-proj')?.value || '';
  if (!title && !url) return alert('Укажите название или ссылку');
  const r = await fetch('/api/youtube/materials', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ title: title || url, url, project_id: projVal ? Number(projVal) : null, source: 'manual' }),
  });
  if (r.ok) {
    showToast(url ? 'Материал добавлен (клиппинг скачается в фоне)' : 'Материал добавлен');
    await loadYoutubeStudio(true);
  }
}

async function assignYtMaterialProject(matId, projVal) {
  const pid = projVal ? Number(projVal) : null;
  const r = await fetch('/api/youtube/materials/' + matId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ project_id: pid }),
  });
  if (r.ok) { showToast(pid ? 'Материал привязан к проекту' : 'Возвращено в неразобранные'); await loadYoutubeStudio(true); }
}

async function toggleYtMatUsed(matId, usedVal) {
  await fetch('/api/youtube/materials/' + matId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ used: !!usedVal }),
  });
  await loadYoutubeStudio(true);
}

async function editYtMatNote(matId, curNote) {
  const val = prompt('Заметка / как использовать в видео:', curNote || '');
  if (val === null) return;
  await fetch('/api/youtube/materials/' + matId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ notes: val }),
  });
  await loadYoutubeStudio(true);
}

async function deleteYtMat(matId) {
  if (!confirm('Удалить этот материал из списка?')) return;
  await fetch('/api/youtube/materials/' + matId, { method: 'DELETE' });
  await loadYoutubeStudio(true);
}

async function promoteYtMatToProject(matId) {
  const r = await fetch(`/api/youtube/materials/${matId}/promote`, { method: 'POST' });
  if (r.ok) {
    const d = await r.json();
    showToast('Создана карточка проекта в «Идея»');
    await loadYoutubeStudio(true);
    if (d.project) openYtProjectModal(d.project.id);
  }
}

async function openYtVaultFile(relPath, silentFail = false) {
  const r = await fetch('/api/youtube/file?path=' + encodeURIComponent(relPath));
  if (!r.ok) {
    if (!silentFail) showToast('Не удалось открыть файл');
    else renderYoutubeStudio();
    return;
  }
  YT_CUR_FILE = await r.json();
  YT_FILE_EDIT_MODE = false;
  YT_LOC_FILTER = '';
  YT_HIDE_FILMED = false;
  YT_SCENE_ACTIVE_IDX = null;
  YT_PROD_REF_CURSOR = {};
  if (YT_SUBTAB !== 'files') YT_SUBTAB = 'files';
  renderYoutubeStudio();
  loadYtProdForCurrentFile(true);
}

async function openYtClipViewer(relPath, title) {
  const r = await fetch('/api/youtube/file?path=' + encodeURIComponent(relPath));
  if (!r.ok) return showToast('Файл клиппинга ещё скачивается или не найден');
  const d = await r.json();
  document.getElementById('yt-cm-head').textContent = title || d.name;
  document.getElementById('yt-cm-meta').innerHTML = `<code>${esc(d.rel_path)}</code> · ${d.words} сл. · ~${d.est_min} мин озвучки`;
  document.getElementById('yt-cm-body').innerHTML = renderYtMarkdown(d.content, false);
  document.getElementById('yt-clip-modal-bg').classList.add('show');
}

async function saveCurrentYtVaultFile(btn) {
  if (!YT_CUR_FILE) return;
  const content = document.getElementById('yt-file-ed-ta')?.value ?? '';
  btn.disabled = true;
  try {
    const r = await fetch('/api/youtube/file', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ path: YT_CUR_FILE.rel_path, content }),
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка сохранения'); }
    const d = await r.json();
    YT_CUR_FILE = { ...YT_CUR_FILE, content, words: d.words, est_min: d.est_min };
    YT_FILE_EDIT_MODE = false;
    await loadYoutubeVaultFiles();
    renderYoutubeStudio();
    showToast(d.pushed ? 'Сохранено и отправлено в Obsidian (GitHub)' : 'Сохранено');
  } finally { btn.disabled = false; }
}

async function linkFileToYtProject(projId, relPath) {
  const proj = (YT_DATA?.projects || []).find(p => p.id === projId);
  if (!proj) return;
  const sfiles = [...new Set([...(proj.script_files || []), relPath])];
  await fetch('/api/youtube/projects/' + projId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ script_files: sfiles }),
  });
  await loadYoutubeStudio(true);
  await loadYoutubeVaultFiles();
  renderYoutubeStudio();
  showToast(`Файл привязан к «${proj.title}»`);
}

async function createProjectFromVaultFile(relPath, stemName) {
  const stage = relPath.includes('/done/') ? 'done' : 'script';
  const r = await fetch('/api/youtube/projects', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ title: stemName, stage, script_files: [relPath] }),
  });
  if (r.ok) {
    showToast(`Создан проект «${stemName}»`);
    await loadYoutubeStudio(true);
    await loadYoutubeVaultFiles();
    renderYoutubeStudio();
  }
}

async function syncYtVideoBan(direction, btn) {
  if (direction === 'export' && !confirm('Перезаписать ~/vault-git/videos/videoBan.md текущим состоянием канбана и запушить в GitHub?')) return;
  if (btn) btn.disabled = true;
  try {
    const r = await fetch('/api/youtube/sync_videoban', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ direction }),
    });
    const d = await r.json().catch(()=>({}));
    if (!r.ok) return alert(d.detail || 'Ошибка синхронизации');
    if (direction === 'export') showToast(d.pushed ? `videoBan.md обновлён (${d.projects} проектов)` : 'videoBan.md уже актуален');
    else showToast(`Из videoBan.md: новых +${d.imported || 0}, обновлено ${d.updated || 0}, привязано файлов ${d.linked_files || 0}`);
    await loadYoutubeStudio(true);
  } finally { if (btn) btn.disabled = false; }
}

async function openYtProjectModal(projId) {
  YT_CUR_PROJ_ID = projId;
  if (!YT_FILES) await loadYoutubeVaultFiles();
  const p = (YT_DATA?.projects || []).find(x => x.id === projId);
  if (!p) return;
  const stages = YT_DATA.stages || [];
  const mHasP = (m) => ((m.project_ids && m.project_ids.length) ? m.project_ids : (m.project_id ? [m.project_id] : [])).includes(projId);
  const pMats = (YT_DATA.materials || []).filter(mHasP);
  const otherMats = (YT_DATA.materials || []).filter(m => !mHasP(m));
  const sfiles = p.script_files || [];
  const chk = p.checklist || [];

  document.getElementById('yt-pm-head').textContent = p.title;
  document.getElementById('yt-pm-body').innerHTML = `
    <div class="field"><label>Название видео</label><input type="text" id="ytp-title" value="${esc(p.title)}"></div>
    <div class="yt-pm-grid3">
      <div class="field" style="margin:0;"><label>Стадия</label>
        <select id="ytp-stage">${stages.map(s => `<option value="${s.key}" ${p.stage===s.key?'selected':''}>${esc(s.label)}</option>`).join('')}</select>
      </div>
      <div class="field" style="margin:0;"><label>Приоритет</label>
        <select id="ytp-prio">
          <option value="3" ${p.priority===3?'selected':''}>Высокий</option>
          <option value="2" ${p.priority===2?'selected':''}>Средний</option>
          <option value="1" ${p.priority===1?'selected':''}>Низкий</option>
        </select>
      </div>
      <div class="field" style="margin:0;"><label>Целевая дата</label><input type="date" id="ytp-date" value="${esc(p.target_date||'')}"></div>
    </div>
    <div class="field"><label>Концепт / угол подачи / хук</label><textarea id="ytp-sum" rows="2" placeholder="Главная идея ролика...">${esc(p.summary||'')}</textarea></div>

    <div class="set-card" style="padding:11px 13px;margin-bottom:10px;">
      <h3 style="font-size:0.88rem;margin-bottom:8px;">
        <span>Папка проекта и сценарии (${sfiles.length})</span>
        ${p.folder_rel
          ? `<span class="badge" style="color:var(--green);border-color:var(--green);"><code>${esc(p.folder_rel)}/</code></span>`
          : `<button type="button" style="padding:3px 9px;font-size:0.75rem;" onclick="createYtProjectFolderNow(${p.id}, this)">${SVG.filePlus} Создать папку в videos/</button>`}
      </h3>
      ${sfiles.map((sf, i) => {
        const isMain = (sf === p.main_script);
        const isProd = (sf === (p.effective_prod_file || p.prod_file));
        return `
        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:5px 8px;background:var(--card);border:1px solid ${isMain?'var(--accent)':(isProd?'var(--blue)':'var(--border)')};border-radius:5px;margin-bottom:5px;font-size:0.8rem;">
          <span style="cursor:pointer;color:var(--accent);display:inline-flex;align-items:center;gap:6px;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" onclick="closeModal('yt-proj-modal-bg');openYtVaultFile(${jsArg(sf)})">
            ${SVG.book} <code>${esc(sf)}</code>${isMain ? ' <span class="badge" style="color:var(--accent);border-color:var(--accent);">основной</span>' : ''}${isProd ? ' <span class="badge" style="color:var(--blue);border-color:var(--blue);">производство</span>' : ''}
          </span>
          <div style="display:flex;gap:5px;flex-shrink:0;">
            ${!isMain ? `<button type="button" class="btn-ghost" title="Сделать основным сценарием" onclick="setYtMainScript(${p.id}, ${jsArg(sf)})">${SVG.star}</button>` : ''}
            ${!isProd ? `<button type="button" style="padding:2px 6px;font-size:0.71rem;" title="Назначить файлом производства для этого проекта" onclick="setYtProdFileOnProject(${p.id}, ${jsArg(sf)})">Произв.</button>` : ''}
            <button type="button" style="padding:2px 7px;font-size:0.73rem;" onclick="openYtClipViewer(${jsArg(sf)}, ${jsArg(sf)})">Просмотр</button>
            <button type="button" class="btn-ghost" style="color:var(--red);" onclick="unlinkScriptFromProj(${p.id}, ${i})">✕</button>
          </div>
        </div>`;
      }).join('') || '<div style="font-size:0.78rem;color:var(--sub);margin-bottom:6px;">Файлы ещё не привязаны</div>'}
      <div style="display:flex;gap:6px;margin:7px 0 6px;">
        <input type="text" id="ytp-new-note" placeholder="Новая заметка в папке (напр. За столом, Инфографика, Тезисы)..." style="flex:1;font-size:0.8rem;" onkeydown="if(event.key==='Enter'){event.preventDefault();createYtNoteNow(${p.id});}">
        <button type="button" style="padding:4px 9px;font-size:0.76rem;" onclick="createYtNoteNow(${p.id})">+ Заметка</button>
      </div>
      <select style="width:100%;font-size:0.8rem;" onchange="if(this.value){attachScriptInModal(${p.id}, this.value);this.value='';}">
        <option value="">+ Привязать существующий файл из videos/...</option>
        ${(YT_FILES || []).filter(f => !sfiles.includes(f.rel_path)).map(f => `<option value="${esc(f.rel_path)}">${esc(f.rel_path)} (${f.words ? '~' + f.est_min + 'м' : 'пусто'})</option>`).join('')}
      </select>
    </div>

    <div class="set-card" style="padding:11px 13px;margin-bottom:10px;">
      <h3 style="font-size:0.88rem;margin-bottom:8px;"><span>Привязанные материалы (${pMats.length})</span></h3>
      ${pMats.map(m => `
        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;padding:5px 8px;background:var(--card);border:1px solid var(--border);border-radius:5px;margin-bottom:5px;font-size:0.8rem;">
          <div style="flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">
            ${m.url ? `<a href="${esc(m.url)}" target="_blank" style="color:var(--text);">${esc(m.title)}</a>` : esc(m.title)}
          </div>
          <div style="display:flex;gap:5px;flex-shrink:0;">
            ${m.vault_rel_path ? `<button type="button" style="padding:2px 7px;font-size:0.73rem;" onclick="openYtClipViewer(${jsArg(m.vault_rel_path)}, ${jsArg(m.title)})">Клиппинг</button>` : ''}
            <button type="button" class="btn-ghost" title="Отвязать от этого проекта" onclick="removeYtMaterialProject(${m.id}, ${p.id}).then(()=>openYtProjectModal(${p.id}))">✕</button>
          </div>
        </div>
      `).join('') || '<div style="font-size:0.78rem;color:var(--sub);margin-bottom:6px;">Нет привязанных материалов</div>'}
      ${otherMats.length ? `<select style="width:100%;font-size:0.8rem;" onchange="if(this.value){addYtMaterialProject(Number(this.value), ${p.id}).then(()=>openYtProjectModal(${p.id}));this.value='';}">
        <option value="">+ Привязать любой материал (${otherMats.length})...</option>
        ${otherMats.map(m => `<option value="${m.id}">${esc(m.title.slice(0,80))}</option>`).join('')}
      </select>` : ''}
    </div>

    <div class="set-card" style="padding:11px 13px;margin-bottom:8px;">
      <h3 style="font-size:0.88rem;margin-bottom:8px;">
        <span>Чеклист подготовки (${chk.filter(x=>x.done).length}/${chk.length})</span>
        ${!chk.length ? `<button type="button" style="padding:3px 9px;font-size:0.75rem;" onclick="applyDefaultYtChecklist(${p.id})">+ Стандартный шаблон</button>` : ''}
      </h3>
      ${chk.map((c, idx) => `
        <div class="yt-chk-row ${c.done?'done':''}">
          <input type="checkbox" ${c.done?'checked':''} style="width:auto;" onchange="toggleYtProjCheck(${p.id}, ${idx}, this.checked)">
          <span style="flex:1;">${esc(c.text)}</span>
          <button type="button" class="btn-ghost" style="color:var(--red);padding:1px 5px;" onclick="removeYtProjCheck(${p.id}, ${idx})">✕</button>
        </div>
      `).join('')}
      <div style="display:flex;gap:6px;margin-top:6px;">
        <input type="text" id="ytp-new-chk" placeholder="Добавить шаг чеклиста..." style="flex:1;" onkeydown="if(event.key==='Enter'){event.preventDefault();addYtProjCheck(${p.id});}">
        <button type="button" onclick="addYtProjCheck(${p.id})">+</button>
      </div>
    </div>

    <div class="modal-foot">
      <button type="button" class="btn-red" onclick="deleteYtProjFromModal(${p.id})">Удалить проект</button>
      <div style="display:flex;gap:8px;">
        <button type="button" onclick="closeModal('yt-proj-modal-bg')">Закрыть</button>
        <button type="button" class="btn-active" onclick="saveYtProjFromModal(${p.id})">Сохранить</button>
      </div>
    </div>
  `;
  document.getElementById('yt-proj-modal-bg').classList.add('show');
}

async function saveYtProjFromModal(projId) {
  const payload = {
    title: (document.getElementById('ytp-title')?.value || '').trim(),
    stage: document.getElementById('ytp-stage')?.value,
    priority: Number(document.getElementById('ytp-prio')?.value || 2),
    target_date: (document.getElementById('ytp-date')?.value || '').trim(),
    summary: (document.getElementById('ytp-sum')?.value || '').trim(),
  };
  if (!payload.title) return alert('Введите название');
  await fetch('/api/youtube/projects/' + projId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(payload),
  });
  closeModal('yt-proj-modal-bg');
  showToast('Проект сохранён');
  await loadYoutubeStudio(true);
}

async function deleteYtProjFromModal(projId) {
  if (!confirm('Удалить этот видеопроект? (Файлы в Obsidian останутся на месте, материалы вернутся во входящие)')) return;
  await fetch('/api/youtube/projects/' + projId, { method: 'DELETE' });
  closeModal('yt-proj-modal-bg');
  showToast('Проект удалён');
  await loadYoutubeStudio(true);
}

async function createYtProjectFolderNow(projId, btn) {
  if (btn) btn.disabled = true;
  try {
    const r = await fetch(`/api/youtube/projects/${projId}/folder`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}',
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка создания папки'); }
    const d = await r.json();
    await loadYoutubeStudio(true);
    await loadYoutubeVaultFiles();
    showToast(`Папка проекта: ${d.folder_rel}/`);
    openYtProjectModal(projId);
  } finally { if (btn) btn.disabled = false; }
}

async function createYtNoteNow(projId) {
  const inp = document.getElementById('ytp-new-note');
  const title = (inp?.value || '').trim();
  if (!title) return;
  const r = await fetch(`/api/youtube/projects/${projId}/note`, {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ title, is_main: false }),
  });
  if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка'); }
  const d = await r.json();
  await loadYoutubeStudio(true);
  await loadYoutubeVaultFiles();
  showToast(`Создана заметка: ${d.rel_path}`);
  openYtProjectModal(projId);
}

/* -------- ПРОИЗВОДСТВЕННЫЙ ФАЙЛ: КОНТЕКСТНОЕ МЕНЮ, ВСТАВКА ССЫЛОК И БОКОВАЯ ПАНЕЛЬ -------- */
let _YT_PROD_DRAFT = null; // { prodPath, category, createCategory, code, alias, text, checkboxMode, insertInScript, wrapHighlight, rawPos, previewBefore, previewAfter }
let _YT_CTX_STATE = null;

function linkifyYtProdText(raw) {
  const s = esc(stripEmoji(raw || ''));
  return s
    .replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g, '<a href="$2" target="_blank" rel="noopener" onclick="event.stopPropagation()">$1</a>')
    .replace(/(^|[\s(])(https?:\/\/[^\s)<]+)/g, '$1<a href="$2" target="_blank" rel="noopener" onclick="event.stopPropagation()">$2</a>');
}

function getCurrentYtSingleProject() {
  if (!YT_CUR_FILE || !YT_FILES || !YT_DATA) return null;
  const fMeta = YT_FILES.find(x => x.rel_path === YT_CUR_FILE.rel_path);
  if (!fMeta || !(fMeta.projects || []).length) return null;
  const pid = fMeta.projects[0].id;
  return (YT_DATA.projects || []).find(p => p.id === pid) || null;
}

function getActiveYtProdPath() {
  if (!YT_CUR_FILE) return '';
  const curRel = YT_CUR_FILE.rel_path;
  const stored = localStorage.getItem('plan_yt_prod_for:' + curRel) || '';
  if (stored && (!YT_FILES || YT_FILES.some(f => f.rel_path === stored))) return stored;

  const proj = getCurrentYtSingleProject();
  if (proj && (proj.effective_prod_file || proj.prod_file)) {
    return proj.effective_prod_file || proj.prod_file;
  }
  if (YT_FILES) {
    const fMeta = YT_FILES.find(f => f.rel_path === curRel);
    const sameFolder = fMeta ? fMeta.folder : '';
    if (sameFolder) {
      const hit = YT_FILES.find(f => f.folder === sameFolder && f.rel_path !== curRel && /производ|prod|referenc|референс/i.test(f.name));
      if (hit) return hit.rel_path;
    }
    if (/производ|prod/i.test(YT_CUR_FILE.name || '')) return curRel;
  }
  return '';
}

async function loadYtProdForCurrentFile(force = false) {
  const path = getActiveYtProdPath();
  if (!path) {
    YT_PROD_PATH = '';
    YT_PROD_DATA = null;
    return null;
  }
  if (!force && YT_PROD_DATA && YT_PROD_PATH === path) return YT_PROD_DATA;
  try {
    const r = await fetch('/api/youtube/prod?path=' + encodeURIComponent(path));
    if (!r.ok) return null;
    YT_PROD_PATH = path;
    YT_PROD_DATA = await r.json();
    if (YT_SUBTAB === 'files') {
      const scEl = document.querySelector('#view-youtube .yt-md-scroll');
      const prevTop = scEl ? scEl.scrollTop : 0;
      const scSide = document.querySelector('#view-youtube .yt-scenes-scroll');
      const prevSideTop = scSide ? scSide.scrollTop : 0;
      renderYoutubeStudio();
      const scEl2 = document.querySelector('#view-youtube .yt-md-scroll');
      if (scEl2) scEl2.scrollTop = prevTop;
      const scSide2 = document.querySelector('#view-youtube .yt-scenes-scroll');
      if (scSide2) scSide2.scrollTop = prevSideTop;
    }
    return YT_PROD_DATA;
  } catch {
    return null;
  }
}

async function selectYtProdFileForCurrent(relPath) {
  if (!YT_CUR_FILE) return;
  const key = 'plan_yt_prod_for:' + YT_CUR_FILE.rel_path;
  if (relPath) localStorage.setItem(key, relPath);
  else localStorage.removeItem(key);
  const proj = getCurrentYtSingleProject();
  if (proj) {
    await fetch('/api/youtube/projects/' + proj.id, {
      method: 'PATCH', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ prod_file: relPath || '' }),
    });
    const prObj = (YT_DATA?.projects || []).find(p => p.id === proj.id);
    if (prObj) { prObj.prod_file = relPath || ''; prObj.effective_prod_file = relPath || ''; }
  }
  YT_PROD_CAT_FILTER = '';
  YT_PROD_ACTIVE_KEY = '';
  await loadYtProdForCurrentFile(true);
  renderYoutubeStudio();
}

async function setYtProdFileOnProject(projId, relPath) {
  await fetch('/api/youtube/projects/' + projId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ prod_file: relPath }),
  });
  await loadYoutubeStudio(true);
  openYtProjectModal(projId);
  showToast('Назначен файл производства');
}

async function createYtProdFilePrompt() {
  const proj = getCurrentYtSingleProject();
  const defTitle = proj ? `Производство — ${proj.title}` : (YT_CUR_FILE ? `Производство — ${YT_CUR_FILE.name}` : 'Производство');
  const title = prompt('Название нового файла производства (.md):', defTitle);
  if (title === null || !title.trim()) return;
  const catsRaw = prompt('Стартовые # Категории через запятую (можно потом менять в Obsidian):', 'Видеовставки, Записи экрана, Вставки, Источники');
  if (catsRaw === null) return;
  const categories = catsRaw.split(',').map(x => x.trim()).filter(Boolean);
  let folderRel = proj ? (proj.folder_rel || '') : '';
  if (!folderRel && YT_CUR_FILE) {
    const parts = YT_CUR_FILE.rel_path.split('/');
    if (parts.length > 1) folderRel = parts.slice(0, -1).join('/');
  }
  const r = await fetch('/api/youtube/prod/create', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ project_id: proj ? proj.id : null, title: title.trim(), folder_rel: folderRel, categories }),
  });
  if (!r.ok) { const e = await r.json().catch(()=>({})); return showToast(e.detail || 'Ошибка создания файла'); }
  const d = await r.json();
  if (YT_CUR_FILE) localStorage.setItem('plan_yt_prod_for:' + YT_CUR_FILE.rel_path, d.rel_path);
  YT_PROD_PATH = d.rel_path;
  YT_PROD_DATA = d.prod;
  await loadYoutubeStudio(true);
  await loadYoutubeVaultFiles();
  YT_SCENES_OPEN = true;
  YT_SIDE_TAB = 'prod';
  localStorage.setItem('plan_yt_scenes_open', '1');
  localStorage.setItem('plan_yt_side_tab', 'prod');
  renderYoutubeStudio();
  showToast(`Создан файл производства: ${d.rel_path}`);
}

function openYtSideTab(tab) {
  YT_SIDE_TAB = (tab === 'prod') ? 'prod' : 'scenes';
  YT_SCENES_OPEN = true;
  localStorage.setItem('plan_yt_side_tab', YT_SIDE_TAB);
  localStorage.setItem('plan_yt_scenes_open', '1');
  const scEl = document.querySelector('#view-youtube .yt-md-scroll');
  const prevTop = scEl ? scEl.scrollTop : 0;
  renderYoutubeStudio();
  const scEl2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scEl2) scEl2.scrollTop = prevTop;
  if (YT_SIDE_TAB === 'prod' && !YT_PROD_DATA) loadYtProdForCurrentFile(true);
}

function toggleYtProdSidebar() {
  if (YT_SCENES_OPEN && YT_SIDE_TAB === 'prod') {
    toggleYtScenesPanel();
  } else {
    openYtSideTab('prod');
  }
}

function countYtProdRefsInCurrentScript(prodName) {
  const counts = {};
  if (!YT_CUR_FILE || !prodName) return counts;
  const targetLow = prodName.trim().toLowerCase();
  const re = /\[\[([^\]|#]+)#([^\]|]+)(?:\|[^\]]+)?\]\]/g;
  let m;
  const s = YT_CUR_FILE.content || '';
  while ((m = re.exec(s)) !== null) {
    const note = (m[1] || '').trim().toLowerCase().replace(/\.md$/, '');
    const h = (m[2] || '').split('#').pop().trim().toLowerCase();
    if (!h) continue;
    if (note === targetLow || note.endsWith('/' + targetLow)) {
      counts[h] = (counts[h] || 0) + 1;
    }
  }
  return counts;
}

function jumpToYtProdRef(code, prodName) {
  const root = document.querySelector('#view-youtube .yt-md-render');
  if (!root) return;
  const codeLow = String(code || '').trim().toLowerCase();
  const noteLow = String(prodName || '').trim().toLowerCase();
  const links = [...root.querySelectorAll('a.yt-wiki-link.ext')].filter(a => {
    const h = (a.dataset.heading || '').trim().toLowerCase();
    const n = (a.dataset.note || '').trim().toLowerCase().replace(/\.md$/, '');
    return h === codeLow && (!noteLow || n === noteLow || n.endsWith('/' + noteLow));
  });
  if (!links.length) {
    return showToast(`Ссылка #${code} не найдена в тексте этого сценария`);
  }
  const hiddenHit = links.find(a => a.closest('.yt-filt-hidden'));
  if (hiddenHit && (YT_LOC_FILTER || YT_HIDE_FILMED)) {
    YT_LOC_FILTER = '';
    YT_HIDE_FILMED = false;
    renderYoutubeStudio();
    return setTimeout(() => jumpToYtProdRef(code, prodName), 30);
  }
  const curIdx = YT_PROD_REF_CURSOR[codeLow] || 0;
  const hit = links[curIdx % links.length];
  YT_PROD_REF_CURSOR[codeLow] = (curIdx + 1) % links.length;
  hit.scrollIntoView({ behavior: 'smooth', block: 'center' });
  hit.classList.remove('yt-h-flash');
  void hit.offsetWidth;
  hit.classList.add('yt-h-flash');
  setTimeout(() => hit.classList.remove('yt-h-flash'), 1400);
  if (links.length > 1) showToast(`Упоминание ${code}: ${(curIdx % links.length) + 1} из ${links.length}`);
}

function renderYtProdSidebarContent(prod, effProdPath) {
  if (!effProdPath) {
    return `<div style="padding:14px 11px;font-size:0.76rem;color:var(--sub);line-height:1.5;">
      Файл производства не привязан.<br><br>
      Выбери существующий <code>.md</code> файл в панели «Инструменты» справа или создай новый:
      <div style="margin-top:9px;"><button type="button" class="btn-active" style="width:100%;justify-content:center;padding:5px 9px;font-size:0.76rem;" onclick="createYtProdFilePrompt()">+ Создать файл производства</button></div>
    </div>`;
  }
  if (!prod) {
    return `<div style="padding:14px 11px;font-size:0.76rem;color:var(--sub);">Загрузка файла производства...</div>`;
  }
  const cats = prod.categories || [];
  const refCounts = countYtProdRefsInCurrentScript(prod.name);
  const q = (YT_PROD_SEARCH || '').trim().toLowerCase();

  const catPillsHtml = `<div class="yt-prod-cat-bar">
    <button type="button" class="yt-prod-cat-pill ${!YT_PROD_CAT_FILTER?'active':''}" onclick="YT_PROD_CAT_FILTER='';renderYoutubeStudio()">Все (${prod.done_items}/${prod.total_items})</button>
    ${cats.map(c => {
      const tot = c.items_total || c.loose_total;
      const dn = c.items_total ? c.items_done : c.loose_done;
      const isAct = (YT_PROD_CAT_FILTER === c.name);
      return `<button type="button" class="yt-prod-cat-pill ${isAct?'active':''}" onclick="YT_PROD_CAT_FILTER=(YT_PROD_CAT_FILTER===${jsArg(c.name)}?'':${jsArg(c.name)});renderYoutubeStudio()">${esc(c.name)}${tot ? ` <span>${dn}/${tot}</span>` : ''}</button>`;
    }).join('')}
  </div>`;

  const fltBarHtml = `<div class="yt-prod-filter-bar">
    <input type="text" value="${esc(YT_PROD_SEARCH)}" placeholder="Фильтр по коду/тексту..." style="flex:1;min-width:0;padding:3px 7px;font-size:0.74rem;" oninput="YT_PROD_SEARCH=this.value;renderYoutubeStudio()">
    <label style="display:inline-flex;align-items:center;gap:4px;font-size:0.7rem;color:var(--sub);white-space:nowrap;cursor:pointer;">
      <input type="checkbox" ${YT_PROD_HIDE_DONE?'checked':''} style="width:auto;" onchange="YT_PROD_HIDE_DONE=this.checked;renderYoutubeStudio()"> Скрыть гот.
    </label>
  </div>`;

  const visCats = YT_PROD_CAT_FILTER ? cats.filter(c => c.name === YT_PROD_CAT_FILTER) : cats;
  let bodyHtml = '';

  for (const c of visCats) {
    const items = (c.items || []).filter(it => {
      if (YT_PROD_HIDE_DONE && it.done) return false;
      if (q && !`${it.code} ${it.preview} ${it.body}`.toLowerCase().includes(q)) return false;
      return true;
    });
    const loose = (c.loose_checkboxes || []).filter(cb => {
      if (YT_PROD_HIDE_DONE && cb.checked) return false;
      if (q && !`${cb.text}`.toLowerCase().includes(q)) return false;
      return true;
    });
    if (q && !items.length && !loose.length) continue;

    const tot = c.items_total || c.loose_total;
    const dn = c.items_total ? c.items_done : c.loose_done;
    bodyHtml += `<div class="yt-prod-cat-hdr">
      <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${esc(c.name)}${tot ? ` <span style="color:var(--sub);font-weight:500;">(${dn}/${tot})</span>` : ''}</span>
      <button type="button" class="btn-ghost" style="padding:0 5px;font-size:0.74rem;" title="Добавить новый пункт (${esc(c.next_code)}) в «${esc(c.name)}»" onclick="openYtProdAddQuickForCategory(${jsArg(c.name)})">+ ${esc(c.next_code)}</button>
    </div>`;

    if (items.length) {
      bodyHtml += items.map(it => {
        const key = c.name + '::' + it.code;
        const isAct = (YT_PROD_ACTIVE_KEY === key);
        const rCnt = refCounts[it.code.toLowerCase()] || 0;
        const cbStat = it.total_cnt > 1 ? `<span style="font-size:0.66rem;color:var(--sub);flex-shrink:0;">${it.done_cnt}/${it.total_cnt}</span>` : '';
        return `<div class="yt-prod-item ${it.done?'done':''} ${isAct?'active':''}">
          <div class="yt-prod-row" onclick="YT_PROD_ACTIVE_KEY=(YT_PROD_ACTIVE_KEY===${jsArg(key)}?'':${jsArg(key)});renderYoutubeStudio()">
            <button type="button" class="chk-btn ${it.done?'checked':''}" style="width:15px;height:15px;min-width:15px;margin-top:0;" title="${it.done?'Снять готовность':'Отметить готовым'}" onclick="event.stopPropagation();toggleYtProdItemDone(${jsArg(effProdPath)}, ${jsArg(c.name)}, ${jsArg(it.code)})">${SVG.check}</button>
            <span class="yt-prod-code">${esc(it.code)}</span>
            <span class="yt-prod-prev" title="${esc(it.preview)}">${esc(it.preview || '—')}</span>
            ${cbStat}
            ${rCnt ? `<button type="button" class="yt-prod-ref-btn" title="Перейти к ссылке #${esc(it.code)} в сценарии (${rCnt})" onclick="event.stopPropagation();jumpToYtProdRef(${jsArg(it.code)}, ${jsArg(prod.name)})">↗${rCnt > 1 ? rCnt : ''}</button>` : ''}
          </div>
          ${isAct ? `<div class="yt-prod-detail">
            ${(it.checkboxes || []).map(cb => `
              <div class="yt-prod-cb-row ${cb.checked?'done':''}">
                <button type="button" class="chk-btn ${cb.checked?'checked':''}" style="width:14px;height:14px;min-width:14px;margin-top:2px;" onclick="toggleYtProdCbLine(${jsArg(effProdPath)}, ${cb.line_idx})">${SVG.check}</button>
                <span class="yt-prod-cb-txt">${linkifyYtProdText(cb.text || '(пусто)')}</span>
                ${cb.done_date ? `<span class="yt-prod-cb-dt">${esc(cb.done_date)}</span>` : ''}
              </div>
            `).join('')}
            ${(() => {
              const extra = (it.body || '').split('\n').filter(ln => ln.trim() && !/^[ \t]*[-*][ \t]+\[[ xX]\]/.test(ln)).slice(0, 8).join('\n');
              return extra ? `<div style="margin-top:4px;white-space:pre-line;font-size:0.72rem;color:var(--sub);">${linkifyYtProdText(extra)}</div>` : '';
            })()}
            <div class="yt-sc-acts">
              ${rCnt ? `<button type="button" onclick="jumpToYtProdRef(${jsArg(it.code)}, ${jsArg(prod.name)})">К ссылке</button>` : ''}
              <button type="button" onclick="copyYtProdLink(${jsArg(prod.name)}, ${jsArg(it.code)})">Копировать [[…]]</button>
              <button type="button" onclick="openYtWikiModal(${jsArg(prod.name)}, ${jsArg(it.code)}, false)">Подробнее</button>
            </div>
          </div>` : ''}
        </div>`;
      }).join('');
    } else if (loose.length) {
      bodyHtml += loose.map(cb => `
        <div class="yt-prod-cb-row ${cb.checked?'done':''}" style="padding:4px 6px;background:var(--card);border:1px solid var(--border);border-radius:5px;margin-bottom:4px;font-size:0.74rem;">
          <button type="button" class="chk-btn ${cb.checked?'checked':''}" style="width:14px;height:14px;min-width:14px;margin-top:2px;" onclick="toggleYtProdCbLine(${jsArg(effProdPath)}, ${cb.line_idx})">${SVG.check}</button>
          <span class="yt-prod-cb-txt">${linkifyYtProdText(cb.text)}</span>
          ${cb.done_date ? `<span class="yt-prod-cb-dt">${esc(cb.done_date)}</span>` : ''}
        </div>
      `).join('');
    } else if (!YT_PROD_HIDE_DONE) {
      bodyHtml += `<div style="font-size:0.71rem;color:var(--sub);padding:2px 4px 6px;opacity:0.7;">Пока нет пунктов — нажми «+ ${esc(c.next_code)}»</div>`;
    }
  }

  return `${catPillsHtml}${fltBarHtml}<div class="yt-scenes-scroll">${bodyHtml || '<div style="font-size:0.75rem;color:var(--sub);padding:10px 4px;">Ничего не найдено</div>'}</div>`;
}

async function copyYtProdLink(prodName, code) {
  const txt = `([[${prodName}#${code}|${code}]])`;
  try { await navigator.clipboard.writeText(txt); showToast('Скопировано: ' + txt); }
  catch { showToast(txt); }
}

async function toggleYtProdCbLine(relPath, lineIdx) {
  const scSide = document.querySelector('#view-youtube .yt-scenes-scroll');
  const prevSideTop = scSide ? scSide.scrollTop : 0;
  const scMd = document.querySelector('#view-youtube .yt-md-scroll');
  const prevMdTop = scMd ? scMd.scrollTop : 0;
  const r = await fetch('/api/youtube/prod/toggle', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: relPath, line_idx: lineIdx }),
  });
  if (!r.ok) return showToast('Не удалось переключить чекбокс');
  const d = await r.json();
  YT_PROD_DATA = d.prod;
  renderYoutubeStudio();
  const scSide2 = document.querySelector('#view-youtube .yt-scenes-scroll');
  if (scSide2) scSide2.scrollTop = prevSideTop;
  const scMd2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scMd2) scMd2.scrollTop = prevMdTop;
  const syncEl = document.getElementById('yt-sync-ind');
  if (syncEl) syncEl.textContent = 'сохранено (Git sync ~8с)';
}

async function toggleYtProdItemDone(relPath, category, code) {
  const scSide = document.querySelector('#view-youtube .yt-scenes-scroll');
  const prevSideTop = scSide ? scSide.scrollTop : 0;
  const scMd = document.querySelector('#view-youtube .yt-md-scroll');
  const prevMdTop = scMd ? scMd.scrollTop : 0;
  const r = await fetch('/api/youtube/prod/toggle', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ path: relPath, category, code }),
  });
  if (!r.ok) return showToast('Не удалось обновить статус');
  const d = await r.json();
  YT_PROD_DATA = d.prod;
  renderYoutubeStudio();
  const scSide2 = document.querySelector('#view-youtube .yt-scenes-scroll');
  if (scSide2) scSide2.scrollTop = prevSideTop;
  const scMd2 = document.querySelector('#view-youtube .yt-md-scroll');
  if (scMd2) scMd2.scrollTop = prevMdTop;
  const syncEl = document.getElementById('yt-sync-ind');
  if (syncEl) syncEl.textContent = 'сохранено (Git sync ~8с)';
}

/* Извлечение видимого текста из .yt-md-render с точным пропуском UI-бейджей и скрытых заметок */
function extractCleanRenderText(renderEl, targetNode, targetOffset) {
  const skipEl = (el) => {
    if (!el || el.nodeType !== 1) return false;
    if (el.classList.contains('yt-loc-badge-mini')) return true;
    if (el.tagName === 'SUMMARY' && el.closest('details.yt-bq-note')) return true;
    if (YT_HIDE_NOTES && (el.classList.contains('yt-note-wrap') || el.classList.contains('yt-hl') || el.classList.contains('yt-bq-note'))) return true;
    const det = el.closest('details.yt-bq-note');
    if (det && !det.open && el.closest('.yt-bq-body')) return true;
    return false;
  };
  let before = '', after = '', passed = false;
  const walk = (node) => {
    if (node.nodeType === 1 && skipEl(node)) return;
    if (node === targetNode && node.nodeType === 3) {
      const v = node.nodeValue || '';
      before += v.slice(0, targetOffset);
      after += v.slice(targetOffset);
      passed = true;
      return;
    }
    if (node === targetNode && node.nodeType === 1) {
      const ch = node.childNodes;
      for (let i = 0; i < ch.length; i++) {
        if (i === targetOffset) passed = true;
        walk(ch[i]);
      }
      if (targetOffset >= ch.length) passed = true;
      return;
    }
    if (node.nodeType === 3) {
      if (!passed) before += (node.nodeValue || '');
      else after += (node.nodeValue || '');
      return;
    }
    for (const c of node.childNodes) walk(c);
  };
  walk(renderEl);
  return { before: before.slice(-70), after: after.slice(0, 70) };
}

function getCaretFromClientPoint(x, y) {
  if (document.caretRangeFromPoint) {
    const r = document.caretRangeFromPoint(x, y);
    if (r) return { node: r.startContainer, offset: r.startOffset, rect: r.getBoundingClientRect() };
  }
  if (document.caretPositionFromPoint) {
    const pos = document.caretPositionFromPoint(x, y);
    if (pos) {
      const r = document.createRange();
      try { r.setStart(pos.offsetNode, pos.offset); r.collapse(true); } catch {}
      return { node: pos.offsetNode, offset: pos.offset, rect: r.getBoundingClientRect() };
    }
  }
  return null;
}

function snapRawInsertPos(body, rawPos) {
  let pos = Math.max(0, Math.min(body.length, rawPos));
  // Не вставляем посредине слова — доходим до конца слова
  if (pos > 0 && pos < body.length && /[A-Za-zА-Яа-яЁё0-9]/.test(body[pos - 1]) && /[A-Za-zА-Яа-яЁё0-9]/.test(body[pos])) {
    while (pos < body.length && /[A-Za-zА-Яа-яЁё0-9_-]/.test(body[pos])) pos++;
  }
  // Не разрываем закрывающие инлайн-маркеры ==...==%%...%% / ** / ]]
  const tailM = body.slice(pos).match(/^(?:==(?:%%[ms](?::(?:todo|done|partial))?%%)?|\*\*|\]\]|\))/);
  if (tailM) pos += tailM[0].length;
  return pos;
}

function resolveRawPosFromCaret(body, renderEl, caretNode, caretOffset) {
  const { before, after } = extractCleanRenderText(renderEl, caretNode, caretOffset);
  const cBqs = _loadYtBqCollapsed();
  const idxMap = buildMdPlainIndex(body, YT_HIDE_NOTES, cBqs);
  const hay = idxMap.plain;
  const pNorm = normPlainStr(before);
  const sNorm = normPlainStr(after);

  let plainPos = -1;
  // 1. Поиск по стыку prefix + suffix
  for (const w of [26, 18, 12, 7]) {
    const pT = pNorm.slice(-w);
    const sH = sNorm.slice(0, w);
    if (pT.length < 3 || sH.length < 3) continue;
    for (const joiner of ['', ' ']) {
      const q = pT + joiner + sH;
      const hit = hay.indexOf(q);
      if (hit !== -1) {
        plainPos = hit + pT.length;
        break;
      }
    }
    if (plainPos !== -1) break;
  }
  // 2. Фоллбэк: только по prefix (конец абзаца)
  if (plainPos === -1 && pNorm.length >= 4) {
    for (const w of [28, 18, 10]) {
      const pT = pNorm.slice(-w);
      if (pT.length < 4) continue;
      const hit = hay.lastIndexOf(pT);
      if (hit !== -1) { plainPos = hit + pT.length; break; }
    }
  }
  // 3. Фоллбэк: только по suffix (начало абзаца)
  if (plainPos === -1 && sNorm.length >= 4) {
    for (const w of [28, 18, 10]) {
      const sH = sNorm.slice(0, w);
      if (sH.length < 4) continue;
      const hit = hay.indexOf(sH);
      if (hit !== -1) { plainPos = hit; break; }
    }
  }
  if (plainPos === -1) return null;

  let rawPos = (plainPos > 0) ? idxMap.rawEnds[Math.min(plainPos - 1, idxMap.rawEnds.length - 1)] : (idxMap.rawStarts[0] || 0);
  rawPos = snapRawInsertPos(body, rawPos);
  return {
    rawPos,
    previewBefore: body.slice(Math.max(0, rawPos - 36), rawPos).replace(/\s+/g, ' '),
    previewAfter: body.slice(rawPos, Math.min(body.length, rawPos + 36)).replace(/\s+/g, ' '),
  };
}

function resolveCurrentSelectionInsertPos() {
  const renderEl = document.querySelector('#view-youtube .yt-md-render');
  if (!renderEl || !YT_CUR_FILE) return null;
  const sel = window.getSelection();
  if (!sel || sel.isCollapsed) return null;
  if (!renderEl.contains(sel.anchorNode) && !renderEl.contains(sel.focusNode)) return null;
  const selText = sel.toString().trim();
  if (selText.length < 2) return null;
  const rng = sel.getRangeAt(0);
  const { body } = splitYtFrontmatter(YT_CUR_FILE.content);
  const preObj = extractCleanRenderText(renderEl, rng.startContainer, rng.startOffset);
  const postObj = extractCleanRenderText(renderEl, rng.endContainer, rng.endOffset);
  const match = findSelectionRawRange(body, selText, preObj.before, postObj.after, true);
  if (!match) return null;
  const rawPos = snapRawInsertPos(body, match.rawEnd);
  return {
    rawPos,
    selText,
    rect: rng.getBoundingClientRect(),
    previewBefore: body.slice(Math.max(0, rawPos - 36), rawPos).replace(/\s+/g, ' '),
    previewAfter: body.slice(rawPos, Math.min(body.length, rawPos + 36)).replace(/\s+/g, ' '),
  };
}

function closeYtCtxMenu() {
  document.getElementById('yt-ctx-menu')?.classList.remove('show');
  _YT_CTX_STATE = null;
}

function onYtMdContextMenu(ev) {
  if (CUR_VIEW !== 'youtube' || YT_SUBTAB !== 'files' || !YT_CUR_FILE || YT_FILE_EDIT_MODE) return;
  if (ev.target.closest('a, button, input, textarea')) return;
  ev.preventDefault();
  closeYtLocAssignPop();
  hideYtLocTipNow();

  const renderEl = document.querySelector('#view-youtube .yt-md-render');
  const { body } = splitYtFrontmatter(YT_CUR_FILE.content);
  let ins = resolveCurrentSelectionInsertPos();
  const hasSel = !!(ins && ins.selText);
  if (!ins) {
    const caret = getCaretFromClientPoint(ev.clientX, ev.clientY);
    if (caret && renderEl && renderEl.contains(caret.node)) {
      ins = resolveRawPosFromCaret(body, renderEl, caret.node, caret.offset);
    }
  }
  _YT_CTX_STATE = {
    x: ev.clientX,
    y: ev.clientY,
    hasSel,
    ins,
  };

  const menu = document.getElementById('yt-ctx-menu');
  menu.innerHTML = `
    <button type="button" class="yt-ctx-item" onclick="openYtProdAddFromCtx()">
      ${SVG.link} <span><strong>В производство</strong>${ins ? ' (вставить ссылку сюда)' : ''}</span>
    </button>
    ${hasSel ? `
      <div class="yt-ctx-sep"></div>
      <button type="button" class="yt-ctx-item" onclick="closeYtCtxMenu();openYtLocForCurrentSelection(true)">
        ${SVG.film} <span>Назначить локацию съёмки</span>
      </button>
      <button type="button" class="yt-ctx-item" onclick="navigator.clipboard.writeText(_YT_CTX_STATE?.ins?.selText||'').catch(()=>{});closeYtCtxMenu();showToast('Текст скопирован')">
        ${SVG.book} <span>Копировать выделенное</span>
      </button>
    ` : ''}
  `;
  menu.classList.add('show');
  const mw = menu.offsetWidth || 235;
  const mh = menu.offsetHeight || 90;
  menu.style.left = Math.max(8, Math.min(window.innerWidth - mw - 10, ev.clientX)) + 'px';
  menu.style.top = Math.max(8, Math.min(window.innerHeight - mh - 10, ev.clientY)) + 'px';
}

function closeYtProdAddPop() {
  document.getElementById('yt-prod-add-pop')?.classList.remove('show');
  _YT_PROD_DRAFT = null;
}

async function _openYtProdAddPopover(opts) {
  const prodPath = getActiveYtProdPath();
  if (!prodPath) {
    if (confirm('Для этого сценария ещё не выбран файл производства. Создать новый файл производства?')) {
      await createYtProdFilePrompt();
    }
    return;
  }
  const prod = await loadYtProdForCurrentFile(false);
  if (!prod) return showToast('Не удалось прочитать файл производства');
  const cats = prod.categories || [];
  const lastCat = localStorage.getItem('plan_yt_prod_last_cat') || '';
  let defCat = opts.forceCategory || '';
  if (!defCat || !cats.some(c => c.name === defCat)) {
    const remembered = cats.find(c => c.name === lastCat);
    const firstNum = cats.find(c => c.has_numbered) || cats[0];
    defCat = remembered ? remembered.name : (firstNum ? firstNum.name : '');
  }
  const catObj = cats.find(c => c.name === defCat);
  _YT_PROD_DRAFT = {
    prodPath,
    prodName: prod.name,
    category: defCat,
    createCategory: !cats.length,
    newCategoryName: '',
    code: catObj ? catObj.next_code : 'R1',
    alias: '',
    text: '',
    checkboxMode: localStorage.getItem('plan_yt_prod_cb_mode') || 'single',
    insertInScript: opts.rawPos !== null && opts.rawPos !== undefined,
    wrapHighlight: localStorage.getItem('plan_yt_prod_wrap_hl') === '1',
    rawPos: opts.rawPos ?? null,
    previewBefore: opts.previewBefore || '',
    previewAfter: opts.previewAfter || '',
  };
  renderYtProdAddPop(opts.anchorRect || null);
  setTimeout(() => document.getElementById('yt-prod-ta')?.focus(), 20);
}

async function openYtProdAddFromCtx() {
  const st = _YT_CTX_STATE;
  closeYtCtxMenu();
  const ins = st?.ins || null;
  const rect = st ? { left: st.x, top: st.y, bottom: st.y + 4, right: st.x + 4 } : null;
  await _openYtProdAddPopover({
    rawPos: ins ? ins.rawPos : null,
    previewBefore: ins ? ins.previewBefore : '',
    previewAfter: ins ? ins.previewAfter : '',
    anchorRect: rect,
  });
}

async function openYtProdAddFromSelection() {
  const ins = resolveCurrentSelectionInsertPos();
  await _openYtProdAddPopover({
    rawPos: ins ? ins.rawPos : null,
    previewBefore: ins ? ins.previewBefore : '',
    previewAfter: ins ? ins.previewAfter : '',
    anchorRect: ins ? ins.rect : null,
  });
}

async function openYtProdAddQuickForCategory(catName) {
  const ins = resolveCurrentSelectionInsertPos();
  await _openYtProdAddPopover({
    forceCategory: catName,
    rawPos: ins ? ins.rawPos : null,
    previewBefore: ins ? ins.previewBefore : '',
    previewAfter: ins ? ins.previewAfter : '',
    anchorRect: ins ? ins.rect : null,
  });
}

function selectYtProdDraftCat(catName) {
  if (!_YT_PROD_DRAFT || !YT_PROD_DATA) return;
  _YT_PROD_DRAFT.createCategory = false;
  _YT_PROD_DRAFT.category = catName;
  const catObj = (YT_PROD_DATA.categories || []).find(c => c.name === catName);
  _YT_PROD_DRAFT.code = catObj ? catObj.next_code : 'P1';
  renderYtProdAddPop();
  setTimeout(() => document.getElementById('yt-prod-ta')?.focus(), 10);
}

function buildYtProdInsertSnippet(d) {
  const code = (d.code || 'P1').trim();
  const alias = (d.alias || '').trim() || code;
  const link = `[[${d.prodName}#${code}|${alias}]]`;
  return d.wrapHighlight ? `(==${link}==)` : `(${link})`;
}

function renderYtProdAddPop(anchorRect = null) {
  const pop = document.getElementById('yt-prod-add-pop');
  const d = _YT_PROD_DRAFT;
  if (!pop || !d) return;
  const cats = (YT_PROD_DATA && YT_PROD_DATA.categories) || [];
  const snippet = buildYtProdInsertSnippet(d);

  pop.innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:7px;">
      <strong style="font-size:0.84rem;">Добавить в производство</strong>
      <div style="display:inline-flex;align-items:center;gap:6px;">
        <span style="font-size:0.7rem;color:var(--sub);max-width:170px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;" title="${esc(d.prodPath)}">${esc(d.prodName)}</span>
        <button type="button" class="btn-ghost" style="padding:1px 5px;" onclick="closeYtProdAddPop()">✕</button>
      </div>
    </div>

    ${d.rawPos !== null ? `
      <div class="yt-prod-ctx-prev">
        …${esc(d.previewBefore)} <span class="yp-ins" id="yt-prod-snip-prev">${esc(snippet)}</span> ${esc(d.previewAfter)}…
      </div>
    ` : `<div class="yt-prod-ctx-prev">Позиция в сценарии не выбрана — пункт добавится в файл производства, а ссылка скопируется в буфер обмена.</div>`}

    <div style="font-size:0.71rem;color:var(--sub);margin-bottom:4px;">Категория (# заголовок из файла):</div>
    <div class="yt-loc-pills" style="margin-bottom:8px;">
      ${cats.map(c => `
        <button type="button" class="yt-loc-pill ${(!d.createCategory && d.category===c.name)?'active':''}" style="--lc:var(--accent)" onclick="selectYtProdDraftCat(${jsArg(c.name)})">
          <span>${esc(c.name)}</span>
          <span style="font-size:0.68rem;opacity:0.75;">${esc(c.next_code)}</span>
        </button>
      `).join('')}
      <button type="button" class="yt-loc-pill ${d.createCategory?'active':''}" style="--lc:var(--green)" onclick="_YT_PROD_DRAFT.createCategory=true;renderYtProdAddPop()">+ Категория</button>
    </div>

    ${d.createCategory ? `
      <div class="field" style="margin-bottom:8px;">
        <label style="font-size:0.72rem;">Название новой # категории</label>
        <input type="text" id="yt-prod-new-cat" value="${esc(d.newCategoryName || '')}" placeholder="напр. References, Screen, Inserts, Графика..." oninput="_YT_PROD_DRAFT.newCategoryName=this.value">
      </div>
    ` : ''}

    <div style="display:grid;grid-template-columns:120px minmax(0,1fr);gap:8px;margin-bottom:8px;">
      <div class="field" style="margin:0;">
        <label style="font-size:0.72rem;">Код (##)</label>
        <input type="text" id="yt-prod-code" value="${esc(d.code)}" style="font-family:ui-monospace,SFMono-Regular,monospace;" oninput="_YT_PROD_DRAFT.code=this.value;const el=document.getElementById('yt-prod-snip-prev');if(el)el.textContent=buildYtProdInsertSnippet(_YT_PROD_DRAFT);">
      </div>
      <div class="field" style="margin:0;">
        <label style="font-size:0.72rem;">Текст ссылки (пусто = код)</label>
        <input type="text" id="yt-prod-alias" value="${esc(d.alias)}" placeholder="${esc(d.code)}" oninput="_YT_PROD_DRAFT.alias=this.value;const el=document.getElementById('yt-prod-snip-prev');if(el)el.textContent=buildYtProdInsertSnippet(_YT_PROD_DRAFT);">
      </div>
    </div>

    <div class="field" style="margin-bottom:8px;">
      <label style="font-size:0.72rem;">Ссылки, описание или задачи (можно несколько строк)</label>
      <textarea id="yt-prod-ta" rows="4" placeholder="Вставь ссылки или напиши, что нужно снять / записать / найти..." oninput="_YT_PROD_DRAFT.text=this.value" onkeydown="if((event.metaKey||event.ctrlKey)&&event.key==='Enter'){event.preventDefault();commitYtProdAdd();}">${esc(d.text)}</textarea>
    </div>

    <div style="display:flex;flex-wrap:wrap;gap:8px 12px;align-items:center;margin-bottom:10px;font-size:0.74rem;color:var(--muted);">
      <select style="padding:3px 7px;font-size:0.74rem;" onchange="_YT_PROD_DRAFT.checkboxMode=this.value;localStorage.setItem('plan_yt_prod_cb_mode',this.value);">
        <option value="single" ${d.checkboxMode==='single'?'selected':''}>1 чекбокс + строки ниже</option>
        <option value="each" ${d.checkboxMode==='each'?'selected':''}>Каждая строка — чекбокс</option>
        <option value="plain" ${d.checkboxMode==='plain'?'selected':''}>Без чекбокса</option>
      </select>
      ${d.rawPos !== null ? `
        <label style="display:inline-flex;align-items:center;gap:5px;cursor:pointer;">
          <input type="checkbox" ${d.insertInScript?'checked':''} style="width:auto;" onchange="_YT_PROD_DRAFT.insertInScript=this.checked;"> Вставить в сценарий
        </label>
        <label style="display:inline-flex;align-items:center;gap:5px;cursor:pointer;">
          <input type="checkbox" ${d.wrapHighlight?'checked':''} style="width:auto;" onchange="_YT_PROD_DRAFT.wrapHighlight=this.checked;localStorage.setItem('plan_yt_prod_wrap_hl',this.checked?'1':'0');const el=document.getElementById('yt-prod-snip-prev');if(el)el.textContent=buildYtProdInsertSnippet(_YT_PROD_DRAFT);"> В ==...==
        </label>
      ` : ''}
    </div>

    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
      <span style="font-size:0.69rem;color:var(--sub);">⌘/Ctrl+Enter — сохранить</span>
      <div style="display:flex;gap:6px;">
        <button type="button" style="padding:4px 10px;font-size:0.76rem;" onclick="closeYtProdAddPop()">Отмена</button>
        <button type="button" class="btn-active" id="yt-prod-save-btn" style="padding:4px 12px;font-size:0.76rem;" onclick="commitYtProdAdd()">Добавить</button>
      </div>
    </div>
  `;
  pop.classList.add('show');
  if (anchorRect) {
    const pw = pop.offsetWidth || 420;
    const ph = pop.offsetHeight || 330;
    let left = anchorRect.left;
    let top = anchorRect.bottom + 8;
    if (top + ph > window.innerHeight - 10) top = Math.max(10, anchorRect.top - ph - 8);
    if (left + pw > window.innerWidth - 10) left = window.innerWidth - pw - 10;
    pop.style.left = Math.max(8, left) + 'px';
    pop.style.top = Math.max(8, top) + 'px';
  } else if (!pop.style.left) {
    pop.style.left = Math.max(10, Math.round((window.innerWidth - (pop.offsetWidth || 420)) / 2)) + 'px';
    pop.style.top = Math.max(60, Math.round((window.innerHeight - (pop.offsetHeight || 340)) / 2)) + 'px';
  }
}

async function commitYtProdAdd() {
  const d = _YT_PROD_DRAFT;
  if (!d) return;
  const catName = d.createCategory ? (document.getElementById('yt-prod-new-cat')?.value || d.newCategoryName || '').trim() : d.category;
  if (!catName) return showToast('Укажите категорию');
  const codeVal = (document.getElementById('yt-prod-code')?.value ?? d.code ?? '').trim();
  const aliasVal = (document.getElementById('yt-prod-alias')?.value ?? d.alias ?? '').trim();
  const textVal = document.getElementById('yt-prod-ta')?.value ?? d.text ?? '';
  const btn = document.getElementById('yt-prod-save-btn');
  if (btn) btn.disabled = true;

  try {
    const r = await fetch('/api/youtube/prod/add', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        path: d.prodPath,
        category: catName,
        code: codeVal,
        text: textVal,
        checkbox_mode: d.checkboxMode,
        create_category: !!d.createCategory,
      }),
    });
    const res = await r.json().catch(() => ({}));
    if (!r.ok) return showToast(res.detail || 'Ошибка добавления в производство');

    YT_PROD_PATH = d.prodPath;
    YT_PROD_DATA = res.prod;
    localStorage.setItem('plan_yt_prod_last_cat', res.category || catName);

    const finalCode = res.code;
    const linkTxt = `[[${res.prod_name}#${finalCode}|${aliasVal || finalCode}]]`;
    const insStr = d.wrapHighlight ? `(==${linkTxt}==)` : `(${linkTxt})`;

    const shouldInsert = d.insertInScript && d.rawPos !== null && YT_CUR_FILE && YT_CUR_FILE.rel_path !== d.prodPath;
    closeYtProdAddPop();
    try { window.getSelection()?.removeAllRanges(); } catch {}

    if (shouldInsert) {
      const { fm, body } = splitYtFrontmatter(YT_CUR_FILE.content);
      const pos = Math.max(0, Math.min(body.length, d.rawPos));
      const needLeadSp = pos > 0 && !/[\s(\[{]/.test(body[pos - 1]);
      const needTrailSp = pos < body.length && !/[\s.,!?;:)\]}]/.test(body[pos]);
      const nextBody = body.slice(0, pos) + (needLeadSp ? ' ' : '') + insStr + (needTrailSp ? ' ' : '') + body.slice(pos);
      await _persistYtMdKeepingScroll(fm + nextBody);
      showToast(`Добавлено ${finalCode} в «${res.category}» и вставлено в сценарий`);
    } else {
      try { await navigator.clipboard.writeText(insStr); } catch {}
      renderYoutubeStudio();
      showToast(`Добавлено ${finalCode} в «${res.category}» (ссылка скопирована)`);
    }
  } finally {
    if (btn) btn.disabled = false;
  }
}

async function setYtMainScript(projId, relPath) {
  await fetch('/api/youtube/projects/' + projId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ main_script: relPath }),
  });
  await loadYoutubeStudio(true);
  openYtProjectModal(projId);
}

async function createScriptInProject(projId, btn) {
  btn.disabled = true;
  try {
    const r = await fetch(`/api/youtube/projects/${projId}/create_script`, {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}',
    });
    if (!r.ok) { const e = await r.json().catch(()=>({})); return alert(e.detail || 'Ошибка'); }
    const d = await r.json();
    await loadYoutubeStudio(true);
    await loadYoutubeVaultFiles();
    showToast(`Создан сценарий: ${d.rel_path}`);
    openYtProjectModal(projId);
  } finally { btn.disabled = false; }
}

async function attachScriptInModal(projId, relPath) {
  await linkFileToYtProject(projId, relPath);
  openYtProjectModal(projId);
}

async function unlinkScriptFromProj(projId, idx) {
  const p = (YT_DATA?.projects || []).find(x => x.id === projId);
  if (!p) return;
  const sfiles = [...(p.script_files || [])];
  sfiles.splice(idx, 1);
  await fetch('/api/youtube/projects/' + projId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ script_files: sfiles }),
  });
  await loadYoutubeStudio(true);
  openYtProjectModal(projId);
}

async function _updateProjChecklist(projId, newChk) {
  await fetch('/api/youtube/projects/' + projId, {
    method: 'PATCH', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({ checklist: newChk }),
  });
  await loadYoutubeStudio(true);
  openYtProjectModal(projId);
}

async function applyDefaultYtChecklist(projId) {
  await _updateProjChecklist(projId, JSON.parse(JSON.stringify(YT_DATA?.default_checklist || [])));
}

async function toggleYtProjCheck(projId, idx, checked) {
  const p = (YT_DATA?.projects || []).find(x => x.id === projId);
  if (!p) return;
  const chk = JSON.parse(JSON.stringify(p.checklist || []));
  if (chk[idx]) chk[idx].done = !!checked;
  await _updateProjChecklist(projId, chk);
}

async function removeYtProjCheck(projId, idx) {
  const p = (YT_DATA?.projects || []).find(x => x.id === projId);
  if (!p) return;
  const chk = JSON.parse(JSON.stringify(p.checklist || []));
  chk.splice(idx, 1);
  await _updateProjChecklist(projId, chk);
}

async function addYtProjCheck(projId) {
  const inp = document.getElementById('ytp-new-chk');
  const txt = (inp?.value || '').trim();
  if (!txt) return;
  const p = (YT_DATA?.projects || []).find(x => x.id === projId);
  if (!p) return;
  const chk = [...(p.checklist || []), { text: txt, done: false }];
  await _updateProjChecklist(projId, chk);
}

async function openYtLikedModal() {
  if (!YT_DATA) await loadYoutubeStudio(true);
  const sel = document.getElementById('yt-liked-target-proj');
  if (sel) {
    sel.innerHTML = '<option value="">Во входящие (без проекта)</option>' +
      (YT_DATA?.projects || []).filter(p => p.stage !== 'done').map(p => `<option value="${p.id}">В проект: ${esc(p.title)}</option>`).join('');
  }
  document.getElementById('yt-liked-list').innerHTML = '<div style="font-size:0.82rem;color:var(--sub);">Загрузка liked_news...</div>';
  document.getElementById('yt-liked-modal-bg').classList.add('show');
  const r = await fetch('/api/youtube/liked_news');
  if (r.ok) {
    YT_LIKED_ITEMS = (await r.json()).items || [];
    renderYtLikedModalList();
  }
}

function renderYtLikedModalList() {
  const box = document.getElementById('yt-liked-list');
  const q = (document.getElementById('yt-liked-search')?.value || '').trim().toLowerCase();
  const list = YT_LIKED_ITEMS.filter(it => !q || `${it.title} ${it.summary_ru} ${it.topics_ru} ${it.sections}`.toLowerCase().includes(q));
  box.innerHTML = list.map((it, idx) => `
    <div class="h-row" style="margin-bottom:7px;">
      <div class="h-row-top">
        <span class="h-row-title">${esc(it.title)}</span>
        ${it.in_yt
          ? `<span class="badge" style="color:var(--green);border-color:var(--green);">${SVG.check} В YouTube</span>`
          : `<button type="button" style="padding:3px 9px;font-size:0.75rem;flex-shrink:0;" onclick="importLikedItemToYt(${idx}, this)">+ В YouTube</button>`}
      </div>
      ${it.summary_ru ? `<div style="font-size:0.79rem;color:var(--muted);margin-top:4px;">${esc(it.summary_ru)}</div>` : ''}
      <div class="h-row-sub">
        <span>${esc(it.sections)}</span>
        <span>${esc(it.added_date)}</span>
        <span class="h-link" onclick="openYtClipViewer(${jsArg(it.rel_path)}, ${jsArg(it.title)})">Читать заметку</span>
      </div>
    </div>
  `).join('') || '<div style="font-size:0.82rem;color:var(--sub);">Ничего не найдено</div>';
}

async function importLikedItemToYt(idx, btn) {
  const q = (document.getElementById('yt-liked-search')?.value || '').trim().toLowerCase();
  const list = YT_LIKED_ITEMS.filter(it => !q || `${it.title} ${it.summary_ru} ${it.topics_ru} ${it.sections}`.toLowerCase().includes(q));
  const it = list[idx];
  if (!it) return;
  const projVal = document.getElementById('yt-liked-target-proj')?.value || '';
  if (btn) btn.disabled = true;
  const r = await fetch('/api/youtube/materials', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      title: it.title, url: it.url || '', summary: it.summary_ru || '',
      source: 'liked_news', vault_rel_path: it.rel_path, tags: it.sections || '',
      project_id: projVal ? Number(projVal) : null, auto_clip: false,
    }),
  });
  if (r.ok) {
    it.in_yt = true;
    renderYtLikedModalList();
    showToast(`Добавлено в материалы YouTube: ${it.title.slice(0,40)}`);
    await loadYoutubeStudio(true);
  } else if (btn) {
    btn.disabled = false;
  }
}

window.addEventListener('DOMContentLoaded', async () => {
  initUiFontsPlan();
  ensureHomeClockTicks();
  updateHomeClock();
  setInterval(updateHomeClock, 1000);

  const savedFolder = localStorage.getItem('plan_active_folder');
  const rawHash = window.location.hash;
  const hView = (['#calendar','#board','#home','#youtube','#settings'].includes(rawHash)) ? rawHash.slice(1) : 'home';
  const _boardProm = loadBoard(true).catch(console.error);
  if (hView === 'home') {
    switchView('home', 'replace', true);
    await Promise.all([_boardProm, loadHome(true).catch(console.error)]);
  } else if (hView === 'calendar') {
    switchView('calendar', 'replace', true);
    await _boardProm;
  } else {
    await _boardProm;
    switchView(hView, 'replace', true);
  }
  if (savedFolder && ['tasks','queue','shopping'].includes(savedFolder)) {
    toggleFolder(savedFolder);
  }
  window.addEventListener('popstate', (ev) => {
    const v = (ev.state && ev.state.view) || (['#calendar','#board','#home','#youtube','#settings'].includes(window.location.hash) ? window.location.hash.slice(1) : 'home');
    switchView(v, false, false);
  });
  setInterval(() => {
    if (document.hidden) return;
    const activeInp = document.activeElement;
    if (!(activeInp && (activeInp.closest('#board-root .col-add') || activeInp.closest('#view-home')))) {
      if (CUR_VIEW === 'home') loadHome(false);
      if (CUR_VIEW === 'board' || ACTIVE_FOLDER) loadBoard(false);
      if (CUR_VIEW === 'calendar' && !isCalGestureActive()) silentRevalidateCalendar();
    }
  }, 30000);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) {
      updateHomeClock();
      loadBoard(false);
      if (CUR_VIEW === 'home') loadHome(false);
      if (CUR_VIEW === 'calendar' && !isCalGestureActive()) silentRevalidateCalendar();
    }
  });
});
</script>
</body>
</html>
"""




@app.get("/static/marked.min.js")
def static_marked(req: Request):
    ent = _STATIC_ASSETS.get("marked")
    if ent is None:
        raw_b = (HOME / "static" / "marked.min.js").read_bytes()
        ent = (raw_b, _gz_mod.compress(raw_b, compresslevel=6), _make_etag(raw_b))
        _STATIC_ASSETS["marked"] = ent
    return _negotiate_bytes(req, ent[0], ent[1], ent[2], "application/javascript; charset=utf-8", cache_ctrl="public, max-age=31536000, immutable")


@app.get("/static/fullcalendar.min.js")
def static_fullcalendar(req: Request):
    ent = _STATIC_ASSETS.get("fc")
    if ent is None:
        raw_b = (HOME / "fullcalendar.min.js").read_bytes()
        ent = (raw_b, _gz_mod.compress(raw_b, compresslevel=6), _make_etag(raw_b))
        _STATIC_ASSETS["fc"] = ent
    return _negotiate_bytes(req, ent[0], ent[1], ent[2], "application/javascript; charset=utf-8", cache_ctrl="public, max-age=31536000, immutable")

@app.get("/favicon.ico")
def favicon_ico():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "plan.ico"), media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})

@app.get("/favicon.svg")
def favicon_svg():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "plan.svg"), media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/apple-touch-icon.png")
def apple_touch_icon():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "plan-180.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-192.png")
def icon_192():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "plan-192.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-512.png")
def icon_512():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "plan-512.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})

_HTML_RAW = HTML_PAGE.encode("utf-8")
_HTML_GZ = _gz_mod.compress(_HTML_RAW, compresslevel=6)
_HTML_ETAG = _make_etag(_HTML_RAW)

@app.get("/")
def index(req: Request):
    return _negotiate_bytes(req, _HTML_RAW, _HTML_GZ, _HTML_ETAG, "text/html; charset=utf-8")


import atexit as _atexit
_atexit.register(lambda: youtube_sync.flush_dirty_vault_files(min_idle_sec=0.0))

if __name__ == "__main__":
    gcal_sync.start_gcal_sync_worker()
    threading.Thread(target=background_loop, daemon=True).start()
    threading.Thread(target=gcal_sync.prewarm_calendar_cache, daemon=True).start()
    port = int(os.environ.get("PLAN_PORT", "8094"))
    uvicorn.run(app, host="127.0.0.1", port=port, access_log=False)
