#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx", "cryptography", "icalendar", "recurring-ical-events", "markdown"]
# ///
import base64, concurrent.futures, threading, datetime as dt, json, os, pathlib, re, sqlite3, sys, time, urllib.parse, zoneinfo
import httpx, markdown

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))

GCAL_ID = os.environ.get("GOOGLE_CALENDAR_ID", "").strip().strip("'\"")
GCAL_KEY_FILE = pathlib.Path(
    os.environ.get("GOOGLE_CALENDAR_KEY_FILE", pathlib.Path.home() / ".config" / "digest" / "google_calendar.json")
).expanduser()

CACHE_TTL_SEC = 90

# Google Calendar event colorId (1-11) + привязка колонки к календарю (легко перенаправить в разные календари позже)
DEFAULT_COLUMN_ROUTING = {
    "life":     {"label": "Бытовое",          "block": "tasks",    "calendar_id": GCAL_ID, "color_id": "7"},   # Peacock
    "science":  {"label": "Научное",          "block": "tasks",    "calendar_id": GCAL_ID, "color_id": "9"},   # Blueberry
    "youtube":  {"label": "Ютубное",          "block": "tasks",    "calendar_id": GCAL_ID, "color_id": "11"},  # Tomato
    "cinema":   {"label": "Киношное",         "block": "queue",    "calendar_id": GCAL_ID, "color_id": "3"},   # Grape
    "music":    {"label": "Музыкальное",      "block": "queue",    "calendar_id": GCAL_ID, "color_id": "2"},   # Sage
    "papers":   {"label": "Научное (статьи)", "block": "queue",    "calendar_id": GCAL_ID, "color_id": "1"},   # Lavender
    "shopping": {"label": "Покупковое",       "block": "shopping", "calendar_id": GCAL_ID, "color_id": "5"},   # Banana
    "wishlist": {"label": "Вишлистовое",      "block": "shopping", "calendar_id": GCAL_ID, "color_id": "10"},  # Basil
}

GCAL_COLOR_NAMES = {
    "1": "Лавандовый", "2": "Шалфейный", "3": "Виноградный", "4": "Фламинго",
    "5": "Банановый", "6": "Мандариновый", "7": "Бирюзовый", "8": "Графитовый",
    "9": "Черничный", "10": "Базиликовый", "11": "Томатный",
}


def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    return con


def init_calendar_db():
    with get_db() as con:
        con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
        con.execute("""CREATE TABLE IF NOT EXISTS item_schedules (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_type TEXT NOT NULL DEFAULT 'standalone',
            item_id TEXT NOT NULL DEFAULT '',
            column_key TEXT NOT NULL DEFAULT 'life',
            title TEXT NOT NULL,
            calendar_id TEXT NOT NULL,
            gcal_event_id TEXT NOT NULL,
            start_iso TEXT NOT NULL,
            end_iso TEXT NOT NULL,
            all_day INTEGER DEFAULT 0,
            is_deadline INTEGER DEFAULT 0,
            warn_days INTEGER DEFAULT 7,
            notes TEXT DEFAULT '',
            created_at TEXT,
            updated_at TEXT,
            UNIQUE(calendar_id, gcal_event_id)
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS calendar_cache (
            cache_key TEXT PRIMARY KEY,
            payload_json TEXT,
            fetched_ts INTEGER
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS gcal_sync_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            op TEXT NOT NULL,
            calendar_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            attempts INTEGER DEFAULT 0,
            last_error TEXT DEFAULT '',
            created_ts REAL
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS gcal_id_map (
            local_id TEXT PRIMARY KEY,
            calendar_id TEXT NOT NULL,
            real_id TEXT NOT NULL
        )""")
        con.commit()


init_calendar_db()


# --- НАСТРОЙКИ PLANNER (дедлайны, Apple ICS, маршрутизация колонок) ---
def load_plan_settings():
    defaults = {
        "deadline_default_warn_days": 7,
        "deadline_notify_hour": 9,
        "deadline_matrix_room": "",
        "column_routing": {k: dict(v) for k, v in DEFAULT_COLUMN_ROUTING.items()},
        "extra_google_calendars": {},
        "apple_ics_calendars": [],
        "cal_bottom_mode": "summary",
        "cal_slot_min": 7,
        "cal_slot_max": 24,
        "cal_expand_rows": True,
        "weather_city": "Москва",
        "weather_lat": 55.7558,
        "weather_lon": 37.6173,
    }
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='plan_settings'").fetchone()
    if row and row["v"]:
        try:
            saved = json.loads(row["v"])
            defaults["deadline_default_warn_days"] = max(1, min(60, int(saved.get("deadline_default_warn_days", 7))))
            defaults["deadline_notify_hour"] = max(0, min(23, int(saved.get("deadline_notify_hour", 9))))
            defaults["deadline_matrix_room"] = str(saved.get("deadline_matrix_room") or "").strip()
            saved_rt = saved.get("column_routing") or {}
            for k, v in DEFAULT_COLUMN_ROUTING.items():
                merged = dict(v)
                if isinstance(saved_rt.get(k), dict):
                    if saved_rt[k].get("calendar_id"):
                        merged["calendar_id"] = str(saved_rt[k]["calendar_id"]).strip()
                    if saved_rt[k].get("color_id"):
                        merged["color_id"] = str(saved_rt[k]["color_id"]).strip()
                defaults["column_routing"][k] = merged
            ics_list = []
            for c in saved.get("apple_ics_calendars") or []:
                if isinstance(c, dict) and (c.get("url") or "").strip():
                    ics_list.append({
                        "id": str(c.get("id") or f"ics_{len(ics_list)+1}"),
                        "name": str(c.get("name") or "Apple Calendar").strip(),
                        "url": str(c.get("url") or "").strip(),
                        "color": str(c.get("color") or "#88c0d0").strip(),
                        "enabled": bool(c.get("enabled", True)),
                    })
            defaults["apple_ics_calendars"] = ics_list
            saved_eg = saved.get("extra_google_calendars") or {}
            if isinstance(saved_eg, dict):
                eg_clean = {}
                for cid_k, cfg_v in saved_eg.items():
                    if isinstance(cfg_v, dict) and str(cid_k).strip():
                        ck = str(cfg_v.get("column_key") or "external_google").strip()
                        if ck != "external_google" and ck not in DEFAULT_COLUMN_ROUTING:
                            ck = "external_google"
                        role_v = str(cfg_v.get("role") or "").strip().lower()
                        if role_v not in {"", "teaching"}:
                            role_v = ""
                        eg_clean[str(cid_k).strip()] = {
                            "column_key": ck,
                            "color": str(cfg_v.get("color") or "#7fbbb3").strip(),
                            "writable": bool(cfg_v.get("writable", False)),
                            "role": role_v,
                        }
                defaults["extra_google_calendars"] = eg_clean
            bm = str(saved.get("cal_bottom_mode") or "summary").strip()
            defaults["cal_bottom_mode"] = bm if bm in {"summary", "tasks", "pulse", "none"} else "summary"
            smin = max(0, min(16, int(saved.get("cal_slot_min", 7))))
            smax = max(smin + 4, min(24, int(saved.get("cal_slot_max", 24))))
            defaults["cal_slot_min"] = smin
            defaults["cal_slot_max"] = smax
            defaults["cal_expand_rows"] = bool(saved.get("cal_expand_rows", True))
            if saved.get("weather_city"):
                defaults["weather_city"] = str(saved["weather_city"]).strip()[:80]
            if saved.get("weather_lat") is not None and saved.get("weather_lon") is not None:
                defaults["weather_lat"] = float(saved["weather_lat"])
                defaults["weather_lon"] = float(saved["weather_lon"])
        except Exception:
            pass
    return defaults


def save_plan_settings(new_settings):
    cur = load_plan_settings()
    if "deadline_default_warn_days" in new_settings:
        cur["deadline_default_warn_days"] = max(1, min(60, int(new_settings["deadline_default_warn_days"])))
    if "deadline_notify_hour" in new_settings:
        cur["deadline_notify_hour"] = max(0, min(23, int(new_settings["deadline_notify_hour"])))
    if "deadline_matrix_room" in new_settings:
        cur["deadline_matrix_room"] = str(new_settings["deadline_matrix_room"] or "").strip()
    if isinstance(new_settings.get("column_routing"), dict):
        for k in DEFAULT_COLUMN_ROUTING:
            upd = new_settings["column_routing"].get(k)
            if isinstance(upd, dict):
                if upd.get("calendar_id"):
                    cur["column_routing"][k]["calendar_id"] = str(upd["calendar_id"]).strip()
                if upd.get("color_id"):
                    cur["column_routing"][k]["color_id"] = str(upd["color_id"]).strip()
    if isinstance(new_settings.get("apple_ics_calendars"), list):
        cleaned = []
        for idx, c in enumerate(new_settings["apple_ics_calendars"], 1):
            if isinstance(c, dict) and (c.get("url") or "").strip():
                cleaned.append({
                    "id": str(c.get("id") or f"ics_{idx}_{int(time.time())}"),
                    "name": str(c.get("name") or f"Apple #{idx}").strip(),
                    "url": str(c.get("url") or "").strip(),
                    "color": str(c.get("color") or "#88c0d0").strip(),
                    "enabled": bool(c.get("enabled", True)),
                })
        cur["apple_ics_calendars"] = cleaned
    if isinstance(new_settings.get("extra_google_calendars"), dict):
        eg_out = {}
        for cid_k, cfg_v in new_settings["extra_google_calendars"].items():
            if isinstance(cfg_v, dict) and str(cid_k).strip():
                ck = str(cfg_v.get("column_key") or "external_google").strip()
                if ck != "external_google" and ck not in DEFAULT_COLUMN_ROUTING:
                    ck = "external_google"
                role_v = str(cfg_v.get("role") or "").strip().lower()
                if role_v not in {"", "teaching"}:
                    role_v = ""
                eg_out[str(cid_k).strip()] = {
                    "column_key": ck,
                    "color": str(cfg_v.get("color") or "#7fbbb3").strip(),
                    "writable": bool(cfg_v.get("writable", False)),
                    "role": role_v,
                }
        cur["extra_google_calendars"] = eg_out
    if "cal_bottom_mode" in new_settings:
        bm = str(new_settings.get("cal_bottom_mode") or "summary").strip()
        cur["cal_bottom_mode"] = bm if bm in {"summary", "tasks", "pulse", "none"} else "summary"
    if "cal_slot_min" in new_settings or "cal_slot_max" in new_settings:
        smin = max(0, min(16, int(new_settings.get("cal_slot_min", cur.get("cal_slot_min", 7)))))
        smax = max(smin + 4, min(24, int(new_settings.get("cal_slot_max", cur.get("cal_slot_max", 24)))))
        cur["cal_slot_min"] = smin
        cur["cal_slot_max"] = smax
    if "cal_expand_rows" in new_settings:
        cur["cal_expand_rows"] = bool(new_settings.get("cal_expand_rows"))
    if new_settings.get("weather_city"):
        cur["weather_city"] = str(new_settings["weather_city"]).strip()[:80]
    if new_settings.get("weather_lat") is not None and new_settings.get("weather_lon") is not None:
        cur["weather_lat"] = float(new_settings["weather_lat"])
        cur["weather_lon"] = float(new_settings["weather_lon"])

    with get_db() as con:
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('plan_settings', ?)", (json.dumps(cur, ensure_ascii=False),))
        con.execute("DELETE FROM calendar_cache")
        con.commit()
    return cur


def invalidate_calendar_cache():
    with get_db() as con:
        con.execute("DELETE FROM calendar_cache")
        con.commit()


# --- GOOGLE CALENDAR JWT CLIENT (кэш OAuth2-токена 50 мин + keep-alive пул + параллельный fetch) ---
_GCAL_TOKEN_LOCK = threading.Lock()
_GCAL_TOKEN_CACHE = {"token": "", "exp": 0.0}
_GCAL_SA_CACHE = {"mtime": 0.0, "sa": None, "priv_key": None}
_GCAL_HTTP_LOCK = threading.Lock()
_GCAL_HTTP_CLIENTS = {}
_ICS_MEM_LOCK = threading.Lock()
_ICS_MEM_CACHE = {}  # url -> {"etag": str, "last_mod": str, "fetched_ts": float, "cal": Calendar}


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _get_gcal_http(use_proxy: bool) -> httpx.Client:
    with _GCAL_HTTP_LOCK:
        c = _GCAL_HTTP_CLIENTS.get(use_proxy)
        if c is None or c.is_closed:
            limits = httpx.Limits(max_connections=16, max_keepalive_connections=8, keepalive_expiry=90.0)
            c = httpx.Client(timeout=20.0, trust_env=use_proxy, limits=limits)
            _GCAL_HTTP_CLIENTS[use_proxy] = c
        return c


def _load_sa_and_key():
    from cryptography.hazmat.primitives import serialization
    if not GCAL_KEY_FILE.exists():
        raise RuntimeError(f"Файл ключа Google Calendar не найден: {GCAL_KEY_FILE}")
    mt = GCAL_KEY_FILE.stat().st_mtime
    if _GCAL_SA_CACHE["sa"] is not None and _GCAL_SA_CACHE["mtime"] == mt:
        return _GCAL_SA_CACHE["sa"], _GCAL_SA_CACHE["priv_key"]
    sa = json.loads(GCAL_KEY_FILE.read_text(encoding="utf-8"))
    priv_key = serialization.load_pem_private_key(sa["private_key"].encode("utf-8"), password=None)
    _GCAL_SA_CACHE.update({"mtime": mt, "sa": sa, "priv_key": priv_key})
    return sa, priv_key


def _get_gcal_access_token(use_proxy: bool, force_refresh: bool = False) -> str:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    now = time.time()
    if not force_refresh and _GCAL_TOKEN_CACHE["token"] and now < (_GCAL_TOKEN_CACHE["exp"] - 300):
        return _GCAL_TOKEN_CACHE["token"]

    with _GCAL_TOKEN_LOCK:
        now = time.time()
        if not force_refresh and _GCAL_TOKEN_CACHE["token"] and now < (_GCAL_TOKEN_CACHE["exp"] - 300):
            return _GCAL_TOKEN_CACHE["token"]
        sa, priv_key = _load_sa_and_key()
        iat = int(now)
        header = _b64url(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
        payload = _b64url(json.dumps({
            "iss": sa["client_email"],
            "scope": "https://www.googleapis.com/auth/calendar",
            "aud": sa.get("token_uri", "https://oauth2.googleapis.com/token"),
            "iat": iat,
            "exp": iat + 3600,
        }).encode())
        signing_input = f"{header}.{payload}".encode("ascii")
        sig = priv_key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
        jwt_assertion = f"{header}.{payload}.{_b64url(sig)}"

        token_uri = sa.get("token_uri", "https://oauth2.googleapis.com/token")
        client = _get_gcal_http(use_proxy)
        tr = client.post(token_uri, data={
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": jwt_assertion,
        })
        tr.raise_for_status()
        tj = tr.json()
        tok = tj["access_token"]
        exp_in = int(tj.get("expires_in") or 3600)
        _GCAL_TOKEN_CACHE["token"] = tok
        _GCAL_TOKEN_CACHE["exp"] = time.time() + exp_in
        return tok


def _gcal_request(method, path, params=None, json_body=None):
    api_url = f"https://www.googleapis.com/calendar/v3{path}"
    for use_proxy in (True, False):
        try:
            client = _get_gcal_http(use_proxy)
            token = _get_gcal_access_token(use_proxy, force_refresh=False)
            r = client.request(method, api_url, params=params, json=json_body, headers={"Authorization": f"Bearer {token}"})
            if r.status_code == 401:
                token = _get_gcal_access_token(use_proxy, force_refresh=True)
                r = client.request(method, api_url, params=params, json=json_body, headers={"Authorization": f"Bearer {token}"})
            if r.status_code == 204:
                return {}
            r.raise_for_status()
            return r.json()
        except httpx.HTTPStatusError as he:
            detail = he.response.text[:300]
            raise RuntimeError(f"Google Calendar API HTTP {he.response.status_code}: {detail}")
        except Exception as e:
            if not use_proxy:
                raise e
    return {}


def get_writable_google_calendars():
    settings = load_plan_settings()
    cals = {GCAL_ID}
    for cfg in settings["column_routing"].values():
        cid = (cfg.get("calendar_id") or "").strip()
        if cid:
            cals.add(cid)
    for cid, cfg in (settings.get("extra_google_calendars") or {}).items():
        if isinstance(cfg, dict) and cfg.get("writable"):
            cals.add(cid)
    return cals


def get_teaching_calendar_id() -> str:
    settings = load_plan_settings()
    for cid, cfg in (settings.get("extra_google_calendars") or {}).items():
        if isinstance(cfg, dict) and cfg.get("writable") and cfg.get("role") == "teaching":
            return cid
    return ""


def list_writable_calendars_meta():
    settings = load_plan_settings()
    eg_cfg = settings.get("extra_google_calendars") or {}
    with get_db() as con:
        row_cn = con.execute("SELECT v FROM state WHERE k='gcal_cal_names'").fetchone()
    cal_names = json.loads(row_cn["v"]) if (row_cn and row_cn["v"]) else {}
    out = [{"id": GCAL_ID, "name": "Основной", "role": "primary", "column_key": "life"}]
    seen = {GCAL_ID}
    for cid in get_all_google_read_calendars():
        if cid in seen:
            continue
        c = eg_cfg.get(cid) or {}
        if cid in get_writable_google_calendars():
            seen.add(cid)
            out.append({
                "id": cid,
                "name": cal_names.get(cid) or ("Преподавательский" if c.get("role") == "teaching" else cid[:28]),
                "role": c.get("role") or "",
                "column_key": c.get("column_key") or ("science" if c.get("role") == "teaching" else "life"),
            })
    return out


def get_all_google_read_calendars():
    cals = [GCAL_ID]
    extra_env = os.environ.get("GOOGLE_EXTRA_CALENDARS", "")
    for part in extra_env.split(","):
        p = part.strip().strip("'\"")
        if p and p not in cals:
            cals.append(p)
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='gcal_extra_ids'").fetchone()
        if row and row["v"]:
            for part in json.loads(row["v"]):
                if part and part not in cals:
                    cals.append(part)
    for cid in get_writable_google_calendars():
        if cid not in cals:
            cals.append(cid)
    return cals


def _parse_iso_dt(val: str) -> dt.datetime:
    s = (val or "").strip()
    if len(s) == 10:
        d = dt.date.fromisoformat(s)
        return dt.datetime(d.year, d.month, d.day, 0, 0, tzinfo=TZ_MSK)
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=TZ_MSK)
    return parsed.astimezone(TZ_MSK)


def _strip_deadline_prefix(title: str) -> str:
    return re.sub(r"^\[ДЕДЛАЙН\]\s*", "", (title or "").strip(), flags=re.I).strip()


# --- APPLE / ICS CALENDARS (READ-ONLY, с RAM-кэшем и ETag/304) ---
def _fetch_ics_events(cal_cfg, start_dt: dt.datetime, end_dt: dt.datetime, force_refresh: bool = False):
    import icalendar, recurring_ical_events

    raw_url = (cal_cfg.get("url") or "").strip()
    if not raw_url:
        return []
    url = re.sub(r"^webcal://", "https://", raw_url, flags=re.I)

    with _ICS_MEM_LOCK:
        cached = _ICS_MEM_CACHE.get(url)

    cal = None
    if cached and (not force_refresh) and (time.time() - cached["fetched_ts"] < 600):
        cal = cached["cal"]

    if cal is None:
        hdrs = {"User-Agent": "PlanHubCalendar/1.0"}
        if cached:
            if cached.get("etag"):
                hdrs["If-None-Match"] = cached["etag"]
            if cached.get("last_mod"):
                hdrs["If-Modified-Since"] = cached["last_mod"]
        content = None
        not_modified = False
        last_err = None
        new_etag = cached.get("etag", "") if cached else ""
        new_lmod = cached.get("last_mod", "") if cached else ""
        for use_proxy in (True, False):
            try:
                client = _get_gcal_http(use_proxy)
                r = client.get(url, headers=hdrs, follow_redirects=True)
                if r.status_code == 304 and cached:
                    not_modified = True
                    break
                r.raise_for_status()
                content = r.content
                new_etag = r.headers.get("etag") or ""
                new_lmod = r.headers.get("last-modified") or ""
                break
            except Exception as e:
                last_err = e
        if not_modified and cached:
            cal = cached["cal"]
            with _ICS_MEM_LOCK:
                cached["fetched_ts"] = time.time()
        elif content is not None:
            cal = icalendar.Calendar.from_ical(content)
            with _ICS_MEM_LOCK:
                _ICS_MEM_CACHE[url] = {
                    "etag": new_etag,
                    "last_mod": new_lmod,
                    "fetched_ts": time.time(),
                    "cal": cal,
                }
        elif cached:
            cal = cached["cal"]
        else:
            raise RuntimeError(f"ICS fetch error ({cal_cfg.get('name')}): {last_err}")

    occs = recurring_ical_events.of(cal).between(start_dt, end_dt)
    events = []
    cal_id = f"ics:{cal_cfg.get('id')}"
    cal_name = cal_cfg.get("name") or "Apple Calendar"
    cal_color = cal_cfg.get("color") or "#88c0d0"

    for idx, comp in enumerate(occs):
        if comp.name != "VEVENT":
            continue
        summary = str(comp.get("SUMMARY") or "(Без названия)").strip()
        desc = str(comp.get("DESCRIPTION") or "").strip()
        uid = str(comp.get("UID") or f"ics_ev_{idx}")
        dtstart = comp.get("DTSTART")
        dtend = comp.get("DTEND")
        if not dtstart:
            continue
        sv = dtstart.dt
        ev = dtend.dt if dtend else None
        all_day = isinstance(sv, dt.date) and not isinstance(sv, dt.datetime)
        if all_day:
            st_iso = sv.isoformat()
            if isinstance(ev, dt.date) and not isinstance(ev, dt.datetime):
                en_iso = ev.isoformat()
            else:
                en_iso = (sv + dt.timedelta(days=1)).isoformat()
        else:
            sv_dt = sv.astimezone(TZ_MSK) if sv.tzinfo else sv.replace(tzinfo=TZ_MSK)
            if isinstance(ev, dt.datetime):
                ev_dt = ev.astimezone(TZ_MSK) if ev.tzinfo else ev.replace(tzinfo=TZ_MSK)
            else:
                ev_dt = sv_dt + dt.timedelta(hours=1)
            st_iso = sv_dt.isoformat()
            en_iso = ev_dt.isoformat()

        events.append({
            "id": f"{cal_id}::{uid}::{st_iso}",
            "gcal_event_id": uid,
            "calendar_id": cal_id,
            "calendar_name": cal_name,
            "source": "apple_ics",
            "writable": False,
            "title": summary,
            "raw_title": summary,
            "start": st_iso,
            "end": en_iso,
            "allDay": all_day,
            "description": desc,
            "column_key": "external_apple",
            "color_id": "",
            "custom_color": cal_color,
            "is_deadline": False,
            "warn_days": 7,
            "item_type": "",
            "item_id": "",
            "recurring_event_id": "",
            "is_recurring": bool(comp.get("RRULE")),
        })
    return events


_SYNC_EVENT = threading.Event()
_BG_REFRESH_LOCK = threading.Lock()
_BG_REFRESH_KEYS = set()
SOFT_CACHE_TTL_SEC = 120
HARD_CACHE_TTL_SEC = 3600


def _patch_calendar_cache(op: str, ev_obj: dict = None, full_id: str = None, replace_id: tuple = None):
    """Мгновенно обновляет закэшированные окна calendar_cache без сетевого сброса всего кэша."""
    with get_db() as con:
        rows = con.execute("SELECT cache_key, payload_json, fetched_ts FROM calendar_cache").fetchall()
        for r in rows:
            try:
                payload = json.loads(r["payload_json"])
            except Exception:
                continue
            evs = payload.get("events") or []
            changed = False
            if op == "upsert" and ev_obj:
                eid = ev_obj["id"]
                idx = next((i for i, x in enumerate(evs) if x.get("id") == eid), None)
                if idx is not None:
                    evs[idx] = {**evs[idx], **ev_obj}
                else:
                    evs.append(ev_obj)
                    evs.sort(key=lambda x: x.get("start") or "")
                changed = True
            elif op == "delete" and full_id:
                new_evs = [x for x in evs if x.get("id") != full_id]
                if len(new_evs) != len(evs):
                    evs = new_evs
                    changed = True
            elif op == "remap" and replace_id:
                old_fid, new_fid, new_gcal_id = replace_id
                for x in evs:
                    if x.get("id") == old_fid:
                        x["id"] = new_fid
                        x["gcal_event_id"] = new_gcal_id
                        changed = True
            if changed:
                payload["events"] = evs
                con.execute(
                    "UPDATE calendar_cache SET payload_json=? WHERE cache_key=?",
                    (json.dumps(payload, ensure_ascii=False), r["cache_key"]),
                )
        con.commit()


def _overlay_pending_queue(events: list, start_dt: dt.datetime, end_dt: dt.datetime) -> list:
    """Накладывает ещё не улетевшие в Google локальные операции поверх свежего ответа Google (без миганий)."""
    with get_db() as con:
        q_rows = [dict(r) for r in con.execute("SELECT * FROM gcal_sync_queue ORDER BY id ASC").fetchall()]
        if not q_rows:
            return events
        id_map = {r["local_id"]: r["real_id"] for r in con.execute("SELECT local_id, real_id FROM gcal_id_map").fetchall()}
        sched_map = {
            (r["calendar_id"], r["gcal_event_id"]): dict(r)
            for r in con.execute("SELECT * FROM item_schedules").fetchall()
        }

    by_id = {e["id"]: dict(e) for e in events}
    for qr in q_rows:
        op = qr["op"]
        cal_id = qr["calendar_id"]
        ev_id = id_map.get(qr["event_id"], qr["event_id"])
        fid = f"{cal_id}::{ev_id}"
        try:
            pl = json.loads(qr["payload_json"])
        except Exception:
            pl = {}

        if op == "create":
            if fid not in by_id:
                st_s = pl.get("start_iso") or ""
                try:
                    ev_dt = _parse_iso_dt(st_s)
                    if not (start_dt - dt.timedelta(days=1) <= ev_dt <= end_dt + dt.timedelta(days=1)):
                        continue
                except Exception:
                    pass
                sc = sched_map.get((cal_id, ev_id)) or {}
                by_id[fid] = {
                    "id": fid,
                    "gcal_event_id": ev_id,
                    "calendar_id": cal_id,
                    "calendar_name": ("Основной" if cal_id == GCAL_ID else cal_id),
                    "source": "google",
                    "writable": True,
                    "title": pl.get("clean_title") or sc.get("title") or "Событие",
                    "raw_title": pl.get("gcal_title") or pl.get("clean_title") or "",
                    "start": st_s,
                    "end": pl.get("end_iso") or st_s,
                    "allDay": bool(pl.get("all_day", False)),
                    "description": pl.get("description") or "",
                    "column_key": pl.get("column_key") or "life",
                    "color_id": str(pl.get("color_id") or "7"),
                    "custom_color": "",
                    "is_deadline": bool(pl.get("is_deadline", False)),
                    "warn_days": int(pl.get("warn_days") or 7),
                    "item_type": pl.get("item_type") or "standalone",
                    "item_id": str(pl.get("item_id") or ""),
                }
        elif op == "update" and fid in by_id:
            ev = by_id[fid]
            if pl.get("base_title") is not None:
                ev["title"] = pl["base_title"]
            if pl.get("final_start") is not None:
                ev["start"] = pl["final_start"]
            if pl.get("final_end") is not None:
                ev["end"] = pl["final_end"]
            if pl.get("final_all_day") is not None:
                ev["allDay"] = bool(pl["final_all_day"])
            if pl.get("new_col"):
                ev["column_key"] = pl["new_col"]
            if pl.get("new_dl") is not None:
                ev["is_deadline"] = bool(pl["new_dl"])
            if pl.get("new_wd") is not None:
                ev["warn_days"] = int(pl["new_wd"])
            if pl.get("description") is not None:
                ev["description"] = pl["description"]
        elif op == "delete":
            by_id.pop(fid, None)

    out = list(by_id.values())
    out.sort(key=lambda x: x.get("start") or "")
    return out


def get_pending_gcal_count() -> int:
    with get_db() as con:
        return int(con.execute("SELECT count(*) FROM gcal_sync_queue").fetchone()[0])


def process_gcal_sync_queue_once() -> bool:
    """Выполняет 1 самую старую задачу из gcal_sync_queue в Google Calendar API."""
    with get_db() as con:
        row = con.execute("SELECT * FROM gcal_sync_queue ORDER BY id ASC LIMIT 1").fetchone()
        if not row:
            return False
        q = dict(row)
        id_map = {r["local_id"]: r["real_id"] for r in con.execute("SELECT local_id, real_id FROM gcal_id_map").fetchall()}

    qid = q["id"]
    op = q["op"]
    cal_id = q["calendar_id"]
    ev_id = q["event_id"]
    real_ev_id = id_map.get(ev_id, ev_id)
    pl = json.loads(q["payload_json"])
    cal_enc = urllib.parse.quote(cal_id, safe="")

    try:
        if op == "create":
            body = pl["gcal_body"]
            created = _gcal_request("POST", f"/calendars/{cal_enc}/events", json_body=body)
            new_real_id = created.get("id") or ""
            if new_real_id:
                with get_db() as con:
                    con.execute("INSERT OR REPLACE INTO gcal_id_map VALUES (?, ?, ?)", (ev_id, cal_id, new_real_id))
                    con.execute("UPDATE item_schedules SET gcal_event_id=? WHERE calendar_id=? AND gcal_event_id=?", (new_real_id, cal_id, ev_id))
                    con.execute("DELETE FROM gcal_sync_queue WHERE id=?", (qid,))
                    con.commit()
                _patch_calendar_cache("remap", replace_id=(f"{cal_id}::{ev_id}", f"{cal_id}::{new_real_id}", new_real_id))
            else:
                with get_db() as con:
                    con.execute("DELETE FROM gcal_sync_queue WHERE id=?", (qid,))
                    con.commit()
        elif op == "update":
            if real_ev_id.startswith("local_"):
                raise RuntimeError("Ожидание создания события в Google")
            ev_enc = urllib.parse.quote(real_ev_id, safe="")
            cur_ev = _gcal_request("GET", f"/calendars/{cal_enc}/events/{ev_enc}")
            cur_priv = dict(((cur_ev.get("extendedProperties") or {}).get("private") or {}))
            cur_priv.update(pl.get("priv_updates") or {})
            patch_body = dict(pl.get("patch_body") or {})
            patch_body["extendedProperties"] = {"private": cur_priv}
            _gcal_request("PATCH", f"/calendars/{cal_enc}/events/{ev_enc}", json_body=patch_body)
            with get_db() as con:
                con.execute("DELETE FROM gcal_sync_queue WHERE id=?", (qid,))
                con.commit()
        elif op == "delete":
            if not real_ev_id.startswith("local_"):
                ev_enc = urllib.parse.quote(real_ev_id, safe="")
                try:
                    _gcal_request("DELETE", f"/calendars/{cal_enc}/events/{ev_enc}")
                except RuntimeError as e:
                    if "HTTP 404" not in str(e) and "HTTP 410" not in str(e):
                        raise
            with get_db() as con:
                con.execute("DELETE FROM gcal_sync_queue WHERE id=?", (qid,))
                con.commit()
        return True
    except Exception as e:
        err_s = str(e)
        next_att = int(q.get("attempts") or 0) + 1
        is_perm = any(code in err_s for code in ("HTTP 400", "HTTP 403", "HTTP 404", "HTTP 410"))
        if is_perm or next_att >= 10:
            print(f"[gcal_sync queue DROPPED #{qid} ({op} {ev_id}) after {next_att} tries] {err_s[:200]}", file=sys.stderr, flush=True)
            with get_db() as con:
                con.execute("DELETE FROM gcal_sync_queue WHERE id=?", (qid,))
                con.commit()
            try:
                import llm_router
                llm_router.send_log_to_matrix(f"⚠️ **Сброшена сбойная задача синхронизации Google Calendar (`{op}` `{ev_id}`):**\n`{err_s[:220]}`")
            except Exception:
                pass
            return True
        with get_db() as con:
            con.execute("UPDATE gcal_sync_queue SET attempts=?, last_error=? WHERE id=?", (next_att, err_s[:240], qid))
            con.commit()
        raise


def start_gcal_sync_worker():
    def _loop():
        while True:
            try:
                worked = process_gcal_sync_queue_once()
                if worked:
                    continue
            except Exception as e:
                print(f"[gcal_sync queue warning] {e}", file=sys.stderr, flush=True)
                _SYNC_EVENT.wait(timeout=4.0)
                _SYNC_EVENT.clear()
                continue
            _SYNC_EVENT.wait(timeout=3.0)
            _SYNC_EVENT.clear()
    threading.Thread(target=_loop, daemon=True).start()


def _trigger_bg_refresh(start_iso: str, end_iso: str, cache_key: str):
    with _BG_REFRESH_LOCK:
        if cache_key in _BG_REFRESH_KEYS:
            return
        _BG_REFRESH_KEYS.add(cache_key)
    def _job():
        try:
            list_calendar_events(start_iso, end_iso, force_refresh=True)
        except Exception as e:
            print(f"[gcal bg refresh warning] {e}", file=sys.stderr, flush=True)
        finally:
            with _BG_REFRESH_LOCK:
                _BG_REFRESH_KEYS.discard(cache_key)
    threading.Thread(target=_job, daemon=True).start()


def _fetch_single_google_cal(cid: str, start_dt: dt.datetime, end_dt: dt.datetime):
    cal_enc = urllib.parse.quote(cid, safe="")
    g_items = []
    cal_title = cid
    page_token = None
    while True:
        q_params = {
            "timeMin": start_dt.isoformat(),
            "timeMax": end_dt.isoformat(),
            "singleEvents": "true",
            "orderBy": "startTime",
            "maxResults": 2500,
        }
        if page_token:
            q_params["pageToken"] = page_token
        data = _gcal_request("GET", f"/calendars/{cal_enc}/events", params=q_params)
        cal_title = (data.get("summary") or cal_title).strip()
        g_items.extend(data.get("items") or [])
        page_token = data.get("nextPageToken")
        if not page_token or len(g_items) >= 5000:
            break
    return cid, cal_title, g_items


def list_calendar_events(start_iso: str, end_iso: str, force_refresh: bool = False):
    """Stale-While-Revalidate + параллельный опрос всех Google и Apple ICS календарей."""
    start_dt = _parse_iso_dt(start_iso)
    end_dt = _parse_iso_dt(end_iso)
    cache_key = f"{start_dt.date().isoformat()}:{end_dt.date().isoformat()}"

    if not force_refresh:
        with get_db() as con:
            row = con.execute("SELECT payload_json, fetched_ts FROM calendar_cache WHERE cache_key=?", (cache_key,)).fetchone()
        if row:
            age = time.time() - int(row["fetched_ts"] or 0)
            if age < HARD_CACHE_TTL_SEC:
                try:
                    cached = json.loads(row["payload_json"])
                    cached["pending_sync"] = get_pending_gcal_count()
                    if age > SOFT_CACHE_TTL_SEC:
                        _trigger_bg_refresh(start_iso, end_iso, cache_key)
                    return cached
                except Exception:
                    pass

    settings = load_plan_settings()
    writable_cals = get_writable_google_calendars()
    google_cals = get_all_google_read_calendars()
    ics_cals = [c for c in (settings.get("apple_ics_calendars") or []) if c.get("enabled", True)]

    with get_db() as con:
        sched_rows = {
            (r["calendar_id"], r["gcal_event_id"]): dict(r)
            for r in con.execute("SELECT * FROM item_schedules").fetchall()
        }

    # Прогреваем OAuth2-токен один раз до старта пула потоков, чтобы не было гонки на холодном старте
    if google_cals:
        try:
            _get_gcal_access_token(True, force_refresh=False)
        except Exception:
            pass

    color_to_col = {}
    for ck, rt_cfg in (settings.get("column_routing") or {}).items():
        cid_color = str(rt_cfg.get("color_id") or "").strip()
        if cid_color and cid_color not in color_to_col:
            color_to_col[cid_color] = ck
    extra_gcal_cfg = settings.get("extra_google_calendars") or {}
    discovered_cal_names = {}

    events = []
    seen_gcal_by_cal = {}
    errors = []
    sched_updates = []
    now_iso = dt.datetime.now(TZ_MSK).isoformat()

    total_jobs = len(google_cals) + len(ics_cals)
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(6, total_jobs))) as pool:
        g_futs = {pool.submit(_fetch_single_google_cal, cid, start_dt, end_dt): cid for cid in google_cals}
        i_futs = {pool.submit(_fetch_ics_events, cfg, start_dt, end_dt, force_refresh): cfg for cfg in ics_cals}

        for fut, cid in g_futs.items():
            try:
                _, cal_title, g_items = fut.result()
                is_primary = (cid == GCAL_ID)
                is_writable = cid in writable_cals
                if not is_primary:
                    discovered_cal_names[cid] = cal_title
                ext_cfg = extra_gcal_cfg.get(cid) or {}
                ext_col = ext_cfg.get("column_key") or ("science" if ext_cfg.get("role") == "teaching" else "external_google")
                ext_custom_color = (ext_cfg.get("color") or "#7fbbb3") if (not is_primary and ext_col == "external_google") else ""

                seen_gcal_by_cal[cid] = set()
                for it in g_items:
                    if it.get("status") == "cancelled":
                        continue
                    ev_id = it.get("id") or ""
                    seen_gcal_by_cal[cid].add(ev_id)
                    st_obj = it.get("start") or {}
                    en_obj = it.get("end") or {}
                    all_day = "date" in st_obj and "dateTime" not in st_obj
                    st_s = st_obj.get("dateTime") or st_obj.get("date") or ""
                    en_s = en_obj.get("dateTime") or en_obj.get("date") or ""
                    raw_sum = (it.get("summary") or "(Без названия)").strip()
                    clean_sum = _strip_deadline_prefix(raw_sum)
                    desc = (it.get("description") or "").strip()
                    priv = ((it.get("extendedProperties") or {}).get("private") or {})
                    ev_color_id = str(it.get("colorId") or "")

                    sched = sched_rows.get((cid, ev_id))
                    if is_primary:
                        col_key = priv.get("plan_column") or (sched["column_key"] if sched else color_to_col.get(ev_color_id, "life"))
                    elif is_writable:
                        col_key = priv.get("plan_column") or (sched["column_key"] if sched else ext_col)
                    else:
                        col_key = ext_col
                    is_dl = (priv.get("plan_deadline") == "1") or bool(sched and sched["is_deadline"]) or raw_sum.upper().startswith("[ДЕДЛАЙН]")
                    w_days = int(priv.get("plan_warn_days") or (sched["warn_days"] if sched else settings["deadline_default_warn_days"]))
                    item_type = priv.get("plan_item_type") or (sched["item_type"] if sched else "")
                    item_id = priv.get("plan_item_id") or (sched["item_id"] if sched else "")

                    if sched and (sched["start_iso"] != st_s or sched["end_iso"] != en_s or sched["title"] != clean_sum):
                        sched_updates.append((clean_sum, st_s, en_s, 1 if all_day else 0, now_iso, sched["id"]))

                    events.append({
                        "id": f"{cid}::{ev_id}",
                        "gcal_event_id": ev_id,
                        "calendar_id": cid,
                        "calendar_name": ("Основной" if cid == GCAL_ID else cal_title),
                        "source": "google",
                        "writable": is_writable,
                        "title": clean_sum,
                        "raw_title": raw_sum,
                        "start": st_s,
                        "end": en_s,
                        "allDay": all_day,
                        "description": desc,
                        "column_key": col_key,
                        "color_id": ev_color_id,
                        "custom_color": ext_custom_color,
                        "is_deadline": is_dl,
                        "warn_days": w_days,
                        "item_type": item_type,
                        "item_id": item_id,
                        "recurring_event_id": (it.get("recurringEventId") or ""),
                        "is_recurring": bool(it.get("recurringEventId")),
                    })
            except Exception as e:
                errors.append(f"Google ({cid}): {e}")

        for fut, cfg in i_futs.items():
            try:
                events.extend(fut.result())
            except Exception as e:
                errors.append(str(e))

    stale_ids = []
    for (sc_cal, sc_ev_id), sc in sched_rows.items():
        if sc_cal in seen_gcal_by_cal and sc_ev_id not in seen_gcal_by_cal[sc_cal]:
            try:
                sc_start = _parse_iso_dt(sc["start_iso"])
                if start_dt <= sc_start <= end_dt:
                    stale_ids.append((sc["id"],))
            except Exception:
                pass

    events = _overlay_pending_queue(events, start_dt, end_dt)
    payload = {
        "events": events,
        "errors": errors,
        "synced_at": dt.datetime.now(TZ_MSK).strftime("%H:%M:%S"),
        "pending_sync": get_pending_gcal_count(),
    }

    # Все записи в SQLite — одной быстрой транзакцией!
    with get_db() as con:
        if sched_updates:
            con.executemany(
                "UPDATE item_schedules SET title=?, start_iso=?, end_iso=?, all_day=?, updated_at=? WHERE id=?",
                sched_updates,
            )
        if stale_ids:
            con.executemany("DELETE FROM item_schedules WHERE id=?", stale_ids)
        if discovered_cal_names:
            row_cn = con.execute("SELECT v FROM state WHERE k='gcal_cal_names'").fetchone()
            saved_cn = json.loads(row_cn["v"]) if (row_cn and row_cn["v"]) else {}
            saved_cn.update(discovered_cal_names)
            con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('gcal_cal_names', ?)", (json.dumps(saved_cn, ensure_ascii=False),))
        con.execute(
            "INSERT OR REPLACE INTO calendar_cache VALUES (?, ?, ?)",
            (cache_key, json.dumps(payload, ensure_ascii=False, separators=(",", ":")), int(time.time())),
        )
        con.commit()
    return payload

VALID_BYDAY = {"MO", "TU", "WE", "TH", "FR", "SA", "SU"}


def build_rrule(freq: str = "", byday=None, interval: int = 1, until_date: str = "", all_day: bool = False):
    f = (freq or "").strip().lower()
    if not f or f == "none":
        return None
    parts = []
    if f == "biweekly":
        parts.append("FREQ=WEEKLY")
        parts.append("INTERVAL=2")
    elif f in {"daily", "weekly", "monthly"}:
        parts.append(f"FREQ={f.upper()}")
        if int(interval or 1) > 1:
            parts.append(f"INTERVAL={max(1, min(12, int(interval)))}")
    else:
        return None

    if f in {"weekly", "biweekly"} and byday:
        days = [str(d).strip().upper()[:2] for d in byday if str(d).strip().upper()[:2] in VALID_BYDAY]
        if days:
            parts.append("BYDAY=" + ",".join(dict.fromkeys(days)))

    u_clean = (until_date or "").strip()[:10]
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", u_clean):
        ud = dt.date.fromisoformat(u_clean)
        if all_day:
            parts.append("UNTIL=" + ud.strftime("%Y%m%d"))
        else:
            u_utc = dt.datetime(ud.year, ud.month, ud.day, 23, 59, 59, tzinfo=TZ_MSK).astimezone(dt.timezone.utc)
            parts.append("UNTIL=" + u_utc.strftime("%Y%m%dT%H%M%SZ"))

    return ["RRULE:" + ";".join(parts)]


def stop_recurring_event_from_date(calendar_id: str, recurring_event_id: str, cutoff_date_str: str = ""):
    """Останавливает повторяющуюся серию начиная с cutoff_date (по умолчанию — сегодня МСК), сохраняя прошлую историю."""
    cal_enc = urllib.parse.quote(calendar_id, safe="")
    master_enc = urllib.parse.quote(recurring_event_id, safe="")
    cutoff_d = dt.date.fromisoformat(cutoff_date_str[:10]) if (cutoff_date_str and len(cutoff_date_str) >= 10) else dt.datetime.now(TZ_MSK).date()

    master = _gcal_request("GET", f"/calendars/{cal_enc}/events/{master_enc}")
    st_obj = master.get("start") or {}
    is_all_day = ("date" in st_obj and "dateTime" not in st_obj)
    m_start_s = (st_obj.get("date") or st_obj.get("dateTime") or "")[:10]
    try:
        m_start_d = dt.date.fromisoformat(m_start_s)
    except Exception:
        m_start_d = cutoff_d

    if m_start_d >= cutoff_d:
        try:
            _gcal_request("DELETE", f"/calendars/{cal_enc}/events/{master_enc}")
        except RuntimeError as e:
            if "HTTP 404" not in str(e) and "HTTP 410" not in str(e):
                raise
        mode_done = "deleted_all"
    else:
        prev_d = cutoff_d - dt.timedelta(days=1)
        if is_all_day:
            until_tok = prev_d.strftime("%Y%m%d")
        else:
            u_utc = dt.datetime(prev_d.year, prev_d.month, prev_d.day, 23, 59, 59, tzinfo=TZ_MSK).astimezone(dt.timezone.utc)
            until_tok = u_utc.strftime("%Y%m%dT%H%M%SZ")

        rec_list = list(master.get("recurrence") or [])
        new_rec = []
        changed = False
        for line in rec_list:
            if str(line).upper().startswith("RRULE:"):
                cleaned = re.sub(r";(?:UNTIL|COUNT)=[^;]+", "", str(line), flags=re.I)
                new_rec.append(f"{cleaned};UNTIL={until_tok}")
                changed = True
            else:
                new_rec.append(line)
        if not changed:
            _gcal_request("DELETE", f"/calendars/{cal_enc}/events/{master_enc}")
            mode_done = "deleted_all"
        else:
            _gcal_request("PATCH", f"/calendars/{cal_enc}/events/{master_enc}", json_body={"recurrence": new_rec})
            mode_done = "truncated"

    with get_db() as con:
        con.execute(
            "DELETE FROM item_schedules WHERE calendar_id=? AND gcal_event_id LIKE ? AND substr(start_iso, 1, 10) >= ?",
            (calendar_id, f"{recurring_event_id}%", cutoff_d.isoformat()),
        )
        con.commit()
    invalidate_calendar_cache()
    return {"ok": True, "mode": mode_done, "cutoff_date": cutoff_d.isoformat()}


def create_calendar_event(
    summary: str,
    start_iso: str,
    end_iso: str,
    column_key: str = "life",
    description: str = "",
    all_day: bool = False,
    is_deadline: bool = False,
    warn_days: int = None,
    item_type: str = "standalone",
    item_id: str = "",
    sync_async: bool = False,
    recurrence: list = None,
    calendar_id_override: str = "",
):
    settings = load_plan_settings()
    rt = settings["column_routing"].get(column_key) or settings["column_routing"]["life"]
    ovr = (calendar_id_override or "").strip()
    cal_id = ovr if (ovr and ovr in get_writable_google_calendars()) else (rt.get("calendar_id") or GCAL_ID)
    color_id = str(rt.get("color_id") or "7") if cal_id == GCAL_ID else "" 
    w_days = int(warn_days) if warn_days is not None else int(settings["deadline_default_warn_days"])
    w_days = max(1, min(60, w_days))

    clean_title = _strip_deadline_prefix(summary)
    gcal_title = f"[ДЕДЛАЙН] {clean_title}" if is_deadline else clean_title

    body = {
        "summary": gcal_title,
        "description": description or "",
        **({"colorId": color_id} if color_id else {}),
        "extendedProperties": {
            "private": {
                "plan_column": column_key,
                "plan_item_type": item_type or "standalone",
                "plan_item_id": str(item_id or ""),
                "plan_deadline": "1" if is_deadline else "0",
                "plan_warn_days": str(w_days),
            }
        },
    }
    if all_day:
        body["start"] = {"date": start_iso[:10]}
        body["end"] = {"date": end_iso[:10]}
    else:
        body["start"] = {"dateTime": start_iso, "timeZone": "Europe/Moscow"}
        body["end"] = {"dateTime": end_iso, "timeZone": "Europe/Moscow"}

    if recurrence:
        body["recurrence"] = list(recurrence)
        sync_async = False

    if is_deadline:
        body["reminders"] = {
            "useDefault": False,
            "overrides": [
                {"method": "popup", "minutes": 1440},
                {"method": "popup", "minutes": 60},
            ],
        }

    now_iso = dt.datetime.now(TZ_MSK).isoformat()
    st_store = start_iso[:10] if all_day else start_iso
    en_store = end_iso[:10] if all_day else end_iso

    if sync_async:
        ev_id = f"local_{time.time_ns()}"
        q_payload = {
            "gcal_body": body,
            "clean_title": clean_title,
            "gcal_title": gcal_title,
            "start_iso": st_store,
            "end_iso": en_store,
            "all_day": all_day,
            "column_key": column_key,
            "color_id": color_id,
            "is_deadline": is_deadline,
            "warn_days": w_days,
            "description": description or "",
            "item_type": item_type or "standalone",
            "item_id": str(item_id or ""),
        }
        with get_db() as con:
            con.execute("""INSERT OR REPLACE INTO item_schedules
                (item_type, item_id, column_key, title, calendar_id, gcal_event_id, start_iso, end_iso,
                 all_day, is_deadline, warn_days, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (item_type or "standalone", str(item_id or ""), column_key, clean_title, cal_id, ev_id,
                 st_store, en_store, 1 if all_day else 0, 1 if is_deadline else 0, w_days, description or "", now_iso, now_iso))
            con.execute(
                "INSERT INTO gcal_sync_queue (op, calendar_id, event_id, payload_json, created_ts) VALUES ('create', ?, ?, ?, ?)",
                (cal_id, ev_id, json.dumps(q_payload, ensure_ascii=False), time.time()),
            )
            con.commit()
        ev_out = {
            "id": f"{cal_id}::{ev_id}",
            "gcal_event_id": ev_id,
            "calendar_id": cal_id,
            "calendar_name": ("Основной" if cal_id == GCAL_ID else cal_id),
            "source": "google",
            "writable": True,
            "title": clean_title,
            "raw_title": gcal_title,
            "start": st_store,
            "end": en_store,
            "allDay": all_day,
            "description": description or "",
            "column_key": column_key,
            "color_id": color_id,
            "custom_color": "",
            "is_deadline": is_deadline,
            "warn_days": w_days,
            "item_type": item_type or "standalone",
            "item_id": str(item_id or ""),
        }
        _patch_calendar_cache("upsert", ev_obj=ev_out)
        _SYNC_EVENT.set()
        return ev_out

    cal_enc = urllib.parse.quote(cal_id, safe="")
    created = _gcal_request("POST", f"/calendars/{cal_enc}/events", json_body=body)
    ev_id = created.get("id") or ""
    if ev_id:
        with get_db() as con:
            con.execute("""INSERT OR REPLACE INTO item_schedules
                (item_type, item_id, column_key, title, calendar_id, gcal_event_id, start_iso, end_iso,
                 all_day, is_deadline, warn_days, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (item_type or "standalone", str(item_id or ""), column_key, clean_title, cal_id, ev_id,
                 st_store, en_store, 1 if all_day else 0, 1 if is_deadline else 0, w_days, description or "", now_iso, now_iso))
            con.commit()
    invalidate_calendar_cache()
    return {
        "id": f"{cal_id}::{ev_id}",
        "calendar_id": cal_id,
        "gcal_event_id": ev_id,
        "title": clean_title,
        "column_key": column_key,
        "color_id": color_id,
        "start": st_store,
        "end": en_store,
        "allDay": all_day,
        "is_deadline": is_deadline,
        "warn_days": w_days,
        "recurring_event_id": ev_id if recurrence else "",
        "is_recurring": bool(recurrence),
    }


def _find_cached_event(calendar_id: str, gcal_event_id: str):
    fid = f"{calendar_id}::{gcal_event_id}"
    with get_db() as con:
        for r in con.execute("SELECT payload_json FROM calendar_cache").fetchall():
            try:
                for x in (json.loads(r["payload_json"]).get("events") or []):
                    if x.get("id") == fid:
                        return x
            except Exception:
                pass
    return None


def update_calendar_event(
    calendar_id: str,
    gcal_event_id: str,
    summary: str = None,
    start_iso: str = None,
    end_iso: str = None,
    all_day: bool = None,
    column_key: str = None,
    description: str = None,
    is_deadline: bool = None,
    warn_days: int = None,
    item_type: str = None,
    item_id: str = None,
    sync_async: bool = False,
    target_calendar_id: str = "",
):
    tgt_cal = (target_calendar_id or "").strip()
    if tgt_cal and tgt_cal != calendar_id and tgt_cal in get_writable_google_calendars():
        with get_db() as con:
            id_row_m = con.execute("SELECT real_id FROM gcal_id_map WHERE local_id=?", (gcal_event_id,)).fetchone()
            real_mv_id = id_row_m["real_id"] if id_row_m else gcal_event_id
        if not real_mv_id.startswith("local_"):
            src_enc = urllib.parse.quote(calendar_id, safe="")
            ev_enc_m = urllib.parse.quote(real_mv_id, safe="")
            _gcal_request("POST", f"/calendars/{src_enc}/events/{ev_enc_m}/move", params={"destination": tgt_cal})
            with get_db() as con:
                con.execute("UPDATE item_schedules SET calendar_id=? WHERE calendar_id=? AND gcal_event_id=?", (tgt_cal, calendar_id, real_mv_id))
                con.commit()
            calendar_id = tgt_cal
            gcal_event_id = real_mv_id
            sync_async = False
    settings = load_plan_settings()
    with get_db() as con:
        id_row = con.execute("SELECT real_id FROM gcal_id_map WHERE local_id=?", (gcal_event_id,)).fetchone()
        eff_ev_id = id_row["real_id"] if id_row else gcal_event_id
        sc = con.execute("SELECT * FROM item_schedules WHERE calendar_id=? AND gcal_event_id=?", (calendar_id, eff_ev_id)).fetchone()
        sc = dict(sc) if sc else None

    if sync_async:
        cached_ev = _find_cached_event(calendar_id, eff_ev_id) or _find_cached_event(calendar_id, gcal_event_id) or {}
        base_src = sc or cached_ev
        new_col = column_key or base_src.get("column_key") or "life"
        new_dl = bool(is_deadline) if is_deadline is not None else bool(base_src.get("is_deadline", False))
        new_wd = max(1, min(60, int(warn_days))) if warn_days is not None else int(base_src.get("warn_days") or settings["deadline_default_warn_days"])
        base_title = _strip_deadline_prefix(summary if summary is not None else (base_src.get("title") or "Событие"))
        gcal_title = f"[ДЕДЛАЙН] {base_title}" if new_dl else base_title
        rt = settings["column_routing"].get(new_col) or settings["column_routing"]["life"]
        color_id = str(rt.get("color_id") or "7") if calendar_id == GCAL_ID else "" 

        cur_all_day = bool(base_src.get("all_day") if "all_day" in base_src else base_src.get("allDay", False))
        final_all_day = cur_all_day if all_day is None else bool(all_day)
        final_start = start_iso if start_iso is not None else (base_src.get("start_iso") or base_src.get("start") or "")
        final_end = end_iso if end_iso is not None else (base_src.get("end_iso") or base_src.get("end") or final_start)
        st_store = final_start[:10] if final_all_day else final_start
        en_store = final_end[:10] if final_all_day else final_end

        final_item_type = item_type if item_type is not None else (base_src.get("item_type") or "standalone")
        final_item_id = str(item_id) if item_id is not None else str(base_src.get("item_id") or "")
        final_desc = description if description is not None else (base_src.get("notes") or base_src.get("description") or "")
        now_iso = dt.datetime.now(TZ_MSK).isoformat()

        patch_body = {"summary": gcal_title, **({"colorId": color_id} if color_id else {})}
        if description is not None:
            patch_body["description"] = description
        if start_iso is not None or end_iso is not None or all_day is not None:
            if final_all_day:
                patch_body["start"] = {"date": st_store, "dateTime": None}
                patch_body["end"] = {"date": en_store, "dateTime": None}
            else:
                patch_body["start"] = {"dateTime": st_store, "timeZone": "Europe/Moscow", "date": None}
                patch_body["end"] = {"dateTime": en_store, "timeZone": "Europe/Moscow", "date": None}
        if new_dl:
            patch_body["reminders"] = {"useDefault": False, "overrides": [{"method": "popup", "minutes": 1440}, {"method": "popup", "minutes": 60}]}
        elif is_deadline is False:
            patch_body["reminders"] = {"useDefault": True}

        q_payload = {
            "patch_body": patch_body,
            "priv_updates": {
                "plan_column": new_col,
                "plan_deadline": "1" if new_dl else "0",
                "plan_warn_days": str(new_wd),
                "plan_item_type": final_item_type,
                "plan_item_id": final_item_id,
            },
            "base_title": base_title,
            "final_start": st_store,
            "final_end": en_store,
            "final_all_day": final_all_day,
            "new_col": new_col,
            "new_dl": new_dl,
            "new_wd": new_wd,
            "description": final_desc,
        }

        with get_db() as con:
            con.execute("""INSERT OR REPLACE INTO item_schedules
                (item_type, item_id, column_key, title, calendar_id, gcal_event_id, start_iso, end_iso,
                 all_day, is_deadline, warn_days, notes, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (final_item_type, final_item_id, new_col, base_title, calendar_id, eff_ev_id,
                 st_store, en_store, 1 if final_all_day else 0, 1 if new_dl else 0, new_wd, final_desc,
                 (sc["created_at"] if sc else now_iso), now_iso))
            con.execute(
                "INSERT INTO gcal_sync_queue (op, calendar_id, event_id, payload_json, created_ts) VALUES ('update', ?, ?, ?, ?)",
                (calendar_id, eff_ev_id, json.dumps(q_payload, ensure_ascii=False), time.time()),
            )
            con.commit()

        _patch_calendar_cache("upsert", ev_obj={
            "id": f"{calendar_id}::{eff_ev_id}",
            "gcal_event_id": eff_ev_id,
            "calendar_id": calendar_id,
            "title": base_title,
            "raw_title": gcal_title,
            "start": st_store,
            "end": en_store,
            "allDay": final_all_day,
            "column_key": new_col,
            "color_id": color_id,
            "is_deadline": new_dl,
            "warn_days": new_wd,
            "description": final_desc,
            "item_type": final_item_type,
            "item_id": final_item_id,
            "writable": True,
        })
        _SYNC_EVENT.set()
        return {"ok": True, "title": base_title, "is_deadline": new_dl, "warn_days": new_wd, "column_key": new_col, "gcal_event_id": eff_ev_id}

    cal_enc = urllib.parse.quote(calendar_id, safe="")
    ev_enc = urllib.parse.quote(gcal_event_id, safe="")
    cur_ev = _gcal_request("GET", f"/calendars/{cal_enc}/events/{ev_enc}")
    cur_priv = dict(((cur_ev.get("extendedProperties") or {}).get("private") or {}))

    new_col = column_key or cur_priv.get("plan_column") or (sc["column_key"] if sc else "life")
    new_dl = bool(is_deadline) if is_deadline is not None else (cur_priv.get("plan_deadline") == "1" or bool(sc and sc["is_deadline"]))
    new_wd = max(1, min(60, int(warn_days))) if warn_days is not None else int(cur_priv.get("plan_warn_days") or (sc["warn_days"] if sc else settings["deadline_default_warn_days"]))
    base_title = _strip_deadline_prefix(summary if summary is not None else (cur_ev.get("summary") or (sc["title"] if sc else "Событие")))
    gcal_title = f"[ДЕДЛАЙН] {base_title}" if new_dl else base_title

    rt = settings["column_routing"].get(new_col) or settings["column_routing"]["life"]
    color_id = str(rt.get("color_id") or cur_ev.get("colorId") or "7") if calendar_id == GCAL_ID else "" 

    cur_priv["plan_column"] = new_col
    cur_priv["plan_deadline"] = "1" if new_dl else "0"
    cur_priv["plan_warn_days"] = str(new_wd)
    if item_type is not None:
        cur_priv["plan_item_type"] = str(item_type)
    if item_id is not None:
        cur_priv["plan_item_id"] = str(item_id)

    patch_body = {
        "summary": gcal_title,
        **({"colorId": color_id} if color_id else {}),
        "extendedProperties": {"private": cur_priv},
    }
    if description is not None:
        patch_body["description"] = description

    cur_all_day = ("date" in (cur_ev.get("start") or {}) and "dateTime" not in (cur_ev.get("start") or {}))
    final_all_day = cur_all_day if all_day is None else bool(all_day)
    final_start = start_iso if start_iso is not None else ((cur_ev.get("start") or {}).get("dateTime") or (cur_ev.get("start") or {}).get("date") or "")
    final_end = end_iso if end_iso is not None else ((cur_ev.get("end") or {}).get("dateTime") or (cur_ev.get("end") or {}).get("date") or "")

    if start_iso is not None or end_iso is not None or all_day is not None:
        if final_all_day:
            patch_body["start"] = {"date": final_start[:10], "dateTime": None}
            patch_body["end"] = {"date": final_end[:10], "dateTime": None}
        else:
            patch_body["start"] = {"dateTime": final_start, "timeZone": "Europe/Moscow", "date": None}
            patch_body["end"] = {"dateTime": final_end, "timeZone": "Europe/Moscow", "date": None}

    if new_dl:
        patch_body["reminders"] = {
            "useDefault": False,
            "overrides": [
                {"method": "popup", "minutes": 1440},
                {"method": "popup", "minutes": 60},
            ],
        }
    elif is_deadline is False:
        patch_body["reminders"] = {"useDefault": True}

    _gcal_request("PATCH", f"/calendars/{cal_enc}/events/{ev_enc}", json_body=patch_body)

    now_iso = dt.datetime.now(TZ_MSK).isoformat()
    final_item_type = item_type if item_type is not None else (cur_priv.get("plan_item_type") or (sc["item_type"] if sc else "standalone"))
    final_item_id = str(item_id) if item_id is not None else (cur_priv.get("plan_item_id") or (sc["item_id"] if sc else ""))
    final_desc = description if description is not None else (cur_ev.get("description") or "")

    with get_db() as con:
        con.execute("""INSERT OR REPLACE INTO item_schedules
            (item_type, item_id, column_key, title, calendar_id, gcal_event_id, start_iso, end_iso,
             all_day, is_deadline, warn_days, notes, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (final_item_type, final_item_id, new_col, base_title, calendar_id, gcal_event_id,
             final_start[:10] if final_all_day else final_start, final_end[:10] if final_all_day else final_end,
             1 if final_all_day else 0, 1 if new_dl else 0, new_wd, final_desc,
             (sc["created_at"] if sc else now_iso), now_iso))
        con.commit()
    invalidate_calendar_cache()
    return {"ok": True, "title": base_title, "is_deadline": new_dl, "warn_days": new_wd, "column_key": new_col}


def delete_calendar_event(
    calendar_id: str,
    gcal_event_id: str,
    sync_async: bool = False,
    recurring_event_id: str = "",
    delete_mode: str = "single",
    cutoff_date: str = "",
):
    if recurring_event_id and delete_mode == "from_date":
        return stop_recurring_event_from_date(calendar_id, recurring_event_id, cutoff_date)
    if recurring_event_id and delete_mode == "all":
        gcal_event_id = recurring_event_id
        sync_async = False
    with get_db() as con:
        id_row = con.execute("SELECT real_id FROM gcal_id_map WHERE local_id=?", (gcal_event_id,)).fetchone()
        eff_ev_id = id_row["real_id"] if id_row else gcal_event_id
        if sync_async:
            con.execute("DELETE FROM item_schedules WHERE calendar_id=? AND gcal_event_id IN (?, ?)", (calendar_id, gcal_event_id, eff_ev_id))
            unsent_create = (
                eff_ev_id.startswith("local_")
                and con.execute("SELECT 1 FROM gcal_sync_queue WHERE op='create' AND event_id=?", (eff_ev_id,)).fetchone()
            )
            if unsent_create:
                con.execute("DELETE FROM gcal_sync_queue WHERE event_id=?", (eff_ev_id,))
            else:
                con.execute(
                    "INSERT INTO gcal_sync_queue (op, calendar_id, event_id, payload_json, created_ts) VALUES ('delete', ?, ?, '{}', ?)",
                    (calendar_id, eff_ev_id, time.time()),
                )
            con.commit()
    if sync_async:
        _patch_calendar_cache("delete", full_id=f"{calendar_id}::{gcal_event_id}")
        _patch_calendar_cache("delete", full_id=f"{calendar_id}::{eff_ev_id}")
        _SYNC_EVENT.set()
        return {"ok": True}

    cal_enc = urllib.parse.quote(calendar_id, safe="")
    ev_enc = urllib.parse.quote(eff_ev_id, safe="")
    try:
        _gcal_request("DELETE", f"/calendars/{cal_enc}/events/{ev_enc}")
    except RuntimeError as e:
        if "HTTP 404" not in str(e) and "HTTP 410" not in str(e):
            raise
    with get_db() as con:
        con.execute("DELETE FROM item_schedules WHERE calendar_id=? AND gcal_event_id IN (?, ?)", (calendar_id, gcal_event_id, eff_ev_id))
        con.commit()
    invalidate_calendar_cache()
    return {"ok": True}


# --- ДВИЖОК ДЕДЛАЙНОВ (Дайджест + Ежедневные напоминания в Matrix) ---
def _is_linked_item_done(con, item_type, item_id):
    if not item_id or item_type == "standalone":
        return False
    try:
        if item_type == "task":
            r = con.execute("SELECT status FROM tasks WHERE id=?", (int(item_id),)).fetchone()
            return bool(r and r["status"] == "done")
        if item_type == "paper":
            r = con.execute("SELECT status FROM papers_queue WHERE id=?", (item_id,)).fetchone()
            return bool(r and r["status"] in {"read", "rejected"})
        if item_type == "culture":
            r = con.execute("SELECT status FROM culture_queue WHERE id=?", (item_id,)).fetchone()
            return bool(r and r["status"] in {"done", "rejected"})
    except Exception:
        pass
    return False


def get_active_deadlines(include_all_future: bool = False):
    today = dt.datetime.now(TZ_MSK).date()
    settings = load_plan_settings()
    routing = settings["column_routing"]
    out = []
    with get_db() as con:
        rows = con.execute("SELECT * FROM item_schedules WHERE is_deadline = 1 ORDER BY start_iso ASC").fetchall()
        for r in rows:
            if _is_linked_item_done(con, r["item_type"], r["item_id"]):
                continue
            try:
                ev_dt = _parse_iso_dt(r["start_iso"])
                ev_date = ev_dt.date()
            except Exception:
                continue
            days_left = (ev_date - today).days
            w_days = max(1, int(r["warn_days"] or settings["deadline_default_warn_days"]))
            if not include_all_future:
                if days_left > w_days or days_left < -2:
                    continue
            elif days_left < -2:
                continue
            col_lbl = (routing.get(r["column_key"]) or {}).get("label") or r["column_key"]
            time_part = "весь день" if r["all_day"] else ev_dt.strftime("%H:%M")
            out.append({
                "schedule_id": r["id"],
                "title": r["title"],
                "column_key": r["column_key"],
                "column_label": col_lbl,
                "date": ev_date.isoformat(),
                "time": time_part,
                "start_iso": r["start_iso"],
                "days_left": days_left,
                "warn_days": w_days,
                "item_type": r["item_type"],
                "item_id": r["item_id"],
            })
    out.sort(key=lambda x: (x["days_left"], x["start_iso"]))
    return out


def _days_ru(n: int) -> str:
    if n < 0:
        return f"ПРОСРОЧЕНО на {abs(n)} дн."
    if n == 0:
        return "СЕГОДНЯ"
    if n == 1:
        return "ЗАВТРА (остался 1 день)"
    if 2 <= n <= 4:
        return f"через {n} дня"
    return f"через {n} дней"


def build_deadlines_digest_section():
    """Возвращает блок для утреннего дайджеста digest.py (пустой список, если активных дедлайнов в окне нет)."""
    items = get_active_deadlines(include_all_future=False)
    if not items:
        return []
    lines = ["## ⏰ Приближающиеся жёсткие дедлайны", ""]
    for it in items:
        mark = "🔴" if it["days_left"] <= 1 else ("🟠" if it["days_left"] <= 3 else "🟡")
        lines.append(
            f"- {mark} **{_days_ru(it['days_left'])}** — **{it['title']}** "
            f"(`{it['date']}`, {it['time']} · *{it['column_label']}*)"
        )
    lines.append("")
    lines.append("*Управление дедлайнами и расписанием:* **[plan.example.com](https://plan.example.com)**")
    lines.append("")
    return lines


def send_due_deadline_alerts(force: bool = False):
    """Ежедневное напоминание в Matrix о жёстких дедлайнах в пределах их окна warn_days."""
    now = dt.datetime.now(TZ_MSK)
    today_str = now.date().isoformat()
    settings = load_plan_settings()

    if not force:
        if now.hour < int(settings.get("deadline_notify_hour", 9)):
            return 0
        with get_db() as con:
            row = con.execute("SELECT v FROM state WHERE k='deadline_ping_date'").fetchone()
            if row and row["v"] == today_str:
                return 0

    items = get_active_deadlines(include_all_future=False)
    if not items:
        if not force:
            with get_db() as con:
                con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('deadline_ping_date', ?)", (today_str,))
                con.commit()
        return 0

    hs = os.environ.get("MATRIX_HS", "").strip().strip("'\"").rstrip("/")
    token = os.environ.get("MATRIX_TOKEN", "").strip().strip("'\"")
    room = (settings.get("deadline_matrix_room") or os.environ.get("MATRIX_NOTES_ROOM") or os.environ.get("MATRIX_ROOM") or "").strip().strip("'\"")
    if not (hs and token and room):
        return 0

    urgent = [it for it in items if it["days_left"] <= 1]
    hdr = "### Напоминание Дайаны: срочный жёсткий дедлайн" if urgent else "### Напоминание Дайаны: приближающиеся дедлайны"
    lines = [hdr, ""]
    for it in items:
        lines.append(
            f"- **{_days_ru(it['days_left'])}** — **{it['title']}** "
            f"(`{it['date']}`, {it['time']} · *{it['column_label']}*, окно: {it['warn_days']} дн.)"
        )
    lines.append("")
    lines.append("*Открыть календарь и доску:* [plan.example.com](https://plan.example.com)")
    md_text = "\n".join(lines)

    url = f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}/send/m.room.message/{time.time_ns()}"
    body = {
        "msgtype": "m.text",
        "body": md_text,
        "format": "org.matrix.custom.html",
        "formatted_body": markdown.markdown(md_text),
    }
    with httpx.Client(timeout=25, trust_env=False) as client:
        client.put(url, json=body, headers={"Authorization": f"Bearer {token}"}).raise_for_status()

    with get_db() as con:
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('deadline_ping_date', ?)", (today_str,))
        con.commit()
    return len(items)



def send_test_deadline_ping(room_override: str = ""):
    settings = load_plan_settings()
    hs = os.environ.get("MATRIX_HS", "").strip().strip("'\"").rstrip("/")
    token = os.environ.get("MATRIX_TOKEN", "").strip().strip("'\"")
    room = (room_override or settings.get("deadline_matrix_room") or os.environ.get("MATRIX_NOTES_ROOM") or os.environ.get("MATRIX_ROOM") or "").strip().strip("'\"")
    if not (hs and token and room):
        raise RuntimeError("Не задан MATRIX_HS, MATRIX_TOKEN или ID комнаты")

    items = get_active_deadlines(include_all_future=False)
    if items:
        lines = ["### Тест напоминаний Дайаны (plan.example.com)", ""]
        for it in items:
            lines.append(
                f"- **{_days_ru(it['days_left'])}** — **{it['title']}** "
                f"(`{it['date']}`, {it['time']} · *{it['column_label']}*, окно: {it['warn_days']} дн.)"
            )
    else:
        lines = [
            "### Тест напоминаний Дайаны (plan.example.com)",
            "",
            "- ✅ Связь с этой комнатой настроена и работает!",
            f"- Сейчас активных жёстких дедлайнов в окне предупреждения (`{settings.get('deadline_default_warn_days', 7)}` дн.): **0 шт.**",
        ]
    lines.extend(["", "*Открыть планировщик:* [plan.example.com](https://plan.example.com)"])
    md_text = "\n".join(lines)
    url = f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}/send/m.room.message/{time.time_ns()}"
    body = {
        "msgtype": "m.text",
        "body": md_text,
        "format": "org.matrix.custom.html",
        "formatted_body": markdown.markdown(md_text),
    }
    with httpx.Client(timeout=25, trust_env=False) as client:
        r = client.put(url, json=body, headers={"Authorization": f"Bearer {token}"})
        if r.status_code >= 400:
            raise RuntimeError(f"Matrix HTTP {r.status_code}: {r.text[:250]}")
    return {"room": room, "deadlines_count": len(items)}


def list_extra_google_calendars_meta():
    """Возвращает список всех дополнительных Google-календарей (кроме основного) с правами записи и ролью."""
    settings = load_plan_settings()
    eg_cfg = settings.get("extra_google_calendars") or {}
    with get_db() as con:
        row_cn = con.execute("SELECT v FROM state WHERE k='gcal_cal_names'").fetchone()
    cal_names = json.loads(row_cn["v"]) if (row_cn and row_cn["v"]) else {}
    out = []
    for cid in get_all_google_read_calendars():
        if cid == GCAL_ID:
            continue
        c = eg_cfg.get(cid) or {}
        out.append({
            "id": cid,
            "name": cal_names.get(cid) or cid,
            "column_key": c.get("column_key") or "external_google",
            "color": c.get("color") or "#7fbbb3",
            "writable": bool(c.get("writable", False)),
            "role": c.get("role") or "",
        })
    return out


def prewarm_calendar_cache():
    """Фоновый прогрев основного 4-месячного окна при старте plan_web.py."""
    try:
        today = dt.datetime.now(TZ_MSK).date()
        y, m = today.year, today.month
        sy, sm = (y - 1, 12) if m == 1 else (y, m - 1)
        ey, em = (y + (m + 2) // 12, ((m + 2) % 12) + 1)
        list_calendar_events(f"{sy:04d}-{sm:02d}-01", f"{ey:04d}-{em:02d}-01", force_refresh=False)
    except Exception as e:
        print(f"[gcal prewarm warning] {e}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "test":
        now = dt.datetime.now(TZ_MSK)
        res = list_calendar_events(
            (now - dt.timedelta(days=1)).isoformat(),
            (now + dt.timedelta(days=10)).isoformat(),
            force_refresh=True,
        )
        print(f"✅ gcal_sync OK: загружено {len(res['events'])} событий, ошибок: {len(res['errors'])}")
        for err in res["errors"]:
            print("  ⚠️", err)
        for ev in res["events"][:10]:
            print(f"  - [{ev['start'][:16]}] ({ev['calendar_name']} / {ev['column_key']}) {ev['title']}")
