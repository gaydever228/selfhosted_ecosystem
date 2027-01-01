#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["fastapi", "uvicorn", "httpx", "openai", "python-multipart"]
# ///
import datetime as dt, html, json, os, pathlib, re, sqlite3, threading, time, urllib.parse
import httpx, uvicorn, llm_router, ui_fonts
from fastapi import FastAPI, Form, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, HTMLResponse
from openai import OpenAI

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
SEARX_LOCAL = "http://127.0.0.1:8097/search"

BROWSER_UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
BROWSER_HEADERS = {
    "User-Agent": BROWSER_UA,
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
}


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

_STATE_CACHE_LOCK = threading.Lock()
_STATE_CACHE = {}

def _invalidate_state_cache():
    with _STATE_CACHE_LOCK:
        _STATE_CACHE.clear()

def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    return con

def init_db():
    with get_db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS culture_queue (
            id TEXT PRIMARY KEY,
            media_type TEXT,
            title TEXT,
            orig_title TEXT,
            creator TEXT,
            year TEXT,
            genre TEXT,
            imdb_id TEXT,
            imdb_rating TEXT,
            kp_id TEXT,
            kp_rating TEXT,
            ext_link TEXT,
            spotify_url TEXT DEFAULT '',
            digital_release TEXT DEFAULT '',
            summary_ru TEXT,
            status TEXT,
            release_status TEXT,
            source_badge TEXT,
            user_rating INTEGER DEFAULT 0,
            user_note TEXT DEFAULT '',
            enriched INTEGER DEFAULT 0,
            created_at TEXT,
            updated_at TEXT
        )""")
        for col_sql in [
            "ALTER TABLE culture_queue ADD COLUMN spotify_url TEXT DEFAULT ''",
            "ALTER TABLE culture_queue ADD COLUMN digital_release TEXT DEFAULT ''",
            "ALTER TABLE culture_queue ADD COLUMN last_checked_date TEXT DEFAULT ''",
            "ALTER TABLE culture_queue ADD COLUMN clarify_requested INTEGER DEFAULT 0",
            "ALTER TABLE culture_queue ADD COLUMN duration_minutes INTEGER DEFAULT 0",
            "ALTER TABLE culture_queue ADD COLUMN radar_verify_pending INTEGER DEFAULT 0",
            "ALTER TABLE culture_queue ADD COLUMN radar_hint TEXT DEFAULT ''",
        ]:
            try:
                con.execute(col_sql)
            except sqlite3.OperationalError:
                pass

        con.execute("UPDATE culture_queue SET clarify_requested=1 WHERE clarify_requested=2")
        con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
        con.execute("""CREATE TABLE IF NOT EXISTS culture_rejected_tombstones (
            norm_title TEXT NOT NULL,
            media_type TEXT NOT NULL DEFAULT 'movie',
            orig_title TEXT DEFAULT '',
            rejected_at TEXT NOT NULL,
            PRIMARY KEY (norm_title, media_type)
        )""")
        # Однократный сброс флага enriched у элементов без spotify_url/digital_release, чтобы они получили фактчек дат и дискографию
        done_mig = con.execute("SELECT v FROM state WHERE k='culture_v3_migrated'").fetchone()
        if not done_mig:
            con.execute("UPDATE culture_queue SET enriched = 0 WHERE status != 'rejected'")
            con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('culture_v3_migrated', '1')")
        con.commit()

init_db()

def clean(s, n=3000):
    s = html.unescape(s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:n]

def norm_str(s):
    return re.sub(r"[^a-zа-яё0-9]+", "", (s or "").lower())

_CULTURE_FAIL_UNTIL = {}

def smart_http_get(url, timeout=20, headers=None):
    hdrs = headers or BROWSER_HEADERS
    try:
        with httpx.Client(headers=hdrs, timeout=timeout, follow_redirects=True, trust_env=True) as c:
            r = c.get(url)
            r.raise_for_status()
            return r
    except Exception as first_err:
        try:
            with httpx.Client(headers=hdrs, timeout=timeout, follow_redirects=True, trust_env=False) as c:
                r = c.get(url)
                r.raise_for_status()
                return r
        except Exception:
            raise first_err

def searx_snippets(query, limit=6):
    """Запрашивает реальные факты из локального SearXNG на Сервере B."""
    try:
        with httpx.Client(timeout=15, trust_env=False) as c:
            r = c.get(SEARX_LOCAL, params={"q": query, "format": "json"})
            r.raise_for_status()
            results = r.json().get("results", [])[:limit]
        lines = []
        for it in results:
            t = it.get("title", "")
            cnt = it.get("content", "")
            u = it.get("url", "")
            lines.append(f"- {t}: {cnt} ({u})")
        return "\n".join(lines)
    except Exception:
        return ""

def call_llm(system, user, task_name="Culture Web"):
    llm_router.EXHAUSTED_MODELS.clear()
    llm_router.EXHAUSTED_MODEL_IDS.clear()
    return llm_router.call_llm_sequential(system, user, tier="general", task_name=task_name)

def parse_json_obj(s, default):
    m = re.search(r"(\{.*\}|\[.*\])", s, re.S)
    if not m:
        return default
    try:
        return json.loads(m.group(1))
    except Exception:
        return default

def matrix_reply(text):
    hs = os.environ.get("MATRIX_HS", "").rstrip("/")
    token = os.environ.get("MATRIX_TOKEN", "")
    room = os.environ.get("MATRIX_ROOM", "").strip("'\"")
    if not (hs and token and room):
        return
    try:
        with httpx.Client(timeout=20, trust_env=False) as client:
            url = f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}/send/m.room.message/{time.time_ns()}"
            client.put(url, json={"msgtype": "m.text", "body": text}, headers={"Authorization": f"Bearer {token}"})
    except Exception:
        pass

def resolve_spotify_album_url(artist, album_title, itunes_url=""):
    """Находит прямую ссылку на альбом в Spotify через Odesli/Songlink API или SearXNG."""
    # 1. Через бесплатный API Odesli (Songlink) по ссылке iTunes/Apple Music
    if itunes_url:
        try:
            api_u = "https://api.song.link/v1-alpha.1/links?" + urllib.parse.urlencode({"url": itunes_url})
            data = smart_http_get(api_u, timeout=12).json()
            sp_data = data.get("linksByPlatform", {}).get("spotify", {})
            if sp_data.get("url"):
                return sp_data["url"]
        except Exception:
            pass

    # 2. Через локальный SearXNG (ищем прямой open.spotify.com/album/...)
    try:
        q = f'site:open.spotify.com/album "{artist}" "{album_title}"'
        with httpx.Client(timeout=12, trust_env=False) as c:
            r = c.get(SEARX_LOCAL, params={"q": q, "format": "json"})
            for it in r.json().get("results", []):
                u = it.get("url", "")
                if "open.spotify.com/album/" in u:
                    return u.split("?")[0]
    except Exception:
        pass

    # 3. Точный поисковый URL в Spotify
    q_str = urllib.parse.quote(f"{artist} {album_title}".strip())
    return f"https://open.spotify.com/search/{q_str}"

def populate_artist_discography(artist_name):
    """
    Находит предыдущие студийные альбомы исполнителя и автоматически добавляет их в «В очереди» (queued)
    со ссылками на Spotify!
    """
    artist_clean = re.sub(r"^Новый релиз:\s*", "", artist_name, flags=re.I).strip()
    if len(artist_clean) < 2:
        return 0

    state_key = f"discog_loaded:{norm_str(artist_clean)}"
    with get_db() as con:
        if con.execute("SELECT 1 FROM state WHERE k=?", (state_key,)).fetchone():
            return 0
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES (?, '1')", (state_key,))
        con.commit()

    # 1. Собираем альбомы исполнителя из iTunes API
    raw_albums = []
    try:
        url = "https://itunes.apple.com/search?" + urllib.parse.urlencode({
            "term": artist_clean, "entity": "album", "limit": 35
        })
        data = smart_http_get(url, timeout=15).json()
        for alb in data.get("results", []):
            a_name = (alb.get("artistName") or "").strip()
            if norm_str(artist_clean) not in norm_str(a_name) and norm_str(a_name) not in norm_str(artist_clean):
                continue
            col_name = (alb.get("collectionName") or "").strip()
            # Пропускаем синглы и EP, если в названии явно написано Single
            if re.search(r"\b(single|ep|live|remix|karaoke|instrumental)\b", col_name, re.I):
                continue
            if int(alb.get("trackCount") or 0) < 5:
                continue
            rel_yr = (alb.get("releaseDate") or "")[:4]
            raw_albums.append({
                "title": col_name,
                "artist": a_name,
                "year": rel_yr,
                "genre": alb.get("primaryGenreName") or "",
                "itunes_url": alb.get("collectionViewUrl") or "",
            })
    except Exception as e:
        print(f"[Discography iTunes warning] {artist_clean}: {e}")

    snippets = searx_snippets(f'"{artist_clean}" studio albums discography', limit=5)
    sys_p = (
        f"Пользователь добавил музыканта/группу «{artist_clean}» в список ожидания нового релиза. "
        f"Нам нужно добавить предыдущие основные студийные альбомы этого исполнителя в очередь прослушивания.\n"
        f"По данным каталога и поиска выбери основные номерные студийные альбомы «{artist_clean}» "
        f"(без дублей Deluxe/Remastered/Live/EP, до 8 главных альбомов в хронологическом порядке).\n"
        f"Для каждого альбома укажи точное оригинальное название, год выхода (4 цифры), жанр и напиши содержательное описание на русском (1–2 абзаца: звучание, ключевые треки, место в дискографии).\n"
        'Ответь строго JSON-массивом: [{"title": "название альбома", "year": "1997", "genre": "жанр", "summary_ru": "..."}]'
    )
    user_p = f"Исполнитель: {artist_clean}\nКандидаты из iTunes:\n{json.dumps(raw_albums[:20], ensure_ascii=False)}\n\nСправка из поиска:\n{snippets}"
    selected = parse_json_obj(call_llm(sys_p, user_p), [])
    if not isinstance(selected, list):
        return 0

    today = dt.date.today().isoformat()
    added = 0
    for alb in selected[:9]:
        alb_title = (alb.get("title") or "").strip()
        if not alb_title:
            continue
        nt = norm_str(f"{artist_clean}_{alb_title}")
        cid = f"discog:{nt[:36]}"
        yr = str(alb.get("year") or "").strip()
        genre = (alb.get("genre") or "").strip()
        summary_ru = (alb.get("summary_ru") or "").strip()

        # Ищем соответствующий itunes_url для быстрого получения прямой ссылки Spotify
        it_url = ""
        for ra in raw_albums:
            if norm_str(alb_title) in norm_str(ra["title"]) or norm_str(ra["title"]) in norm_str(alb_title):
                it_url = ra["itunes_url"]
                if not yr:
                    yr = ra["year"]
                if not genre:
                    genre = ra["genre"]
                break

        sp_url = resolve_spotify_album_url(artist_clean, alb_title, it_url)
        with get_db() as con:
            exists = con.execute("SELECT 1 FROM culture_queue WHERE id=? OR (media_type='music' AND lower(title)=lower(?))",
                                 (cid, alb_title)).fetchone()
            in_tomb = con.execute("SELECT 1 FROM culture_rejected_tombstones WHERE norm_title=? AND media_type='music'",
                                  (norm_str(alb_title),)).fetchone()
            if not exists and not in_tomb:
                con.execute("""INSERT INTO culture_queue
                    (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
                     ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
                     user_rating, user_note, enriched, created_at, updated_at)
                    VALUES (?, 'music', ?, ?, ?, ?, ?, '', '', '', '', ?, ?, '', ?, 'queued', '', ?, 0, '', 1, ?, ?)""",
                    (cid, alb_title, alb_title, artist_clean, yr or "Релиз", genre,
                     it_url, sp_url, summary_ru, f"Дискография: {artist_clean}", today, today))
                con.commit()
                added += 1
    return added

def _parse_iso_dur_mins(dur_s: str) -> int:
    m = re.match(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", (dur_s or "").strip(), re.I)
    if not m:
        return 0
    hrs = int(m.group(1) or 0)
    mins = int(m.group(2) or 0)
    secs = int(m.group(3) or 0)
    tot = hrs * 60 + mins + (1 if secs >= 30 else 0)
    return tot if 5 <= tot <= 480 else 0


def _lookup_itunes_album_duration(collection_id) -> int:
    if not collection_id:
        return 0
    try:
        u = "https://itunes.apple.com/lookup?" + urllib.parse.urlencode({"id": str(collection_id), "entity": "song"})
        data = smart_http_get(u, timeout=12).json()
        total_ms = sum(
            int(it.get("trackTimeMillis") or 0)
            for it in (data.get("results") or [])
            if it.get("wrapperType") == "track"
        )
        mins = round(total_ms / 60000.0)
        return int(mins) if 5 <= mins <= 360 else 0
    except Exception:
        return 0


def fetch_movie_ratings(title_ru, orig_title, year, is_waiting=False, known_imdb_id=""):
    imdb_id, imdb_rating, kp_id, kp_rating, dur_mins = (known_imdb_id or ""), "", "", "", 0
    m_yr = re.search(r"\b(19\d\d|20\d\d)\b", year or "")
    yr_num = int(m_yr.group(1)) if m_yr else None
    queries = [q for q in [f"{orig_title} {yr_num or ''}".strip(), orig_title, f"{title_ru} {yr_num or ''}".strip(), title_ru] if q and len(q) >= 2]

    if not imdb_id:
        for q in queries:
            slug = re.sub(r"[^a-z0-9_]", "", q.lower().replace(" ", "_"))
            first_ch = slug[0] if slug else "x"
            url = f"https://v3.sg.media-imdb.com/suggestion/{first_ch}/{urllib.parse.quote(q[:40])}.json"
            try:
                data = smart_http_get(url, timeout=12).json()
                for item in data.get("d", []):
                    iid = item.get("id", "")
                    if not iid.startswith("tt"):
                        continue
                    item_yr = int(item["y"]) if str(item.get("y", "")).isdigit() else None
                    if is_waiting and item_yr and item_yr < dt.date.today().year - 1:
                        continue
                    if yr_num and item_yr and abs(yr_num - item_yr) <= 2:
                        imdb_id = iid
                        break
                    if not imdb_id and not is_waiting:
                        imdb_id = iid
                if imdb_id:
                    break
            except Exception:
                pass

    if imdb_id:
        sparql = f'SELECT ?kp ?dur WHERE {{ ?item wdt:P345 "{imdb_id}" . OPTIONAL {{ ?item wdt:P2603 ?kp }} OPTIONAL {{ ?item wdt:P2047 ?dur }} }} LIMIT 1'
        try:
            w_url = "https://query.wikidata.org/sparql?" + urllib.parse.urlencode({"format": "json", "query": sparql})
            w_data = smart_http_get(w_url, timeout=12, headers={"User-Agent": BROWSER_UA, "Accept": "application/json"}).json()
            bindings = w_data.get("results", {}).get("bindings", [])
            if bindings:
                if "kp" in bindings[0]:
                    kp_id = bindings[0]["kp"]["value"]
                if "dur" in bindings[0]:
                    try:
                        dv = round(float(bindings[0]["dur"]["value"]))
                        if 10 <= dv <= 480:
                            dur_mins = int(dv)
                    except Exception:
                        pass
        except Exception:
            pass

    if kp_id:
        try:
            xml_text = smart_http_get(f"https://rating.kinopoisk.ru/{kp_id}.xml", timeout=10).text
            m_kp = re.search(r"<kp_rating[^>]*>([\d.]+)</kp_rating>", xml_text)
            m_im = re.search(r"<imdb_rating[^>]*>([\d.]+)</imdb_rating>", xml_text)
            if m_kp and float(m_kp.group(1)) > 0:
                kp_rating = f"{float(m_kp.group(1)):.1f}"
            if m_im and float(m_im.group(1)) > 0:
                imdb_rating = f"{float(m_im.group(1)):.1f}"
        except Exception:
            pass

    if imdb_id and (not imdb_rating or not dur_mins):
        try:
            page = smart_http_get(f"https://www.imdb.com/title/{imdb_id}/", timeout=15).text
            if not imdb_rating:
                m_ld = re.search(r'"aggregateRating"\s*:\s*\{[^}]*?"ratingValue"\s*:\s*"?([\d.]+)"?', page)
                if m_ld:
                    imdb_rating = f"{float(m_ld.group(1)):.1f}"
            if not dur_mins:
                m_dur = re.search(r'"duration"\s*:\s*"(PT[^"]+)"', page)
                if m_dur:
                    dur_mins = _parse_iso_dur_mins(m_dur.group(1))
        except Exception:
            pass

    if not dur_mins:
        try:
            q_it = (orig_title or title_ru or "").strip()
            if q_it:
                it_u = "https://itunes.apple.com/search?" + urllib.parse.urlencode({"term": q_it, "entity": "movie", "limit": 3})
                for mv in smart_http_get(it_u, timeout=10).json().get("results", []):
                    ms = int(mv.get("trackTimeMillis") or 0)
                    if ms > 600000:
                        dm = round(ms / 60000.0)
                        if 15 <= dm <= 480:
                            dur_mins = int(dm)
                            break
        except Exception:
            pass

    return imdb_id, imdb_rating, kp_id, kp_rating, dur_mins


def fetch_music_metadata_existing(title, artist):
    q = f"{artist} {title}".strip()
    itunes_url, year, genre, creator, dur_mins = "", "", "", artist, 0
    try:
        url = "https://itunes.apple.com/search?" + urllib.parse.urlencode({"term": q, "entity": "album", "limit": 3})
        data = smart_http_get(url, timeout=12).json()
        if data.get("results"):
            alb = data["results"][0]
            year = (alb.get("releaseDate") or "")[:4]
            genre = alb.get("primaryGenreName") or ""
            creator = alb.get("artistName") or artist
            itunes_url = alb.get("collectionViewUrl") or ""
            dur_mins = _lookup_itunes_album_duration(alb.get("collectionId"))
    except Exception:
        pass
    sp_url = resolve_spotify_album_url(creator or artist, title, itunes_url)
    return creator, year, genre, itunes_url, sp_url, dur_mins

def check_single_waiting_release(row):
    cid = row["id"]
    mtype = row["media_type"] or "movie"
    title = (row["title"] or "").strip()
    orig_title = (row["orig_title"] or "").strip()
    creator = (row["creator"] or "").strip()
    added_dt = (row["created_at"] or dt.date.today().isoformat())[:10]
    already_notified = (row["release_status"] or "").startswith("Вышел")

    if already_notified:
        return

    today_iso = dt.date.today().isoformat()
    if mtype == "music":
        search_artist = creator or orig_title or re.sub(r"^Новый релиз:\s*", "", title, flags=re.I).strip()
        search_artist = re.split(r"[/;(—–]", search_artist)[0].strip()
        if not search_artist:
            return
        try:
            url = "https://itunes.apple.com/search?" + urllib.parse.urlencode({
                "term": search_artist, "entity": "album", "limit": 10
            })
            data = smart_http_get(url, timeout=15).json()
            recent_cutoff = (dt.date.today() - dt.timedelta(days=25)).isoformat()
            min_date = min(added_dt, recent_cutoff)
            for alb in data.get("results", []):
                a_name = (alb.get("artistName") or "").strip()
                if norm_str(search_artist) not in norm_str(a_name) and norm_str(a_name) not in norm_str(search_artist):
                    continue
                rel_date = (alb.get("releaseDate") or "")[:10]
                col_name = alb.get("collectionName") or ""
                if int(alb.get("trackCount") or 0) < 4 or re.search(r"\s-\s*single\b", col_name, re.I):
                    continue
                if rel_date and min_date <= rel_date <= today_iso:
                    badge_msg = f"Вышел релиз: {col_name} ({rel_date})"
                    it_link = alb.get("collectionViewUrl") or row["ext_link"] or ""
                    sp_link = resolve_spotify_album_url(a_name, col_name, it_link)
                    with get_db() as con:
                        con.execute("UPDATE culture_queue SET status='queued', release_status=?, ext_link=?, spotify_url=?, year=?, updated_at=? WHERE id=?",
                                    (badge_msg, it_link, sp_link, f"Релиз: {rel_date}", today_iso, cid))
                        con.commit()
                    _invalidate_state_cache()
                    matrix_reply(f"🔔 Музыкальный радар (culture.example.com): Вышел новый альбом у {a_name} — «{col_name}» ({rel_date}) — перенесено в «В очереди»!\nSpotify: {sp_link}")
                    return
        except Exception:
            pass
    else:
        # Проверяем, появился ли фильм в сети (iTunes VOD)
        q_vod = (orig_title or title).strip()
        try:
            url = "https://itunes.apple.com/search?" + urllib.parse.urlencode({"term": q_vod, "entity": "movie", "limit": 5})
            data = smart_http_get(url, timeout=12).json()
            for mv in data.get("results", []):
                m_name = mv.get("trackName") or ""
                if norm_str(q_vod) and norm_str(q_vod) in norm_str(m_name):
                    rel_d = (mv.get("releaseDate") or "")[:10]
                    if rel_d and rel_d <= today_iso and rel_d >= f"{dt.date.today().year - 1}-01-01":
                        badge_msg = f"Вышел в сети ({rel_d})!"
                        with get_db() as con:
                            con.execute("UPDATE culture_queue SET status='queued', release_status=?, digital_release=?, updated_at=? WHERE id=?",
                                        (badge_msg, f"В сети: доступно (с {rel_d})", today_iso, cid))
                            con.commit()
                        _invalidate_state_cache()
                        matrix_reply(f"🔔 Кино-радар (culture.example.com): Ожидаемый фильм «{title}» появился в сети ({rel_d}) — перенесено в «В очереди»!")
                        return
        except Exception:
            pass

def enrich_culture_item(row):
    cid = row["id"]
    st = row["status"] or "suggested"
    mtype = row["media_type"] or "movie"
    title = (row["title"] or "").strip()
    orig_title = (row["orig_title"] or "").strip()
    creator = (row["creator"] or "").strip()
    year = (row["year"] or "").strip()
    genre = (row["genre"] or "").strip()
    summary_ru = (row["summary_ru"] or "").strip()
    ext_link = (row["ext_link"] or "").strip()
    spotify_url = (row.get("spotify_url") or "").strip()
    digital_release = (row.get("digital_release") or "").strip()
    today_str = dt.date.today().isoformat()

    # 1. Собираем реальные факты через КОРОТКИЕ естественные запросы в наш локальный SearXNG!
    clean_q = re.sub(r"^Новый релиз:\s*", "", title, flags=re.I).strip()
    if mtype == "movie":
        s1 = searx_snippets(f"{clean_q} {orig_title} {creator} фильм сюжет рецензия review plot".strip(), limit=5)
        s2 = searx_snippets(f"{orig_title or clean_q} {creator} release date digital streaming дата выхода".strip(), limit=5)
        search_facts = (s1 + "\n" + s2).strip()
    else:
        s1 = searx_snippets(f"{creator} {clean_q} album review обзор альбома".strip(), limit=5)
        s2 = searx_snippets(f"{creator} {clean_q} release date new album".strip(), limit=4)
        search_facts = (s1 + "\n" + s2).strip()

    if st == "waiting":
        sys_p = (
            f"Сегодняшняя дата: {today_str}. Пользователь добавил эту позицию в список ожидания («Жду выхода»).\n"
            "Проведи ЖЁСТКИЙ ФАКТЧЕК по приведённым результатам поиска:\n"
            "1) Если это музыка (music) и указано только имя группы/исполнителя (например, 'Radiohead') без названия конкретного будущего альбома — "
            "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО подставлять их старые альбомы! Поставь title_ru: 'Новый релиз: <Исполнитель>', orig_title: '<Исполнитель>', creator: '<Исполнитель>'.\n"
            "2) Поле release_date_label (строгий фактчек даты релиза):\n"
            "   - Если в результатах поиска есть официально объявленная или подтверждённая дата/окно будущего релиза — напиши: 'Предполагаемая дата релиза: <точная дата или месяц/год>'.\n"
            "   - Если подтверждённой даты релиза в источниках НЕТ (или есть только слухи без дат) — напиши СТРОГО: 'Дата релиза неизвестна'. Ничего не выдумывай!\n"
            "3) Поле digital_release (только для фильмов movie, без названия конкретного стриминга):\n"
            "   - Если фильм уже доступен онлайн в цифре (VOD) — напиши: 'В сети: уже доступно'.\n"
            "   - Если известна дата цифрового релиза в сети — напиши: 'Релиз в сети (предпол.): <дата>'.\n"
            "   - Если дата выхода в сети неизвестна — напиши: 'Релиз в сети: дата неизвестна'.\n"
            "4) В summary_ru напиши 2–3 содержательных абзаца на русском языке о проекте/исполнителе и что известно о грядущем релизе на сегодня.\n"
            'Ответь строго JSON: {"media_type": "movie|music", "title_ru": "...", "orig_title": "...", "creator": "...", '
            '"release_date_label": "Предполагаемая дата релиза: ... | Дата релиза неизвестна", '
            '"digital_release": "Релиз в сети (предпол.): ... | Релиз в сети: дата неизвестна | В сети: уже доступно", '
            '"genre": "...", "summary_ru": "..."}'
        )
        prompt_u = f"Тип: {mtype}\nЗапрос: {title}\nАвтор: {creator}\n\nРеальные факты из поисковика:\n{search_facts or 'Точных дат в выдаче не найдено.'}"
        w_llm_ok = False
        try:
            res = parse_json_obj(call_llm(sys_p, prompt_u, task_name=f"Обновление: {title[:35]}"), {})
            if res:
                w_llm_ok = True
            title = res.get("title_ru") or title
            orig_title = res.get("orig_title") or orig_title or title
            creator = res.get("creator") or creator
            year = res.get("release_date_label") or "Дата релиза неизвестна"
            if mtype == "movie":
                digital_release = res.get("digital_release") or "Релиз в сети: дата неизвестна"
            else:
                digital_release = ""
            genre = res.get("genre") or genre
            if res.get("summary_ru"):
                summary_ru = res["summary_ru"]
        except Exception as e:
            print(f"[Waiting LLM enrich warning] {cid}: {e}")
            year = year or "Дата релиза неизвестна"

        if mtype == "music":
            spotify_url = resolve_spotify_album_url(creator or orig_title, "")

        with get_db() as con:
            con.execute("""UPDATE culture_queue
                           SET media_type=?, title=?, orig_title=?, creator=?, year=?, genre=?,
                               spotify_url=?, digital_release=?, summary_ru=?, enriched=?
                           WHERE id=?""",
                        (mtype, title, orig_title, creator, year, genre, spotify_url, digital_release, summary_ru, 1 if w_llm_ok else 0, cid))
            con.commit()
        if not w_llm_ok:
            _CULTURE_FAIL_UNTIL[cid] = time.time() + 900
            return False

        # Если в «Жду выхода» добавлен музыкальный исполнитель — автоматически находим его прошлые студийные альбомы и добавляем в «В очереди»!
        if mtype == "music":
            try:
                populate_artist_discography(creator or orig_title or title)
            except Exception as e:
                print(f"[Discography error] {e}")

        with get_db() as con:
            updated_row = con.execute("SELECT * FROM culture_queue WHERE id=?", (cid,)).fetchone()
        if updated_row:
            check_single_waiting_release(dict(updated_row))
        return

    # Режим для предлагаемых и находящихся в очереди произведений (suggested, queued, done)
    sys_p = (
        f"Сегодняшняя дата: {today_str}. Ты эксперт по кино и музыке. Если входное Название является заголовком новости или статьи (например, «В сериале Нейромант будет сюжет...» или «Pitchfork: обзор альбома X от группы Y»), выдели из него НАЗВАНИЕ САМОГО ПРОИЗВЕДЕНИЯ (фильма, сериала или альбома), о котором идёт речь в новости, и запиши его в title_ru и orig_title!\n"
        "0) Поле is_concrete_work (true/false): поставь false, если входной текст — это просто общая новость индустрии (высказывание режиссёра/актёра, кассовые сборы, фестиваль в целом, подборка/топ, скандал, некролог, слух без конкретного фильма/сериала/альбома), а НЕ одно конкретное произведение к просмотру/прослушиванию! Иначе true.\n"
        "Проведи ЖЁСТКИЙ ФАКТЧЕК по результатам поиска и определи данные этого произведения:\n"
        "1) Поле release_date_label:\n"
        "   - Если произведение УЖЕ вышло — укажи год или точную дату выхода (например, '2012' или 'Ноябрь 2026').\n"
        "   - Если произведение ЕЩЁ НЕ вышло и дата известна — напиши: 'Предполагаемая дата релиза: <дата>'.\n"
        "   - Если произведение ещё не вышло и дата неизвестна — напиши: 'Дата релиза неизвестна'.\n"
        "2) Поле digital_release (ТОЛЬКО для фильмов/сериалов movie, без названия конкретного стриминга):\n"
        "   - Если фильм вышел в прошлые годы (до 2026) или в поиске подтверждено, что он уже вышел в цифре/онлайн — напиши: 'В сети: уже доступно'.\n"
        "   - Если это новый фильм и известна дата выхода в цифре (VOD) — напиши: 'Релиз в сети (предпол.): <дата>'.\n"
        "   - Если это новый фестивальный/кинотеатральный фильм и дата выхода в цифре ещё неизвестна — напиши: 'Релиз в сети: дата неизвестна'.\n"
        "2.5) В поле creator пиши ТОЛЬКО имя режиссёра/создателя/исполнителя (например, «Рита Кобурн / Rita Coburn»), БЕЗ слов «режиссёр», «лауреат», биографии и регалий!\n"
        "3) СТРОГОЕ ПРАВИЛО ДЛЯ summary_ru: Опирайся ТОЛЬКО на приведённые факты из поисковика и достоверные энциклопедические знания об этом произведении. КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО выдумывать сюжет, героев или песни от себя! Напиши 1–2 точных содержательных абзаца на русском языке.\n"
        'Ответь строго валидным JSON: {"is_concrete_work": true, "media_type": "movie|music", "title_ru": "...", "orig_title": "...", "creator": "...", '
        '"release_date_label": "...", "digital_release": "...", "genre": "...", "summary_ru": "..."}'
    )
    prompt_u = f"Тип: {mtype}\nНазвание: {title} ({orig_title})\nАвтор/Режиссёр: {creator}\nГод: {year}\nИсходный контекст: {summary_ru[:900]}\n\nРеальные факты из поисковика:\n{search_facts or 'В выдаче нет подробностей.'}"
    c_llm_ok = False
    try:
        res = parse_json_obj(call_llm(sys_p, prompt_u, task_name=f"Обновление: {title[:35]}"), {})
        if res:
            c_llm_ok = True
        if cid.startswith(("ev:", "dig:")) and st == "suggested" and res.get("is_concrete_work") is False:
            with get_db() as con:
                con.execute(
                    "UPDATE culture_queue SET status='rejected', enriched=1, clarify_requested=0, updated_at=? WHERE id=?",
                    (today_str, cid),
                )
                con.commit()
            _invalidate_state_cache()
            _CULTURE_FAIL_UNTIL.pop(cid, None)
            return True
        title = res.get("title_ru") or title
        orig_title = res.get("orig_title") or orig_title or title
        creator = res.get("creator") or creator
        year = str(res.get("release_date_label") or year or "Дата релиза неизвестна")
        if mtype == "movie":
            digital_release = res.get("digital_release") or digital_release or "Релиз в сети: дата неизвестна"
        else:
            digital_release = ""
        genre = res.get("genre") or genre
        if res.get("summary_ru"):
            summary_ru = res["summary_ru"]
    except Exception as e:
        print(f"[Culture LLM enrich warning] {cid}: {e}")

    imdb_id = row["imdb_id"] or ""
    imdb_rating = row["imdb_rating"] or ""
    kp_id = row["kp_id"] or ""
    kp_rating = row["kp_rating"] or ""

    dur_mins = int(row.get("duration_minutes") or 0)
    if mtype == "movie":
        new_imdb_id, new_imdb_r, new_kp_id, new_kp_r, api_dur = fetch_movie_ratings(title, orig_title, year, is_waiting=False, known_imdb_id=imdb_id)
        imdb_id = new_imdb_id or imdb_id
        imdb_rating = new_imdb_r or imdb_rating
        kp_id = new_kp_id or kp_id
        kp_rating = new_kp_r or kp_rating
        dur_mins = api_dur or dur_mins
    else:
        c2, y2, g2, l2, sp_u, api_dur = fetch_music_metadata_existing(orig_title or title, creator)
        creator = creator or c2
        if y2 and ("неизвестна" in year.lower() or not year):
            year = y2
        genre = genre or g2
        ext_link = ext_link or l2
        spotify_url = sp_u or spotify_url
        dur_mins = api_dur or dur_mins

    with get_db() as con:
        con.execute("""UPDATE culture_queue
                       SET media_type=?, title=?, orig_title=?, creator=?, year=?, genre=?,
                           imdb_id=?, imdb_rating=?, kp_id=?, kp_rating=?, ext_link=?,
                           spotify_url=?, digital_release=?, summary_ru=?, duration_minutes=?, enriched=?, clarify_requested=0
                       WHERE id=?""",
                    (mtype, title, orig_title, creator, year, genre,
                     imdb_id, imdb_rating, kp_id, kp_rating, ext_link,
                     spotify_url, digital_release, summary_ru, dur_mins, 1 if c_llm_ok else 0, cid))
        con.commit()
    merge_or_dedup_culture_item(cid)
    _invalidate_state_cache()
    if not c_llm_ok:
        _CULTURE_FAIL_UNTIL[cid] = time.time() + 900
        return False
    _CULTURE_FAIL_UNTIL.pop(cid, None)
    return True



def _extract_year_num(val: str):
    m = re.search(r"\b(19\d{2}|20\d{2})\b", str(val or ""))
    return int(m.group(1)) if m else None


def _creators_conflict(c1: str, c2: str) -> bool:
    s1 = (c1 or "").strip().lower()
    s2 = (c2 or "").strip().lower()
    if not s1 or not s2 or s1 in {"неизвестен", "неизвестно", "unknown"} or s2 in {"неизвестен", "неизвестно", "unknown"}:
        return False
    w1 = {w for w in re.findall(r"[a-zа-яё]{3,}", s1)}
    w2 = {w for w in re.findall(r"[a-zа-яё]{3,}", s2)}
    if not w1 or not w2:
        return False
    return len(w1 & w2) == 0


def _badge_priority(b: str) -> int:
    low = (b or "").lower()
    if "совет:" in low:
        return 5
    if "дайан" in low or "matrix" in low:
        return 4
    if "вручную" in low:
        return 3
    if "дайджест" in low:
        return 2
    if b:
        return 1
    return 0


def merge_or_dedup_culture_item(cid: str):
    """
    Проверяет, есть ли в culture_queue дубликат карточки cid (по imdb_id, kp_id или названию без конфликта года/автора).
    Если найден — объединяет все непустые поля (оценки КП/IMDb, описание, ссылки, пользовательский рейтинг, расписание)
    в более приоритетную карточку и удаляет дубликат.
    """
    status_rank = {"done": 5, "queued": 4, "waiting": 3, "suggested": 2, "rejected": 0}
    today_str = dt.date.today().isoformat()

    with get_db() as con:
        cur = con.execute("SELECT * FROM culture_queue WHERE id=?", (cid,)).fetchone()
        if not cur:
            return None
        cur = dict(cur)
        if cur.get("status") == "rejected":
            return None

        mtype = cur.get("media_type") or "movie"
        nt = norm_str(cur.get("title") or "")
        no = norm_str(cur.get("orig_title") or "")
        im_id = (cur.get("imdb_id") or "").strip()
        kp_id = (cur.get("kp_id") or "").strip()
        cur_yr = _extract_year_num(cur.get("year") or "")
        cur_cr = cur.get("creator") or ""

        others = con.execute(
            "SELECT * FROM culture_queue WHERE id != ? AND media_type = ? AND status != 'rejected'",
            (cid, mtype),
        ).fetchall()

        match = None
        for r in others:
            od = dict(r)
            o_im = (od.get("imdb_id") or "").strip()
            o_kp = (od.get("kp_id") or "").strip()
            if im_id and o_im and im_id == o_im:
                match = od
                break
            if kp_id and o_kp and kp_id == o_kp:
                match = od
                break

            ot = norm_str(od.get("title") or "")
            oo = norm_str(od.get("orig_title") or "")
            cur_names = {x for x in (nt, no) if len(x) >= 4}
            oth_names = {x for x in (ot, oo) if len(x) >= 4}
            if not (cur_names & oth_names):
                continue

            # Защита от склейки ремейков разных лет или одноимённых альбомов разных артистов
            o_yr = _extract_year_num(od.get("year") or "")
            if cur_yr and o_yr and abs(cur_yr - o_yr) > 1:
                continue
            if mtype == "music" and _creators_conflict(cur_cr, od.get("creator") or ""):
                continue
            if mtype == "movie" and not (no and oo and no == oo) and _creators_conflict(cur_cr, od.get("creator") or "") and not (cur_yr and o_yr and cur_yr == o_yr):
                continue

            match = od
            break

        if not match:
            return None

        def _score_row(d):
            return (
                status_rank.get(d.get("status") or "suggested", 1),
                1 if int(d.get("user_rating") or 0) > 0 else 0,
                _badge_priority(d.get("source_badge") or ""),
                1 if (d.get("kp_rating") or d.get("imdb_rating")) else 0,
                1 if (d.get("creator") and d["creator"].lower() not in {"неизвестен", "неизвестно"}) else 0,
                len(d.get("summary_ru") or ""),
            )

        if _score_row(match) >= _score_row(cur):
            winner, loser = dict(match), dict(cur)
        else:
            winner, loser = dict(cur), dict(match)

        def pick(key, bad_vals=()):
            wv = (winner.get(key) or "").strip()
            lv = (loser.get(key) or "").strip()
            if wv and wv.lower() not in bad_vals:
                return wv
            if lv and lv.lower() not in bad_vals:
                return lv
            return wv or lv

        merged_title = pick("title")
        merged_orig = pick("orig_title")
        merged_creator = pick("creator", bad_vals=("неизвестен", "неизвестно", "unknown"))
        merged_year = pick("year", bad_vals=("дата релиза неизвестна",))
        merged_genre = pick("genre")
        merged_imdb_id = pick("imdb_id")
        merged_imdb_r = pick("imdb_rating")
        merged_kp_id = pick("kp_id")
        merged_kp_r = pick("kp_rating")
        merged_ext = pick("ext_link")
        merged_sp = pick("spotify_url")
        merged_vod = pick("digital_release", bad_vals=("релиз в сети: дата неизвестна",))
        merged_rel_st = pick("release_status")

        w_sum = (winner.get("summary_ru") or "").strip()
        l_sum = (loser.get("summary_ru") or "").strip()
        merged_sum = w_sum if len(w_sum) >= len(l_sum) else l_sum

        w_bdg = (winner.get("source_badge") or "").strip()
        l_bdg = (loser.get("source_badge") or "").strip()
        merged_badge = w_bdg if _badge_priority(w_bdg) >= _badge_priority(l_bdg) else l_bdg

        merged_rating = max(int(winner.get("user_rating") or 0), int(loser.get("user_rating") or 0))
        notes = [x.strip() for x in (winner.get("user_note") or "", loser.get("user_note") or "") if x and x.strip()]
        merged_note = " | ".join(dict.fromkeys(notes))

        con.execute("""UPDATE culture_queue
                       SET title=?, orig_title=?, creator=?, year=?, genre=?,
                           imdb_id=?, imdb_rating=?, kp_id=?, kp_rating=?,
                           ext_link=?, spotify_url=?, digital_release=?, summary_ru=?,
                           release_status=?, source_badge=?, user_rating=?, user_note=?,
                           enriched=1, clarify_requested=0, updated_at=?
                       WHERE id=?""",
                    (merged_title, merged_orig, merged_creator, merged_year, merged_genre,
                     merged_imdb_id, merged_imdb_r, merged_kp_id, merged_kp_r,
                     merged_ext, merged_sp, merged_vod, merged_sum,
                     merged_rel_st, merged_badge, merged_rating, merged_note,
                     today_str, winner["id"]))

        # Переносим привязки в календаре / дедлайнах на выжившую карточку
        try:
            con.execute("UPDATE item_schedules SET item_id=? WHERE item_type='culture' AND item_id=?",
                        (winner["id"], loser["id"]))
        except sqlite3.OperationalError:
            pass

        con.execute("DELETE FROM culture_queue WHERE id=?", (loser["id"],))
        con.commit()
    _invalidate_state_cache()

    llm_router.send_log_to_matrix(
        f"♻️ **Объединены дубли на culture/plan.example.com:**\n"
        f"- Оставлена карточка: **«{merged_title}»** (`{winner['id']}`)\n"
        f"- Удалён дубль: «{loser.get('title')}» (`{loser['id']}`)"
    )
    return winner["id"]


def _extract_ids_from_searx_text(text):
    imdb_id, kp_id = "", ""
    m_im = re.search(r"imdb\.com/title/(tt\d{6,9})", text or "", re.I)
    if m_im:
        imdb_id = m_im.group(1)
    m_kp = re.search(r"kinopoisk\.ru/(?:film|series)/(\d{4,9})", text or "", re.I)
    if m_kp:
        kp_id = m_kp.group(1)
    return imdb_id, kp_id


def clarify_culture_item(cid: str):
    """
    Углублённое наведение справок по карточке кино/музыки (по кнопке «Уточнить» на plan.example.com):
    определяет точное официальное русское и оригинальное название, чистого режиссёра/исполнителя,
    дату выхода, статус в сети, оценки КП/IMDb и ссылку Spotify.
    """
    with get_db() as con:
        claimed = con.execute(
            "UPDATE culture_queue SET clarify_requested=2 WHERE id=? AND COALESCE(clarify_requested, 0) IN (0, 1)",
            (cid,),
        ).rowcount
        con.commit()
        if not claimed:
            return True
        row = con.execute("SELECT * FROM culture_queue WHERE id=?", (cid,)).fetchone()
    if not row:
        return False
    row = dict(row)
    mtype = row["media_type"] or "movie"
    title = (row["title"] or "").strip()
    orig_title = (row["orig_title"] or "").strip()
    creator = (row["creator"] or "").strip()
    year = (row["year"] or "").strip()
    summary_ru = (row["summary_ru"] or "").strip()
    ext_link = (row["ext_link"] or "").strip()
    spotify_url = (row.get("spotify_url") or "").strip()
    digital_release = (row.get("digital_release") or "").strip()
    today_str = dt.date.today().isoformat()

    clean_q = re.sub(r"^Новый релиз:\s*", "", title, flags=re.I).strip()
    base_name = orig_title or clean_q

    en_cr, ru_cr = _short_creator_pair(creator)
    if mtype == "movie":
        q_en = orig_title if (orig_title and re.search(r"[A-Za-z]", orig_title)) else clean_q
        q_list = [
            f'"{clean_q}" {ru_cr} фильм режиссёр длительность'.strip(),
            f'"{q_en}" {en_cr} movie director runtime release date'.strip(),
            f'site:imdb.com/title "{q_en}" {en_cr}'.strip(),
            f'site:kinopoisk.ru "{clean_q}" {ru_cr}'.strip(),
        ]
    else:
        art_q = en_cr or ru_cr
        q_list = [
            f'"{art_q}" "{clean_q}" album length release date'.strip() if art_q else f'"{clean_q}" album length release date',
            f'"{ru_cr or art_q}" "{clean_q}" альбом длительность дата выхода'.strip() if (ru_cr or art_q) else f'"{clean_q}" альбом длительность дата выхода',
            f'site:open.spotify.com "{art_q}" "{clean_q}"'.strip() if art_q else f'site:open.spotify.com "{clean_q}"',
        ]

    fact_chunks = []
    for q in q_list:
        sn = searx_snippets(q, limit=5)
        if sn:
            fact_chunks.append(sn)
    search_facts = "\n".join(fact_chunks).strip()
    sx_imdb_id, sx_kp_id = _extract_ids_from_searx_text(search_facts)

    sys_p = (
        f"Сегодняшняя дата: {today_str}. Тебе поручено НАВЕСТИ ПОЛНЫЕ СПРАВКИ по произведению ({'музыкальный альбом/релиз' if mtype=='music' else 'фильм или сериал'}) "
        "для карточки на сайте culture.example.com и plan.example.com.\n"
        "Проведи строгий фактчек по результатам поиска и определи точные данные:\n"
        "1) title_ru: официальное русское название (для кино/сериалов; если русского нет — точный перевод/оригинал) или точное название альбома/трека (для музыки).\n"
        "2) orig_title: точное оригинальное название на языке оригинала.\n"
        "3) creator: ТОЛЬКО имя режиссёра/создателя (или музыканта/группы), максимум 1–2 имени, БЕЗ слов «режиссёр», «лауреат», без биографии и регалий! Если режиссёр/автор реально не найден — напиши пустую строку \"\".\n"
        "4) release_date_label: 4 цифры года выхода (если уже вышло, напр. '2026'), либо 'Предполагаемая дата релиза: <дата>' (если ещё выйдет), либо 'Дата релиза неизвестна'.\n"
        "5) digital_release (только для movie, иначе \"\"): 'В сети: уже доступно', или 'Релиз в сети (предпол.): <дата>', или 'Релиз в сети: дата неизвестна'.\n"
        "6) genre: 2–3 коротких жанра через запятую.\n"
        "7) kp_rating и imdb_rating: только если оценка ЯВНО видна в тексте поиска (формат '8.4'), иначе пусто \"\".\n"
        "8) duration_minutes: целое число минут — точный хронометраж фильма, длительность 1 серии (для сериала) или суммарная длительность альбома (из поиска или точных данных); если реально неизвестно — верни 0 (не пиши дефолтные 120/45 наугад).\n"
        "9) summary_ru: 1–2 содержательных, проверенных абзаца на русском языке (о чём произведение, ключевые детали). Не выдумывай!\n"
        'Ответь СТРОГО валидным JSON: {"title_ru": "...", "orig_title": "...", "creator": "...", '
        '"release_date_label": "...", "digital_release": "...", "genre": "...", '
        '"kp_rating": "", "imdb_rating": "", "duration_minutes": 0, "summary_ru": "..."}'
    )
    prompt_u = (
        f"Тип: {mtype}\nТекущее название: {title} ({orig_title})\n"
        f"Текущий автор: {creator}\nТекущая дата: {year}\n"
        f"Текущее описание/контекст:\n{summary_ru[:1200]}\n\n"
        f"Результаты поиска из SearXNG:\n{search_facts or 'Дополнительных результатов не найдено.'}"
    )

    try:
        llm_router.EXHAUSTED_MODELS.clear()
        llm_router.EXHAUSTED_MODEL_IDS.clear()
        raw_ans = llm_router.call_llm_sequential(
            sys_p, prompt_u, tier="general",
            task_name=f"Уточнение: {title[:32]}",
            only_elite=False,
            notify_logs=True,
        )
        res = parse_json_obj(raw_ans, {})
    except Exception as e:
        print(f"[Clarify LLM warning] {cid}: {e}", flush=True)
        with get_db() as con:
            con.execute("UPDATE culture_queue SET clarify_requested=1 WHERE id=? AND clarify_requested=2", (cid,))
            con.commit()
        return False

    if not res:
        with get_db() as con:
            con.execute("UPDATE culture_queue SET clarify_requested=1 WHERE id=? AND clarify_requested=2", (cid,))
            con.commit()
        return False

    title = (res.get("title_ru") or title).strip()
    orig_title = (res.get("orig_title") or orig_title or title).strip()
    new_cr = (res.get("creator") or "").strip()
    if new_cr and new_cr.lower() not in {"неизвестен", "неизвестно", "unknown"}:
        creator = new_cr
    elif creator.lower() in {"неизвестен", "неизвестно", "unknown"}:
        creator = ""
    year = str(res.get("release_date_label") or year or "Дата релиза неизвестна").strip()
    genre = (res.get("genre") or row.get("genre") or "").strip()
    if mtype == "movie":
        digital_release = (res.get("digital_release") or digital_release or "Релиз в сети: дата неизвестна").strip()
    else:
        digital_release = ""
    if res.get("summary_ru"):
        summary_ru = res["summary_ru"].strip()

    def _norm_rating(v):
        s = str(v if v is not None else "").replace(",", ".").strip()
        m = re.search(r"\b(\d(?:\.\d)?|10(?:\.0)?)\b", s)
        if not m:
            return ""
        fv = float(m.group(1))
        return f"{fv:.1f}" if 0.5 <= fv <= 10.0 else ""

    imdb_id = sx_imdb_id or row.get("imdb_id") or ""
    kp_id = sx_kp_id or row.get("kp_id") or ""
    imdb_rating = _norm_rating(res.get("imdb_rating")) or _norm_rating(row.get("imdb_rating"))
    kp_rating = _norm_rating(res.get("kp_rating")) or _norm_rating(row.get("kp_rating"))
    try:
        _ld = int(res.get("duration_minutes") or 0)
        llm_dur = _ld if 10 <= _ld <= 480 else 0
    except Exception:
        llm_dur = 0

    if mtype == "movie":
        # Если прямые kp_id / imdb_id достались из SearXNG — подтягиваем точные XML/страницу оценок, плюс стандартный поиск
        if kp_id:
            try:
                xml_text = smart_http_get(f"https://rating.kinopoisk.ru/{kp_id}.xml", timeout=10).text
                m_kp = re.search(r"<kp_rating[^>]*>([\d.]+)</kp_rating>", xml_text)
                m_im = re.search(r"<imdb_rating[^>]*>([\d.]+)</imdb_rating>", xml_text)
                if m_kp and float(m_kp.group(1)) > 0:
                    kp_rating = f"{float(m_kp.group(1)):.1f}"
                if m_im and float(m_im.group(1)) > 0:
                    imdb_rating = f"{float(m_im.group(1)):.1f}"
            except Exception:
                pass
        f_im_id, f_im_r, f_kp_id, f_kp_r, api_dur = fetch_movie_ratings(title, orig_title, year, is_waiting=(row["status"] == "waiting"), known_imdb_id=imdb_id)
        imdb_id = imdb_id or f_im_id
        imdb_rating = f_im_r or imdb_rating
        kp_id = kp_id or f_kp_id
        kp_rating = f_kp_r or kp_rating
        dur_mins = api_dur or llm_dur or int(row.get("duration_minutes") or 0)
    else:
        c2, y2, g2, l2, sp_u, api_dur = fetch_music_metadata_existing(orig_title or title, creator)
        creator = creator or c2
        if y2 and ("неизвестна" in year.lower() or not year):
            year = y2
        genre = genre or g2
        ext_link = ext_link or l2
        spotify_url = sp_u or spotify_url
        dur_mins = api_dur or llm_dur or int(row.get("duration_minutes") or 0)

    with get_db() as con:
        con.execute("""UPDATE culture_queue
                       SET title=?, orig_title=?, creator=?, year=?, genre=?,
                           imdb_id=?, imdb_rating=?, kp_id=?, kp_rating=?, ext_link=?,
                           spotify_url=?, digital_release=?, summary_ru=?, duration_minutes=?, enriched=1, clarify_requested=0, updated_at=?
                       WHERE id=?""",
                    (title, orig_title, creator, year, genre,
                     imdb_id, imdb_rating, kp_id, kp_rating, ext_link,
                     spotify_url, digital_release, summary_ru, dur_mins, today_str, cid))
        con.commit()
    merge_or_dedup_culture_item(cid)
    _invalidate_state_cache()
    _CULTURE_FAIL_UNTIL.pop(cid, None)
    return True


def import_from_digest_if_needed():
    today = dt.date.today().isoformat()
    cutoff = int(time.time()) - 3 * 86400
    with get_db() as con:
        try:
            rows = con.execute("""
                SELECT uid, section, title, body, link FROM pool
                WHERE section IN ('cinema', 'music') AND fetched_ts >= ?
                ORDER BY pub_ts DESC LIMIT 20
            """, (cutoff,)).fetchall()
        except sqlite3.OperationalError:
            return 0
        if not rows:
            return 0
        last_check = con.execute("SELECT v FROM state WHERE k='culture_digest_sync_date'").fetchone()
        if last_check and last_check["v"] == today:
            return 0
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('culture_digest_sync_date', ?)", (today,))
        con.commit()

    listing = "\n\n".join(f"[{i}] ({r['section']}) {r['title']}\n{r['body']}\nLink: {r['link']}" for i, r in enumerate(rows))
    sys_p = (
        "Из списка свежих новостей о кино и музыке выдели до 5 КОНКРЕТНЫХ фильмов/сериалов или музыкальных альбомов, "
        "которые стоит предложить пользователю к просмотру/прослушиванию. "
        "СТРОГО пропускай общие новости индустрии, сборы, интервью без релиза, топы/подборки, скандалы и слухи! "
        "В title пиши ТОЛЬКО чистое название произведения (без слов «Рецензия:», «Трейлер», имени канала). "
        'Ответь строго JSON-массивом (может быть []): [{"media_type": "movie|music", "title": "чистое название", "orig_title": "ориг. название", '
        '"creator": "режиссёр или артист", "year": "", '
        '"summary_ru": "подробно о чём релиз (2 абзаца)", "ext_link": "ссылка из новости"}]'
    )
    added = 0
    try:
        items = parse_json_obj(call_llm(sys_p, listing), [])
        if isinstance(items, list):
            with get_db() as con:
                existing = {norm_str(r["title"]) for r in con.execute("SELECT title FROM culture_queue")}
                for it in items:
                    t = (it.get("title") or "").strip()
                    nt = norm_str(t)
                    if not t or nt in existing:
                        continue
                    cid = f"dig:{nt[:32]}"
                    con.execute("""INSERT OR IGNORE INTO culture_queue
                        (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
                         ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
                         user_rating, user_note, enriched, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, '', '', '', '', '', ?, '', '', ?, 'suggested', '', 'Из утреннего дайджеста', 0, '', 0, ?, ?)""",
                        (cid, it.get("media_type", "movie"), t, it.get("orig_title", ""), it.get("creator", ""),
                         str(it.get("year", "")), it.get("ext_link", ""), it.get("summary_ru", ""), today, today))
                    existing.add(nt)
                    added += 1
                con.commit()
    except Exception as e:
        print(f"[Digest culture import warning] {e}")
    return added


_RU_MONTHS = {
    "январ": 1, "феврал": 2, "март": 3, "апрел": 4, "ма": 5, "июн": 6,
    "июл": 7, "август": 8, "сентябр": 9, "октябр": 10, "ноябр": 11, "декабр": 12,
}


def _short_creator_pair(creator: str):
    raw = (creator or "").strip()
    if not raw or raw.lower() in {"неизвестно", "неизвестен", "unknown"}:
        return "", ""
    parts = [re.sub(r"\(.*?\)", "", p).split(";")[0].split(",")[0].strip() for p in raw.split("/")]
    en_cr, ru_cr = "", ""
    for pt in parts:
        wds = pt.split()
        if not wds or len(wds) > 4:
            continue
        if re.search(r"[A-Za-z]", pt) and not re.search(r"[А-Яа-яЁё]", pt) and not en_cr:
            en_cr = pt[:32]
        elif re.search(r"[А-Яа-яЁё]", pt) and not ru_cr:
            ru_cr = pt[:32]
    return en_cr, ru_cr


def _vod_date_passed_or_ready(vod_str: str, today_d: dt.date) -> bool:
    low = (vod_str or "").strip().lower()
    if not low or "неизвестн" in low:
        return False
    if "уже доступно" in low or "доступно (" in low:
        return True
    m_iso = re.search(r"\b(20\d{2})-(\d{2})-(\d{2})\b", low)
    if m_iso:
        try:
            return dt.date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))) <= today_d
        except ValueError:
            pass
    m_ru = re.search(r"\b(\d{1,2})\s+([а-яё]+)\s+(20\d{2})\b", low)
    if m_ru:
        day_n, mon_w, yr_n = int(m_ru.group(1)), m_ru.group(2), int(m_ru.group(3))
        for pref, mon_n in _RU_MONTHS.items():
            if mon_w.startswith(pref):
                try:
                    return dt.date(yr_n, mon_n, day_n) <= today_d
                except ValueError:
                    break
    return False


def _collect_waiting_radar_facts(row, today_str):
    mtype = row["media_type"] or "movie"
    title = (row["title"] or "").strip()
    orig_title = (row["orig_title"] or "").strip()
    creator = (row["creator"] or "").strip()
    clean_q = re.sub(r"^Новый релиз:\s*", "", title, flags=re.I).strip()
    en_cr, ru_cr = _short_creator_pair(creator)
    is_artist_watch = (mtype == "music" and (title.lower().startswith("новый релиз:") or norm_str(title) == norm_str(creator)))
    yr_now = dt.date.today().year

    if mtype == "movie":
        q_en_title = orig_title if (orig_title and re.search(r"[A-Za-z]", orig_title)) else clean_q
        s1 = searx_snippets(f'"{q_en_title}" {en_cr} digital release streaming VOD'.strip(), limit=5)
        s2 = searx_snippets(f'"{clean_q}" {ru_cr} цифровой релиз дата выхода в сети'.strip(), limit=5)
        itunes_info = ""
        try:
            it_u = "https://itunes.apple.com/search?" + urllib.parse.urlencode({"term": q_en_title, "entity": "movie", "limit": 4})
            for mv in smart_http_get(it_u, timeout=12).json().get("results", []):
                m_name = mv.get("trackName") or ""
                rel_d = (mv.get("releaseDate") or "")[:10]
                if norm_str(q_en_title) and norm_str(q_en_title) in norm_str(m_name):
                    itunes_info += f"- iTunes Store Movie: {m_name} (releaseDate: {rel_d})\n"
        except Exception:
            pass
        facts = "\n".join(x for x in (s1, s2, itunes_info) if x.strip()).strip()
    else:
        art_q = en_cr or ru_cr or clean_q
        if is_artist_watch:
            s1 = searx_snippets(f'"{art_q}" new album release {yr_now}', limit=5)
        else:
            s1 = searx_snippets(f'"{art_q}" "{clean_q}" album release date', limit=5)
        s2 = searx_snippets(f'"{ru_cr or clean_q}" новый альбом релиз {yr_now}', limit=4) if re.search(r"[А-Яа-яЁё]", f"{title} {creator}") else ""
        itunes_info = ""
        try:
            it_u = "https://itunes.apple.com/search?" + urllib.parse.urlencode({"term": f"{art_q} {'' if is_artist_watch else clean_q}".strip(), "entity": "album", "limit": 6})
            for alb in smart_http_get(it_u, timeout=12).json().get("results", []):
                a_name = alb.get("artistName") or ""
                c_name = alb.get("collectionName") or ""
                rel_d = (alb.get("releaseDate") or "")[:10]
                tc = int(alb.get("trackCount") or 0)
                it_link = alb.get("collectionViewUrl") or ""
                itunes_info += f"- iTunes Album: {a_name} — {c_name} ({tc} tracks, releaseDate: {rel_d}, url: {it_link})\n"
        except Exception:
            pass
        facts = "\n".join(x for x in (s1, s2, itunes_info) if x.strip()).strip()

    return is_artist_watch, facts


def run_waiting_projects_radar(max_items=50, only_elite=False):
    """
    ЭТАП 1 (Дешёвый скрининг через tier='cheap', начиная с Gemini-3.5-Flash-Lite):
    Быстро проверяет карточки из «Жду выхода» через SearXNG и iTunes.
    - Если изменений нет -> отмечает last_checked_date и no_change (сильные модели не тратятся!).
    - Если обнаружено подозрение на выход в сети или важную новую инфу -> ставит radar_verify_pending=1
      в очередь на подтверждение/уточнение сильной моделью (verify_waiting_radar_candidates).
    """
    today_str = dt.date.today().isoformat()
    with get_db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS waiting_radar_log (
            id TEXT, check_date TEXT, event_type TEXT, title TEXT, creator TEXT, report_md TEXT,
            PRIMARY KEY (id, check_date)
        )""")
        con.commit()
        rows = [dict(r) for r in con.execute(
            """SELECT * FROM culture_queue
               WHERE status='waiting'
                 AND COALESCE(last_checked_date, '') != ?
                 AND COALESCE(radar_verify_pending, 0) = 0
               ORDER BY updated_at ASC LIMIT ?""",
            (today_str, max_items),
        ).fetchall()]

    if not rows:
        return 0

    checked_count = 0
    flagged_count = 0
    for row in rows:
        cid = row["id"]
        mtype = row["media_type"] or "movie"
        title = (row["title"] or "").strip()
        orig_title = (row["orig_title"] or "").strip()
        creator = (row["creator"] or "").strip()
        old_year = (row["year"] or "").strip()
        old_vod = (row.get("digital_release") or "").strip()
        added_dt = (row["created_at"] or today_str)[:10]

        vod_due = (mtype == "movie" and _vod_date_passed_or_ready(old_vod, dt.date.today()))
        if vod_due:
            with get_db() as con:
                con.execute(
                    "UPDATE culture_queue SET radar_verify_pending=1, radar_hint=?, last_checked_date=? WHERE id=?",
                    ("Плановая дата цифрового релиза уже прошла или указано «уже доступно» — нужен строгий фактчек выхода в сети", today_str, cid),
                )
                con.commit()
            flagged_count += 1
            checked_count += 1
            continue

        is_artist_watch, facts = _collect_waiting_radar_facts(row, today_str)
        if not facts:
            with get_db() as con:
                con.execute("UPDATE culture_queue SET last_checked_date=? WHERE id=?", (today_str, cid))
                con.execute(
                    "INSERT OR REPLACE INTO waiting_radar_log VALUES (?, ?, 'no_change', ?, ?, ?)",
                    (cid, today_str, title, creator, f"{old_year}{'; ' + old_vod if old_vod else ''}"),
                )
                con.commit()
            checked_count += 1
            continue

        sys_p = (
            f"Сегодняшняя дата: {today_str}. Ты быстрый первичный фильтр радара релизов («Жду выхода»).\n"
            "Твоя единственная задача — решить, есть ли в результатах поиска ПОДОЗРЕНИЕ на:\n"
            "1) suspect_release (true/false): произведение могло уже выйти В СЕТИ (цифровой релиз/VOD для фильма или выход альбома на стримингах; "
            f"если is_artist_watch=True — только НОВЫЙ альбом после {added_dt}, не старые альбомы!).\n"
            "2) suspect_new_info (true/false): появилась новая конкретная дата выхода/трейлер/название альбома, которой не было в старых полях.\n"
            "Если в выдаче только старая информация или ничего нового — ставь оба флага false.\n"
            "Если сомневаешься между false и true — ставь true, дальше проверит умная модель.\n"
            'Ответь СТРОГО JSON: {"suspect_release": false, "suspect_new_info": false, "hint_ru": "коротко что именно нашлось (1 фраза)"}'
        )
        user_p = (
            f"Тип: {mtype} (is_artist_watch={is_artist_watch})\n"
            f"Название: {title} / {orig_title} | Автор: {creator}\n"
            f"Текущий статус: {old_year}; {old_vod}\n\n"
            f"Поиск ({today_str}):\n{facts[:3500]}"
        )
        try:
            llm_router.EXHAUSTED_MODELS.clear()
            llm_router.EXHAUSTED_MODEL_IDS.clear()
            raw_ans = llm_router.call_llm_sequential(
                sys_p, user_p, tier="cheap",
                task_name=f"Радар скрининг (Lite): {title[:30]}",
                only_elite=False,
            )
            res = parse_json_obj(raw_ans, {})
        except Exception as e:
            print(f"[Waiting radar cheap screening error] {cid}: {e}")
            break

        sus_rel = bool(res.get("suspect_release", False))
        sus_new = bool(res.get("suspect_new_info", False))
        hint_ru = (res.get("hint_ru") or "").strip()[:300]

        with get_db() as con:
            if sus_rel or sus_new:
                con.execute(
                    "UPDATE culture_queue SET radar_verify_pending=1, radar_hint=?, last_checked_date=? WHERE id=?",
                    (hint_ru, today_str, cid),
                )
                flagged_count += 1
            else:
                con.execute(
                    "UPDATE culture_queue SET radar_verify_pending=0, radar_hint='', last_checked_date=? WHERE id=?",
                    (today_str, cid),
                )
                con.execute(
                    "INSERT OR REPLACE INTO waiting_radar_log VALUES (?, ?, 'no_change', ?, ?, ?)",
                    (cid, today_str, title, creator, f"{old_year}{'; ' + old_vod if old_vod else ''}"),
                )
            con.commit()
        checked_count += 1
        time.sleep(1.2)

    if flagged_count:
        print(f"[Waiting radar Lite] Проверено {checked_count} шт., передано сильной модели на проверку: {flagged_count} шт.", flush=True)
    return checked_count


def verify_waiting_radar_candidates(max_items=15, only_elite=True):
    """
    ЭТАП 2 (Строгий фактчек на сильной модели):
    Проверяет ТОЛЬКО те карточки «Жду выхода», которые этап 1 (Lite) пометил флагом radar_verify_pending=1.
    """
    today_str = dt.date.today().isoformat()
    with get_db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS waiting_radar_log (
            id TEXT, check_date TEXT, event_type TEXT, title TEXT, creator TEXT, report_md TEXT,
            PRIMARY KEY (id, check_date)
        )""")
        con.commit()
        rows = [dict(r) for r in con.execute(
            "SELECT * FROM culture_queue WHERE status='waiting' AND COALESCE(radar_verify_pending, 0) = 1 ORDER BY updated_at ASC LIMIT ?",
            (max_items,),
        ).fetchall()]

    if not rows:
        return 0

    verified_count = 0
    for row in rows:
        cid = row["id"]
        mtype = row["media_type"] or "movie"
        title = (row["title"] or "").strip()
        orig_title = (row["orig_title"] or "").strip()
        creator = (row["creator"] or "").strip()
        old_year = (row["year"] or "").strip()
        old_vod = (row.get("digital_release") or "").strip()
        old_sum = (row["summary_ru"] or "").strip()
        added_dt = (row["created_at"] or today_str)[:10]
        lite_hint = (row.get("radar_hint") or "").strip()

        is_artist_watch, facts = _collect_waiting_radar_facts(row, today_str)

        sys_p = (
            f"Сегодняшняя дата: {today_str}. Ты строгий аналитик-фактчекер радара ожидаемых релизов («Жду выхода») для culture.example.com.\n"
            "Первичный фильтр (Lite) заподозрил выход в сети или новую важную новость по этой карточке. Твоя задача — ПРОВЕРИТЬ это строго по фактам!\n"
            "ПРАВИЛА СТРОГОГО ФАКТЧЕКА:\n"
            "1) available_online_now (true/false) — вышел ли проект В СЕТИ (онлайн):\n"
            "   - Для ФИЛЬМА/СЕРИАЛА (movie): ставь true ТОЛЬКО если есть чёткое подтверждение, что фильм УЖЕ вышел В СЕТИ / ЦИФРЕ (VOD, цифровой релиз, онлайн-стриминг) и дата цифрового релиза <= сегодняшней даты. "
            "Если фильм вышел только в кинотеатрах или на фестивале, а цифровой релиз ещё впереди (или неизвестен) — ставь СТРОГО false!\n"
            "   - Для КОНКРЕТНОГО АЛЬБОМА (music, когда карточка — конкретный альбом): ставь true, если подтверждено, что этот альбом уже вышел и доступен на стримингах (дата релиза <= сегодня).\n"
            f"   - Для ОЖИДАНИЯ НОВОГО РЕЛИЗА АРТИСТА (is_artist_watch={is_artist_watch}): ставь true ТОЛЬКО если у этого артиста реально вышел новый альбом после {added_dt} (или в последние 30 дней). Старые альбомы прошлых лет НЕ считаются!\n"
            "2) has_new_info (true/false): появилась ли в поиске НОВАЯ проверенная информация, которой ещё не было в старых полях карточки (объявлена/изменилась дата, вышел трейлер, название альбома). Если первичный фильтр ошибся и нового нет — ставь false!\n"
            "3) whats_new_ru: если available_online_now=true или has_new_info=true — 1–2 конкретных предложения по-русски для вечернего дайджеста. Иначе пустая строка.\n"
            "4) updated_year: актуальный статус даты релиза ('Предполагаемая дата релиза: <дата>' или 'Дата релиза неизвестна' или год выхода).\n"
            "5) updated_digital_release (только для movie): 'В сети: уже доступно' (если available_online_now=true), или 'Релиз в сети (предпол.): <дата>', или 'Релиз в сети: дата неизвестна'.\n"
            "6) updated_summary_ru: обновлённое полное описание проекта (2–3 абзаца), если подтвердились новые факты, либо оставь прежнее.\n"
            "7) new_album_title (только если is_artist_watch=true и вышел новый альбом): название вышедшего нового альбома.\n"
            'Ответь СТРОГО валидным JSON: {"available_online_now": false, "has_new_info": false, "whats_new_ru": "", '
            '"updated_year": "...", "updated_digital_release": "...", "updated_summary_ru": "...", "new_album_title": ""}'
        )
        user_p = (
            f"Тип: {mtype} (is_artist_watch={is_artist_watch})\n"
            f"Название в карточке: {title} / {orig_title}\n"
            f"Автор/Исполнитель: {creator}\n"
            f"Старая дата релиза (year): {old_year}\n"
            f"Старый статус в сети (digital_release): {old_vod}\n"
            f"Подозрение от первичного фильтра (Lite): {lite_hint or '(не указано)'}\n"
            f"Старое описание (summary_ru):\n{old_sum}\n\n"
            f"Свежие результаты из SearXNG и iTunes ({today_str}):\n{facts or 'Новых упоминаний не найдено.'}"
        )

        try:
            llm_router.EXHAUSTED_MODELS.clear()
            llm_router.EXHAUSTED_MODEL_IDS.clear()
            allow_p = not (only_elite and os.environ.get("HUNT_FREE_ELITE_ONLY", "1") == "1")
            raw_ans = llm_router.call_llm_sequential(
                sys_p, user_p,
                tier=("math" if only_elite else "general"),
                task_name=f"Радар подтверждение: {title[:30]}",
                only_elite=only_elite,
                allow_paid=allow_p,
            )
            res = parse_json_obj(raw_ans, {})
        except llm_router.EliteBusyError:
            break
        except Exception as e:
            print(f"[Waiting radar verify error] {cid}: {e}")
            break

        avail_now = bool(res.get("available_online_now", False))
        has_new = bool(res.get("has_new_info", False))
        whats_new = (res.get("whats_new_ru") or "").strip()
        new_year = (res.get("updated_year") or old_year).strip()
        new_vod = (res.get("updated_digital_release") or old_vod).strip() if mtype == "movie" else ""
        new_sum = (res.get("updated_summary_ru") or old_sum).strip()
        new_alb = (res.get("new_album_title") or "").strip()
        if mtype == "movie" and not avail_now and "уже доступно" in new_vod.lower():
            if "уже доступно" in old_vod.lower() and not has_new:
                new_vod = "Релиз в сети: дата неизвестна"
            else:
                avail_now = True

        with get_db() as con:
            if avail_now:
                final_title = new_alb if (is_artist_watch and new_alb) else title
                final_orig = new_alb if (is_artist_watch and new_alb) else orig_title
                sp_url = row.get("spotify_url") or ""
                if mtype == "music":
                    sp_url = resolve_spotify_album_url(creator or final_orig, final_title, row.get("ext_link") or "")
                else:
                    new_vod = "В сети: уже доступно"
                rel_badge = f"Вышел в сети ({today_str})!"
                con.execute("""UPDATE culture_queue
                               SET title=?, orig_title=?, year=?, digital_release=?, spotify_url=?,
                                   summary_ru=?, status='queued', release_status=?, updated_at=?,
                                   last_checked_date=?, radar_verify_pending=0, radar_hint=''
                               WHERE id=?""",
                            (final_title, final_orig, new_year, new_vod, sp_url, new_sum, rel_badge, today_str, today_str, cid))
                rep_line = whats_new or "Подтверждён выход в сети! Карточка автоматически перемещена из «Жду выхода» во вкладку **«В очереди»**."
                con.execute("INSERT OR REPLACE INTO waiting_radar_log VALUES (?, ?, 'released_online', ?, ?, ?)",
                            (cid, today_str, final_title, creator, rep_line))
            elif has_new and whats_new:
                con.execute("""UPDATE culture_queue
                               SET year=?, digital_release=?, summary_ru=?, updated_at=?,
                                   last_checked_date=?, radar_verify_pending=0, radar_hint=''
                               WHERE id=?""",
                            (new_year, new_vod, new_sum, today_str, today_str, cid))
                con.execute("INSERT OR REPLACE INTO waiting_radar_log VALUES (?, ?, 'new_info', ?, ?, ?)",
                            (cid, today_str, title, creator, f"{whats_new} *(Статус: {new_year}{'; ' + new_vod if new_vod else ''})*"))
            else:
                fix_vod = new_vod if (mtype == "movie" and new_vod and new_vod != old_vod) else old_vod
                con.execute(
                    "UPDATE culture_queue SET digital_release=?, last_checked_date=?, radar_verify_pending=0, radar_hint='' WHERE id=?",
                    (fix_vod, today_str, cid),
                )
                con.execute("INSERT OR REPLACE INTO waiting_radar_log VALUES (?, ?, 'no_change', ?, ?, ?)",
                            (cid, today_str, title, creator, f"{old_year}{'; ' + old_vod if old_vod else ''}"))
            con.commit()
        _invalidate_state_cache()
        verified_count += 1
        time.sleep(2)

    return verified_count


def build_waiting_radar_digest_section():
    """Формирует раздел «⏳ Радар ожидаемых релизов («Жду выхода»)» из готового ночного отчёта (04:00) без задержки дайджеста."""
    today_str = dt.date.today().isoformat()

    with get_db() as con:
        logs = [dict(r) for r in con.execute(
            "SELECT * FROM waiting_radar_log WHERE check_date=? ORDER BY CASE event_type WHEN 'released_online' THEN 1 WHEN 'new_info' THEN 2 ELSE 3 END",
            (today_str,)
        ).fetchall()]
        waiting_now = [dict(r) for r in con.execute(
            "SELECT title, creator, year, digital_release FROM culture_queue WHERE status='waiting' ORDER BY updated_at DESC"
        ).fetchall()]

    lines = ["## ⏳ Радар ожидаемых релизов («Жду выхода»)", ""]
    if not logs and not waiting_now:
        lines.append("_Список «Жду выхода» на culture.example.com пока пуст._\n")
        return lines

    released = [r for r in logs if r["event_type"] == "released_online"]
    updated = [r for r in logs if r["event_type"] == "new_info"]
    unchanged = [r for r in logs if r["event_type"] == "no_change"]

    if released:
        lines.append("### 🎉 Вышли в сети и автоматически перенесены в «В очереди»:")
        for r in released:
            cr = f" ({r['creator']})" if r["creator"] else ""
            lines.append(f"- **«{r['title']}»**{cr} — {r['report_md']}")
        lines.append("")

    if updated:
        lines.append("### 🆕 Новая информация по ожидаемым проектам:")
        for r in updated:
            cr = f" ({r['creator']})" if r["creator"] else ""
            lines.append(f"- **«{r['title']}»**{cr} — {r['report_md']}")
        lines.append("")

    if not released and not updated:
        lines.append("- **Новых анонсов или выходов в сети за сегодня не зафиксировано** (проверены все проекты из списка ожидания).")

    if unchanged:
        unch_names = [f"«{r['title']}» ({r['report_md']})" for r in unchanged]
        lines.append(f"- *Без изменений статуса [{len(unchanged)} шт.]:* " + "; ".join(unch_names))

    lines.append("")
    return lines

def check_all_waiting_releases_daily():
    today = dt.date.today().isoformat()
    with get_db() as con:
        last_r = con.execute("SELECT v FROM state WHERE k='culture_waiting_radar_date'").fetchone()
        if last_r and last_r["v"] == today:
            return
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('culture_waiting_radar_date', ?)", (today,))
        con.commit()
        waiting_rows = [dict(r) for r in con.execute("SELECT * FROM culture_queue WHERE status='waiting' AND enriched=1").fetchall()]

    for r in waiting_rows:
        check_single_waiting_release(r)
        time.sleep(3)

def parse_query_and_recommender(raw_query, default_badge):
    """
    Разбирает строку вида: 'фильм Охота (подкаст Крупным планом)'
    Если в конце в скобках указан НЕ 4-значный год, а источник/человек — записывает его в плашку!
    """
    q = raw_query.strip()
    badge = default_badge
    m_src = re.search(r"\(([^()]+)\)\s*$", q)
    if m_src:
        inside = m_src.group(1).strip()
        if not re.fullmatch(r"(19|20)\d{2}", inside):
            badge = f"Совет: {inside}"
            q = q[:m_src.start()].strip()

    mtype = "movie"
    if re.match(r"^(альбом|музыка|песня|трек|группа|исполнитель|music|album)\b", q, re.I):
        mtype = "music"
        q = re.sub(r"^(альбом|музыка|песня|трек|группа|исполнитель|music|album)\s+", "", q, flags=re.I).strip()
    elif re.match(r"^(фильм|сериал|кино|movie|film)\b", q, re.I):
        mtype = "movie"
        q = re.sub(r"^(фильм|сериал|кино|movie|film)\s+", "", q, flags=re.I).strip()

    return q, mtype, badge

def add_item_quick(raw_query, target_status, default_badge):
    q, mtype, badge = parse_query_and_recommender(raw_query, default_badge)
    today = dt.date.today().isoformat()
    cid = f"item:{norm_str(q)[:30]}_{int(time.time())}"
    with get_db() as con:
        con.execute("""INSERT OR REPLACE INTO culture_queue
            (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
             ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
             user_rating, user_note, enriched, created_at, updated_at)
            VALUES (?, ?, ?, '', '', '', '', '', '', '', '', '', '', '', '', ?, '', ?, 0, '', 0, ?, ?)""",
            (cid, mtype, q, target_status, badge, today, today))
        con.commit()
    return q, mtype, badge

def matrix_command_listener():
    hs = os.environ.get("MATRIX_HS", "").rstrip("/")
    token = os.environ.get("MATRIX_TOKEN", "")
    room = os.environ.get("MATRIX_ROOM", "").strip("'\"")
    if not (hs and token and room):
        return

    since_token = None
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='matrix_sync_token'").fetchone()
        if row:
            since_token = row["v"]

    while True:
        try:
            params = {"timeout": "25000"}
            if since_token:
                params["since"] = since_token
            with httpx.Client(timeout=35, trust_env=False) as client:
                r = client.get(f"{hs}/_matrix/client/v3/sync", params=params, headers={"Authorization": f"Bearer {token}"})
                r.raise_for_status()
                data = r.json()

            next_batch = data.get("next_batch")
            if since_token and next_batch:
                joined = data.get("rooms", {}).get("join", {})
                room_data = joined.get(room, {})
                events = room_data.get("timeline", {}).get("events", [])
                for ev in events:
                    if ev.get("type") != "m.room.message":
                        continue
                    sender = ev.get("sender", "")
                    if "digestbot" in sender:
                        continue
                    body = (ev.get("content", {}).get("body") or "").strip()
                    m_wait = re.match(r"^!(?:ждать|wait)\s+(.+)$", body, re.I)
                    m_queue = re.match(r"^!(?:очередь|queue)\s+(.+)$", body, re.I)
                    if m_wait:
                        title, mt, bdg = add_item_quick(m_wait.group(1), "waiting", "Из Matrix")
                        extra_msg = " (предыдущие альбомы исполнителя будут автоматически добавлены в «В очереди»!)" if mt == "music" else ""
                        matrix_reply(f"Добавлено в «Жду выхода» на culture.example.com: {title} [{'Кино' if mt=='movie' else 'Музыка'} | {bdg}]{extra_msg}")
                    elif m_queue:
                        title, mt, bdg = add_item_quick(m_queue.group(1), "queued", "Из Matrix")
                        matrix_reply(f"Добавлено в «В очереди» на culture.example.com: {title} [{'Кино' if mt=='movie' else 'Музыка'} | {bdg}]")

            if next_batch:
                since_token = next_batch
                with get_db() as con:
                    con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('matrix_sync_token', ?)", (since_token,))
                    con.commit()
        except Exception:
            time.sleep(10)

def _llm_lock_is_busy():
    import fcntl
    lp = pathlib.Path("/tmp/server_b_llm.lock")
    if not lp.exists():
        return False
    try:
        with open(lp, "r") as lf:
            try:
                fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(lf, fcntl.LOCK_UN)
                return False
            except BlockingIOError:
                return True
    except Exception:
        return False

def fill_culture_duration_only(row: dict):
    """Быстро находит точную длительность фильма/серии или альбома (IMDb/Wikidata/iTunes -> SearXNG+LLM)."""
    cid = row["id"]
    mtype = row.get("media_type") or "movie"
    title = (row.get("title") or "").strip()
    orig_title = (row.get("orig_title") or "").strip()
    creator = (row.get("creator") or "").strip()
    year = (row.get("year") or "").strip()
    dur = 0

    if mtype == "movie":
        _, _, _, _, dur = fetch_movie_ratings(title, orig_title, year, is_waiting=False, known_imdb_id=(row.get("imdb_id") or ""))
    else:
        _, _, _, _, _, dur = fetch_music_metadata_existing(orig_title or title, creator)

    if not dur and not _llm_lock_is_busy():
        q = f'"{orig_title or title}" {creator} {"album length runtime minutes" if mtype=="music" else "movie runtime minutes длительность"}'
        sn = searx_snippets(q, limit=4)
        sys_p = (
            f"Определи реальную длительность в минутах для {'музыкального альбома (сумма всех треков)' if mtype=='music' else 'фильма (или 1 серии, если это сериал)'}. "
            'Ответь СТРОГО валидным JSON (целое число минут, или 0 если точно неизвестно): {"duration_minutes": 115}'
        )
        try:
            ans = call_llm(sys_p, f"Название: {title} / {orig_title}\nАвтор: {creator}\nГод: {year}\nПоиск:\n{sn}", task_name=f"Длительность: {title[:30]}")
            res = parse_json_obj(ans, {})
            d_v = int(res.get("duration_minutes") or 0)
            if 10 <= d_v <= 480:
                dur = d_v
        except Exception:
            pass

    if not dur:
        dur = 120 if mtype == "movie" else 45

    with get_db() as con:
        con.execute("UPDATE culture_queue SET duration_minutes=? WHERE id=?", (dur, cid))
        con.commit()
    _invalidate_state_cache()
    return dur


def background_worker():
    while True:
        try:
            if _llm_lock_is_busy():
                time.sleep(10)
                continue
            with get_db() as con:
                rows = con.execute("""
                    SELECT * FROM culture_queue
                    WHERE (enriched = 0 OR COALESCE(clarify_requested, 0) = 1) AND status != 'rejected'
                    ORDER BY COALESCE(clarify_requested, 0) DESC, updated_at DESC LIMIT 3
                """).fetchall()
            for r in rows:
                if _llm_lock_is_busy():
                    break
                rd = dict(r)
                if _CULTURE_FAIL_UNTIL.get(rd["id"], 0) > time.time():
                    continue
                if rd.get("clarify_requested"):
                    if not clarify_culture_item(rd["id"]):
                        _CULTURE_FAIL_UNTIL[rd["id"]] = time.time() + 900
                else:
                    enrich_culture_item(rd)
                time.sleep(4)

            with get_db() as con:
                drows = con.execute("""
                    SELECT * FROM culture_queue
                    WHERE status = 'queued' AND enriched = 1 AND COALESCE(duration_minutes, 0) = 0
                    ORDER BY updated_at DESC LIMIT 3
                """).fetchall()
            for dr in drows:
                fill_culture_duration_only(dict(dr))
                time.sleep(1.5)
            check_all_waiting_releases_daily()
        except Exception as e:
            print(f"[Culture worker error] {e}")
        time.sleep(10)

app = FastAPI(title="Culture Tracker: Movies & Music")
import portal_auth
app.add_middleware(portal_auth.PortalAuthMiddleware, site_title="Кино и Музыка")

@app.get("/api/ui_fonts")
def api_get_ui_fonts():
    return ui_fonts.get_payload()


@app.get("/api/state")
def api_state(req: Request, include_rejected: int = Query(0)):
    ckey = bool(include_rejected)
    now = time.time()
    with _STATE_CACHE_LOCK:
        hit = _STATE_CACHE.get(ckey)
        if hit and (now - hit[0]) < 5.0:
            return _negotiate_bytes(req, hit[1], hit[2], hit[3], "application/json")
    with get_db() as con:
        if ckey:
            items = [dict(r) for r in con.execute("SELECT * FROM culture_queue ORDER BY user_rating DESC, updated_at DESC")]
        else:
            items = [dict(r) for r in con.execute("SELECT * FROM culture_queue WHERE status != 'rejected' ORDER BY user_rating DESC, updated_at DESC")]
        counts = {"all": {}, "movie": {}, "music": {}}
        for r in con.execute("SELECT status, media_type, count(*) AS cnt FROM culture_queue GROUP BY status, media_type"):
            st, mt, c = r["status"], (r["media_type"] or "movie"), int(r["cnt"])
            counts["all"][st] = counts["all"].get(st, 0) + c
            if mt in counts:
                counts[mt][st] = counts[mt].get(st, 0) + c
    raw_b = json.dumps({"items": items, "counts": counts, "has_rejected": ckey}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz_b = _gz_mod.compress(raw_b, compresslevel=6)
    etag = _make_etag(raw_b)
    with _STATE_CACHE_LOCK:
        _STATE_CACHE[ckey] = (time.time(), raw_b, gz_b, etag)
    return _negotiate_bytes(req, raw_b, gz_b, etag, "application/json")

@app.post("/api/item/add")
def api_add_item(
    media_type: str = Form("movie"),
    title: str = Form(...),
    creator: str = Form(""),
    recommender: str = Form(""),
    target_status: str = Form("waiting")
):
    raw_t = title.strip()
    if not raw_t:
        raise HTTPException(400, "Введите название")
    default_b = f"Совет: {recommender.strip()}" if recommender.strip() else "Добавлено вручную"
    clean_t, _, badge = parse_query_and_recommender(raw_t, default_b)
    today = dt.date.today().isoformat()
    cid = f"manual:{norm_str(clean_t)[:30]}_{int(time.time())}"
    with get_db() as con:
        con.execute("""INSERT OR REPLACE INTO culture_queue
            (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
             ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
             user_rating, user_note, enriched, created_at, updated_at)
            VALUES (?, ?, ?, '', ?, '', '', '', '', '', '', '', '', '', '', ?, '', ?, 0, '', 0, ?, ?)""",
            (cid, media_type, clean_t, creator.strip(), target_status, badge, today, today))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}

@app.post("/api/item/status")
def api_update_status(id: str = Form(...), status: str = Form(...)):
    if status not in {"suggested", "waiting", "queued", "done", "rejected"}:
        raise HTTPException(400, "Invalid status")
    today = dt.date.today().isoformat()
    with get_db() as con:
        con.execute("UPDATE culture_queue SET status=?, updated_at=? WHERE id=?", (status, today, id))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}


@app.post("/api/items/clear_suggested")
def api_clear_suggested(media_type: str = Form("all")):
    mt = (media_type or "all").strip().lower()
    if mt not in {"all", "movie", "music"}:
        raise HTTPException(400, "Invalid media_type")
    today = dt.date.today().isoformat()
    with get_db() as con:
        if mt == "all":
            cur = con.execute(
                "UPDATE culture_queue SET status='rejected', updated_at=? WHERE status='suggested'",
                (today,),
            )
        else:
            cur = con.execute(
                "UPDATE culture_queue SET status='rejected', updated_at=? WHERE status='suggested' AND (CASE WHEN COALESCE(media_type, '') = '' THEN 'movie' ELSE media_type END) = ?",
                (today, mt),
            )
        cleared = cur.rowcount
        con.commit()
    _invalidate_state_cache()
    return {"ok": True, "cleared": cleared}

@app.post("/api/item/rate")
def api_rate_item(id: str = Form(...), rating: int = Form(...), note: str = Form("")):
    today = dt.date.today().isoformat()
    with get_db() as con:
        row = con.execute("SELECT status, user_note FROM culture_queue WHERE id=?", (id,)).fetchone()
        if not row:
            raise HTTPException(404, "Not found")
        new_note = note.strip() if note.strip() else (row["user_note"] or "")
        con.execute("UPDATE culture_queue SET user_rating=?, user_note=?, status='done', updated_at=? WHERE id=?",
                    (rating, new_note, today, id))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}

@app.post("/api/recommend")
def api_recommend_by_taste():
    today = dt.date.today().isoformat()
    with get_db() as con:
        liked = con.execute("SELECT media_type, title, creator, user_rating, user_note FROM culture_queue WHERE status='done' AND user_rating >= 7 ORDER BY user_rating DESC LIMIT 20").fetchall()
        waiting = con.execute("SELECT media_type, title, creator FROM culture_queue WHERE status IN ('waiting','queued') LIMIT 15").fetchall()
        existing = {norm_str(r["title"]) for r in con.execute("SELECT title FROM culture_queue")}
        existing |= {r[0] for r in con.execute("SELECT norm_title FROM culture_rejected_tombstones")}

    taste_lines = [f"- [{r['media_type']}] {r['title']} ({r['creator']}) — оценка {r['user_rating']}/10 {r['user_note']}" for r in liked]
    wait_lines = [f"- [{r['media_type']}] {r['title']} ({r['creator']})" for r in waiting]
    context_str = "Высоко оценённые пользователем:\n" + ("\n".join(taste_lines) if taste_lines else "пока нет оценок (ориентируйся на умное авторское кино, hard sci-fi и экспериментальную/инди музыку)") + "\n\nУже в очереди:\n" + "\n".join(wait_lines)

    sys_p = (
        "Ты персональный куратор кино и музыки. Проанализируй вкусы пользователя и предложи 4 новых произведения "
        "(2 фильма/сериала и 2 музыкальных альбома), которых ещё нет в его списке. "
        "Для каждого напиши подробное, глубокое описание на русском (2–3 абзаца: сюжет/звучание, почему идеально подходит под вкус пользователя). "
        'Ответь строго JSON-массивом: [{"media_type": "movie|music", "title": "название на русском (для кино) или оригинал", '
        '"orig_title": "ориг. название", "creator": "режиссёр или артист", "year": "год", "genre": "жанр", "summary_ru": "подробное описание"}]'
    )
    items = parse_json_obj(call_llm(sys_p, context_str), [])
    added = 0
    if isinstance(items, list):
        with get_db() as con:
            for it in items:
                t = (it.get("title") or "").strip()
                nt = norm_str(t)
                if not t or nt in existing:
                    continue
                cid = f"rec:{nt[:30]}_{int(time.time())}"
                con.execute("""INSERT OR IGNORE INTO culture_queue
                    (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
                     ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
                     user_rating, user_note, enriched, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, '', '', '', '', '', '', '', ?, 'suggested', '', 'Подобрано ИИ по вашим оценкам', 0, '', 0, ?, ?)""",
                    (cid, it.get("media_type", "movie"), t, it.get("orig_title", ""), it.get("creator", ""),
                     str(it.get("year", "")), it.get("genre", ""), it.get("summary_ru", ""), today, today))
                existing.add(nt)
                added += 1
            con.commit()
    _invalidate_state_cache()
    return {"ok": True, "added": added}

HTML_PAGE = r"""<!DOCTYPE html>
<html lang="ru" data-theme="gruvbox">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link id="dyn-fav" rel="icon" type="image/svg+xml" href="/favicon.svg?v=3">
<link rel="icon" type="image/png" sizes="192x192" href="/icon-192.png?v=3">
<link rel="shortcut icon" href="/favicon.ico?v=3">
<link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png?v=3">
<title>Кино и Музыка — Очередь и Оценки</title>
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
  body { margin: 0; font-family: var(--app-font); background: var(--bg); color: var(--text); line-height: 1.58; }
  button, input, select { font-family: inherit; }
  header { background: var(--panel); border-bottom: 1px solid var(--border); padding: 12px 20px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; }
  h1 { margin: 0; font-size: 1.15rem; font-weight: 650; display: flex; align-items: center; gap: 10px; }
  .head-controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .nav-bar { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 10px; padding: 12px 20px; background: var(--bg); border-bottom: 1px solid var(--border); position: sticky; top: 0; z-index: 10; }
  .tabs, .filters { display: flex; flex-wrap: wrap; gap: 7px; }
  .tab { background: var(--panel); color: var(--text); border: 1px solid var(--border); padding: 7px 13px; border-radius: 6px; cursor: pointer; font-weight: 500; font-size: 0.88rem; display: inline-flex; align-items: center; gap: 6px; }
  .tab.active { background: var(--accent); color: var(--on-accent); border-color: var(--accent); font-weight: 650; }
  .cnt { background: var(--dim-bg); padding: 1px 7px; border-radius: 99px; font-size: 0.76rem; }
  main { max-width: 1100px; margin: 0 auto; padding: 18px; }
  .card { content-visibility: auto; contain-intrinsic-size: 0 90px; background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 15px 18px; margin-bottom: 12px; transition: border-color 0.12s; }
  .card:hover { border-color: var(--accent); }
  .card-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 14px; cursor: pointer; user-select: none; }
  .title { font-size: 1.06rem; font-weight: 650; color: var(--text); margin: 0 0 6px 0; display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
  .orig-sub { font-weight: 400; font-size: 0.9rem; color: var(--sub); }
  .meta { font-size: 0.84rem; color: var(--sub); display: flex; flex-wrap: wrap; gap: 9px; align-items: center; }
  .meta-item { display: inline-flex; align-items: center; gap: 5px; }
  .badge { padding: 2px 8px; border-radius: 4px; font-size: 0.76rem; font-weight: 600; display: inline-flex; align-items: center; gap: 5px; border: 1px solid var(--border); background: var(--panel); color: var(--muted); }
  .badge-imdb { border-color: var(--amber); color: var(--amber); background: color-mix(in srgb, var(--amber) 12%, transparent); }
  .badge-kp { border-color: var(--accent); color: var(--accent); background: color-mix(in srgb, var(--accent) 12%, transparent); }
  .badge-vod { border-color: var(--purple); color: var(--purple); background: color-mix(in srgb, var(--purple) 12%, transparent); }
  .badge-src { border-color: var(--green); color: var(--green); background: color-mix(in srgb, var(--green) 12%, transparent); }
  .badge-user { border-color: var(--green); color: var(--green); background: color-mix(in srgb, var(--green) 18%, transparent); font-size: 0.82rem; }
  .badge-released { border-color: var(--green); color: var(--on-accent); background: var(--green); font-weight: 700; }
  .details { display: none; margin-top: 14px; padding-top: 14px; border-top: 1px solid var(--border); }
  .card.open .details { display: block; }
  .summary-box { background: var(--dim-bg); padding: 14px 16px; border-radius: 6px; border-left: 3px solid var(--accent); margin-bottom: 12px; white-space: pre-line; font-size: 0.94rem; }
  .actions { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 12px; align-items: center; }
  .rating-bar { display: flex; flex-wrap: wrap; align-items: center; gap: 5px; margin-top: 12px; padding: 10px 12px; background: var(--panel); border-radius: 6px; border: 1px solid var(--border); }
  .r-btn { min-width: 30px; padding: 4px 8px; text-align: center; font-weight: 600; border-radius: 4px; }
  .r-btn.active { background: var(--green); color: var(--on-accent); border-color: var(--green); }
  button, .btn { background: var(--panel); color: var(--text); border: 1px solid var(--border); padding: 6px 12px; border-radius: 5px; cursor: pointer; font-size: 0.84rem; text-decoration: none; display: inline-flex; align-items: center; gap: 6px; }
  button:hover, .btn:hover { border-color: var(--accent); color: var(--accent); }
  .btn-green { border-color: var(--green); color: var(--green); }
  .btn-amber { border-color: var(--amber); color: var(--amber); }
  .btn-red { border-color: var(--red); color: var(--red); }
  .btn-purple { border-color: var(--purple); color: var(--purple); }
  .form-box { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; margin-bottom: 16px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }
  input, select { background: var(--bg); color: var(--text); border: 1px solid var(--border); padding: 7px 11px; border-radius: 5px; font-size: 0.88rem; }
  input[type="text"] { flex: 1; min-width: 170px; }

  .theme-wrap { position: relative; display: inline-flex; align-items: center; }
  .theme-wrap select#theme-sel {
    appearance: none; -webkit-appearance: none;
    background: var(--panel); color: var(--text); border: 1px solid var(--border);
    border-radius: 6px; padding: 6px 28px 6px 11px; font-size: 0.84rem; line-height: 1.25;
    cursor: pointer; min-width: 122px; height: 31px;
  }
  .theme-wrap select#theme-sel:hover, .theme-wrap select#theme-sel:focus { border-color: var(--accent); color: var(--accent); outline: none; }
  .theme-wrap .theme-chev { position: absolute; right: 9px; pointer-events: none; color: var(--sub); width: 14px; height: 14px; stroke: currentColor; fill: none; stroke-width: 2; stroke-linecap: round; stroke-linejoin: round; }

  svg.ico { width: 15px; height: 15px; stroke: currentColor; fill: none; stroke-width: 1.9; stroke-linecap: round; stroke-linejoin: round; flex-shrink: 0; }
  html { font-size: 16px; }
  select:not(#theme-sel) {
    appearance: none; -webkit-appearance: none;
    padding-right: 26px !important;
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%23808080' stroke-width='2.2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpolyline points='6 9 12 15 18 9'/%3E%3C/svg%3E");
    background-repeat: no-repeat; background-position: right 8px center; background-size: 13px 13px;
  }
  @media (min-width: 1850px) {
    html { font-size: 17.5px; }
    main { max-width: 1320px; }
  }
  @media (min-width: 2300px) {
    html { font-size: 19px; }
    main { max-width: 1460px; }
  }
  @media (max-width: 1180px) {
    html { font-size: 15px; }
  }
  @media (max-width: 760px) {
    header { padding: 10px 12px; gap: 8px; }
    h1 { font-size: 1.02rem; }
    .head-controls { width: 100%; gap: 6px; }
    .tabs, .nav-bar { position: static; padding: 8px 10px; gap: 6px; }
    .tab { padding: 5px 9px; font-size: 0.8rem; }
    main { padding: 10px 10px 32px; }
    .card { padding: 12px; }
    .card-head { flex-direction: column; gap: 6px; }
    .form-box { padding: 10px 12px; gap: 8px; }
    .form-box input[type="text"], .form-box select, .form-box input[type="file"] { width: 100%; min-width: 0; flex: 1 1 100%; }
  }
</style>
</head>
<body>
<header>
  <h1>
    <svg class="ico" style="width:20px;height:20px" viewBox="0 0 24 24"><rect x="2" y="2" width="20" height="20" rx="2.18" ry="2.18"/><line x1="7" y1="2" x2="7" y2="22"/><line x1="17" y1="2" x2="17" y2="22"/><line x1="2" y1="12" x2="22" y2="12"/></svg>
    Кино и Музыка — Очередь, Вишлист и Оценки
  </h1>
  <div class="head-controls">
    <a class="btn" href="https://plan.example.com">План и Календарь</a>
    <a class="btn" href="https://articles.example.com">Научные статьи</a>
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
    <button class="btn-purple" onclick="recommendByTaste(this)">
      <svg class="ico" viewBox="0 0 24 24"><polygon points="12 2 15.09 8.26 22 9.27 17 14.14 18.18 21.02 12 17.77 5.82 21.02 7 14.14 2 9.27 8.91 8.26 12 2"/></svg>
      <span>Подобрать по моим оценкам</span>
    </button>
  </div>
</header>

<div class="nav-bar">
  <div class="tabs">
    <button class="tab active" onclick="setTab('suggested')" id="tab-suggested">Предложения <span class="cnt" id="cnt-suggested">0</span></button>
    <button class="tab" onclick="setTab('waiting')" id="tab-waiting">Жду выхода <span class="cnt" id="cnt-waiting">0</span></button>
    <button class="tab" onclick="setTab('queued')" id="tab-queued">В очереди <span class="cnt" id="cnt-queued">0</span></button>
    <button class="tab" onclick="setTab('done')" id="tab-done">Оценено <span class="cnt" id="cnt-done">0</span></button>
    <button class="tab" onclick="setTab('rejected')" id="tab-rejected">Скрыто <span class="cnt" id="cnt-rejected">0</span></button>
  </div>
  <div class="filters">
    <button class="tab active" onclick="setFilter('all')" id="flt-all">Все</button>
    <button class="tab" onclick="setFilter('movie')" id="flt-movie">Кино и сериалы</button>
    <button class="tab" onclick="setFilter('music')" id="flt-music">Музыка и альбомы</button>
  </div>
</div>

<main>
  <div class="form-box">
    <strong>Добавить:</strong>
    <select id="inp-type">
      <option value="movie">Кино / Сериал</option>
      <option value="music">Музыка / Исполнитель</option>
    </select>
    <input type="text" id="inp-title" placeholder="Название (можно со скобками: Фильм (от кого узнал))">
    <input type="text" id="inp-creator" placeholder="Режиссёр или исполнитель">
    <input type="text" id="inp-rec" placeholder="Кто посоветовал / подкаст (необяз.)">
    <select id="inp-status">
      <option value="waiting">В «Жду выхода» (для музыки добавит дискографию в очередь)</option>
      <option value="queued">В «В очереди» (уже вышло)</option>
      <option value="done">Сразу в «Оценено»</option>
    </select>
    <button class="btn-green" onclick="addItem(this)">Добавить</button>
  </div>

  <div id="content"></div>
</main>

<script>
const ICONS = {
  film: '<svg class="ico" viewBox="0 0 24 24"><rect x="2" y="2" width="20" height="20" rx="2.18" ry="2.18"/><line x1="7" y1="2" x2="7" y2="22"/><line x1="17" y1="2" x2="17" y2="22"/><line x1="2" y1="12" x2="22" y2="12"/></svg>',
  music: '<svg class="ico" viewBox="0 0 24 24"><path d="M9 18V5l12-2v13"/><circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/></svg>',
  user: '<svg class="ico" viewBox="0 0 24 24"><path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>',
  calendar: '<svg class="ico" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2" ry="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>',
  clock: '<svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>',
  bookmark: '<svg class="ico" viewBox="0 0 24 24"><path d="M19 21l-7-5-7 5V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2z"/></svg>',
  check: '<svg class="ico" viewBox="0 0 24 24"><polyline points="20 6 9 17 4 12"/></svg>',
  x: '<svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>',
  link: '<svg class="ico" viewBox="0 0 24 24"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>',
  chev: '<svg class="ico" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>'
};

let ITEMS = [];
let COUNTS = null;
let HAS_REJECTED = false;
let LAST_CULTURE_ETAG = '';
let CUR_TAB = 'suggested';
let CUR_FILTER = 'all';
let OPEN_IDS = new Set();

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
  const p = P[t] || P['gruvbox'];
  const inner = `<rect x="14" y="16" width="36" height="32" rx="5" fill="none" stroke="${p.fg}" stroke-width="3.6"/><polygon points="27,24 27,40 41,32" fill="${p.acc}"/>`;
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
setTheme(localStorage.getItem('papers_theme') || 'gruvbox');

async function loadState(force = false) {
  const needRej = (CUR_TAB === 'rejected' || HAS_REJECTED) ? 1 : 0;
  const hdrs = (!force && LAST_CULTURE_ETAG) ? {'If-None-Match': LAST_CULTURE_ETAG} : {};
  const r = await fetch('/api/state?include_rejected=' + needRej, { headers: hdrs });
  if (r.status === 304) return;
  const newEtag = r.headers.get('etag') || '';
  if (!force && newEtag && newEtag === LAST_CULTURE_ETAG) return;
  LAST_CULTURE_ETAG = newEtag;
  const d = await r.json();
  ITEMS = d.items || [];
  COUNTS = d.counts || null;
  HAS_REJECTED = !!d.has_rejected;
  render();
}

function setTab(t, histMode = 'push') {
  CUR_TAB = t;
  if (histMode === 'replace') history.replaceState({ tab: t }, '', '#' + t);
  else if (histMode === 'push' && window.location.hash !== '#' + t) history.pushState({ tab: t }, '', '#' + t);
  ['suggested','waiting','queued','done','rejected'].forEach(k => document.getElementById('tab-' + k).classList.toggle('active', k === t));
  if (t === 'rejected' && !HAS_REJECTED) {
    loadState(true);
    return;
  }
  render();
}

function setFilter(f) {
  CUR_FILTER = f;
  ['all','movie','music'].forEach(k => document.getElementById('flt-' + k).classList.toggle('active', k === f));
  render();
}

function toggleCardEl(headEl, id) {
  const card = headEl.closest('.card');
  if (!card) return;
  if (card.classList.contains('open')) {
    card.classList.remove('open');
    OPEN_IDS.delete(id);
  } else {
    card.classList.add('open');
    OPEN_IDS.add(id);
  }
}

async function addItem(btn) {
  const title = document.getElementById('inp-title').value.trim();
  const creator = document.getElementById('inp-creator').value.trim();
  const rec = document.getElementById('inp-rec').value.trim();
  const mtype = document.getElementById('inp-type').value;
  const st = document.getElementById('inp-status').value;
  if (!title) return alert('Введите название');
  btn.textContent = 'Добавляю...'; btn.disabled = true;
  try {
    const fd = new FormData();
    fd.append('media_type', mtype); fd.append('title', title);
    fd.append('creator', creator); fd.append('recommender', rec); fd.append('target_status', st);
    await fetch('/api/item/add', { method: 'POST', body: fd });
    document.getElementById('inp-title').value = '';
    document.getElementById('inp-creator').value = '';
    document.getElementById('inp-rec').value = '';
    setTab(st);
    await loadState(true);
  } finally {
    btn.textContent = 'Добавить'; btn.disabled = false;
  }
}

async function moveStatus(id, st, ev) {
  ev.stopPropagation();
  const fd = new FormData(); fd.append('id', id); fd.append('status', st);
  await fetch('/api/item/status', { method: 'POST', body: fd });
  await loadState(true);
}

async function clearAllSuggested(btn) {
  const scopeTxt = CUR_FILTER === 'movie'
    ? 'все предложения (Кино и сериалы)'
    : (CUR_FILTER === 'music' ? 'все предложения (Музыка и альбомы)' : 'все предложения');
  if (!confirm(`Скрыть ${scopeTxt} и перенести их в «Скрыто»?`)) return;
  btn.disabled = true;
  try {
    const fd = new FormData();
    fd.append('media_type', CUR_FILTER || 'all');
    const r = await fetch('/api/items/clear_suggested', { method: 'POST', body: fd });
    if (!r.ok) { alert('Не удалось очистить предложения'); return; }
    await loadState(true);
  } finally {
    btn.disabled = false;
  }
}

async function rateItem(id, score, ev) {
  ev.stopPropagation();
  const noteEl = document.getElementById('note-' + id);
  const note = noteEl ? noteEl.value : '';
  const fd = new FormData();
  fd.append('id', id); fd.append('rating', score); fd.append('note', note);
  await fetch('/api/item/rate', { method: 'POST', body: fd });
  await loadState(true);
}

async function recommendByTaste(btn) {
  const orig = btn.innerHTML;
  btn.innerHTML = '<span>Анализирую ваши оценки (15–25 сек)...</span>'; btn.disabled = true;
  try {
    const r = await fetch('/api/recommend', { method: 'POST' });
    const d = await r.json();
    setTab('suggested');
    await loadState(true);
    alert('Добавлено новых рекомендаций: ' + d.added);
  } finally {
    btn.innerHTML = orig; btn.disabled = false;
  }
}

function esc(s) {
  const d = document.createElement('div'); d.textContent = s || ''; return d.innerHTML;
}

function render() {
  const filteredByType = ITEMS.filter(i => CUR_FILTER === 'all' || i.media_type === CUR_FILTER);
  ['suggested','waiting','queued','done','rejected'].forEach(st => {
    const val = (COUNTS && COUNTS[CUR_FILTER]) ? (COUNTS[CUR_FILTER][st] || 0) : filteredByType.filter(i => i.status === st).length;
    document.getElementById('cnt-' + st).textContent = val;
  });

  const list = filteredByType.filter(i => i.status === CUR_TAB);
  const box = document.getElementById('content');
  if (!list.length) {
    box.innerHTML = '<div class="card">В этой вкладке пока пусто.</div>';
    return;
  }

  const topActionHtml = (CUR_TAB === 'suggested')
    ? `<div style="display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px;flex-wrap:wrap;">
        <span style="font-size:0.82rem;color:var(--sub);">Предложений в списке: <strong>${list.length}</strong>${CUR_FILTER === 'movie' ? ' · Кино и сериалы' : (CUR_FILTER === 'music' ? ' · Музыка и альбомы' : '')}</span>
        <button class="btn-red" onclick="clearAllSuggested(this)">${ICONS.x} <span>Очистить всё (${list.length})</span></button>
      </div>`
    : '';

  box.innerHTML = topActionHtml + list.map(it => {
    const isOpen = OPEN_IDS.has(it.id) ? 'open' : '';
    const isMovie = it.media_type === 'movie';
    const typeIcon = isMovie ? ICONS.film : ICONS.music;
    const mYr = (it.year || '').match(/\b(19\d\d|20\d\d)\b/);
    const yrQuery = mYr ? mYr[1] : '';
    const kpUrl = it.kp_id
      ? `https://www.kinopoisk.ru/film/${encodeURIComponent(it.kp_id)}/`
      : `https://www.kinopoisk.ru/index.php?kp_query=${encodeURIComponent((it.title || '') + ' ' + yrQuery).trim()}`;
    const imdbUrl = it.imdb_id
      ? `https://www.imdb.com/title/${encodeURIComponent(it.imdb_id)}/`
      : `https://www.imdb.com/find/?q=${encodeURIComponent((it.orig_title || it.title || '') + ' ' + yrQuery).trim()}`;
    const spUrl = it.spotify_url || `https://open.spotify.com/search/${encodeURIComponent(((it.creator || '') + ' ' + (it.orig_title || it.title || '')).trim())}`;
    const ymUrl = `https://music.yandex.ru/search?text=${encodeURIComponent(((it.creator || '') + ' ' + (it.orig_title || it.title || '')).trim())}`;
    const bcUrl = `https://bandcamp.com/search?q=${encodeURIComponent(((it.creator || '') + ' ' + (it.orig_title || it.title || '')).trim())}`;

    let ratingBtns = '';
    for (let s = 1; s <= 10; s++) {
      const act = it.user_rating === s ? 'active' : '';
      ratingBtns += `<button class="r-btn ${act}" data-id="${esc(it.id)}" onclick="rateItem(this.getAttribute('data-id'),${s},event)">${s}</button>`;
    }

    return `
    <div class="card ${isOpen}">
      <div class="card-head" data-id="${esc(it.id)}" onclick="toggleCardEl(this, this.getAttribute('data-id'))">
        <div style="flex:1">
          <div class="title">
            ${typeIcon}
            <span>${esc(it.title)}</span>
            ${it.orig_title && it.orig_title.toLowerCase() !== it.title.toLowerCase() ? `<span class="orig-sub">/ ${esc(it.orig_title)}</span>` : ''}
          </div>
          <div class="meta">
            ${it.creator ? `<span class="meta-item">${ICONS.user} ${esc(it.creator)}</span>` : ''}
            ${it.year ? `<span class="meta-item">${ICONS.calendar} ${esc(it.year)}</span>` : ''}
            ${isMovie && it.digital_release ? `<span class="badge badge-vod">${esc(it.digital_release)}</span>` : ''}
            ${it.genre ? `<span class="badge">${esc(it.genre)}</span>` : ''}
            ${isMovie && it.kp_rating ? `<span class="badge badge-kp">КП: ${esc(it.kp_rating)}</span>` : ''}
            ${isMovie && it.imdb_rating ? `<span class="badge badge-imdb">IMDb: ${esc(it.imdb_rating)}</span>` : ''}
            ${it.user_rating > 0 ? `<span class="badge badge-user">Моя оценка: ${it.user_rating}/10</span>` : ''}
            ${it.release_status ? `<span class="badge badge-released">${esc(it.release_status)}</span>` : ''}
            ${it.source_badge ? `<span class="badge badge-src">${esc(it.source_badge)}</span>` : ''}
          </div>
        </div>
        <span style="color:var(--muted);font-size:0.82rem;display:inline-flex;align-items:center;gap:4px;">${ICONS.chev} Описание</span>
      </div>

      <div class="details">
        <div class="summary-box">${esc(it.summary_ru || 'Проверяю даты релиза через SearXNG и загружаю подробное описание...')}</div>

        <div class="rating-bar" onclick="event.stopPropagation()">
          <strong style="font-size:0.84rem;margin-right:4px;">Ваша оценка:</strong>
          ${ratingBtns}
          <input type="text" id="note-${esc(it.id)}" value="${esc(it.user_note || '')}" placeholder="Короткая заметка / впечатление..." style="margin-left:8px;">
          ${it.user_rating > 0 ? `<button class="btn-green" data-id="${esc(it.id)}" onclick="rateItem(this.getAttribute('data-id'),${it.user_rating},event)">Сохранить заметку</button>` : ''}
        </div>

        <div class="actions">
          ${it.status !== 'waiting' ? `<button data-id="${esc(it.id)}" onclick="moveStatus(this.getAttribute('data-id'),'waiting',event)">${ICONS.clock} <span>Жду выхода</span></button>` : ''}
          ${it.status !== 'queued' ? `<button class="btn-amber" data-id="${esc(it.id)}" onclick="moveStatus(this.getAttribute('data-id'),'queued',event)">${ICONS.bookmark} <span>В очередь</span></button>` : ''}
          ${it.status !== 'done' ? `<button class="btn-green" data-id="${esc(it.id)}" onclick="moveStatus(this.getAttribute('data-id'),'done',event)">${ICONS.check} <span>Просмотрено / Прослушано</span></button>` : ''}
          ${it.status !== 'rejected' ? `<button class="btn-red" data-id="${esc(it.id)}" onclick="moveStatus(this.getAttribute('data-id'),'rejected',event)">${ICONS.x} <span>Скрыть</span></button>` : ''}

          ${isMovie ? `
            <a class="btn" href="${kpUrl}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>Кинопоиск${it.kp_rating ? ' (' + esc(it.kp_rating) + ')' : ''}</span></a>
            <a class="btn" href="${imdbUrl}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>IMDb${it.imdb_rating ? ' (' + esc(it.imdb_rating) + ')' : ''}</span></a>
          ` : `
            <a class="btn btn-green" href="${esc(spUrl)}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>Spotify</span></a>
            <a class="btn" href="${ymUrl}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>Яндекс.Музыка</span></a>
            <a class="btn" href="${bcUrl}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>Bandcamp</span></a>
          `}
          ${it.ext_link ? `<a class="btn" href="${esc(it.ext_link)}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>Источник / Обзор</span></a>` : ''}
        </div>
      </div>
    </div>`;
  }).join('');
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
  try { _applySiteFontCss('culture', localStorage.getItem('portal_font_culture') || 'system'); } catch {}
  try {
    const r = await fetch('/api/ui_fonts');
    if (r.ok) { const d = await r.json(); _applySiteFontCss('culture', (d.fonts && d.fonts.culture) || 'system'); }
  } catch {}
})();
loadState(true);
setInterval(() => { if (!document.hidden) loadState(false); }, 30000);
document.addEventListener('visibilitychange', () => { if (!document.hidden) loadState(false); });

window.addEventListener('popstate', (ev) => {
  const valid = ['suggested','waiting','queued','done','rejected'];
  const t = (ev.state && ev.state.tab) || window.location.hash.replace(/^#/, '');
  if (valid.includes(t)) setTab(t, false);
});
(() => {
  const valid = ['suggested','waiting','queued','done','rejected'];
  const ht = window.location.hash.replace(/^#/, '');
  if (valid.includes(ht)) setTab(ht, 'replace');
  else history.replaceState({ tab: CUR_TAB }, '', '#' + CUR_TAB);
})();
</script>
</body>
</html>
"""



@app.get("/favicon.ico")
def favicon_ico():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "culture.ico"), media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})

@app.get("/favicon.svg")
def favicon_svg():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "culture.svg"), media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/apple-touch-icon.png")
def apple_touch_icon():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "culture-180.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-192.png")
def icon_192():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "culture-192.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-512.png")
def icon_512():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "culture-512.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})

_HTML_RAW = HTML_PAGE.encode("utf-8")
_HTML_GZ = _gz_mod.compress(_HTML_RAW, compresslevel=6)
_HTML_ETAG = _make_etag(_HTML_RAW)

@app.get("/")
def index(req: Request):
    return _negotiate_bytes(req, _HTML_RAW, _HTML_GZ, _HTML_ETAG, "text/html; charset=utf-8")

if __name__ == "__main__":
    threading.Thread(target=background_worker, daemon=True).start()
    threading.Thread(target=matrix_command_listener, daemon=True).start()
    port = int(os.environ.get("CULTURE_PORT", "8096"))
    uvicorn.run(app, host="127.0.0.1", port=port, access_log=False)
