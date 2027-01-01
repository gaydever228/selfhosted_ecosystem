#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["fastapi", "uvicorn", "httpx", "openai", "pypdf", "fonttools", "python-multipart", "feedparser"]
# ///
import calendar, datetime as dt, html, io, json, logging, os, pathlib, re, sqlite3, threading, time, urllib.parse
import feedparser, httpx, uvicorn, llm_router, ui_fonts
from fastapi import FastAPI, File, Form, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import FileResponse, HTMLResponse
from openai import OpenAI
from pypdf import PdfReader

logging.getLogger("pypdf").setLevel(logging.ERROR)

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
UPLOAD_DIR = HOME / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = HOME / "seen.db"

BROWSER_UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
BROWSER_HEADERS = {"User-Agent": BROWSER_UA}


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
_STATIC_ASSETS = {}

def _invalidate_state_cache():
    with _STATE_CACHE_LOCK:
        _STATE_CACHE.clear()

def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    return con

def strip_emojis(text):
    if not text:
        return ""
    return re.sub(r"[\U00010000-\U0010ffff\u2600-\u27bf\u2b50\u2705\u274c\u2714\u2716\u275d\u275e\ufe0f]+", "", text).strip()

def init_db():
    with get_db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS papers_queue (
            id TEXT PRIMARY KEY,
            title TEXT,
            authors TEXT,
            pub_date TEXT,
            link TEXT,
            pdf_url TEXT,
            abstract TEXT,
            summary_ru TEXT,
            why_ru TEXT,
            deep_dive_ru TEXT,
            status TEXT,
            source_tag TEXT,
            badge_text TEXT,
            queries_json TEXT,
            score INTEGER DEFAULT 5,
            priority INTEGER DEFAULT 2,
            topic_tags TEXT DEFAULT '',
            created_at TEXT,
            updated_at TEXT
        )""")
        # Безопасная миграция новых колонок для уже существующей таблицы
        for col_sql in [
            "ALTER TABLE papers_queue ADD COLUMN priority INTEGER DEFAULT 2",
            "ALTER TABLE papers_queue ADD COLUMN topic_tags TEXT DEFAULT ''",
            "ALTER TABLE papers_queue ADD COLUMN enriched INTEGER DEFAULT 0",
            "ALTER TABLE papers_queue ADD COLUMN est_minutes INTEGER DEFAULT 0",
            "ALTER TABLE papers_queue ADD COLUMN page_count INTEGER DEFAULT 0",
        ]:
            try:
                con.execute(col_sql)
            except sqlite3.OperationalError:
                pass

        con.execute("""CREATE TABLE IF NOT EXISTS fav_authors (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE,
            added_date TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS own_papers (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT UNIQUE,
            authors TEXT,
            openalex_id TEXT,
            s2_id TEXT,
            filename TEXT,
            added_date TEXT
        )""")
        con.execute("CREATE TABLE IF NOT EXISTS seen (uid TEXT PRIMARY KEY, sent_date TEXT)")

        for row in con.execute("SELECT id, badge_text FROM papers_queue").fetchall():
            cleaned = strip_emojis(row["badge_text"] or "")
            if cleaned != (row["badge_text"] or ""):
                con.execute("UPDATE papers_queue SET badge_text=? WHERE id=?", (cleaned, row["id"]))
        con.commit()

init_db()

def clean(s, n=4000):
    s = html.unescape(s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:n]

def norm_str(s):
    return re.sub(r"[^a-zа-яё0-9]+", "", (s or "").lower())

_ENRICH_FAIL_UNTIL = {}

def smart_http_get(url, timeout=25):
    try:
        with httpx.Client(headers=BROWSER_HEADERS, timeout=timeout, follow_redirects=True, trust_env=True) as c:
            r = c.get(url)
            r.raise_for_status()
            return r
    except Exception as first_err:
        try:
            with httpx.Client(headers=BROWSER_HEADERS, timeout=timeout, follow_redirects=True, trust_env=False) as c:
                r = c.get(url)
                r.raise_for_status()
                return r
        except Exception:
            raise first_err

def call_llm(system, user, task_name="Papers Web", only_elite=True, allow_paid=None):
    llm_router.EXHAUSTED_MODELS.clear()
    llm_router.EXHAUSTED_MODEL_IDS.clear()
    if allow_paid is None:
        allow_paid = not (only_elite and os.environ.get("HUNT_FREE_ELITE_ONLY", "1") == "1")
    return llm_router.call_llm_sequential(system, user, tier="math", task_name=task_name, only_elite=only_elite, allow_paid=allow_paid)

def parse_json_obj(s, default):
    m = re.search(r"(\{.*\}|\[.*\])", s, re.S)
    if not m:
        return default
    try:
        return json.loads(m.group(1))
    except Exception:
        return default

def generate_detailed_summary_tags_queries(title, abstract_or_text):
    sys_p = (
        "Ты ведущий математик-исследователь (теория игр, вычислительный социальный выбор COMSOC, справедливое деление, "
        "рекомендательные системы, графы и гиперграфы). "
        "По названию и тексту статьи составь:\n"
        "1) summary_ru: ПОДРОБНОЕ научное описание на русском языке в формате **Markdown** из 3 разделов (8–12 предложений суммарно):\n"
        "   - **Постановка и контекст:** какая задача рассматривается, в чём её мотивация и какие ограничения были у предыдущих работ.\n"
        "   - **Формальная модель и метод:** какие математические объекты, аксиомы, игровые модели или алгоритмы вводятся авторами.\n"
        "   - **Главные результаты:** какие именно теоремы, верхние/нижние оценки сложности, аппроксимации или свойства равновесий доказаны.\n"
        "   ВАЖНО: Все математические переменные, формулы, асимптотики и классы сложности (например, $O(n^2)$, $\\text{PSPACE}$-complete, $G=(V,E)$) обязательно записывай в LaTeX через `$...$` и `$$...$$`!\n"
        "2) tags: массив из 2–4 коротких англоязычных тегов темы из списка: "
        "[\"comsoc\", \"social choice\", \"game theory\", \"cooperative games\", \"mechanism design\", \"fair division\", "
        "\"voting\", \"committee elections\", \"participatory budgeting\", \"hypergraphs\", \"graph formation\", "
        "\"recsys\", \"tournaments\", \"matching\", \"equilibria\", \"complexity\", \"auctions\", \"ai & llm\"].\n"
        "3) queries: 2 поисковых запроса для arXiv API на английском языке (используя abs:\"термин\", ti:\"термин\", AND, OR), "
        "чтобы находить работы по этой теме.\n"
        'Ответь строго валидным JSON-объектом: {"summary_ru": "...", "tags": ["tag1", "tag2"], "queries": ["...", "..."]}'
    )
    res = parse_json_obj(call_llm(sys_p, f"Title: {title}\n\nText:\n{abstract_or_text[:6500]}"), {})
    summary_ru = (res.get("summary_ru") or "").strip()
    raw_tags = res.get("tags") or []
    tags = [re.sub(r"[^a-z0-9 &_-]", "", str(t).lower()).strip() for t in raw_tags if t][:4]
    queries = [q for q in res.get("queries", []) if isinstance(q, str) and len(q) > 5][:3]
    return summary_ru, ", ".join(tags), queries

def generate_only_tags(title, text):
    sys_p = (
        "Выбери для научной статьи от 2 до 4 точных тематических тегов из списка: "
        "[\"comsoc\", \"social choice\", \"game theory\", \"cooperative games\", \"mechanism design\", \"fair division\", "
        "\"voting\", \"committee elections\", \"participatory budgeting\", \"hypergraphs\", \"graph formation\", "
        "\"recsys\", \"tournaments\", \"matching\", \"equilibria\", \"complexity\", \"auctions\", \"ai & llm\"].\n"
        'Ответь строго JSON-объектом: {"tags": ["tag1", "tag2"]}'
    )
    res = parse_json_obj(call_llm(sys_p, f"Title: {title}\nText: {text[:2500]}"), {})
    raw_tags = res.get("tags") or []
    tags = [re.sub(r"[^a-z0-9 &_-]", "", str(t).lower()).strip() for t in raw_tags if t][:4]
    return ", ".join(tags) if tags else "game theory"

def lookup_metadata_by_title(title):
    nt = norm_str(title)
    if len(nt) < 10:
        return None
    try:
        url = "https://export.arxiv.org/api/query?" + urllib.parse.urlencode({
            "search_query": f'ti:"{title}"', "max_results": 3
        })
        r = smart_http_get(url, timeout=15)
        feed = feedparser.parse(r.content)
        for e in feed.entries:
            et = clean(e.get("title"), 350)
            if norm_str(et) == nt or (len(nt) > 20 and (nt in norm_str(et) or norm_str(et) in nt)):
                raw_id = e.get("id") or ""
                aid = re.sub(r"v\d+$", "", raw_id.split("/abs/")[-1]) if "/abs/" in raw_id else ""
                authors = ", ".join(a.get("name", "") for a in e.get("authors", [])[:6])
                pub_dt = ""
                if e.get("published_parsed"):
                    pub_dt = dt.date.fromtimestamp(calendar.timegm(e.published_parsed)).isoformat()
                return {
                    "authors": authors,
                    "pub_date": pub_dt,
                    "link": f"https://arxiv.org/abs/{aid}" if aid else (e.get("link") or ""),
                    "pdf_url": f"https://arxiv.org/pdf/{aid}.pdf" if aid else "",
                    "abstract": clean(e.get("summary"), 2500),
                }
    except Exception:
        pass

    try:
        url = "https://api.openalex.org/works?" + urllib.parse.urlencode({"search": title, "per-page": 3})
        data = smart_http_get(url, timeout=15).json()
        for w in data.get("results", []):
            wt = clean(w.get("title") or "", 350)
            if norm_str(wt) == nt or (len(nt) > 20 and (nt in norm_str(wt) or norm_str(wt) in nt)):
                authors = ", ".join(a.get("author", {}).get("display_name", "") for a in w.get("authorships", [])[:6])
                pub_dt = w.get("publication_date") or str(w.get("publication_year") or "")
                link = w.get("doi") or (w.get("primary_location") or {}).get("landing_page_url") or ""
                return {"authors": authors, "pub_date": pub_dt, "link": link, "pdf_url": "", "abstract": ""}
    except Exception:
        pass
    return None

def enrich_single_paper(row):
    pid = row["id"]
    title = row["title"] or ""
    authors = (row["authors"] or "").strip()
    pub_date = (row["pub_date"] or "").strip()
    link = (row["link"] or "").strip()
    pdf_url = (row["pdf_url"] or "").strip()
    abstract = (row["abstract"] or "").strip()
    summary_ru = (row["summary_ru"] or "").strip()
    topic_tags = (row.get("topic_tags") or "").strip()

    if not authors and abstract.startswith("Authors:"):
        m = re.match(r"Authors:\s*(.*?)\.\s*Abstract:\s*(.*)", abstract, re.S)
        if m:
            authors = m.group(1).strip()
            abstract = m.group(2).strip()

    if not authors:
        meta = lookup_metadata_by_title(title)
        if meta:
            authors = meta["authors"] or authors
            if meta["pub_date"]:
                pub_date = meta["pub_date"]
            if not link and meta["link"]:
                link = meta["link"]
            if not pdf_url and meta["pdf_url"]:
                pdf_url = meta["pdf_url"]
            if not abstract and meta["abstract"]:
                abstract = meta["abstract"]

    raw_pdf_text = ""
    if pdf_url and not pdf_url.startswith("http") and pathlib.Path(pdf_url).is_file():
        try:
            reader = PdfReader(pdf_url)
            raw_pdf_text = clean("\n".join((p.extract_text() or "") for p in reader.pages[:4]), 6500)
            if not authors and raw_pdf_text:
                sys_p = 'Извлеки из первой страницы статьи точное название, авторов через запятую и год публикации. Ответь строго JSON: {"title": "...", "authors": "...", "year": "..."}'
                res = parse_json_obj(call_llm(sys_p, raw_pdf_text[:3000]), {})
                if res.get("authors"):
                    authors = res["authors"]
                if res.get("year") and len(str(res["year"])) == 4:
                    pub_date = str(res["year"])
        except Exception:
            pass

    if not authors:
        authors = "Авторы не указаны"

    source_text = raw_pdf_text or abstract or summary_ru
    llm_failed = False
    if (not summary_ru or len(summary_ru) < 200) and len(source_text) > 60:
        try:
            new_sum, new_tags, _ = generate_detailed_summary_and_queries(title, source_text)
            if len(new_sum) > len(summary_ru):
                summary_ru = new_sum
            if new_tags:
                topic_tags = new_tags
        except Exception as e:
            llm_failed = True
            print(f"[Enrich LLM warning] {pid}: {e}")
    elif not topic_tags and len(source_text) > 40:
        try:
            topic_tags = generate_only_tags(title, source_text)
        except Exception as e:
            llm_failed = True
            print(f"[Tag LLM warning] {pid}: {e}")

    is_done = 1 if ((summary_ru and len(summary_ru) >= 200 and topic_tags) or (not llm_failed and summary_ru and len(source_text) <= 60)) else 0
    if not is_done:
        _ENRICH_FAIL_UNTIL[pid] = time.time() + 900
    else:
        _ENRICH_FAIL_UNTIL.pop(pid, None)
    with get_db() as con:
        con.execute("""UPDATE papers_queue
                       SET authors=?, pub_date=?, link=?, pdf_url=?, abstract=?, summary_ru=?, topic_tags=?, enriched=?
                       WHERE id=?""",
                    (authors, pub_date, link, pdf_url, abstract, summary_ru, topic_tags, is_done, pid))
        con.commit()
    _invalidate_state_cache()

def generate_detailed_summary_and_queries(title, abstract_or_text):
    s, tags, q = generate_detailed_summary_tags_queries(title, abstract_or_text)
    return s, tags, q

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

def _inspect_pdf_volume(pdf_url: str, link: str = ""):
    """Возвращает (total_pages, body_pages, math_blocks_count) по реальному PDF статьи."""
    target = (pdf_url or "").strip()
    if not target and "arxiv.org/abs/" in (link or ""):
        aid = link.split("/abs/")[-1].strip("/")
        target = f"https://arxiv.org/pdf/{aid}.pdf"
    if not target:
        return 0, 0, 0
    try:
        if target.startswith("http"):
            r = smart_http_get(target, timeout=35)
            reader = PdfReader(io.BytesIO(r.content))
        elif pathlib.Path(target).is_file():
            reader = PdfReader(target)
        else:
            return 0, 0, 0
        total_pages = len(reader.pages)
        body_pages = total_pages
        math_blocks = 0
        scan_lim = min(total_pages, 60)
        ref_re = re.compile(r"(?:^|\n)\s*(?:\d+\.?\s+)?(?:references|bibliography|acknowledgments|appendix)\b", re.I)
        thm_re = re.compile(r"\b(?:theorem|lemma|proposition|corollary|proof)\b", re.I)
        for idx in range(scan_lim):
            txt = (reader.pages[idx].extract_text() or "")
            if idx >= max(2, total_pages // 4) and body_pages == total_pages and ref_re.search(txt[:2500]):
                body_pages = idx + 1
            if idx < body_pages:
                math_blocks += len(thm_re.findall(txt))
        return total_pages, max(1, body_pages), math_blocks
    except Exception as e:
        print(f"[PDF volume inspect warning] {target[:60]}: {e}")
        return 0, 0, 0


def estimate_paper_duration(row: dict):
    """Оценивает время вдумчивого чтения статьи (мин, шаг 15) по реальному объёму PDF + оценке LLM."""
    pid = row["id"]
    title = (row.get("title") or "").strip()
    abstract = (row.get("abstract") or "").strip()
    summary_ru = (row.get("summary_ru") or "").strip()
    total_pages = int(row.get("page_count") or 0)
    body_pages = 0
    math_blocks = 0

    tp, bp, mb = _inspect_pdf_volume(row.get("pdf_url") or "", row.get("link") or "")
    if tp > 0:
        total_pages, body_pages, math_blocks = tp, bp, mb

    # Детерминированная базовая оценка по реальному объёму основного текста и плотности теорем
    eff_pages = body_pages if body_pages > 0 else (total_pages if total_pages > 0 else 14)
    heur_mins = eff_pages * 6.5 + min(math_blocks, 45) * 1.8
    est_mins = max(30, min(360, int(round(heur_mins / 15.0) * 15)))

    if not _llm_lock_is_busy():
        sys_p = (
            "Ты научный руководитель математика-исследователя (теория игр, COMSOC, справедливое деление, графы, алгоритмы). "
            "Оцени, сколько минут потребуется специалисту на **вдумчивое прочтение и разбор** этой статьи "
            "(число минут, кратное 15, в диапазоне от 30 до 360). Учитывай объём основного текста (без литературы/приложений), "
            "насыщенность теоремами/доказательствами и сложность темы. "
            'Ответь СТРОГО валидным JSON: {"est_minutes": 120}'
        )
        u_p = (
            f"Название: {title}\n"
            f"Всего страниц PDF: {total_pages or 'неизвестно'} (основной текст до References: ~{body_pages or 'неизвестно'} стр., упоминаний Theorem/Lemma/Proof: {math_blocks})\n"
            f"Базовая оценка по объёму: {est_mins} мин\n"
            f"Аннотация/саммари:\n{(summary_ru or abstract)[:1800]}"
        )
        try:
            llm_router.EXHAUSTED_MODELS.clear()
            llm_router.EXHAUSTED_MODEL_IDS.clear()
            ans = llm_router.call_llm_sequential(
                sys_p, u_p, tier="general",
                task_name=f"Оценка чтения: {title[:32]}",
                only_elite=False,
            )
            res = parse_json_obj(ans, {})
            llm_m = int(res.get("est_minutes") or 0)
            if 30 <= llm_m <= 360:
                est_mins = int(round(llm_m / 15.0) * 15)
        except Exception as e:
            print(f"[Paper duration LLM fallback] {pid}: {e}")

    with get_db() as con:
        con.execute("UPDATE papers_queue SET est_minutes=?, page_count=? WHERE id=?", (est_mins, total_pages, pid))
        con.commit()
    _invalidate_state_cache()
    return est_mins, total_pages


def background_worker():
    while True:
        try:
            if _llm_lock_is_busy():
                time.sleep(12)
                continue
            with get_db() as con:
                rows = con.execute("""
                    SELECT * FROM papers_queue
                    WHERE (COALESCE(enriched, 0) = 0 OR authors IS NULL OR authors = '')
                      AND status != 'rejected'
                    ORDER BY CASE status WHEN 'suggested' THEN 1 WHEN 'queued' THEN 2 ELSE 3 END, updated_at DESC
                    LIMIT 3
                """).fetchall()
            for r in rows:
                if _ENRICH_FAIL_UNTIL.get(r["id"], 0) > time.time():
                    continue
                enrich_single_paper(dict(r))
                time.sleep(4)

            if not _llm_lock_is_busy():
                with get_db() as con:
                    dur_rows = con.execute("""
                        SELECT * FROM papers_queue
                        WHERE status = 'queued' AND COALESCE(est_minutes, 0) = 0
                        ORDER BY COALESCE(priority, 2) DESC, updated_at DESC
                        LIMIT 2
                    """).fetchall()
                for dr in dur_rows:
                    estimate_paper_duration(dict(dr))
                    time.sleep(2)
        except Exception as e:
            print(f"[Background worker error] {e}")
        time.sleep(12)



def resolve_own_paper_ids(title, authors):
    oa_id, s2_id = "", ""
    nt = norm_str(title)
    author_tokens = [norm_str(part) for part in re.split(r"[,;\s]+", authors) if len(norm_str(part)) >= 3]
    try:
        url = "https://api.openalex.org/works?" + urllib.parse.urlencode({"search": title, "per-page": 5})
        data = smart_http_get(url, timeout=15).json()
        for w in data.get("results", []):
            w_title = norm_str(w.get("title") or "")
            if not w_title or (nt not in w_title and w_title not in nt):
                continue
            w_authors = " ".join(norm_str(a.get("author", {}).get("display_name", "")) for a in w.get("authorships", []))
            if not author_tokens or any(tok in w_authors for tok in author_tokens):
                oa_id = (w.get("id") or "").split("/")[-1]
                break
    except Exception:
        pass

    try:
        url = "https://api.semanticscholar.org/graph/v1/paper/search?" + urllib.parse.urlencode({
            "query": title, "limit": 5, "fields": "title,authors"
        })
        data = smart_http_get(url, timeout=15).json()
        for w in data.get("data", []):
            w_title = norm_str(w.get("title") or "")
            if not w_title or (nt not in w_title and w_title not in nt):
                continue
            w_authors = " ".join(norm_str(a.get("name", "")) for a in w.get("authors", []))
            if not author_tokens or any(tok in w_authors for tok in author_tokens):
                s2_id = w.get("paperId") or ""
                break
    except Exception:
        pass
    return oa_id, s2_id

def scan_authors_and_citations():
    today = dt.date.today().isoformat()
    added_count = 0

    with get_db() as con:
        existing_ids = {r["id"] for r in con.execute("SELECT id FROM papers_queue")}
        existing_ids |= {r["uid"] for r in con.execute("SELECT uid FROM seen")}
        existing_titles = {norm_str(r["title"]) for r in con.execute("SELECT title FROM papers_queue")}
        for r in con.execute("SELECT title FROM own_papers"):
            existing_titles.add(norm_str(r["title"]))
        fav_authors = con.execute("SELECT name FROM fav_authors").fetchall()
        own_papers = con.execute("SELECT id, title, authors, openalex_id, s2_id FROM own_papers").fetchall()

    new_items = []
    cutoff_date = (dt.date.today() - dt.timedelta(days=120)).isoformat()

    for a_row in fav_authors:
        author_name = a_row["name"].strip()
        q = f'au:"{author_name}"'
        url = "https://export.arxiv.org/api/query?" + urllib.parse.urlencode({
            "search_query": q, "start": 0, "max_results": 8,
            "sortBy": "submittedDate", "sortOrder": "descending"
        })
        try:
            r = smart_http_get(url, timeout=25)
            feed = feedparser.parse(r.content)
            for e in feed.entries:
                raw_id = e.get("id") or ""
                if "/abs/" not in raw_id:
                    continue
                aid = re.sub(r"v\d+$", "", raw_id.split("/abs/")[-1])
                pid = f"arxiv:{aid}"
                title = clean(e.get("title"), 350)
                nt = norm_str(title)
                if pid in existing_ids or nt in existing_titles:
                    continue
                entry_authors = [a.get("name", "") for a in e.get("authors", [])]
                last_name = author_name.split()[-1].lower()
                if not any(last_name in ea.lower() for ea in entry_authors):
                    continue
                pub_dt = today
                if e.get("published_parsed"):
                    pub_dt = dt.date.fromtimestamp(calendar.timegm(e.published_parsed)).isoformat()
                if pub_dt < cutoff_date:
                    continue
                abstract = clean(e.get("summary"), 2500)
                new_items.append({
                    "id": pid, "title": title, "authors": ", ".join(entry_authors[:6]),
                    "pub_date": pub_dt, "link": f"https://arxiv.org/abs/{aid}",
                    "pdf_url": f"https://arxiv.org/pdf/{aid}.pdf", "abstract": abstract,
                    "source_tag": "author", "badge_text": f"Любимый автор: {author_name}",
                    "why_ru": f"Новая работа отслеживаемого автора ({author_name})."
                })
                existing_ids.add(pid)
                existing_titles.add(nt)
        except Exception as e:
            print(f"Ошибка проверки автора {author_name}: {e}")
        time.sleep(2)

    for op in own_papers:
        my_title = op["title"]
        my_authors = op["authors"] or ""
        oa_id = op["openalex_id"] or ""
        s2_id = op["s2_id"] or ""

        if oa_id:
            try:
                url = f"https://api.openalex.org/works?filter=cites:{oa_id}&sort=publication_date:desc&per-page=10"
                data = smart_http_get(url, timeout=20).json()
                for w in data.get("results", []):
                    w_title = clean(w.get("title") or "", 350)
                    nt = norm_str(w_title)
                    if not w_title or nt in existing_titles:
                        continue
                    wid = (w.get("id") or "").split("/")[-1]
                    pid = f"oa:{wid}"
                    if pid in existing_ids:
                        continue
                    w_auth = ", ".join(a.get("author", {}).get("display_name", "") for a in w.get("authorships", [])[:6])
                    pub_dt = w.get("publication_date") or today
                    link = w.get("doi") or (w.get("primary_location") or {}).get("landing_page_url") or f"https://openalex.org/{wid}"
                    pdf_u = (w.get("open_access") or {}).get("oa_url") or ""
                    new_items.append({
                        "id": pid, "title": w_title, "authors": w_auth,
                        "pub_date": pub_dt, "link": link, "pdf_url": pdf_u,
                        "abstract": f"Статья цитирует работу «{my_title}».",
                        "source_tag": "citation", "badge_text": f"Цитата: «{my_title[:45]}»",
                        "why_ru": f"Официально цитирует вашу статью «{my_title}» (OpenAlex)."
                    })
                    existing_ids.add(pid)
                    existing_titles.add(nt)
            except Exception:
                pass

        if s2_id:
            try:
                url = f"https://api.semanticscholar.org/graph/v1/paper/{s2_id}/citations?fields=title,authors,abstract,url,openAccessPdf,publicationDate&limit=10"
                data = smart_http_get(url, timeout=20).json()
                for item in data.get("data", []):
                    cw = item.get("citingPaper") or {}
                    w_title = clean(cw.get("title") or "", 350)
                    nt = norm_str(w_title)
                    if not w_title or nt in existing_titles:
                        continue
                    cid = cw.get("paperId") or nt[:20]
                    pid = f"s2:{cid}"
                    if pid in existing_ids:
                        continue
                    w_auth = ", ".join(a.get("name", "") for a in cw.get("authors", [])[:6])
                    pub_dt = cw.get("publicationDate") or today
                    link = cw.get("url") or f"https://www.semanticscholar.org/paper/{cid}"
                    pdf_u = (cw.get("openAccessPdf") or {}).get("url") or ""
                    abstr = clean(cw.get("abstract") or f"Цитирует статью «{my_title}».", 2500)
                    new_items.append({
                        "id": pid, "title": w_title, "authors": w_auth,
                        "pub_date": pub_dt, "link": link, "pdf_url": pdf_u,
                        "abstract": abstr,
                        "source_tag": "citation", "badge_text": f"Цитата: «{my_title[:45]}»",
                        "why_ru": f"Цитирует вашу статью «{my_title}» (Semantic Scholar)."
                    })
                    existing_ids.add(pid)
                    existing_titles.add(nt)
            except Exception:
                pass

        first_author_surname = ""
        if my_authors.strip():
            first_author_surname = my_authors.split(",")[0].strip().split()[-1]
        if len(my_title) >= 15 and first_author_surname:
            q = f'all:"{my_title}" AND all:"{first_author_surname}"'
            url = "https://export.arxiv.org/api/query?" + urllib.parse.urlencode({
                "search_query": q, "start": 0, "max_results": 5, "sortBy": "submittedDate", "sortOrder": "descending"
            })
            try:
                r = smart_http_get(url, timeout=20)
                feed = feedparser.parse(r.content)
                for e in feed.entries:
                    raw_id = e.get("id") or ""
                    if "/abs/" not in raw_id:
                        continue
                    aid = re.sub(r"v\d+$", "", raw_id.split("/abs/")[-1])
                    pid = f"arxiv:{aid}"
                    w_title = clean(e.get("title"), 350)
                    nt = norm_str(w_title)
                    if pid in existing_ids or nt in existing_titles or nt == norm_str(my_title):
                        continue
                    entry_authors = ", ".join(a.get("name", "") for a in e.get("authors", [])[:6])
                    pub_dt = today
                    if e.get("published_parsed"):
                        pub_dt = dt.date.fromtimestamp(calendar.timegm(e.published_parsed)).isoformat()
                    abstr = clean(e.get("summary"), 2500)
                    new_items.append({
                        "id": pid, "title": w_title, "authors": entry_authors,
                        "pub_date": pub_dt, "link": f"https://arxiv.org/abs/{aid}",
                        "pdf_url": f"https://arxiv.org/pdf/{aid}.pdf", "abstract": abstr,
                        "source_tag": "citation", "badge_text": f"Цитата: «{my_title[:45]}»",
                        "why_ru": f"Цитирует вашу статью «{my_title}» и автора {first_author_surname}."
                    })
                    existing_ids.add(pid)
                    existing_titles.add(nt)
            except Exception:
                pass
            time.sleep(2)

    for it in new_items[:12]:
        try:
            summary_ru, tags_str, _ = generate_detailed_summary_tags_queries(it["title"], it["abstract"])
        except Exception:
            summary_ru, tags_str = "", ""
        with get_db() as con:
            con.execute("""INSERT OR IGNORE INTO papers_queue
                (id, title, authors, pub_date, link, pdf_url, abstract, summary_ru, why_ru, deep_dive_ru,
                 status, source_tag, badge_text, queries_json, score, priority, topic_tags, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', 'suggested', ?, ?, '[]', 5, 2, ?, ?, ?)""",
                (it["id"], it["title"], it["authors"], it["pub_date"], it["link"], it["pdf_url"],
                 it["abstract"], summary_ru, it["why_ru"], it["source_tag"], it["badge_text"], tags_str, today, today))
            con.commit()
            added_count += 1

    return added_count

app = FastAPI(title="Academic Paper Queue & Radar")
import portal_auth
app.add_middleware(portal_auth.PortalAuthMiddleware, site_title="Научный Радар и Статьи")

@app.get("/api/ui_fonts")
def api_get_ui_fonts():
    return ui_fonts.get_payload()


@app.get("/api/state")
def api_state(req: Request, include_rejected: int = Query(0)):
    ckey = bool(include_rejected)
    now = time.time()
    with _STATE_CACHE_LOCK:
        hit = _STATE_CACHE.get(ckey)
        if hit and (now - hit[0]) < 4.0:
            return _negotiate_bytes(req, hit[1], hit[2], hit[3], "application/json")
    where_sql = "" if ckey else "WHERE status != 'rejected'"
    with get_db() as con:
        papers = [dict(r) for r in con.execute(f"""
            SELECT id, title, authors, pub_date, link, pdf_url, summary_ru, why_ru,
                   status, source_tag, badge_text, score, priority, topic_tags, enriched,
                   COALESCE(est_minutes, 0) AS est_minutes, COALESCE(page_count, 0) AS page_count,
                   created_at, updated_at,
                   CASE WHEN length(COALESCE(deep_dive_ru, '')) > 0 THEN 1 ELSE 0 END AS has_deep_dive,
                   CASE WHEN COALESCE(deep_dive_ru, '') LIKE '⏳%' THEN 1 ELSE 0 END AS deep_dive_queued,
                   length(COALESCE(deep_dive_ru, '')) AS deep_dive_len,
                   CASE WHEN length(COALESCE(abstract, '')) > 0 THEN 1 ELSE 0 END AS has_abstract
            FROM papers_queue
            {where_sql}
            ORDER BY CASE WHEN status='queued' THEN COALESCE(priority, 2) ELSE 0 END DESC,
                     updated_at DESC, score DESC
        """)]
        counts = {r["status"]: int(r["cnt"]) for r in con.execute("SELECT status, count(*) AS cnt FROM papers_queue GROUP BY status")}
        authors = [dict(r) for r in con.execute("SELECT * FROM fav_authors ORDER BY name")]
        own = [dict(r) for r in con.execute("SELECT * FROM own_papers ORDER BY added_date DESC")]
    raw_b = json.dumps({"papers": papers, "counts": counts, "has_rejected": ckey, "authors": authors, "own_papers": own}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz_b = _gz_mod.compress(raw_b, compresslevel=6)
    etag = _make_etag(raw_b)
    with _STATE_CACHE_LOCK:
        _STATE_CACHE[ckey] = (time.time(), raw_b, gz_b, etag)
    return _negotiate_bytes(req, raw_b, gz_b, etag, "application/json")


@app.get("/api/paper/detail")
def api_paper_detail(id: str):
    with get_db() as con:
        row = con.execute("SELECT id, abstract, deep_dive_ru FROM papers_queue WHERE id=?", (id,)).fetchone()
        if not row:
            raise HTTPException(404, "Paper not found")
        return dict(row)

@app.post("/api/paper/status")
def update_paper_status(id: str = Form(...), status: str = Form(...), priority: int = Form(2)):
    if status not in {"suggested", "queued", "read", "rejected"}:
        raise HTTPException(400, "Invalid status")
    prio = max(1, min(3, int(priority)))
    today = dt.date.today().isoformat()
    with get_db() as con:
        row = con.execute("SELECT * FROM papers_queue WHERE id=?", (id,)).fetchone()
        if not row:
            raise HTTPException(404, "Paper not found")
        qjson = row["queries_json"] or "[]"
        t_tags = row["topic_tags"] or ""
        if status == "read" and (not qjson or qjson == "[]"):
            try:
                _, new_tags, queries = generate_detailed_summary_tags_queries(row["title"], row["abstract"] or row["summary_ru"])
                qjson = json.dumps(queries, ensure_ascii=False)
                if new_tags and not t_tags:
                    t_tags = new_tags
            except Exception:
                qjson = "[]"
        con.execute("UPDATE papers_queue SET status=?, priority=?, queries_json=?, topic_tags=?, updated_at=? WHERE id=?",
                    (status, prio, qjson, t_tags, today, id))
        con.execute("INSERT OR IGNORE INTO seen VALUES (?, ?)", (id, today))
        con.commit()
    _invalidate_state_cache()
    if status == "queued" and not int(row["est_minutes"] or 0):
        threading.Thread(target=estimate_paper_duration, args=(dict(row),), daemon=True).start()
    return {"ok": True, "status": status, "priority": prio}


@app.post("/api/papers/clear_suggested")
def clear_suggested_papers(tag: str = Form("")):
    today = dt.date.today().isoformat()
    tag_clean = (tag or "").strip()
    with get_db() as con:
        rows = con.execute("SELECT id, topic_tags FROM papers_queue WHERE status='suggested'").fetchall()
        target_ids = []
        for r in rows:
            if tag_clean:
                tags_set = {x.strip() for x in (r["topic_tags"] or "").split(",") if x.strip()}
                if tag_clean not in tags_set:
                    continue
            target_ids.append(r["id"])
        if target_ids:
            con.executemany(
                "UPDATE papers_queue SET status='rejected', updated_at=? WHERE id=?",
                [(today, pid) for pid in target_ids],
            )
            con.executemany(
                "INSERT OR IGNORE INTO seen VALUES (?, ?)",
                [(pid, today) for pid in target_ids],
            )
            con.commit()
    _invalidate_state_cache()
    return {"ok": True, "cleared": len(target_ids)}

def execute_deep_dive_sync(id: str, allow_fallback: bool = False):
    with get_db() as con:
        row = con.execute("SELECT * FROM papers_queue WHERE id=?", (id,)).fetchone()
        if not row:
            return ""
    pdf_url = row["pdf_url"] or ""
    link = row["link"] or ""
    if not pdf_url and "arxiv.org/abs/" in link:
        aid = link.split("/abs/")[-1].strip("/")
        pdf_url = f"https://arxiv.org/pdf/{aid}.pdf"

    full_text = ""
    if pdf_url:
        try:
            if pdf_url.startswith("http"):
                r = smart_http_get(pdf_url, timeout=45)
                reader = PdfReader(io.BytesIO(r.content))
            else:
                reader = PdfReader(pdf_url)
            pages = [page.extract_text() or "" for page in reader.pages[:18]]
            full_text = clean("\n".join(pages), 35000)
        except Exception as e:
            full_text = f"(Не удалось скачать полный PDF ({e}), разбор по расширенным метаданным)\n" + (row["abstract"] or row["summary_ru"])
    else:
        full_text = row["abstract"] or row["summary_ru"]

    sys_p = (
        "Ты ведущий математик-рецензент. Тебе дан текст научной статьи. "
        "Сделай подробный, структурный разбор статьи на русском языке в чистом формате **Markdown** "
        "(используй подзаголовки `###`, списки, жирный шрифт `**...**`).\n"
        "ВАЖНО: Все математические формулы, переменные, операторы, оценки сложности и уравнения обязательно оформляй "
        "в синтаксисе LaTeX через `$...$` (строчные) и `$$...$$` (выносные формулы)!\n\n"
        "Структура разбора:\n"
        "### 1. Постановка задачи и мотивация\nКакую проблему решают авторы и почему старые подходы не работали.\n"
        "### 2. Формальная модель и определения\nКакие математические объекты (игры, графы, гиперграфы, правила голосования, аксиомы) вводятся.\n"
        "### 3. Главные результаты и теоремы\nЧто именно доказано (точные формулировки, границы, классы сложности, аппроксимации, существование равновесий).\n"
        "### 4. Идея доказательств и алгоритмов\nЗа счёт какого математического приёма, редукции или конструкции получается результат.\n"
        "### 5. Выводы и открытые вопросы\nЧто можно развить дальше."
    )
    try:
        llm_router.EXHAUSTED_MODELS.clear()
        llm_router.EXHAUSTED_MODEL_IDS.clear()
        deep_text = llm_router.call_llm_sequential(
            sys_p,
            f"Название: {row['title']}\nАвторы: {row['authors']}\n\nТекст статьи:\n{full_text}",
            tier="math",
            task_name=f"Разбор PDF: {row['title'][:45]}",
            only_elite=(not allow_fallback),
            notify_logs=True,
            allow_paid=bool(allow_fallback),
        )
    except llm_router.EliteBusyError:
        deep_text = (
            "⏳ **В очереди на глубокий разбор у флагмана (`Gemini-4-Hydrogen`):**\n"
            "Прямо сейчас элитные модели Google перегружены (503/429). Фоновый охотник проверяет их каждый час "
            "и автоматически заполнит этот разбор, как только откроется окно!"
        )
    with get_db() as con:
        con.execute("UPDATE papers_queue SET deep_dive_ru=? WHERE id=?", (deep_text, id))
        con.commit()
    _invalidate_state_cache()
    return deep_text

@app.post("/api/paper/deep_dive")
def deep_dive_paper(id: str = Form(...)):
    with get_db() as con:
        row = con.execute("SELECT * FROM papers_queue WHERE id=?", (id,)).fetchone()
        if not row:
            raise HTTPException(404, "Paper not found")
        if row["deep_dive_ru"] and len(row["deep_dive_ru"]) > 100 and not row["deep_dive_ru"].startswith("⏳"):
            return {"deep_dive_ru": row["deep_dive_ru"]}
        placeholder = (
            "⏳ **В очереди на глубокий разбор у флагмана (`Gemini-4-Hydrogen`):**\n"
            "Запрос принят! Проверяю доступность `Gemini-4-Hydrogen` в фоновом режиме (все подробности в комнате логов Matrix)..."
        )
        con.execute("UPDATE papers_queue SET deep_dive_ru=? WHERE id=?", (placeholder, id))
        con.commit()

    llm_router.send_log_to_matrix(
        f"📥 **Запрошен глубокий разбор PDF на сайте:**\n"
        f"- Статья: **«{row['title']}»** (`{id}`)\n"
        f"- Статус: добавлено в очередь, запускаю проверку элитных моделей (`Gemini-4-Hydrogen` -> `3.8-Flash` -> `3.7-Flash`)..."
    )
    threading.Thread(target=execute_deep_dive_sync, args=(id, False), daemon=True).start()
    _invalidate_state_cache()
    return {"deep_dive_ru": placeholder}


@app.post("/api/paper/add")
async def add_paper_manual(
    target_status: str = Form("queued"),
    priority: int = Form(2),
    arxiv_url: str = Form(""),
    file: UploadFile = File(None)
):
    today = dt.date.today().isoformat()
    title, authors, pub_date, link, pdf_url, abstract, tags_str = "", "", today, "", "", "", ""
    pid = f"manual:{int(time.time())}"

    if file and file.filename:
        dest = UPLOAD_DIR / file.filename
        content = await file.read()
        dest.write_bytes(content)
        reader = PdfReader(io.BytesIO(content))
        raw_text = clean("\n".join((p.extract_text() or "") for p in reader.pages[:4]), 8000)
        sys_p = (
            "Извлеки из начала научной статьи её точное название, авторов через запятую и год публикации, "
            "составь подробное саммари на русском в формате Markdown с формулами в $...$ (3 раздела: постановка, модель, результаты), "
            "выбери 2-4 тега темы (например comsoc, game theory, fair division, hypergraphs, mechanism design, recsys, voting, complexity) "
            "и 2 запроса для arXiv API. "
            'Ответь строго JSON: {"title": "...", "authors": "...", "year": "...", "summary_ru": "...", "tags": ["..."], "queries": ["...", "..."]}'
        )
        res = parse_json_obj(call_llm(sys_p, raw_text), {})
        title = res.get("title") or pathlib.Path(file.filename).stem
        authors = res.get("authors") or "Авторы не указаны"
        if res.get("year"):
            pub_date = str(res["year"])
        summary_ru = res.get("summary_ru") or ""
        tags_str = ", ".join(re.sub(r"[^a-z0-9 &_-]", "", str(t).lower()).strip() for t in (res.get("tags") or []) if t)
        queries = res.get("queries", [])
        pdf_url = str(dest)
        abstract = raw_text[:1500]
        pid = f"upload:{file.filename}"
    elif arxiv_url.strip():
        m = re.search(r"(\d{4}\.\d{4,5})", arxiv_url)
        if not m:
            raise HTTPException(400, "Укажите корректную ссылку или ID arXiv (например, 2611.17312)")
        aid = m.group(1)
        pid = f"arxiv:{aid}"
        api_u = f"https://export.arxiv.org/api/query?id_list={aid}"
        r = smart_http_get(api_u, timeout=20)
        feed = feedparser.parse(r.content)
        if not feed.entries:
            raise HTTPException(404, "Статья не найдена на arXiv")
        e = feed.entries[0]
        title = clean(e.get("title"), 350)
        authors = ", ".join(a.get("name", "") for a in e.get("authors", [])[:6])
        if e.get("published_parsed"):
            pub_date = dt.date.fromtimestamp(calendar.timegm(e.published_parsed)).isoformat()
        abstract = clean(e.get("summary"), 2500)
        link = f"https://arxiv.org/abs/{aid}"
        pdf_url = f"https://arxiv.org/pdf/{aid}.pdf"
        summary_ru, tags_str, queries = generate_detailed_summary_tags_queries(title, abstract)
    else:
        raise HTTPException(400, "Укажите ссылку arXiv или выберите PDF-файл")

    qjson = json.dumps(queries, ensure_ascii=False) if target_status == "read" else "[]"
    with get_db() as con:
        con.execute("""INSERT OR REPLACE INTO papers_queue
            (id, title, authors, pub_date, link, pdf_url, abstract, summary_ru, why_ru, deep_dive_ru,
             status, source_tag, badge_text, queries_json, score, priority, topic_tags, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'Добавлено вручную.', '', ?, 'manual', 'Добавлено вручную', ?, 5, ?, ?, ?, ?)""",
            (pid, title, authors, pub_date, link, pdf_url, abstract, summary_ru, target_status, qjson, int(priority), tags_str, today, today))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}

@app.post("/api/author/add")
def add_author(name: str = Form(...)):
    name = name.strip()
    if not name:
        raise HTTPException(400, "Empty name")
    with get_db() as con:
        con.execute("INSERT OR IGNORE INTO fav_authors (name, added_date) VALUES (?, ?)", (name, dt.date.today().isoformat()))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}

@app.post("/api/author/delete")
def delete_author(id: int = Form(...)):
    with get_db() as con:
        con.execute("DELETE FROM fav_authors WHERE id=?", (id,))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}

@app.post("/api/own_paper/add")
async def add_own_paper(
    title: str = Form(""),
    authors: str = Form(""),
    file: UploadFile = File(None)
):
    today = dt.date.today().isoformat()
    fname = ""
    if file and file.filename:
        fname = file.filename
        dest = UPLOAD_DIR / f"own_{fname}"
        content = await file.read()
        dest.write_bytes(content)
        if not title.strip():
            reader = PdfReader(io.BytesIO(content))
            raw_text = clean("\n".join((p.extract_text() or "") for p in reader.pages[:2]), 4000)
            sys_p = 'Извлеки из начала статьи точное оригинальное название и список авторов через запятую. Ответь строго JSON: {"title": "...", "authors": "..."}'
            res = parse_json_obj(call_llm(sys_p, raw_text), {})
            title = res.get("title") or pathlib.Path(fname).stem
            authors = authors.strip() or res.get("authors") or ""

    if not title.strip():
        raise HTTPException(400, "Укажите название вашей статьи или загрузите её PDF")

    oa_id, s2_id = resolve_own_paper_ids(title.strip(), authors.strip())
    with get_db() as con:
        con.execute("""INSERT OR REPLACE INTO own_papers (title, authors, openalex_id, s2_id, filename, added_date)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (title.strip(), authors.strip(), oa_id, s2_id, fname, today))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True, "openalex_id": oa_id, "s2_id": s2_id}

@app.post("/api/own_paper/delete")
def delete_own_paper(id: int = Form(...)):
    with get_db() as con:
        con.execute("DELETE FROM own_papers WHERE id=?", (id,))
        con.commit()
    _invalidate_state_cache()
    return {"ok": True}

@app.post("/api/radar/run")
def run_radar_now():
    added = scan_authors_and_citations()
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
<title>Научный Радар и Очередь Статей</title>
<link rel="stylesheet" href="/static/katex/katex.min.css?v=0.16.11">
<script defer src="/static/katex/katex.min.js?v=0.16.11"></script>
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
  * { box-sizing: border-box; }
  :root { --app-font: system-ui, -apple-system, "Segoe UI", sans-serif; }
  body { margin: 0; font-family: var(--app-font); background: var(--bg); color: var(--text); line-height: 1.58; }
  button, input, select { font-family: inherit; }
  header { background: var(--panel); border-bottom: 1px solid var(--border); padding: 12px 20px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; }
  h1 { margin: 0; font-size: 1.15rem; font-weight: 650; display: flex; align-items: center; gap: 10px; }
  .head-controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .tabs { display: flex; flex-wrap: wrap; gap: 8px; padding: 12px 20px; background: var(--bg); border-bottom: 1px solid var(--border); position: sticky; top: 0; z-index: 10; }
  .tab { background: var(--panel); color: var(--text); border: 1px solid var(--border); padding: 7px 13px; border-radius: 6px; cursor: pointer; font-weight: 500; font-size: 0.9rem; display: inline-flex; align-items: center; gap: 7px; }
  .tab.active { background: var(--accent); color: var(--on-accent); border-color: var(--accent); font-weight: 650; }
  .cnt { background: var(--dim-bg); padding: 1px 7px; border-radius: 99px; font-size: 0.78rem; }
  .tag-filter-bar { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 14px; align-items: center; }
  .tag-pill { background: var(--panel); color: var(--sub); border: 1px solid var(--border); padding: 3px 9px; border-radius: 99px; font-size: 0.78rem; cursor: pointer; font-weight: 500; }
  .tag-pill:hover, .tag-pill.active { border-color: var(--accent); color: var(--accent); background: color-mix(in srgb, var(--accent) 12%, transparent); }
  main { max-width: 1100px; margin: 0 auto; padding: 18px; }
  .card { content-visibility: auto; contain-intrinsic-size: 0 92px; background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 15px 18px; margin-bottom: 12px; transition: border-color 0.12s; }
  .card:hover { border-color: var(--accent); }
  .card-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 14px; cursor: pointer; user-select: none; }
  .title { font-size: 1.05rem; font-weight: 650; color: var(--text); margin: 0 0 8px 0; line-height: 1.4; }
  .meta { font-size: 0.84rem; color: var(--sub); display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }
  .meta-item { display: inline-flex; align-items: center; gap: 5px; }
  .badge { padding: 2px 8px; border-radius: 4px; font-size: 0.75rem; font-weight: 600; display: inline-flex; align-items: center; gap: 5px; }
  .badge-citation { background: color-mix(in srgb, var(--purple) 15%, transparent); color: var(--purple); border: 1px solid var(--purple); }
  .badge-author { background: color-mix(in srgb, var(--amber) 15%, transparent); color: var(--amber); border: 1px solid var(--amber); }
  .badge-topic { background: color-mix(in srgb, var(--green) 15%, transparent); color: var(--green); border: 1px solid var(--green); }
  .badge-manual { background: color-mix(in srgb, var(--accent) 15%, transparent); color: var(--accent); border: 1px solid var(--accent); }
  .badge-prio-3 { background: color-mix(in srgb, var(--red) 18%, transparent); color: var(--red); border: 1px solid var(--red); }
  .badge-prio-2 { background: color-mix(in srgb, var(--amber) 16%, transparent); color: var(--amber); border: 1px solid var(--amber); }
  .badge-prio-1 { background: color-mix(in srgb, var(--sub) 14%, transparent); color: var(--sub); border: 1px solid var(--border); }
  .topic-chip { background: var(--panel); color: var(--muted); border: 1px solid var(--border); padding: 1px 7px; border-radius: 4px; font-size: 0.74rem; font-family: monospace; }
  .expand-label { color: var(--muted); font-size: 0.82rem; white-space: nowrap; display: inline-flex; align-items: center; gap: 5px; padding-top: 2px; }
  .details { display: none; margin-top: 14px; padding-top: 14px; border-top: 1px solid var(--border); }
  .card.open .details { display: block; }
  .md-content p { margin: 0 0 10px 0; }
  .md-content p:last-child { margin-bottom: 0; }
  .md-content h1, .md-content h2, .md-content h3, .md-content h4 { margin: 12px 0 6px 0; font-size: 0.98rem; color: var(--accent); }
  .md-content h3:first-child { margin-top: 0; }
  .md-content ul, .md-content ol { margin: 6px 0 10px 0; padding-left: 22px; }
  .md-content li { margin-bottom: 4px; }
  .summary-box { background: var(--dim-bg); padding: 14px 16px; border-radius: 6px; border-left: 3px solid var(--accent); margin-bottom: 12px; font-size: 0.94rem; }
  .deep-box { background: var(--dim-bg); padding: 14px 16px; border-radius: 6px; border-left: 3px solid var(--green); margin-top: 12px; font-size: 0.93rem; }
  .actions { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 12px; align-items: center; }
  .prio-group { display: inline-flex; align-items: center; gap: 5px; background: var(--bg); padding: 3px 6px; border-radius: 6px; border: 1px solid var(--border); }
  button, .btn { background: var(--panel); color: var(--text); border: 1px solid var(--border); padding: 6px 12px; border-radius: 5px; cursor: pointer; font-size: 0.84rem; text-decoration: none; display: inline-flex; align-items: center; gap: 6px; }
  button:hover, .btn:hover { border-color: var(--accent); color: var(--accent); }
  .btn-green { border-color: var(--green); color: var(--green); }
  .btn-amber { border-color: var(--amber); color: var(--amber); }
  .btn-red { border-color: var(--red); color: var(--red); }
  .btn-purple { border-color: var(--purple); color: var(--purple); }
  .form-box { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; margin-bottom: 16px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }
  input, select { background: var(--bg); color: var(--text); border: 1px solid var(--border); padding: 7px 11px; border-radius: 5px; font-size: 0.88rem; }
  input[type="text"] { flex: 1; min-width: 200px; }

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
    <svg class="ico" style="width:20px;height:20px" viewBox="0 0 24 24"><path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20"/><path d="M6.5 2H20v20H6.5A2.5 2.5 0 0 1 4 19.5v-15A2.5 2.5 0 0 1 6.5 2z"/></svg>
    Научный Радар и Очередь Статей
  </h1>
  <div class="head-controls">
    <a class="btn" href="https://plan.example.com">План и Календарь</a>
    <a class="btn" href="https://culture.example.com">Кино и Музыка</a>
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
    <button class="btn-purple" onclick="runRadar(this)">
      <svg class="ico" viewBox="0 0 24 24"><polyline points="23 4 23 10 17 10"/><polyline points="1 20 1 14 7 14"/><path d="M3.51 9a9 9 0 0 1 14.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0 0 20.49 15"/></svg>
      <span>Проверить авторов и цитаты</span>
    </button>
  </div>
</header>

<div class="tabs">
  <button class="tab active" onclick="setTab('suggested')" id="tab-suggested">
    <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="16"/><line x1="8" y1="12" x2="16" y2="12"/></svg>
    Предложения <span class="cnt" id="cnt-suggested">0</span>
  </button>
  <button class="tab" onclick="setTab('queued')" id="tab-queued">
    <svg class="ico" viewBox="0 0 24 24"><path d="M19 21l-7-5-7 5V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2z"/></svg>
    В очереди <span class="cnt" id="cnt-queued">0</span>
  </button>
  <button class="tab" onclick="setTab('read')" id="tab-read">
    <svg class="ico" viewBox="0 0 24 24"><polyline points="20 6 9 17 4 12"/></svg>
    Прочитано (База ИИ) <span class="cnt" id="cnt-read">0</span>
  </button>
  <button class="tab" onclick="setTab('rejected')" id="tab-rejected">
    <svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>
    Не подошло <span class="cnt" id="cnt-rejected">0</span>
  </button>
  <button class="tab" onclick="setTab('authors')" id="tab-authors">
    <svg class="ico" viewBox="0 0 24 24"><path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M23 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/></svg>
    Любимые авторы <span class="cnt" id="cnt-authors">0</span>
  </button>
  <button class="tab" onclick="setTab('own')" id="tab-own">
    <svg class="ico" viewBox="0 0 24 24"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="16" y1="13" x2="8" y2="13"/><line x1="16" y1="17" x2="8" y2="17"/></svg>
    Мои статьи (Цитаты) <span class="cnt" id="cnt-own">0</span>
  </button>
</div>

<main>
  <div id="add-paper-bar" class="form-box">
    <strong>Добавить статью:</strong>
    <input type="text" id="inp-arxiv" placeholder="Ссылка или ID arXiv (напр. 2611.17312)">
    <span>или PDF:</span>
    <input type="file" id="inp-pdf" accept=".pdf">
    <select id="inp-target">
      <option value="queued:3">В очередь (Высокий приоритет)</option>
      <option value="queued:2" selected>В очередь (Средний приоритет)</option>
      <option value="queued:1">В очередь (Низкий приоритет)</option>
      <option value="read:2">Сразу в «Прочитано» (индексировать)</option>
    </select>
    <button class="btn-green" onclick="addManualPaper(this)">Добавить</button>
  </div>

  <div id="tag-bar" class="tag-filter-bar"></div>
  <div id="content"></div>
</main>

<script>
const ICONS = {
  user: '<svg class="ico" viewBox="0 0 24 24"><path d="M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/></svg>',
  calendar: '<svg class="ico" viewBox="0 0 24 24"><rect x="3" y="4" width="18" height="18" rx="2" ry="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>',
  tag: '<svg class="ico" viewBox="0 0 24 24"><path d="M20.59 13.41l-7.17 7.17a2 2 0 0 1-2.83 0L2 12V2h10l8.59 8.59a2 2 0 0 1 0 2.82z"/><line x1="7" y1="7" x2="7.01" y2="7"/></svg>',
  bookmark: '<svg class="ico" viewBox="0 0 24 24"><path d="M19 21l-7-5-7 5V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2z"/></svg>',
  check: '<svg class="ico" viewBox="0 0 24 24"><polyline points="20 6 9 17 4 12"/></svg>',
  x: '<svg class="ico" viewBox="0 0 24 24"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>',
  doc: '<svg class="ico" viewBox="0 0 24 24"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/></svg>',
  copy: '<svg class="ico" viewBox="0 0 24 24"><rect x="9" y="9" width="13" height="13" rx="2" ry="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',
  link: '<svg class="ico" viewBox="0 0 24 24"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>',
  chev: '<svg class="ico" viewBox="0 0 24 24"><polyline points="6 9 12 15 18 9"/></svg>'
};

let STATE = { papers: [], authors: [], own_papers: [] };
let CUR_TAB = 'suggested';
let CUR_TAG = '';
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
  const p = P[t] || P['everforest'];
  const inner = `<path d="M15 19c6 0 13 2 17 6 4-4 11-6 17-6v28c-6 0-13 2-17 6-4-4-11-6-17-6V19z" fill="none" stroke="${p.fg}" stroke-width="3.6" stroke-linejoin="round"/><path d="M32 25v27" stroke="${p.fg}" stroke-width="3"/><path d="M39 18v15l4-3 4 3V18" fill="${p.acc}"/>`;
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
setTheme(localStorage.getItem('papers_theme') || 'everforest');

function esc(s) {
  const d = document.createElement('div'); d.textContent = s || ''; return d.innerHTML;
}

// Рендеринг строчного LaTeX ($...$) внутри заголовков статей
function renderTitleMath(str) {
  if (!str) return '';
  let s = esc(str);
  if (window.katex) {
    s = s.replace(/\$([^\$\n]+?)\$/g, (_, tex) => {
      try { return katex.renderToString(tex, {displayMode: false, throwOnError: false}); }
      catch(e) { return '$' + tex + '$'; }
    });
  }
  return s;
}

// Безопасный рендеринг Markdown + LaTeX ($...$ и $$...$$) без поломки нижних индексов _
function renderMarkdownMath(md) {
  if (!md) return '';
  const mathBlocks = [];
  let safeMd = md.replace(/\$\$([\s\S]+?)\$\$/g, (_, tex) => {
    const id = mathBlocks.length;
    mathBlocks.push({tex, display: true});
    return `@@MATHBLOCK_${id}@@`;
  }).replace(/\\\[([\s\S]+?)\\\]/g, (_, tex) => {
    const id = mathBlocks.length;
    mathBlocks.push({tex, display: true});
    return `@@MATHBLOCK_${id}@@`;
  }).replace(/\$([^\$\n]+?)\$/g, (_, tex) => {
    const id = mathBlocks.length;
    mathBlocks.push({tex, display: false});
    return `@@MATHBLOCK_${id}@@`;
  }).replace(/\\\(([^\n]+?)\\\)/g, (_, tex) => {
    const id = mathBlocks.length;
    mathBlocks.push({tex, display: false});
    return `@@MATHBLOCK_${id}@@`;
  });

  let htmlOut = window.marked ? marked.parse(safeMd) : `<div style="white-space:pre-line">${esc(safeMd)}</div>`;

  htmlOut = htmlOut.replace(/@@MATHBLOCK_(\d+)@@/g, (_, idx) => {
    const item = mathBlocks[Number(idx)];
    if (!item) return '';
    if (window.katex) {
      try { return katex.renderToString(item.tex, {displayMode: item.display, throwOnError: false}); }
      catch(e) { return esc(item.tex); }
    }
    return esc(item.display ? `$$${item.tex}$$` : `$${item.tex}$`);
  });
  return htmlOut;
}

let _LAST_STATE_ETAG = '';
let HAS_REJECTED = false;
const _DETAIL_CACHE = {}; // id -> { sig, abstract, deep_dive_ru }

async function loadState(force = false) {
  const needRej = (CUR_TAB === 'rejected' || HAS_REJECTED) ? 1 : 0;
  const hdrs = (!force && _LAST_STATE_ETAG) ? {'If-None-Match': _LAST_STATE_ETAG} : {};
  const r = await fetch('/api/state?include_rejected=' + needRej, { headers: hdrs });
  if (r.status === 304) return;
  const newEtag = r.headers.get('etag') || '';
  if (!force && newEtag && newEtag === _LAST_STATE_ETAG) return;
  _LAST_STATE_ETAG = newEtag;
  STATE = await r.json();
  HAS_REJECTED = !!STATE.has_rejected;
  (STATE.papers || []).forEach(p => {
    const dc = _DETAIL_CACHE[p.id];
    const sig = `${p.deep_dive_len || 0}:${p.has_abstract ? 1 : 0}`;
    if (dc && dc.sig === sig) {
      p.abstract = dc.abstract;
      p.deep_dive_ru = dc.deep_dive_ru;
    }
  });
  render();
}

async function ensurePaperDetail(id) {
  const p = (STATE.papers || []).find(x => x.id === id);
  if (!p) return;
  if (!p.has_deep_dive && !p.has_abstract) return;
  const sig = `${p.deep_dive_len || 0}:${p.has_abstract ? 1 : 0}`;
  if (_DETAIL_CACHE[id] && _DETAIL_CACHE[id].sig === sig) {
    p.abstract = _DETAIL_CACHE[id].abstract;
    p.deep_dive_ru = _DETAIL_CACHE[id].deep_dive_ru;
    return;
  }
  const r = await fetch('/api/paper/detail?id=' + encodeURIComponent(id));
  if (!r.ok) return;
  const d = await r.json();
  _DETAIL_CACHE[id] = { sig, abstract: d.abstract || '', deep_dive_ru: d.deep_dive_ru || '' };
  p.abstract = d.abstract || '';
  p.deep_dive_ru = d.deep_dive_ru || '';
  render();
}

function setTab(t, histMode = 'push') {
  CUR_TAB = t;
  if (histMode === 'replace') history.replaceState({ tab: t }, '', '#' + t);
  else if (histMode === 'push' && window.location.hash !== '#' + t) history.pushState({ tab: t }, '', '#' + t);
  CUR_TAG = '';
  document.querySelectorAll('.tab').forEach(b => b.classList.remove('active'));
  document.getElementById('tab-' + t).classList.add('active');
  const isPaperTab = ['suggested','queued','read','rejected'].includes(t);
  document.getElementById('add-paper-bar').style.display = isPaperTab ? 'flex' : 'none';
  document.getElementById('tag-bar').style.display = isPaperTab ? 'flex' : 'none';
  if (t === 'rejected' && !HAS_REJECTED) {
    loadState(true);
    return;
  }
  render();
}

function setTagFilter(tag) {
  CUR_TAG = (CUR_TAG === tag) ? '' : tag;
  render();
}

function badgeClass(tag) {
  if (tag === 'citation') return 'badge badge-citation';
  if (tag === 'author') return 'badge badge-author';
  if (tag === 'manual') return 'badge badge-manual';
  return 'badge badge-topic';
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
    ensurePaperDetail(id);
  }
}

// Заменяет кнопку «В очередь» на 3 кнопки выбора приоритета (Высокий / Средний / Низкий)
function showQueuePriorityChoices(btn, id, ev) {
  ev.stopPropagation();
  const wrap = document.createElement('span');
  wrap.className = 'prio-group';
  wrap.onclick = (e) => e.stopPropagation();
  wrap.innerHTML = `
    <span style="font-size:0.78rem;color:var(--sub);margin:0 4px;">Приоритет:</span>
    <button class="btn-red" onclick="moveStatusWithPrio('${esc(id)}','queued',3,event)">Высокий</button>
    <button class="btn-amber" onclick="moveStatusWithPrio('${esc(id)}','queued',2,event)">Средний</button>
    <button class="btn-green" onclick="moveStatusWithPrio('${esc(id)}','queued',1,event)">Низкий</button>
  `;
  btn.replaceWith(wrap);
}

async function moveStatusWithPrio(id, st, prio, ev) {
  ev.stopPropagation();
  const fd = new FormData();
  fd.append('id', id); fd.append('status', st); fd.append('priority', prio);
  await fetch('/api/paper/status', { method: 'POST', body: fd });
  await loadState(true);
}

async function moveStatus(id, st, ev) {
  await moveStatusWithPrio(id, st, 2, ev);
}

async function clearAllSuggested(btn) {
  const label = CUR_TAG ? `все предложения с тегом #${CUR_TAG}` : 'все предложения';
  if (!confirm(`Скрыть ${label} и перенести их в «Не подошло»?`)) return;
  btn.disabled = true;
  try {
    const fd = new FormData();
    if (CUR_TAG) fd.append('tag', CUR_TAG);
    const r = await fetch('/api/papers/clear_suggested', { method: 'POST', body: fd });
    if (!r.ok) { alert('Не удалось очистить предложения'); return; }
    CUR_TAG = '';
    await loadState(true);
  } finally {
    btn.disabled = false;
  }
}

function buildBibtex(p) {
  const authorsRaw = (p.authors && p.authors !== 'Авторы не указаны') ? p.authors : 'Unknown Author';
  const bibAuthors = authorsRaw.split(',').map(s => s.trim()).filter(Boolean).join(' and ');
  const firstSurname = (authorsRaw.split(',')[0].trim().split(/\s+/).pop() || 'paper').toLowerCase().replace(/[^a-z]/g, '') || 'paper';
  const yearMatch = (p.pub_date || '').match(/\b(19\d\d|20\d\d)\b/);
  const year = yearMatch ? yearMatch[1] : new Date().getFullYear().toString();
  const firstWord = ((p.title || '').toLowerCase().match(/[a-z]{4,}/) || ['work'])[0];
  const key = `${firstSurname}${year}${firstWord}`;

  const arxivMatch = (p.id || '').startsWith('arxiv:') ? p.id.split(':')[1] : ((p.link || '').match(/arxiv\.org\/abs\/(\d{4}\.\d{4,5})/) || [])[1];
  if (arxivMatch) {
    return `@article{${key},\n  title = {${p.title}},\n  author = {${bibAuthors}},\n  year = {${year}},\n  eprint = {${arxivMatch}},\n  archivePrefix = {arXiv},\n  url = {https://arxiv.org/abs/${arxivMatch}}\n}`;
  }
  return `@article{${key},\n  title = {${p.title}},\n  author = {${bibAuthors}},\n  year = {${year}}${p.link ? `,\n  url = {${p.link}}` : ''}\n}`;
}

async function copyBibtexById(id, btn, ev) {
  ev.stopPropagation();
  const p = STATE.papers.find(x => x.id === id);
  if (!p) return;
  const bib = buildBibtex(p);
  await navigator.clipboard.writeText(bib);
  const oldHtml = btn.innerHTML;
  btn.innerHTML = ICONS.check + ' <span>BibTeX скопирован</span>';
  setTimeout(() => { btn.innerHTML = oldHtml; }, 1800);
}

async function runDeepDive(id, btn, ev) {
  ev.stopPropagation();
  const orig = btn.innerHTML;
  btn.innerHTML = '<span>Читаю полный PDF (20–40 сек)...</span>';
  btn.disabled = true;
  try {
    const fd = new FormData(); fd.append('id', id);
    const ddr = await fetch('/api/paper/deep_dive', { method: 'POST', body: fd });
    const ddd = await ddr.json().catch(() => ({}));
    OPEN_IDS.add(id);
    delete _DETAIL_CACHE[id];
    await loadState(true);
    if (ddd.deep_dive_ru) {
      const pObj = (STATE.papers || []).find(x => x.id === id);
      if (pObj) { pObj.deep_dive_ru = ddd.deep_dive_ru; render(); }
    }
  } finally {
    btn.innerHTML = orig;
    btn.disabled = false;
  }
}

async function addManualPaper(btn) {
  const u = document.getElementById('inp-arxiv').value.trim();
  const f = document.getElementById('inp-pdf').files[0];
  const [st, prio] = document.getElementById('inp-target').value.split(':');
  if (!u && !f) return alert('Укажите ссылку arXiv или выберите PDF-файл');
  btn.textContent = 'Обработка ИИ...'; btn.disabled = true;
  try {
    const fd = new FormData();
    fd.append('target_status', st);
    fd.append('priority', prio || '2');
    fd.append('arxiv_url', u);
    if (f) fd.append('file', f);
    const r = await fetch('/api/paper/add', { method: 'POST', body: fd });
    if (!r.ok) { const e = await r.json(); alert(e.detail || 'Ошибка'); }
    document.getElementById('inp-arxiv').value = '';
    document.getElementById('inp-pdf').value = '';
    await loadState(true);
  } finally {
    btn.textContent = 'Добавить'; btn.disabled = false;
  }
}

async function runRadar(btn) {
  const orig = btn.innerHTML;
  btn.innerHTML = '<span>Сканирую базы...</span>'; btn.disabled = true;
  try {
    const r = await fetch('/api/radar/run', { method: 'POST' });
    const d = await r.json();
    await loadState(true);
    alert('Проверка завершена. Новых работ добавлено в Предложения: ' + d.added);
  } finally {
    btn.innerHTML = orig; btn.disabled = false;
  }
}

async function addAuthor() {
  const inp = document.getElementById('new-author');
  if (!inp.value.trim()) return;
  const fd = new FormData(); fd.append('name', inp.value.trim());
  await fetch('/api/author/add', { method: 'POST', body: fd });
  inp.value = ''; await loadState(true);
}

async function delAuthor(id) {
  const fd = new FormData(); fd.append('id', id);
  await fetch('/api/author/delete', { method: 'POST', body: fd });
  await loadState(true);
}

async function addOwnPaper(btn) {
  const t = document.getElementById('own-title').value.trim();
  const a = document.getElementById('own-authors').value.trim();
  const f = document.getElementById('own-pdf').files[0];
  if (!t && !f) return alert('Введите название вашей статьи или выберите её PDF');
  btn.textContent = 'Поиск в базах...'; btn.disabled = true;
  try {
    const fd = new FormData();
    fd.append('title', t); fd.append('authors', a);
    if (f) fd.append('file', f);
    await fetch('/api/own_paper/add', { method: 'POST', body: fd });
    await loadState(true);
  } finally {
    btn.textContent = 'Добавить статью'; btn.disabled = false;
  }
}

async function delOwnPaper(id) {
  const fd = new FormData(); fd.append('id', id);
  await fetch('/api/own_paper/delete', { method: 'POST', body: fd });
  await loadState(true);
}

function prioBadge(prio) {
  const p = Number(prio || 2);
  if (p === 3) return '<span class="badge badge-prio-3">Приоритет: Высокий</span>';
  if (p === 1) return '<span class="badge badge-prio-1">Приоритет: Низкий</span>';
  return '<span class="badge badge-prio-2">Приоритет: Средний</span>';
}

function render() {
  for (const st of ['suggested','queued','read','rejected']) {
    const val = (STATE.counts && STATE.counts[st] !== undefined) ? STATE.counts[st] : STATE.papers.filter(p => p.status === st).length;
    document.getElementById('cnt-' + st).textContent = val;
  }
  document.getElementById('cnt-authors').textContent = STATE.authors.length;
  document.getElementById('cnt-own').textContent = STATE.own_papers.length;

  const box = document.getElementById('content');
  const tagBar = document.getElementById('tag-bar');

  if (['suggested','queued','read','rejected'].includes(CUR_TAB)) {
    const tabPapers = STATE.papers.filter(p => p.status === CUR_TAB);

    // Собираем все теги текущей вкладки для панели фильтрации
    const tagCounts = {};
    tabPapers.forEach(p => {
      (p.topic_tags || '').split(',').map(s => s.trim()).filter(Boolean).forEach(t => {
        tagCounts[t] = (tagCounts[t] || 0) + 1;
      });
    });
    const sortedTags = Object.keys(tagCounts).sort((a, b) => tagCounts[b] - tagCounts[a]);
    let list = tabPapers;
    if (CUR_TAG) {
      list = list.filter(p => (p.topic_tags || '').split(',').map(s => s.trim()).includes(CUR_TAG));
    }
    const clearBtnHtml = (CUR_TAB === 'suggested' && list.length > 0)
      ? `<button class="btn-red" style="margin-left:auto;padding:4px 10px;font-size:0.8rem;" onclick="clearAllSuggested(this)">${ICONS.x} <span>Очистить всё (${list.length})</span></button>`
      : '';
    if (sortedTags.length > 0 || clearBtnHtml) {
      const tagsPrefix = sortedTags.length > 0
        ? `<span style="font-size:0.8rem;color:var(--sub);margin-right:4px;">Теги темы:</span>` +
          sortedTags.map(t => `<span class="tag-pill ${CUR_TAG === t ? 'active' : ''}" onclick="setTagFilter('${esc(t)}')">#${esc(t)} (${tagCounts[t]})</span>`).join('')
        : '';
      tagBar.innerHTML = tagsPrefix + clearBtnHtml;
    } else {
      tagBar.innerHTML = '';
    }
    if (CUR_TAB === 'queued') {
      list = [...list].sort((a, b) => (Number(b.priority || 2) - Number(a.priority || 2)));
    }

    if (!list.length) {
      box.innerHTML = '<div class="card">В этой категории пока нет статей.</div>';
      return;
    }

    box.innerHTML = list.map(p => {
      const isOpen = OPEN_IDS.has(p.id) ? 'open' : '';
      const hasFullSummary = p.summary_ru && p.summary_ru.length >= 450;
      const summaryMd = p.summary_ru
        ? (hasFullSummary ? p.summary_ru : p.summary_ru + '\n\n*Подробное саммари догенерируется в фоновом режиме...*')
        : '*Подробное саммари генерируется в фоновом режиме...*';
      const authorsText = p.authors || 'Авторы определяются в фоне...';
      const dateText = p.pub_date || '-';
      const tagsList = (p.topic_tags || '').split(',').map(s => s.trim()).filter(Boolean);
      const tagsHtml = tagsList.map(t => `<span class="topic-chip" onclick="event.stopPropagation();setTagFilter('${esc(t)}')">#${esc(t)}</span>`).join('');

      return `
      <div class="card ${isOpen}">
        <div class="card-head" data-pid="${esc(p.id)}" onclick="toggleCardEl(this, this.getAttribute('data-pid'))">
          <div style="flex:1">
            <div class="title">${renderTitleMath(p.title)}</div>
            <div class="meta">
              ${p.status === 'queued' ? prioBadge(p.priority) : ''}
              <span class="${badgeClass(p.source_tag)}">${ICONS.tag} ${esc(p.badge_text || 'По теме')}</span>
              ${tagsHtml}
              <span class="meta-item">${ICONS.user} ${esc(authorsText)}</span>
              <span class="meta-item">${ICONS.calendar} ${esc(dateText)}</span>
            </div>
          </div>
          <span class="expand-label">${ICONS.chev} Саммари</span>
        </div>
        <div class="details">
          <div class="summary-box md-content">
            <div style="font-weight:700;margin-bottom:8px;color:var(--accent);">Подробное саммари:</div>
            ${renderMarkdownMath(summaryMd)}
            <div style="margin-top:10px;font-size:0.86rem;color:var(--sub);"><em>Контекст отбора: ${renderTitleMath(p.why_ru || '-')}</em></div>
          </div>
          ${p.deep_dive_ru ? `
            <div class="deep-box md-content">
              <div style="font-weight:700;margin-bottom:8px;color:var(--green);">Глубокий разбор полного текста PDF:</div>
              ${renderMarkdownMath(p.deep_dive_ru)}
            </div>` : (p.has_deep_dive ? `<div class="deep-box" style="color:var(--sub);">Загружаю разбор PDF...</div>` : '')}
          ${p.abstract ? `<details style="margin-top:8px;color:var(--sub);font-size:0.86rem;"><summary style="cursor:pointer;">Оригинальный Abstract (EN)</summary><div class="md-content" style="margin-top:6px;">${renderMarkdownMath(p.abstract)}</div></details>` : ''}
          <div class="actions">
            ${p.status !== 'queued' ? `
              <button class="btn-amber" data-pid="${esc(p.id)}" onclick="showQueuePriorityChoices(this, this.getAttribute('data-pid'), event)">
                ${ICONS.bookmark} <span>В очередь</span>
              </button>
            ` : `
              <span class="prio-group" onclick="event.stopPropagation()">
                <span style="font-size:0.78rem;color:var(--sub);margin:0 4px;">Приоритет:</span>
                <button class="${Number(p.priority||2)===3 ? 'btn-red' : ''}" data-pid="${esc(p.id)}" onclick="moveStatusWithPrio(this.getAttribute('data-pid'),'queued',3,event)">Высокий</button>
                <button class="${Number(p.priority||2)===2 ? 'btn-amber' : ''}" data-pid="${esc(p.id)}" onclick="moveStatusWithPrio(this.getAttribute('data-pid'),'queued',2,event)">Средний</button>
                <button class="${Number(p.priority||2)===1 ? 'btn-green' : ''}" data-pid="${esc(p.id)}" onclick="moveStatusWithPrio(this.getAttribute('data-pid'),'queued',1,event)">Низкий</button>
              </span>
            `}
            ${p.status !== 'read' ? `<button class="btn-green" data-pid="${esc(p.id)}" onclick="moveStatus(this.getAttribute('data-pid'),'read',event)">${ICONS.check} <span>Прочитано</span></button>` : ''}
            ${p.status !== 'rejected' ? `<button class="btn-red" data-pid="${esc(p.id)}" onclick="moveStatus(this.getAttribute('data-pid'),'rejected',event)">${ICONS.x} <span>Не подошло</span></button>` : ''}
            <button class="btn-purple" data-pid="${esc(p.id)}" onclick="runDeepDive(this.getAttribute('data-pid'),this,event)">${ICONS.doc} <span>Разбор полного PDF</span></button>
            <button data-pid="${esc(p.id)}" onclick="copyBibtexById(this.getAttribute('data-pid'),this,event)">${ICONS.copy} <span>BibTeX</span></button>
            ${p.link ? `<a class="btn" href="${esc(p.link)}" target="_blank" onclick="event.stopPropagation()">${ICONS.link} <span>Источник / PDF</span></a>` : ''}
          </div>
        </div>
      </div>`;
    }).join('');
  } else if (CUR_TAB === 'authors') {
    box.innerHTML = `
      <div class="form-box">
        <input type="text" id="new-author" placeholder="Имя и фамилия автора на англ. (напр., Piotr Faliszewski, Edith Elkind, Herve Moulin)">
        <button class="btn-green" onclick="addAuthor()">Отслеживать автора</button>
      </div>
      ${STATE.authors.map(a => `
        <div class="card" style="display:flex;justify-content:space-between;align-items:center;">
          <div style="display:flex;align-items:center;gap:8px;">${ICONS.user} <strong>${esc(a.name)}</strong> <span style="color:var(--sub);font-size:0.84rem;margin-left:8px;">добавлен ${esc(a.added_date)}</span></div>
          <button class="btn-red" onclick="delAuthor(${a.id})">${ICONS.x} <span>Удалить</span></button>
        </div>
      `).join('') || '<div class="card">Список отслеживаемых авторов пока пуст.</div>'}
    `;
  } else if (CUR_TAB === 'own') {
    box.innerHTML = `
      <div class="form-box">
        <div style="width:100%;margin-bottom:4px;"><strong>Добавьте свою статью для отслеживания цитирований (исключая однофамильцев):</strong></div>
        <input type="text" id="own-title" placeholder="Точное название вашей статьи (на английском)">
        <input type="text" id="own-authors" placeholder="Авторы через запятую (напр. Ivan Ivanov, Petr Petrov)">
        <span>или PDF:</span>
        <input type="file" id="own-pdf" accept=".pdf">
        <button class="btn-green" onclick="addOwnPaper(this)">Добавить статью</button>
      </div>
      ${STATE.own_papers.map(o => `
        <div class="card" style="display:flex;justify-content:space-between;align-items:center;gap:12px;">
          <div>
            <div class="title">${esc(o.title)}</div>
            <div class="meta">
              <span class="meta-item">${ICONS.user} Авторы: ${esc(o.authors || '-')}</span>
              <span>OpenAlex ID: <code>${esc(o.openalex_id || 'по тексту')}</code></span>
              <span>SemanticScholar ID: <code>${esc(o.s2_id || 'по тексту')}</code></span>
            </div>
          </div>
          <button class="btn-red" onclick="delOwnPaper(${o.id})">${ICONS.x} <span>Удалить</span></button>
        </div>
      `).join('') || '<div class="card">Вы ещё не добавили свои статьи для отслеживания цитирований.</div>'}
    `;
  }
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
  try { _applySiteFontCss('articles', localStorage.getItem('portal_font_articles') || 'system'); } catch {}
  try {
    const r = await fetch('/api/ui_fonts');
    if (r.ok) { const d = await r.json(); _applySiteFontCss('articles', (d.fonts && d.fonts.articles) || 'system'); }
  } catch {}
})();
window.addEventListener('DOMContentLoaded', () => {
  loadState(true);
  setInterval(() => { if (!document.hidden) loadState(false); }, 30000);
  document.addEventListener('visibilitychange', () => { if (!document.hidden) loadState(false); });
});

window.addEventListener('popstate', (ev) => {
  const valid = ['suggested','queued','read','rejected','authors','own'];
  const t = (ev.state && ev.state.tab) || window.location.hash.replace(/^#/, '');
  if (valid.includes(t)) setTab(t, false);
});
(() => {
  const valid = ['suggested','queued','read','rejected','authors','own'];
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
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "articles.ico"), media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})

@app.get("/favicon.svg")
def favicon_svg():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "articles.svg"), media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/apple-touch-icon.png")
def apple_touch_icon():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "articles-180.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-192.png")
def icon_192():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "articles-192.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/icon-512.png")
def icon_512():
    return FileResponse(str(pathlib.Path.home() / "digest" / "icons" / "articles-512.png"), media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})

_HTML_RAW = HTML_PAGE.encode("utf-8")
_HTML_GZ = _gz_mod.compress(_HTML_RAW, compresslevel=6)
_HTML_ETAG = _make_etag(_HTML_RAW)

@app.get("/static/katex/{fpath:path}")
def static_katex(fpath: str, req: Request):
    kbase = (HOME / "static" / "katex").resolve()
    target = (kbase / fpath).resolve()
    if not str(target).startswith(str(kbase)) or not target.is_file():
        raise HTTPException(404, "Not found")
    suf = target.suffix.lower()
    mtype = {".css": "text/css; charset=utf-8", ".js": "application/javascript; charset=utf-8", ".woff2": "font/woff2"}.get(suf, "application/octet-stream")
    ent = _STATIC_ASSETS.get("kx:" + fpath)
    if ent is None:
        raw_b = target.read_bytes()
        gz_b = _gz_mod.compress(raw_b, compresslevel=6) if suf in {".css", ".js"} else None
        ent = (raw_b, gz_b, _make_etag(raw_b))
        _STATIC_ASSETS["kx:" + fpath] = ent
    return _negotiate_bytes(req, ent[0], ent[1], ent[2], mtype, cache_ctrl="public, max-age=31536000, immutable")

@app.get("/static/marked.min.js")
def static_marked(req: Request):
    ent = _STATIC_ASSETS.get("marked")
    if ent is None:
        raw_b = (HOME / "static" / "marked.min.js").read_bytes()
        ent = (raw_b, _gz_mod.compress(raw_b, compresslevel=6), _make_etag(raw_b))
        _STATIC_ASSETS["marked"] = ent
    return _negotiate_bytes(req, ent[0], ent[1], ent[2], "application/javascript; charset=utf-8", cache_ctrl="public, max-age=31536000, immutable")

@app.get("/")
def index(req: Request):
    return _negotiate_bytes(req, _HTML_RAW, _HTML_GZ, _HTML_ETAG, "text/html; charset=utf-8")

if __name__ == "__main__":
    threading.Thread(target=background_worker, daemon=True).start()
    port = int(os.environ.get("PAPERS_PORT", "8095"))
    uvicorn.run(app, host="127.0.0.1", port=port, access_log=False)
