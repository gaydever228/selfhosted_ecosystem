#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx", "openai", "faster-whisper", "numpy", "markdown", "cryptography", "trafilatura", "icalendar", "recurring-ical-events"]
# ///
import base64, contextlib, datetime as dt, fcntl, gc, html, json, os, pathlib, re, shutil, sqlite3, subprocess, sys, tempfile, time, urllib.parse, wave, xml.etree.ElementTree as ET, zoneinfo
import httpx, markdown, numpy as np, trafilatura, llm_router, gcal_sync, tasks_sync

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))
GCAL_ID = gcal_sync.GCAL_ID

VAULTS = {
    "general": {
        "label": "Общее и Контент (vault-git)",
        "dir": pathlib.Path(os.environ.get("OBSIDIAN_VAULT_DIR", pathlib.Path.home() / "vault-git")).expanduser(),
        "inbox": os.environ.get("OBSIDIAN_INBOX_SUBDIR", "00-inbox").strip("/"),
    },
    "science": {
        "label": "Математика и Наука (vault_science)",
        "dir": pathlib.Path(os.environ.get("OBSIDIAN_SCIENCE_VAULT_DIR", pathlib.Path.home() / "vault_science")).expanduser(),
        "inbox": os.environ.get("OBSIDIAN_SCIENCE_INBOX_SUBDIR", "00-inbox").strip("/"),
    },
}

WHISPER_MODEL_SIZE = os.environ.get("WHISPER_MODEL", "small")

DIANA_TRIGGER_RE = re.compile(
    r"(?:\b(дай[ая]н[а-яё]{0,3}|даян[а-яё]{0,3}|диан[а-яё]{0,3}|доян[а-яё]{0,3}|diana)\b|^\s*(?:да\s+я|дай\s+я|дай\s+она)\b(?=\s*[,.:!?\s]))",
    re.I,
)
EXPLICIT_ASSISTANT_RE = re.compile(
    r"("
    r"в\s+календар[ье]|из\s+календар[яе]|по\s+календар[юе]|в\s+календаре|жёстк\w*\s+дедлайн|"
    r"что\s+(?:у\s+меня\s+)?(?:по\s+делам|в\s+расписании|в\s+календаре|в\s+списке\s+(?:дел|покупок|ожидани\w*)|в\s+вишлист|в\s+очереди\s+(?:посмотреть|послушать|кино|музык))|"
    r"какие\s+(?:у\s+меня\s+)?(?:планы|дела|встречи|пары|дедлайны)\s+(?:на|в|завтра|сегодня|послезавтра|этой|следующей)|"
    r"(?:покажи|проверь|открой)\s+(?:мой\s+|моё\s+|мои\s+)?(?:календарь|расписание|дедлайны|список\s+(?:дел|покупок|ожидани\w*)|вишлист|очередь\s+(?:кино|фильмов|музыки|альбомов))|"
    r"(?:в|из)\s+(?:спис(?:ок|ка|ке)\s+(?:дел|покупок|ожидани\w*)|лист\s+ожидани\w*|вишлист)|вычеркни\s+из\s+(?:дел|покупок|списка|вишлиста)|"
    r"(?:добавь|поставь|закинь).{0,80}(?:в\s+очередь|в\s+жду\s+выхода|список\s+ожидани\w*|на\s+culture|в\s+вишлист|на\s+plan)|"
    r"(?:надо|нужно|хочу|добавь|поставь|закинь|советую\w*|посоветовал\w*).{0,35}(?:посмотреть|посвочерить|глянуть|послушать).{0,35}(?:фильм|кино|сериал|мульт|альбом|трек|музык|групп)|"
    r"(?:посмотреть|посвочерить|послушать).{0,25}(?:фильм|кино|сериал|мульт|альбом|трек|групп)"
    r")",
    re.I,
)
CULTURE_HINT_RE = re.compile(
    r"(фильм|кино|сериал|мульт|студи|режисс|посмотрет|альбом|музык|групп|исполнител|послушат|culture|вишлист\s+(?:кино|музык)|жду\s+выхода|в\s+очеред)",
    re.I,
)

URL_RE = re.compile(r"https?://[^\s<>\"'\]\)]+", re.I)
ARXIV_URL_RE = re.compile(
    r"https?://(?:www\.|export\.)?arxiv\.org/(?:abs|pdf|html)/([0-9]{4}\.[0-9]{4,5}|[a-z\-]+(?:\.[A-Z]{2})?/[0-9]{7})(?:v\d+)?(?:\.pdf)?/?",
    re.I,
)
TG_POST_RE = re.compile(r"^https?://(?:t\.me|telegram\.me)/([A-Za-z0-9_]+)/(\d+)(?:\?.*)?$", re.I)
YT_URL_RE = re.compile(r"^https?://(?:www\.|m\.)?(?:youtube\.com/(?:watch\?v=|shorts/|live/)|youtu\.be/)", re.I)
LIKED_CMD_RE = re.compile(r"(?:^|\s)!(?:лайк|liked|эталон|like)\b", re.I)
YT_MAT_CMD_RE = re.compile(r"(?:^|\s)!(?:ютуб_мат|ютубмат|ytmat|yt_mat)\b", re.I)
OBSIDIAN_FORCE_RE = re.compile(r"(?:^|\s)!(?:обсидиан|obsidian|note|заметка)\b", re.I)

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".heic", ".heif", ".bmp"}
AUDIO_EXTS = {".ogg", ".oga", ".opus", ".mp3", ".m4a", ".wav", ".webm", ".aac", ".flac"}
MIME_TO_EXT = {
    "image/jpeg": ".jpg", "image/jpg": ".jpg", "image/png": ".png",
    "image/webp": ".webp", "image/gif": ".gif", "image/heic": ".heic",
    "image/heif": ".heif", "image/bmp": ".bmp",
}
ATOM_NS = {"a": "http://www.w3.org/2005/Atom"}

BROWSER_UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
BROWSER_HEADERS = {
    "User-Agent": BROWSER_UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
}

SEARX_LOCAL_URL = "http://127.0.0.1:8097/search"
WEEKDAYS_RU = ["Понедельник", "Вторник", "Среда", "Четверг", "Пятница", "Суббота", "Воскресенье"]


def log(msg):
    print(f"[{dt.datetime.now(TZ_MSK).strftime('%H:%M:%S')}] {msg}", flush=True)


def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
    con.execute("CREATE TABLE IF NOT EXISTS seen (uid TEXT PRIMARY KEY, sent_date TEXT)")
    con.execute("""CREATE TABLE IF NOT EXISTS papers_queue (
        id TEXT PRIMARY KEY, title TEXT, authors TEXT, pub_date TEXT, link TEXT, pdf_url TEXT,
        abstract TEXT, summary_ru TEXT, why_ru TEXT, deep_dive_ru TEXT, status TEXT,
        source_tag TEXT, badge_text TEXT, queries_json TEXT, score INTEGER DEFAULT 5,
        priority INTEGER DEFAULT 2, topic_tags TEXT DEFAULT '', enriched INTEGER DEFAULT 0,
        created_at TEXT, updated_at TEXT
    )""")
    return con


def is_llm_busy():
    lp = pathlib.Path(llm_router.LOCK_PATH)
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


def busy_suffix():
    return " *(ИИ-очередь сейчас занята фоновой задачей, ответ придёт сразу после неё)*" if is_llm_busy() else ""


def smart_http_get(url, timeout=25):
    has_env_proxy = any(
        os.environ.get(k) for k in ("ALL_PROXY", "HTTPS_PROXY", "HTTP_PROXY", "all_proxy", "https_proxy", "http_proxy")
    )
    try:
        with httpx.Client(headers=BROWSER_HEADERS, timeout=timeout, follow_redirects=True, trust_env=True) as client:
            r = client.get(url)
            r.raise_for_status()
            return r
    except Exception as first_err:
        if has_env_proxy:
            try:
                with httpx.Client(headers=BROWSER_HEADERS, timeout=timeout, follow_redirects=True, trust_env=False) as client:
                    r = client.get(url)
                    r.raise_for_status()
                    return r
            except Exception:
                pass
        raise first_err


def _ensure_md_lists(md_text):
    lines = md_text.splitlines()
    out = []
    for ln in lines:
        if out and re.match(r"^\s*[-*]\s+", ln) and out[-1].strip() and not re.match(r"^\s*[-*]\s+", out[-1]):
            out.append("")
        out.append(ln)
    return "\n".join(out)


_CLI_CAPTURE = None


def matrix_send_room(room, md_text):
    md_text = _ensure_md_lists(md_text)
    if _CLI_CAPTURE is not None and room == "__CLI__":
        _CLI_CAPTURE.append(md_text)
        return
    hs = os.environ["MATRIX_HS"].rstrip("/")
    token = os.environ["MATRIX_TOKEN"]
    chunks, cur = [], ""
    for line in md_text.split("\n"):
        if len(cur) + len(line) > 16000:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    if cur.strip():
        chunks.append(cur.strip())
    with httpx.Client(timeout=25, trust_env=False) as client:
        for ch in chunks:
            url = (f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}"
                   f"/send/m.room.message/{time.time_ns()}")
            body = {
                "msgtype": "m.text",
                "body": ch,
                "format": "org.matrix.custom.html",
                "formatted_body": markdown.markdown(ch),
            }
            client.put(url, json=body, headers={"Authorization": f"Bearer {token}"}).raise_for_status()
            if len(chunks) > 1:
                time.sleep(0.5)


def format_models_footer(calls):
    ok_calls = [c for c in calls if c.get("ok") and c.get("model")]
    if not ok_calls:
        return ""
    if len(ok_calls) == 1:
        c = ok_calls[0]
        return f"🧠 *Модель:* `{c['model']}` · `{c['elapsed']:.1f} сек`"
    chain = " → ".join(f"`{c['model']}` ({c['elapsed']:.1f}с)" for c in ok_calls)
    return f"🧠 *Модели:* {chain}"


def send_obsidian_run_log(title_label, calls, result_summary="", total_sec=0.0, extra_notes=None):
    logs_room = os.environ.get("MATRIX_LOGS_ROOM", "").strip().strip("'\"")
    notes_room = os.environ.get("MATRIX_NOTES_ROOM", "").strip().strip("'\"")
    if not logs_room or logs_room == notes_room:
        return
    if not calls and not extra_notes:
        return

    now_hm = dt.datetime.now(TZ_MSK).strftime("%H:%M:%S")
    lines = [f"### 🤖 Бот заметок / Дайана `[{now_hm}]` — {title_label}"]
    if extra_notes:
        for n in extra_notes:
            lines.append(f"- {n}")

    for idx, c in enumerate(calls, 1):
        prefix = f"Шаг {idx} (`{c['task_name']}`)" if len(calls) > 1 else f"Задача (`{c['task_name']}`)"
        if c.get("ok"):
            lines.append(f"- **{prefix}:** выполнила `{c['model']}` за `{c['elapsed']:.1f} сек` (`{c['chars']} симв.`)")
            sk = c.get("skipped_lines") or []
            if not sk:
                lines.append("  - *Почему именно она:* выбрана первой по приоритету цепочки.")
            else:
                lines.append("  - *Почему именно она (вышестоящие пропущены/отказали):*")
                for sline in sk[:10]:
                    lines.append(f"    - {sline}")
        else:
            lines.append(f"- **{prefix}:** ❌ сбой (все модели в цепочке отказали)")
            for sline in (c.get("skipped_lines") or [])[:10]:
                lines.append(f"    - {sline}")

    if result_summary:
        lines.append(f"- **Итог:** {result_summary}")
    if total_sec > 0:
        lines.append(f"- **Полное время обработки:** `{total_sec:.1f} сек`")

    try:
        matrix_send_room(logs_room, "\n".join(lines))
    except Exception as e:
        log(f"Logs room send warning: {e}")


def download_mxc(mxc_url, dest_path):
    if not mxc_url.startswith("mxc://"):
        raise ValueError(f"Некорректный mxc URL: {mxc_url}")
    server_and_id = mxc_url[len("mxc://"):]
    hs = os.environ["MATRIX_HS"].rstrip("/")
    token = os.environ["MATRIX_TOKEN"]
    headers = {"Authorization": f"Bearer {token}"}

    endpoints = [
        f"{hs}/_matrix/client/v1/media/download/{server_and_id}",
        f"{hs}/_matrix/media/v3/download/{server_and_id}",
    ]
    last_err = None
    with httpx.Client(timeout=45, follow_redirects=True, trust_env=False) as client:
        for ep in endpoints:
            try:
                r = client.get(ep, headers=headers)
                r.raise_for_status()
                dest_path.write_bytes(r.content)
                return
            except Exception as e:
                last_err = e
    raise RuntimeError(f"Не удалось скачать файл из Matrix: {last_err}")


def transcribe_audio_local(audio_path):
    from faster_whisper import WhisperModel

    wav_path = audio_path.with_suffix(".wav")
    log(f"Конвертация аудио через ffmpeg: {audio_path.name}")
    subprocess.run(
        ["ffmpeg", "-nostdin", "-y", "-i", str(audio_path), "-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le", str(wav_path)],
        capture_output=True, check=True, timeout=30
    )

    with wave.open(str(wav_path), "rb") as wf:
        pcm_bytes = wf.readframes(wf.getnframes())
    audio_np = np.frombuffer(pcm_bytes, dtype=np.int16).astype(np.float32) / 32768.0
    dur_sec = len(audio_np) / 16000.0
    log(f"Аудио декодировано ({dur_sec:.1f} сек). Запуск faster-whisper ({WHISPER_MODEL_SIZE})...")

    t0 = time.time()
    model = WhisperModel(WHISPER_MODEL_SIZE, device="cpu", compute_type="int8", cpu_threads=4)
    try:
        segments, _ = model.transcribe(
            audio_np,
            language="ru",
            beam_size=3,
            vad_filter=False,
            initial_prompt=(
                "Дайана, проверь календарь, добавь в календарь, жёсткий дедлайн, что по делам, список дел, "
                "список покупок, вишлист, надо купить, добавь фильм в очередь, жду выхода, сериал, альбом, посоветовали. "
                "Идея для видео на YouTube, сценарий, шутка, математика, теория игр, COMSOC, теорема, лемма, гиперграф."
            ),
        )
        text = " ".join(seg.text.strip() for seg in segments).strip()
        elapsed = time.time() - t0
        log(f"Распознавание завершено за {elapsed:.1f} сек: {text[:80]}...")
        return text, elapsed, dur_sec
    finally:
        del model
        gc.collect()


def call_llm(system, user, task_name="Obsidian Note", images=None):
    if images:
        try:
            return llm_router.call_llm_sequential(system, user, tier="math", task_name=task_name, images=images)
        except Exception as e:
            log(f"Vision LLM недоступен ({e}), переключаюсь на текстовую обработку")
    return llm_router.call_llm_sequential(system, user, tier="math", task_name=task_name)


def parse_json_obj(s, default):
    m = re.search(r"(\{.*\})", s, re.S)
    if not m:
        return default
    try:
        return json.loads(m.group(1))
    except Exception:
        return default


def strip_matrix_reply_fallback(body: str, is_reply: bool) -> str:
    body = (body or "").strip()
    if not is_reply or not body.startswith(">"):
        return body
    lines = body.splitlines()
    idx = 0
    while idx < len(lines) and lines[idx].startswith(">"):
        idx += 1
    while idx < len(lines) and not lines[idx].strip():
        idx += 1
    cleaned = "\n".join(lines[idx:]).strip()
    return cleaned or body


def extract_urls(text: str):
    urls = []
    for m in URL_RE.finditer(text or ""):
        u = m.group(0).rstrip(".,;:!?)")
        if u and u not in urls:
            urls.append(u)
    return urls


def extract_forced_vault(text: str):
    forced = None
    t = text.strip()
    if re.search(r"(?:^|\s)!(?:наука|мат|math|science)\b", t, re.I):
        forced = "science"
        t = re.sub(r"(?:^|\s)!(?:наука|мат|math|science)\b\s*", " ", t, flags=re.I).strip()
    elif re.search(r"(?:^|\s)!(?:общее|общ|ютуб|контент|general|yt)\b", t, re.I):
        forced = "general"
        t = re.sub(r"(?:^|\s)!(?:общее|общ|ютуб|контент|general|yt)\b\s*", " ", t, flags=re.I).strip()
    return forced, t


def is_diana_trigger(text: str) -> bool:
    return bool(DIANA_TRIGGER_RE.search(text or "") or EXPLICIT_ASSISTANT_RE.search(text or ""))


# --- GIT УТИЛИТЫ ---
def safe_filename(title):
    s = re.sub(r'[\\/*?:"<>|]', "", title).strip()
    s = re.sub(r"\s+", "-", s)
    return s[:65].strip("-") or "note"


def git_run(vault_dir, args):
    r = subprocess.run(["git", *args], cwd=vault_dir, capture_output=True, text=True, timeout=45)
    if r.returncode != 0:
        err_msg = (r.stderr or r.stdout or f"exit code {r.returncode}").strip()
        raise RuntimeError(f"Git error ({' '.join(args)}): {err_msg}")
    return r


@contextlib.contextmanager
def _vault_git_lock(vault_key):
    lp = "/tmp/server_b_vault_science_git.lock" if vault_key == "science" else "/tmp/server_b_vault_git.lock"
    lf = open(lp, "a")
    fcntl.flock(lf, fcntl.LOCK_EX)
    try:
        yield
    finally:
        try:
            fcntl.flock(lf, fcntl.LOCK_UN)
            lf.close()
        except Exception:
            pass


def git_pull_and_push_safe(vault_dir):
    last_err = None
    for _ in range(3):
        try:
            git_run(vault_dir, ["pull", "--rebase", "-X", "theirs", "--autostash"])
            git_run(vault_dir, ["push"])
            return
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise last_err


# --- ИНТЕГРАЦИЯ ДАЙАНЫ С CULTURE.EXAMPLE.COM ---
def _norm_culture(s):
    return re.sub(r"[^a-zа-яё0-9]+", "", (s or "").lower())


def _ensure_culture_table(con):
    con.execute("""CREATE TABLE IF NOT EXISTS culture_queue (
        id TEXT PRIMARY KEY,
        media_type TEXT, title TEXT, orig_title TEXT, creator TEXT, year TEXT, genre TEXT,
        imdb_id TEXT, imdb_rating TEXT, kp_id TEXT, kp_rating TEXT,
        ext_link TEXT, spotify_url TEXT DEFAULT '', digital_release TEXT DEFAULT '',
        summary_ru TEXT, status TEXT, release_status TEXT, source_badge TEXT,
        user_rating INTEGER DEFAULT 0, user_note TEXT DEFAULT '', enriched INTEGER DEFAULT 0,
        created_at TEXT, updated_at TEXT
    )""")


def read_culture_snapshot():
    with get_db() as con:
        _ensure_culture_table(con)
        waiting = [dict(r) for r in con.execute(
            "SELECT id, media_type, title, orig_title, creator, year, digital_release, status FROM culture_queue WHERE status='waiting' ORDER BY updated_at DESC LIMIT 25"
        ).fetchall()]
        queued = [dict(r) for r in con.execute(
            "SELECT id, media_type, title, orig_title, creator, year, source_badge, status FROM culture_queue WHERE status='queued' ORDER BY updated_at DESC LIMIT 35"
        ).fetchall()]
        suggested = [dict(r) for r in con.execute(
            "SELECT id, media_type, title, orig_title, creator, year, status FROM culture_queue WHERE status='suggested' ORDER BY updated_at DESC LIMIT 20"
        ).fetchall()]
        done = [dict(r) for r in con.execute(
            "SELECT id, media_type, title, orig_title, creator, user_rating, status FROM culture_queue WHERE status='done' ORDER BY updated_at DESC LIMIT 12"
        ).fetchall()]

    def fmt(rows):
        out = []
        for r in rows:
            tp = "Кино" if r["media_type"] == "movie" else "Музыка"
            orig = f" / {r['orig_title']}" if r.get("orig_title") and r["orig_title"].lower() != (r["title"] or "").lower() else ""
            cr = f" ({r['creator']})" if r.get("creator") else ""
            extra = f" [оценка {r['user_rating']}/10]" if r.get("user_rating") else (f" [{r['year']}]" if r.get("year") else "")
            out.append(f"  - [id={r['id']}] [{tp}] «{r['title']}»{orig}{cr}{extra}")
        return "\n".join(out) or "  (пусто)"

    return (
        f"- Жду выхода ({len(waiting)}):\n{fmt(waiting)}\n"
        f"- В очереди ({len(queued)}):\n{fmt(queued)}\n"
        f"- Предложения ({len(suggested)}):\n{fmt(suggested)}\n"
        f"- Недавно оценено ({len(done)}):\n{fmt(done)}"
    )


def resolve_culture_item_via_searx(item, raw_user_text):
    today_str = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d")
    mtype = "music" if str(item.get("media_type", "")).lower().startswith("mus") else "movie"
    title = (item.get("title") or "").strip()
    orig_title = (item.get("orig_title") or "").strip()
    creator = (item.get("creator") or "").strip()
    sq = (item.get("search_query") or "").strip()

    queries = []
    if sq:
        queries.append(sq)
    combo = " ".join(x for x in (title, orig_title, creator) if x).strip()
    if combo and combo.lower() != sq.lower():
        queries.append(f"{combo} {'album' if mtype == 'music' else 'film OR series OR movie'}")
    if creator and len(queries) < 2:
        queries.append(f"{creator} {'new album 2025 2026' if mtype == 'music' else 'movie OR series 2025 2026'}")

    facts = searx_search_for_diana(queries[:3])
    if not facts:
        return item

    sys_p = (
        f"Сегодня {today_str}. По результатам поиска SearXNG определи ТОЧНОЕ реальное произведение "
        f"({'музыкальный альбом/исполнитель' if mtype == 'music' else 'фильм/сериал/мультфильм'}), которое имел в виду пользователь.\n"
        "Определи по результатам поиска:\n"
        "1) title: официальное русское название (для кино/сериалов) или оригинальное название альбома/артиста (для музыки).\n"
        "2) orig_title: точное оригинальное название на языке оригинала.\n"
        "3) creator: режиссёр / студия / шоураннер или музыкальный исполнитель.\n"
        "4) year: год выхода (4 цифры) или ожидаемая дата.\n"
        "5) is_unreleased: true, если произведение ЕЩЁ НЕ вышло (дата релиза в будущем или неизвестна), иначе false.\n"
        "6) release_note: короткий комментарий по статусу выхода (1 фраза по-русски).\n"
        'Ответь СТРОГО валидным JSON: {"title": "...", "orig_title": "...", "creator": "...", "year": "...", "is_unreleased": false, "release_note": "..."}'
    )
    u_p = (
        f"Фраза пользователя: {raw_user_text}\n"
        f"Предварительно: title={title}, orig_title={orig_title}, creator={creator}, type={mtype}\n\n"
        f"Результаты поиска SearXNG:\n{facts}"
    )
    try:
        res = parse_json_obj(call_llm(sys_p, u_p, task_name=f"Дайана: Уточнение релиза ({title[:25] or creator[:25]})"), {})
        if res.get("title"):
            item["title"] = str(res["title"]).strip()
        if res.get("orig_title"):
            item["orig_title"] = str(res["orig_title"]).strip()
        if res.get("creator"):
            item["creator"] = str(res["creator"]).strip()
        if res.get("year"):
            item["year"] = str(res["year"]).strip()
        item["is_unreleased"] = bool(res.get("is_unreleased", False))
        item["release_note"] = (res.get("release_note") or "").strip()
    except Exception as e:
        log(f"Culture lookup warning: {e}")
    return item


def upsert_culture_item(item):
    today = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d")
    mtype = "music" if str(item.get("media_type", "")).lower().startswith("mus") else "movie"
    title = (item.get("title") or "").strip()
    orig_title = (item.get("orig_title") or "").strip()
    creator = (item.get("creator") or "").strip()
    year = str(item.get("year") or "").strip()
    recommender = (item.get("recommender") or "").strip()
    status = (item.get("status") or "queued").strip().lower()
    if status not in {"suggested", "waiting", "queued", "done", "rejected"}:
        status = "queued"

    auto_moved_waiting = False
    if item.get("is_unreleased") and status == "queued":
        status = "waiting"
        auto_moved_waiting = True

    rating = max(0, min(10, int(item.get("rating") or 0)))
    if rating > 0:
        status = "done"
    note = (item.get("note") or "").strip()
    badge = f"Совет: {recommender}" if recommender else "Через Дайану"

    if not title and not orig_title:
        return None

    nt = _norm_culture(title)
    no = _norm_culture(orig_title)
    target_id = (item.get("id") or "").strip()

    with get_db() as con:
        _ensure_culture_table(con)
        existing = None
        if target_id:
            row = con.execute("SELECT * FROM culture_queue WHERE id=?", (target_id,)).fetchone()
            if row:
                existing = dict(row)
        if not existing:
            for row in con.execute("SELECT * FROM culture_queue").fetchall():
                et = _norm_culture(row["title"])
                eo = _norm_culture(row["orig_title"])
                if (nt and len(nt) >= 3 and nt in {et, eo}) or (no and len(no) >= 3 and no in {et, eo}):
                    existing = dict(row)
                    break

        if existing:
            cid = existing["id"]
            new_badge = badge if recommender else (existing.get("source_badge") or badge)
            new_rating = rating if rating > 0 else int(existing.get("user_rating") or 0)
            new_note = note if note else (existing.get("user_note") or "")
            con.execute(
                "UPDATE culture_queue SET status=?, source_badge=?, user_rating=?, user_note=?, updated_at=? WHERE id=?",
                (status, new_badge, new_rating, new_note, today, cid),
            )
            con.commit()
            return {
                "id": cid, "existed": True, "old_status": existing["status"],
                "title": existing["title"], "orig_title": existing.get("orig_title") or orig_title,
                "creator": existing.get("creator") or creator, "media_type": existing["media_type"],
                "status": status, "badge": new_badge, "rating": new_rating,
                "auto_moved_waiting": auto_moved_waiting, "release_note": item.get("release_note") or "",
            }

        cid = f"diana:{(_norm_culture(orig_title or title) or 'item')[:28]}_{int(time.time())}"
        con.execute("""INSERT INTO culture_queue
            (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
             ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
             user_rating, user_note, enriched, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, '', '', '', '', '', '', '', '', '', ?, '', ?, ?, ?, 0, ?, ?)""",
            (cid, mtype, title or orig_title, orig_title, creator, year, status, badge, rating, note, today, today))
        con.commit()
        return {
            "id": cid, "existed": False, "old_status": None,
            "title": title or orig_title, "orig_title": orig_title, "creator": creator,
            "media_type": mtype, "status": status, "badge": badge, "rating": rating,
            "auto_moved_waiting": auto_moved_waiting, "release_note": item.get("release_note") or "",
        }


# --- ЕДИНЫЙ МОЗГ ДАЙАНЫ (КАЛЕНДАРЬ + 5 КОЛОНОК ЗАДАЧ/ВИШЛИСТА + ДЕДЛАЙНЫ + CULTURE + ПОИСК) ---
CULTURE_STATUS_RU = {
    "queued": "В очереди", "waiting": "Жду выхода", "done": "Оценено",
    "suggested": "Предложения", "rejected": "Скрыто",
}

def _read_tasks_snapshot():
    tasks_sync.sync_obsidian_todo(do_push=False, pull_first=True)
    rows = tasks_sync.list_tasks(include_done=False)
    by_col = {k: [] for k in tasks_sync.VALID_PERSONAL_KEYS}
    for r in rows:
        ck = r["column_key"]
        if ck in by_col:
            p_str = f" [для: {r['person']}]" if r.get("person") else ""
            pr_str = " [высокий]" if int(r.get("priority") or 2) == 3 else ""
            by_col[ck].append(f"  - [task_id={r['id']}] {r['title']}{p_str}{pr_str}")
    lines = []
    for k, lbl, _ in tasks_sync.PERSONAL_COLUMNS:
        lines.append(f"- {lbl} (`{k}`):")
        lines.extend(by_col[k][:20] or ["  (пусто)"])
    return "\n".join(lines)


def maybe_handle_diana_assistant(raw_text, images=None):
    """
    При обращении к Дайане (или явной команде планировщику) загружает:
    1) Все календари из gcal_sync (Google + Apple ICS) на 14 дней + активные дедлайны;
    2) Актуальные 5 личных колонок из tasks_sync;
    3) Снимок culture.example.com.
    Возвращает: (handled, reply_md, cal_events, todo_added_ids, todo_checked_ids, culture_added_ids, also_save_note, clean_note_text)
    """
    if not is_diana_trigger(raw_text):
        return False, "", [], [], [], [], True, raw_text

    log("Обращение к Дайане: загружаю Календарь (gcal_sync), Задачи (tasks_sync) и culture.example.com...")
    now_dt = dt.datetime.now(TZ_MSK)
    cal_grid = []
    for i in range(15):
        d = (now_dt + dt.timedelta(days=i)).date()
        w_ru = WEEKDAYS_RU[d.weekday()]
        tag = " (СЕГОДНЯ)" if i == 0 else (" (ЗАВТРА)" if i == 1 else "")
        cal_grid.append(f"- {d.isoformat()} — {w_ru}{tag}")

    cal_err = ""
    up_lines = []
    teaching_cal_id = gcal_sync.get_teaching_calendar_id()
    try:
        cal_data = gcal_sync.list_calendar_events(
            (now_dt - dt.timedelta(hours=4)).isoformat(),
            (now_dt + dt.timedelta(days=14)).isoformat(),
            force_refresh=True,
        )
        for e in cal_data.get("events", []):
            dl_tag = " [ЖЁСТКИЙ ДЕДЛАЙН]" if e.get("is_deadline") else ""
            rec_tag = f" [регулярное, series_id={e['recurring_event_id']}]" if e.get("recurring_event_id") else ""
            cal_lbl_tag = "Преподавательский" if (teaching_cal_id and e.get("calendar_id") == teaching_cal_id) else (e.get("calendar_name") or "Основной")
            rw_tag = f" (календарь={cal_lbl_tag} | ev_id={e['gcal_event_id']} | cal_id={e['calendar_id']})" if e.get("writable") else f" ({cal_lbl_tag}, только чтение)"
            up_lines.append(f"- [{e['start']} .. {e['end']}] {e['title']}{dl_tag}{rec_tag}{rw_tag}")
    except Exception as e:
        cal_err = str(e)
        log(f"Ошибка чтения календаря: {e}")

    tasks_snap = _read_tasks_snapshot()
    culture_snap = read_culture_snapshot()
    settings = gcal_sync.load_plan_settings()
    default_warn = settings.get("deadline_default_warn_days", 7)

    sys_p = (
        "Ты персональный ИИ-ассистент **Дайана** с ПРЯМЫМ доступом к единому хабу **`plan.example.com`**, "
        "Google/Apple календарям (часовой пояс Europe/Moscow, +03:00), файлу Obsidian `Задачи и покупки.md` и **`culture.example.com`**.\n"
        f"Текущее время: {now_dt.strftime('%Y-%m-%d %H:%M')} ({WEEKDAYS_RU[now_dt.weekday()]}).\n\n"
        "Календарная сетка на ближайшие 14 дней (сверяй даты и дни недели СТРОГО по ней):\n"
        + "\n".join(cal_grid) + "\n\n"
        "Реальные события в календарях пользователя на ближайшие 14 дней:\n"
        + (f"(ОШИБКА ЧТЕНИЯ КАЛЕНДАРЯ: {cal_err})" if cal_err else ("\n".join(up_lines) if up_lines else "(на ближайшие 14 дней событий нет)"))
        + "\n\n"
        "Актуальные задачи и списки в 5 колонках (`plan.example.com` <-> `Задачи и покупки.md`):\n"
        + tasks_snap + "\n\n"
        "Актуальный снимок `culture.example.com`:\n"
        + culture_snap + "\n\n"
        "Определи режим (`mode`):\n"
        "1) \"assistant\": если сообщение касается календаря, расписания, дедлайнов, задач (Бытовое/Научное/Ютубное), "
        "покупок, вишлиста знакомых ИЛИ кино/музыки для `culture.example.com`.\n"
        "   - **Календарь (`calendar_add`)**: `[{\"summary\": \"...\", \"start_iso\": \"...\", \"end_iso\": \"...\", \"all_day\": false, \"column_key\": \"life|science|youtube|cinema|music|papers|shopping|wishlist\", \"calendar_target\": \"primary|teaching\", \"is_deadline\": false, \"warn_days\": " + str(default_warn) + ", \"linked_task_id\": \"\", \"description\": \"\", \"conflict_warning\": \"\", \"recurrence\": null}]`.\n"
        "     • **Разделение календарей (`calendar_target`):**\n"
        "       - `teaching` (Преподавательский календарь, `column_key: \"science\"`): ВСЕ преподавательские и учебные события со студентами — пары, семинары со студентами, подготовка материалов/статов/листочков, проверка КР/ДЗ, устные защиты, досроки, экзамены, консультации, отчёты по преподаванию.\n"
        "       - `primary` (Основной календарь): личная наука и исследования (`science`: статьи, arXiv, соавторы, доклады, научные семинары вроде Мусатова, диссертация), бытовые дела (`life`), YouTube (`youtube`), кино/музыка/покупки.\n"
        "     • Если пользователь просит **еженедельное / регулярное / ежемесячное** событие (напр. «каждую среду», «по вторникам и четвергам», «раз в 2 недели», «каждого 15-го числа») — заполни `recurrence`: `{\"freq\": \"weekly|biweekly|monthly\", \"byday\": [\"MO\",\"TU\",\"WE\",\"TH\",\"FR\",\"SA\",\"SU\"], \"until\": \"YYYY-MM-DD или пусто\"}`!\n"
        "     • Если пользователь просит поставить в календарь «на любое время» — выбери свободное окно (10:00–21:00) без пересечений!\n"
        "     • Подбирай правильный `column_key` для цвета события (`science` для науки и преподавания, `youtube` для съёмок/монтажа, `life` для быта).\n"
        "     • Ставь `is_deadline: true`, если пользователь упомянул «дедлайн», «жёсткий дедлайн», «сдать до», «крайний срок». Если названо за сколько дней предупреждать — поставь `warn_days`, иначе " + str(default_warn) + ".\n"
        "     • Если событие связано с существующей задачей — передай её `task_id` в `linked_task_id`. Если пользователь просит одновременно создать новую задачу/покупку и поставить её на дату/дедлайн в календарь — добавь её и в `todo_add` (с `due_date`: `YYYY-MM-DD`), и в `calendar_add` с тем же названием (система свяжет их автоматически!).\n"
        "   - **Удаление из календаря (`calendar_delete`)**: `[{\"calendar_id\": \"...\", \"gcal_event_id\": \"...\", \"recurring_event_id\": \"series_id если регулярное или пусто\", \"delete_mode\": \"from_today|single|all\", \"from_date\": \"YYYY-MM-DD или пусто\"}]` (ТОЛЬКО с пометкой `ev_id=...`, не трогай `(только чтение)`). Для регулярного события, которое больше не актуально, ставь `delete_mode: \"from_today\"` (останавливает серию с сегодняшнего дня, сохраняя историю прошлых занятий!); `\"single\"` — только если просят отменить один конкретный раз.\n"
        "   - **Кино, Сериалы и Музыка (`culture_actions`) — СТРОГО ОТДЕЛЬНО ОТ ЗАДАЧ!**:\n"
        "     • Если пользователь говорит про фильм, сериал, мультфильм, альбом, трек или музыканта (добавить в очередь / в «список ожидания» / в «жду выхода» / надо посмотреть / надо послушать / оценить) — это **ВСЕГДА `culture_actions`**, КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО класть фильмы, сериалы и музыку в `todo_add` (`life`)!\n"
        "     • Если сказано «в список ожидания» / «в жду выхода» / проект ещё не вышел — ставь `status: \"waiting\"`; если «посмотреть / послушать / в очередь» — `status: \"queued\"`; если поставил оценку — `status: \"done\"`.\n"
        "     • Формат `culture_actions`: `[{\"id\": \"id из снимка или пусто\", \"media_type\": \"movie|music\", \"title\": \"...\", \"orig_title\": \"...\", \"creator\": \"...\", \"status\": \"queued|waiting|done|rejected\", \"recommender\": \"кто посоветовал или пусто\", \"rating\": 0, \"note\": \"...\", \"needs_lookup\": true|false, \"search_query\": \"...\"}]`.\n"
        "   - **Задачи, покупки и вишлист (`todo_add` / `todo_done`)**:\n"
        "     • `todo_add`: `[{\"column_key\": \"life|science|youtube|shopping|wishlist\", \"title\": \"...\", \"person\": \"имя для wishlist или пусто\", \"link\": \"\", \"priority\": 2, \"est_minutes\": 60, \"due_date\": \"YYYY-MM-DD или пусто\"}]`.\n"
        "     • Строго выбирай колонку по смыслу:\n"
        "       - `science` (**Научное**): математика, статьи (не arXiv-ссылки), исследования, преподавание, лекции, семинары, проверка контрольных/работ, подготовка курсов.\n"
        "       - `youtube` (**Ютубное**): конкретные задачи по YouTube-каналу (сценарий, съёмка, монтаж, превью, выложить ролик).\n"
        "       - `shopping` (**Покупковое**): купить что-то себе или в дом (продукты, вещи, техника себе).\n"
        "       - `wishlist` (**Вишлистовое**): хотелки или подарки **для других людей / знакомых** (напр. «Вася хочет кофеварку» → `person: \"Вася\"`, `title: \"Кофеварка\"`).\n"
        "       - `life` (**Бытовое**): только личные/бытовые дела (здоровье, документы, уборка, поездки, звонки), НЕ подходящие под 4 колонки выше и НЕ кино/музыка!\n"
        "     • `todo_done`: массив строк `task_id` или подстрок названия задачи для отметки выполненной.\n"
        "   - `reply_md`: чёткий, живой ответ Дайаны на русском.\n"
        "   - `also_save_note`: `false` (по календарю, делам, вишлисту и culture.example.com заметка в `00-inbox/` НЕ нужна!), `true` ТОЛЬКО если есть отдельная содержательная заметка/идея.\n"
        "2) \"research\": если сообщение — вопрос к Дайане на поиск/фактчек в интернете или просьба оформить заметку с ответом Дайаны.\n\n"
        "Ответь СТРОГО валидным JSON-объектом:\n"
        '{"mode": "assistant|research", "calendar_add": [], "calendar_delete": [], "todo_add": [], "todo_done": [], "culture_actions": [], "reply_md": "...", "also_save_note": false, "note_text_only": ""}'
    )

    res = parse_json_obj(call_llm(sys_p, raw_text, task_name="Дайана: План, календарь и культура", images=images), {})
    mode = (res.get("mode") or "research").strip().lower()
    if mode != "assistant":
        return False, "", [], [], [], [], True, raw_text

    created_cal_events = []
    action_lines = []

    # 1. Сначала создаём/обновляем задачи (чтобы сразу получить их ID для связывания с событиями календаря!)
    todo_added_ids = []
    todo_checked_ids = []
    newly_linked_map = {}
    for item in res.get("todo_add") or []:
        if not isinstance(item, dict):
            continue
        col_k = (item.get("column_key") or "life").strip().lower()
        t_title = (item.get("title") or item.get("text") or "").strip()
        if not t_title:
            continue
        try:
            row, created = tasks_sync.add_task(
                title=t_title,
                column_key=col_k,
                person=(item.get("person") or "").strip(),
                link=(item.get("link") or "").strip(),
                priority=int(item.get("priority") or 2),
                est_minutes=int(item.get("est_minutes") or 60),
                due_date=(item.get("due_date") or "").strip(),
            )
            if created:
                todo_added_ids.append(row["id"])
            newly_linked_map[re.sub(r"[^a-zа-яё0-9]+", "", row["title"].lower())] = str(row["id"])
            col_lbl = tasks_sync.COLUMN_LABELS.get(row["column_key"], row["column_key"])
            pers = f" *(для: {row['person']})*" if row.get("person") else ""
            verb = "Добавлено в" if created else "Уже есть в"
            action_lines.append(f"- ✅ {verb} «{col_lbl}» ([plan.example.com](https://plan.example.com)): **{row['title']}**{pers}")
        except Exception as e:
            action_lines.append(f"- ❌ Ошибка добавления задачи «{t_title}»: {e}")

    for q in res.get("todo_done") or []:
        q_str = str(q).strip()
        if not q_str:
            continue
        done_row = None
        if q_str.isdigit():
            done_row = tasks_sync.update_task(int(q_str), status="done")
        if not done_row:
            done_row = tasks_sync.mark_task_done_by_query(q_str)
        if done_row:
            todo_checked_ids.append(done_row["id"])
            col_lbl = tasks_sync.COLUMN_LABELS.get(done_row["column_key"], done_row["column_key"])
            action_lines.append(f"- ☑️ Выполнено («{col_lbl}»): ~~{done_row['title']}~~")

    if todo_added_ids or todo_checked_ids:
        try:
            tasks_sync.sync_obsidian_todo(do_push=True, pull_first=False)
        except Exception as e:
            log(f"Obsidian todo sync warning: {e}")

    # 2. Теперь создаём/удаляем события календаря, связывая их с созданными или существующими задачами
    for ev in res.get("calendar_add") or []:
        try:
            summary = (ev.get("summary") or "Событие").strip()
            st_iso = ev.get("start_iso")
            en_iso = ev.get("end_iso")
            col_key = ev.get("column_key") or "life"
            if col_key not in gcal_sync.DEFAULT_COLUMN_ROUTING:
                col_key = "life"
            is_dl = bool(ev.get("is_deadline", False))
            w_days = ev.get("warn_days")
            ltid = str(ev.get("linked_task_id") or "").strip()
            if not ltid:
                norm_s = re.sub(r"[^a-zа-яё0-9]+", "", summary.lower())
                if norm_s in newly_linked_map:
                    ltid = newly_linked_map[norm_s]
                else:
                    for nk, nid in newly_linked_map.items():
                        if nk and (nk in norm_s or norm_s in nk):
                            ltid = nid
                            break
            itype = "task" if ltid else "standalone"
            all_day = bool(ev.get("all_day", False))

            rec_obj = ev.get("recurrence")
            rrule = None
            rec_note = ""
            if isinstance(rec_obj, dict) and rec_obj.get("freq"):
                rrule = gcal_sync.build_rrule(
                    freq=rec_obj.get("freq"),
                    byday=rec_obj.get("byday"),
                    interval=int(rec_obj.get("interval") or 1),
                    until_date=rec_obj.get("until") or "",
                    all_day=all_day,
                )
                if rrule:
                    f_ru = {"weekly": "еженедельно", "biweekly": "раз в 2 недели", "monthly": "ежемесячно", "daily": "ежедневно"}.get(str(rec_obj.get("freq")).lower(), str(rec_obj.get("freq")))
                    rec_note = f" · ↻ *{f_ru}*" + (f" до {rec_obj['until']}" if rec_obj.get("until") else "")

            cal_target = (ev.get("calendar_target") or "primary").strip().lower()
            cal_ovr = teaching_cal_id if (cal_target == "teaching" and teaching_cal_id) else ""
            if cal_ovr:
                col_key = "science"

            created = gcal_sync.create_calendar_event(
                summary=summary, start_iso=st_iso, end_iso=en_iso,
                column_key=col_key, description=(ev.get("description") or "").strip(),
                all_day=all_day, is_deadline=is_dl, warn_days=w_days,
                item_type=itype, item_id=ltid, recurrence=rrule,
                calendar_id_override=cal_ovr,
            )
            created_cal_events.append({
                "calendar_id": created["calendar_id"],
                "gcal_event_id": created["gcal_event_id"],
            })
            time_label = st_iso[:10] if all_day else f"{st_iso[:16].replace('T', ' ')} — {en_iso[11:16]}"
            col_lbl = gcal_sync.DEFAULT_COLUMN_ROUTING[col_key]["label"]
            cal_badge = "Преподавательский · " if cal_ovr else "Основной · "
            dl_str = f" · **ЖЁСТКИЙ ДЕДЛАЙН** (за {created['warn_days']} дн.)" if is_dl else ""
            warn = f"\n  ⚠️ *Пересечение:* {ev['conflict_warning']}" if ev.get("conflict_warning") else ""
            action_lines.append(f"- 📅 Добавлено в календарь (`{cal_badge}{col_lbl}`): **{summary}** (`{time_label}`){rec_note}{dl_str}{warn}")
        except Exception as e:
            action_lines.append(f"- ❌ Ошибка создания события «{ev.get('summary')}»: {e}")

    for del_ev in res.get("calendar_delete") or []:
        if isinstance(del_ev, dict):
            c_id = (del_ev.get("calendar_id") or GCAL_ID).strip()
            e_id = (del_ev.get("gcal_event_id") or "").strip()
            rec_id = (del_ev.get("recurring_event_id") or "").strip()
            d_mode = (del_ev.get("delete_mode") or ("from_today" if rec_id else "single")).strip().lower()
            from_dt = (del_ev.get("from_date") or "").strip()
        else:
            c_id, e_id, rec_id, d_mode, from_dt = GCAL_ID, str(del_ev).strip(), "", "single", ""
        if not (e_id or rec_id):
            continue
        try:
            if rec_id and d_mode in {"from_today", "from_date"}:
                cutoff = from_dt or dt.datetime.now(TZ_MSK).date().isoformat()
                gcal_sync.delete_calendar_event(c_id, e_id or rec_id, recurring_event_id=rec_id, delete_mode="from_date", cutoff_date=cutoff)
                action_lines.append(f"- 🗑️ Остановлена регулярная серия с `{cutoff}` (прошлые занятия сохранены в истории)")
            elif rec_id and d_mode == "all":
                gcal_sync.delete_calendar_event(c_id, e_id or rec_id, recurring_event_id=rec_id, delete_mode="all")
                action_lines.append(f"- 🗑️ Удалена вся повторяющаяся серия (`{rec_id}`)")
            else:
                gcal_sync.delete_calendar_event(c_id, e_id)
                action_lines.append(f"- 🗑️ Удалено событие из календаря (`{e_id}`)")
        except Exception as e:
            action_lines.append(f"- ❌ Ошибка удаления события `{e_id or rec_id}`: {e}")

    culture_added_ids = []
    culture_touched = False
    for c_item in res.get("culture_actions") or []:
        if not isinstance(c_item, dict):
            continue
        try:
            if c_item.get("needs_lookup") and not c_item.get("id"):
                c_item = resolve_culture_item_via_searx(c_item, raw_text)
            c_res = upsert_culture_item(c_item)
            if not c_res:
                continue
            culture_touched = True
            if not c_res["existed"]:
                culture_added_ids.append(c_res["id"])
            ico = "🎬" if c_res["media_type"] == "movie" else "🎵"
            st_ru = CULTURE_STATUS_RU.get(c_res["status"], c_res["status"])
            orig_part = f" / *{c_res['orig_title']}*" if c_res["orig_title"] and c_res["orig_title"].lower() != c_res["title"].lower() else ""
            cr_part = f" ({c_res['creator']})" if c_res["creator"] else ""
            bdg_part = f" · `{c_res['badge']}`" if c_res["badge"] else ""
            rate_part = f" · оценка **{c_res['rating']}/10**" if c_res["rating"] > 0 else ""
            verb = "Обновлено на" if c_res["existed"] else "Добавлено на"
            line = f"- {ico} {verb} [culture.example.com](https://culture.example.com) → **{st_ru}**: **«{c_res['title']}»**{orig_part}{cr_part}{rate_part}{bdg_part}"
            if c_res.get("auto_moved_waiting"):
                rn = f" ({c_res['release_note']})" if c_res.get("release_note") else ""
                line += f"\n  *⏳ Релиз ещё не вышел в сети{rn} — поставила в «Жду выхода», чтобы ночной радар поймал выход.*"
            elif c_res.get("release_note") and not c_res["existed"]:
                line += f"\n  *{c_res['release_note']}*"
            action_lines.append(line)
        except Exception as e:
            action_lines.append(f"- ❌ Ошибка сохранения в `culture.example.com` («{c_item.get('title')}»): {e}")

    has_plan = bool(created_cal_events or res.get("calendar_delete") or todo_added_ids or todo_checked_ids)
    if culture_touched and not has_plan:
        hdr = "### 🎬 Дайана — Кино и Музыка (`culture.example.com`)"
    elif culture_touched and has_plan:
        hdr = "### 🗓️🎬 Дайана — План, календарь и `culture.example.com`"
    else:
        hdr = "### 🗓️ Дайана — План и Календарь (`plan.example.com`)"

    reply_parts = [hdr]
    if action_lines:
        reply_parts.extend(action_lines)
    if culture_added_ids:
        reply_parts.append("\n*Рейтинги КП/IMDb, ссылки Spotify и подробное описание подтянутся на сайте в фоне за ~10–20 сек.*")
    if res.get("reply_md") and not (culture_touched and any(ci.get("needs_lookup") for ci in (res.get("culture_actions") or []))):
        if action_lines:
            reply_parts.append("")
        reply_parts.append(res["reply_md"].strip())
    elif not action_lines:
        reply_parts.append(res.get("reply_md") or "Готово.")

    also_note = bool(res.get("also_save_note", False))
    clean_note = (res.get("note_text_only") or raw_text).strip()
    return True, "\n".join(reply_parts), created_cal_events, todo_added_ids, todo_checked_ids, culture_added_ids, also_note, clean_note


# --- ПОИСК SEARXNG ДЛЯ ДАЙАНЫ ---
def searx_search_for_diana(queries):
    snippets = []
    seen_urls = set()
    with httpx.Client(timeout=15, trust_env=False) as client:
        for q in queries[:3]:
            try:
                r = client.get(SEARX_LOCAL_URL, params={"q": q, "format": "json"})
                r.raise_for_status()
                for it in r.json().get("results", [])[:5]:
                    u = it.get("url") or ""
                    if not u or u in seen_urls:
                        continue
                    seen_urls.add(u)
                    t = (it.get("title") or "").strip()
                    c = (it.get("content") or "").strip()
                    snippets.append(f"- [{t}]({u}): {c}")
            except Exception as e:
                log(f"Diana SearXNG warning ({q}): {e}")
    return "\n".join(snippets[:12])


def build_diana_research_context(raw_text):
    if not DIANA_TRIGGER_RE.search(raw_text):
        return False, ""
    log("Обнаружено обращение к Дайане (поиск/фактчек)! Формирую запросы для SearXNG...")
    q_sys = (
        "В сообщении пользователя есть прямое обращение к ИИ-ассистенту по имени «Дайана» "
        "с просьбой что-то проверить, найти или подсказать.\n"
        "Сформулируй от 1 до 3 точных поисковых запросов для поисковика SearXNG (если вопрос по математике, науке или CS — "
        "обязательно включи запросы на английском языке с точными терминами).\n"
        'Ответь СТРОГО JSON-объектом: {"question_ru": "суть вопроса к Дайане", "queries": ["query 1", "query 2"]}'
    )
    q_res = parse_json_obj(call_llm(q_sys, raw_text[:2500], task_name="Дайана: Поиск SearXNG"), {})
    queries = [str(q).strip() for q in (q_res.get("queries") or []) if str(q).strip()]
    if not queries:
        queries = [raw_text[:150]]
    log(f"Запросы Дайаны в SearXNG: {queries}")
    facts = searx_search_for_diana(queries)
    return True, f"Вопрос к Дайане: {q_res.get('question_ru', raw_text[:300])}\n\nРезультаты поиска SearXNG:\n{facts or 'Прямых ссылок не найдено, опирайся на строгие академические знания.'}"


# --- ARXIV -> ОЧЕРЕДЬ ARTICLES.EXAMPLE.COM ---
def fetch_arxiv_meta(aid):
    api_u = f"https://export.arxiv.org/api/query?id_list={urllib.parse.quote(aid)}"
    r = smart_http_get(api_u, timeout=25)
    root = ET.fromstring(r.content)
    entry = root.find("a:entry", ATOM_NS)
    if entry is None:
        raise RuntimeError(f"Статья {aid} не найдена на arXiv")
    title_el = entry.find("a:title", ATOM_NS)
    summary_el = entry.find("a:summary", ATOM_NS)
    pub_el = entry.find("a:published", ATOM_NS)
    title = re.sub(r"\s+", " ", (title_el.text or "")).strip() if title_el is not None else ""
    abstract = re.sub(r"\s+", " ", (summary_el.text or "")).strip() if summary_el is not None else ""
    if not title or title.lower() == "error" or not abstract:
        raise RuntimeError(f"Статья {aid} не найдена в arXiv API")
    authors_list = []
    for au in entry.findall("a:author", ATOM_NS):
        nm = au.find("a:name", ATOM_NS)
        if nm is not None and (nm.text or "").strip():
            authors_list.append(nm.text.strip())
    authors = ", ".join(authors_list[:6]) + (" et al." if len(authors_list) > 6 else "")
    pub_date = (pub_el.text or "")[:10] if pub_el is not None else dt.date.today().isoformat()
    return {
        "id": f"arxiv:{aid}", "aid": aid, "title": title[:350],
        "authors": authors or "Авторы не указаны", "pub_date": pub_date,
        "abstract": abstract[:3000], "link": f"https://arxiv.org/abs/{aid}",
        "pdf_url": f"https://arxiv.org/pdf/{aid}.pdf",
    }


def generate_arxiv_summary_for_queue(title, abstract):
    sys_p = (
        "Ты ведущий математик-исследователь (теория игр, COMSOC, справедливое деление, рекомендательные системы, графы и гиперграфы).\n"
        "По названию и аннотации статьи составь:\n"
        "1) TAGS: 2–4 коротких англоязычных тега из списка: "
        "comsoc, social choice, game theory, cooperative games, mechanism design, fair division, voting, committee elections, "
        "participatory budgeting, hypergraphs, graph formation, recsys, tournaments, matching, equilibria, complexity, auctions, ai & llm.\n"
        "2) QUERIES: 2 поисковых запроса для arXiv API на английском через вертикальную черту `|`.\n"
        "3) После разделителя `---` напиши ПОДРОБНОЕ научное описание на русском языке в Markdown (8–12 предложений, 3 раздела):\n"
        "   - **Постановка и контекст:** какая задача рассматривается и какие ограничения были у предыдущих работ.\n"
        "   - **Формальная модель и метод:** какие математические объекты, аксиомы, игровые модели или алгоритмы вводятся.\n"
        "   - **Главные результаты:** какие теоремы, оценки сложности, аппроксимации или свойства равновесий доказаны.\n"
        "   Все формулы и асимптотики пиши в LaTeX через `$...$` и `$$...$$`.\n\n"
        "ФОРМАТ ОТВЕТА (СТРОГО без JSON и без ```):\n"
        "TAGS: tag1, tag2\n"
        "QUERIES: query1 | query2\n"
        "---\n"
        "(Подробное научное описание в Markdown)"
    )
    raw = call_llm(sys_p, f"Title: {title}\n\nAbstract:\n{abstract}", task_name=f"arXiv из Matrix: {title[:35]}").strip()
    if raw.startswith("```"):
        raw = re.sub(r"^```[a-zA-Z]*\n?", "", raw)
        raw = re.sub(r"\n?```$", "", raw).strip()

    tags_str, queries, summary_ru = "", [], raw
    parts = re.split(r"\n---\s*\n", raw, maxsplit=1)
    if len(parts) == 2:
        hdr, body = parts[0], parts[1].strip()
        for line in hdr.splitlines():
            m_t = re.match(r"^TAGS:\s*(.+)$", line.strip(), re.I)
            m_q = re.match(r"^QUERIES:\s*(.+)$", line.strip(), re.I)
            if m_t:
                cleaned_tags = [re.sub(r"[^a-z0-9 &_-]", "", x.strip().lower()) for x in m_t.group(1).split(",") if x.strip()]
                tags_str = ", ".join(t for t in cleaned_tags if t)[:120]
            elif m_q:
                queries = [q.strip() for q in m_q.group(1).split("|") if len(q.strip()) > 5][:3]
        summary_ru = body
    return summary_ru.strip(), tags_str or "game theory", queries


def add_arxiv_to_papers_queue(aid, comment="", priority=2, target_status="queued"):
    today = dt.date.today().isoformat()
    pid = f"arxiv:{aid}"
    with get_db() as con:
        existing = con.execute("SELECT * FROM papers_queue WHERE id=?", (pid,)).fetchone()

    if existing:
        ex = dict(existing)
        why_ru = ex.get("why_ru") or ""
        if comment and comment not in why_ru:
            why_ru = f"{why_ru}\nКомментарий из Matrix: {comment}".strip()
        with get_db() as con:
            con.execute("UPDATE papers_queue SET status=?, priority=?, why_ru=?, updated_at=? WHERE id=?", (target_status, priority, why_ru, today, pid))
            con.execute("INSERT OR IGNORE INTO seen VALUES (?, ?)", (pid, today))
            con.commit()
        return {
            "id": pid, "aid": aid, "title": ex["title"], "authors": ex["authors"], "pub_date": ex["pub_date"],
            "link": ex["link"] or f"https://arxiv.org/abs/{aid}", "abstract": ex["abstract"] or "",
            "summary_ru": ex["summary_ru"] or "", "topic_tags": ex.get("topic_tags") or "",
            "existed": True, "old_status": ex["status"],
        }

    meta = fetch_arxiv_meta(aid)
    summary_ru, tags_str, queries = "", "", []
    try:
        summary_ru, tags_str, queries = generate_arxiv_summary_for_queue(meta["title"], meta["abstract"])
    except Exception as e:
        log(f"arXiv LLM summary warning ({aid}): {e}")

    why_ru = f"Добавлено из Matrix: {comment}" if comment else "Добавлено вручную из Matrix."
    enriched = 1 if (len(summary_ru) >= 200 and tags_str) else 0
    qjson = json.dumps(queries, ensure_ascii=False)

    with get_db() as con:
        con.execute("""INSERT INTO papers_queue
            (id, title, authors, pub_date, link, pdf_url, abstract, summary_ru, why_ru, deep_dive_ru,
             status, source_tag, badge_text, queries_json, score, priority, topic_tags, enriched, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, 'manual', 'Из Matrix', ?, 5, ?, ?, ?, ?, ?)""",
            (pid, meta["title"], meta["authors"], meta["pub_date"], meta["link"], meta["pdf_url"],
             meta["abstract"], summary_ru, why_ru, target_status, qjson, priority, tags_str, enriched, today, today))
        con.execute("INSERT OR IGNORE INTO seen VALUES (?, ?)", (pid, today))
        con.commit()

    return {**meta, "summary_ru": summary_ru, "topic_tags": tags_str, "existed": False, "old_status": None}


def process_arxiv_input(raw_text, arxiv_ids, room, start_hist, req_t0):
    also_obsidian = bool(OBSIDIAN_FORCE_RE.search(raw_text))
    has_diana = bool(DIANA_TRIGGER_RE.search(raw_text))

    priority = 2
    if re.search(r"(?:\b(?:высокий|срочно|важно)\b|!3\b|приоритет\s*3)", raw_text, re.I):
        priority = 3
    elif re.search(r"(?:\b(?:низкий|потом)\b|!1\b|приоритет\s*1)", raw_text, re.I):
        priority = 1

    target_status = "read" if re.search(r"(!прочитано|прочитал[аи]?|в\s+прочитанное|уже\s+читал)", raw_text, re.I) else "queued"
    prio_label = {3: "Высокий", 2: "Средний", 1: "Низкий"}[priority]
    st_label = "Прочитано (База ИИ)" if target_status == "read" else f"В очереди (приоритет: {prio_label})"

    comment = ARXIV_URL_RE.sub("", raw_text)
    comment = OBSIDIAN_FORCE_RE.sub("", comment)
    comment = re.sub(r"!(?:прочитано|1|2|3|наука|общее)\b", "", comment, flags=re.I)
    comment = re.sub(r"\b(?:высокий|средний|низкий)\s+приоритет\b", "", comment, flags=re.I)
    comment = re.sub(r"\s+", " ", comment).strip(" -—,:;")

    results = []
    newly_added_ids = []
    for aid in arxiv_ids[:5]:
        res = add_arxiv_to_papers_queue(aid, comment=comment, priority=priority, target_status=target_status)
        results.append(res)
        if not res["existed"]:
            newly_added_ids.append(res["id"])

    reply_parts = []
    for res in results:
        hdr = (
            f"🔄 **Обновлено на [articles.example.com](https://articles.example.com)** (было `{res['old_status']}` → **{st_label}**):"
            if res["existed"]
            else f"🎓 **Добавлено на [articles.example.com](https://articles.example.com)** → **{st_label}**:"
        )
        tags_str = ", ".join(f"`#{t.strip()}`" for t in (res["topic_tags"] or "").split(",") if t.strip())
        card = [
            hdr,
            f"### [{res['title']}]({res['link']})",
            f"*{res['authors']}* · `{res['pub_date']}`" + (f" · Теги: {tags_str}" if tags_str else ""),
        ]
        card.append("\n" + res["summary_ru"] if res["summary_ru"] else "\n*Подробное саммари догенерируется в фоне на сайте.*")
        reply_parts.append("\n".join(card))

    if also_obsidian or has_diana:
        arxiv_ctx = "\n\n".join(
            f"Статья arXiv:{r['aid']}\nНазвание: {r['title']}\nАвторы: {r['authors']}\nСсылка: {r['link']}\nAbstract: {r['abstract'][:1500]}"
            for r in results
        )
        note_prompt = f"{raw_text}\n\n[МЕТАДАННЫЕ СТАТЬИ С ARXIV]:\n{arxiv_ctx}"
        _, vault_key, title, tags, content_md, clean_raw, _ = route_and_format_note(
            note_prompt, forced_vault="science", source_type="text", allow_todo=False
        )
        rel_path = save_and_push_note(
            vault_key, title, tags, content_md, clean_raw,
            source_type="text", added_paper_ids=newly_added_ids
        )
        tags_obs = ", ".join(f"`#{t}`" for t in tags)
        reply_parts.append(
            f"---\n**Также сохранено в {VAULTS[vault_key]['label']}**\n"
            f"### {title}\nТеги: {tags_obs}\n\n{content_md}\n\n"
            f"*Файл:* `{rel_path}` *(команды: `!перенеси`, `!отмена`)*"
        )
    else:
        if newly_added_ids:
            save_last_action(None, None, raw_text, "arxiv", added_paper_ids=newly_added_ids)
            reply_parts.append("---\n*(Команда `!отмена` — удалить статью из очереди; добавь `!обсидиан`, если нужна ещё и заметка в vault_science)*")
        else:
            reply_parts.append("---\n*(Добавь `!обсидиан` к ссылке, если хочешь также сохранить заметку в vault_science)*")

    calls = llm_router.CALL_HISTORY[start_hist:]
    m_footer = format_models_footer(calls)
    if m_footer:
        reply_parts.append(m_footer)
    matrix_send_room(room, "\n\n".join(reply_parts))

    ids_str = ", ".join(f"`arxiv:{a}`" for a in arxiv_ids[:5])
    send_obsidian_run_log(f"arXiv ({', '.join(arxiv_ids[:3])})", calls, result_summary=f"articles.example.com ({st_label}): {ids_str}", total_sec=time.time() - req_t0)


# --- WEB CLIPPER (ОБЫЧНЫЕ ВЕБ-ССЫЛКИ -> OBSIDIAN) ---
def _html_to_clean_text_with_links(raw_html: str) -> str:
    s = re.sub(r"<br\s*/?>", "\n", raw_html or "", flags=re.I)
    s = re.sub(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', lambda m: f"[{re.sub(r'<[^>]+>', '', m.group(2)).strip()}]({m.group(1)})", s, flags=re.I | re.S)
    s = re.sub(r"<[^>]+>", "", s)
    s = html.unescape(s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()


def fetch_and_clip_url(url: str):
    m_tg = TG_POST_RE.match(url)
    if m_tg:
        ch, post_id = m_tg.group(1), m_tg.group(2)
        try:
            r = smart_http_get(f"https://t.me/{ch}/{post_id}?embed=1", timeout=20)
            page = r.text
            m_txt = re.search(r'class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', page, re.S)
            m_dt = re.search(r'<time[^>]+datetime="([^"]+)"', page)
            m_au = re.search(r'class="tgme_widget_message_owner_name[^"]*"[^>]*>(.*?)</a>', page, re.S)
            body_md = _html_to_clean_text_with_links(m_txt.group(1)) if m_txt else ""
            author = re.sub(r"<[^>]+>", "", html.unescape(m_au.group(1))).strip() if m_au else f"@{ch}"
            pub = m_dt.group(1)[:10] if m_dt else ""
            if body_md:
                first_line = body_md.splitlines()[0][:120]
                return {"ok": True, "url": url, "title": f"{author}: {first_line}", "author": author, "published": pub, "site": f"Telegram (@{ch})", "markdown": body_md, "error": ""}
        except Exception as e:
            return {"ok": False, "url": url, "error": str(e)}

    if YT_URL_RE.match(url):
        try:
            oembed_u = "https://www.youtube.com/oembed?" + urllib.parse.urlencode({"url": url, "format": "json"})
            oj = smart_http_get(oembed_u, timeout=15).json()
            title = (oj.get("title") or "Видео YouTube").strip()
            author = (oj.get("author_name") or "").strip()
            desc = ""
            try:
                page = smart_http_get(url, timeout=15).text
                m_d = re.search(r'<meta[^>]+name="description"[^>]+content="([^"]*)"', page, re.I)
                if m_d:
                    desc = html.unescape(m_d.group(1)).strip()
            except Exception:
                pass
            md_body = f"Видео на YouTube: [{title}]({url})\n\nКанал: **{author}**" + (f"\n\n{desc}" if desc else "")
            return {"ok": True, "url": url, "title": title, "author": author, "published": "", "site": "YouTube", "markdown": md_body, "error": ""}
        except Exception as e:
            return {"ok": False, "url": url, "error": str(e)}

    try:
        r = smart_http_get(url, timeout=25)
    except Exception as e:
        return {"ok": False, "url": url, "error": str(e)[:150]}

    final_url = str(r.url)
    ctype = (r.headers.get("content-type") or "").lower()
    if ctype and not any(tok in ctype for tok in ("text/html", "application/xhtml", "text/plain", "xml")):
        return {"ok": False, "url": final_url, "error": f"Не HTML-страница ({ctype.split(';')[0]})"}

    html_str = r.text
    meta = None
    try:
        meta = trafilatura.extract_metadata(html_str, default_url=final_url)
    except Exception:
        pass

    md_body = ""
    try:
        md_body = trafilatura.extract(
            html_str, url=final_url, output_format="markdown",
            include_links=True, include_images=True, include_tables=True,
            include_formatting=True, include_comments=False, favor_recall=True,
        ) or ""
    except Exception as e:
        log(f"Trafilatura extract warning: {e}")

    title = (getattr(meta, "title", None) or "").strip() if meta else ""
    author = (getattr(meta, "author", None) or "").strip() if meta else ""
    published = (getattr(meta, "date", None) or "").strip() if meta else ""
    site = (getattr(meta, "sitename", None) or getattr(meta, "hostname", None) or "").strip() if meta else ""
    if not site:
        site = urllib.parse.urlparse(final_url).netloc.replace("www.", "")

    if not title:
        m_og = re.search(r'<meta[^>]+property="og:title"[^>]+content="([^"]+)"', html_str, re.I)
        m_ti = re.search(r"<title[^>]*>(.*?)</title>", html_str, re.I | re.S)
        title = html.unescape((m_og.group(1) if m_og else (m_ti.group(1) if m_ti else site))).strip()
        title = re.sub(r"\s+", " ", title)

    if len(md_body.strip()) < 80:
        m_desc = re.search(r'<meta[^>]+(?:property="og:description"|name="description")[^>]+content="([^"]+)"', html_str, re.I)
        desc = html.unescape(m_desc.group(1)).strip() if m_desc else ""
        paras = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", p))).strip() for p in re.findall(r"<p[^>]*>(.*?)</p>", html_str, re.I | re.S)]
        paras = [p for p in paras if len(p) > 40][:25]
        md_body = "\n\n".join(([desc] if desc else []) + paras).strip()

    if not md_body:
        return {"ok": False, "url": final_url, "error": "Страница не отдала текстовый контент (возможно, требует JS)"}

    if len(md_body) > 70000:
        md_body = md_body[:70000].rstrip() + "\n\n*(текст страницы обрезан до 70 000 символов)*"

    return {"ok": True, "url": final_url, "title": title[:200], "author": author[:150], "published": published[:30], "site": site[:100], "markdown": md_body.strip(), "error": ""}


def process_web_clip_input(raw_text, target_url, room, start_hist, req_t0):
    force_yt_mat = bool(YT_MAT_CMD_RE.search(raw_text))
    force_liked = bool(LIKED_CMD_RE.search(raw_text)) and not force_yt_mat
    forced_vault, cleaned_text = extract_forced_vault(raw_text)
    if force_yt_mat:
        forced_vault = "general"
        cleaned_text = YT_MAT_CMD_RE.sub(" ", cleaned_text).strip()
    elif force_liked:
        forced_vault = "general"
        cleaned_text = LIKED_CMD_RE.sub(" ", cleaned_text).strip()
    cleaned_text = OBSIDIAN_FORCE_RE.sub(" ", cleaned_text).strip()
    user_comment = cleaned_text.replace(target_url, "").strip(" -—\n")
    clip_subdir = "youtube_materials" if force_yt_mat else ("liked_news" if force_liked else None)

    clip = fetch_and_clip_url(target_url)
    if not clip.get("ok"):
        log(f"Web Clipper не смог скачать {target_url}: {clip.get('error')}")
        _, vault_key, title, tags, content_md, clean_raw, _ = route_and_format_note(
            cleaned_text, forced_vault=forced_vault, source_type="text", allow_todo=False
        )
        rel_path = save_and_push_note(
            vault_key, title, tags, content_md, clean_raw, source_type="text",
            subdir_override=clip_subdir,
            extra_frontmatter={"source_url": target_url},
        )
        if force_yt_mat:
            try:
                import youtube_sync
                youtube_sync.attach_clip_to_material(
                    url=target_url, orig_url=target_url, title=title,
                    summary=content_md[:1200], vault_rel_path=rel_path, tags=", ".join(tags),
                )
            except Exception as e:
                log(f"youtube_sync attach fallback warning: {e}")
        tags_str = ", ".join(f"`#{t}`" for t in tags)
        calls = llm_router.CALL_HISTORY[start_hist:]
        m_footer = format_models_footer(calls)
        matrix_send_room(
            room,
            f"⚠️ *Полную страницу скачать не удалось (`{clip.get('error')}`), сохранил как заметку со ссылкой.*\n\n"
            f"**Хранилище: {VAULTS[vault_key]['label']}**\n"
            f"### {title}\nТеги: {tags_str}\n\n{content_md}\n\n---\n"
            f"*Файл:* `{rel_path}` *(команды: `!перенеси`, `!отмена`)*"
            + (f"\n\n{m_footer}" if m_footer else "")
        )
        send_obsidian_run_log(f"Web Clipper fallback ({target_url[:40]})", calls, result_summary=f"{vault_key}: `{rel_path}`", total_sec=time.time() - req_t0)
        return

    has_diana, diana_ctx = (False, "")
    if DIANA_TRIGGER_RE.search(user_comment):
        has_diana, diana_ctx = build_diana_research_context(f"{user_comment}\nСтатья: {clip['title']} ({clip['url']})")

    vault_instr = (
        f"Используй строго хранилище \"{forced_vault}\"."
        if forced_vault else
        "Выбери хранилище:\n"
        "- \"science\": математика, теория игр, COMSOC, алгоритмы, CS-исследования, научные статьи, преподавание.\n"
        "- \"general\": новости, IT/Linux/техника, идеи для YouTube, культура, кино, музыка, публицистика, жизнь."
    )
    sys_p = (
        "Ты редактор Obsidian Web Clipper. Тебе передана скачанная веб-страница и (возможно) комментарий пользователя.\n"
        f"{vault_instr}\n\n"
        "Твоя задача:\n"
        "1) Придумай чистый понятный заголовок (без названия сайта в конце и без символов / : * ? \" < > |).\n"
        "2) Выбери 2–4 точных тега (обязательно включи тег `веб-клиппинг`).\n"
        "3) Напиши на русском языке чёткое, содержательное краткое содержание статьи (3–5 предложений + 3–5 главных тезисов списком; формулы в LaTeX `$...$` если есть).\n"
        "4) Если ниже есть блок [ЗАПРОС К ДАЙАНЕ], добавь через пустую строку callout `> [!info] 🔎 Ответ Дайаны` с ответом на вопрос пользователя.\n\n"
        "ФОРМАТ ОТВЕТА (СТРОГО без JSON и без ```):\n"
        "VAULT: science или general\n"
        "TITLE: Заголовок статьи\n"
        "TAGS: веб-клиппинг, тег2, тег3\n"
        "---\n"
        "(Здесь краткое содержание и при необходимости блок Дайаны)"
    )

    llm_in = (
        f"URL: {clip['url']}\nСайт: {clip['site']}\nЗаголовок страницы: {clip['title']}\n"
        f"Автор: {clip['author'] or 'не указан'}\nДата: {clip['published'] or 'не указана'}\n"
        f"Комментарий пользователя: {user_comment or '(нет)'}\n\n"
        f"Текст страницы:\n{clip['markdown'][:14000]}"
    )
    if has_diana:
        llm_in += f"\n\n[ЗАПРОС К ДАЙАНЕ И РЕЗУЛЬТАТЫ ПОИСКА]:\n{diana_ctx}"

    raw_out = call_llm(sys_p, llm_in, task_name=f"Web Clipper: {clip['title'][:32]}").strip()
    vault_key, title, tags, summary_md = parse_vault_header_output(
        raw_out, forced_vault=forced_vault, default_title=clip["title"], default_tags=["веб-клиппинг"], has_diana=has_diana
    )
    if "веб-клиппинг" not in tags:
        tags.insert(0, "веб-клиппинг")

    meta_line_parts = [f"**Источник:** [{clip['site']}]({clip['url']})"]
    if clip["author"]:
        meta_line_parts.append(f"**Автор:** {clip['author']}")
    if clip["published"]:
        meta_line_parts.append(f"**Дата:** {clip['published']}")

    body_parts = [" · ".join(meta_line_parts)]
    if user_comment:
        quoted_comment = "\n".join(f"> {ln}" for ln in user_comment.splitlines())
        body_parts.append(f"> [!note] Комментарий\n{quoted_comment}")

    if "> [!info]" in summary_md:
        s_main, s_diana = summary_md.split("> [!info]", 1)
        if s_main.strip():
            q_sum = "\n".join(f"> {ln}" for ln in s_main.strip().splitlines())
            body_parts.append(f"> [!summary] Краткое содержание\n{q_sum}")
        body_parts.append("> [!info]" + s_diana.strip())
    else:
        q_sum = "\n".join(f"> {ln}" for ln in summary_md.strip().splitlines())
        body_parts.append(f"> [!summary] Краткое содержание\n{q_sum}")

    body_parts.append("---\n\n## Полный текст страницы\n\n" + clip["markdown"])
    full_content_md = "\n\n".join(body_parts)

    extra_fm = {"source_url": clip["url"], "clipped": "true"}
    if clip["author"]:
        extra_fm["author"] = clip["author"]
    if clip["published"]:
        extra_fm["published"] = clip["published"]
    if clip["site"]:
        extra_fm["site"] = clip["site"]

    rel_path = save_and_push_note(
        vault_key, title, tags, full_content_md, raw_text,
        source_type="clip",
        subdir_override=clip_subdir,
        extra_frontmatter=extra_fm,
    )
    if force_yt_mat:
        try:
            import youtube_sync
            youtube_sync.attach_clip_to_material(
                url=clip["url"], orig_url=target_url, title=title,
                summary=summary_md, vault_rel_path=rel_path, tags=", ".join(tags),
            )
        except Exception as e:
            log(f"youtube_sync attach warning: {e}")
    tags_str = ", ".join(f"`#{t}`" for t in tags)
    kb_size = len(clip["markdown"].encode("utf-8")) / 1024.0
    dest_label = (
        "🎬 `Obsidian -> youtube_materials` (материалы YouTube-студии)"
        if force_yt_mat
        else ("⭐ `Obsidian -> liked_news` (эталон для обучения дайджеста)" if force_liked else VAULTS[vault_key]["label"])
    )
    calls = llm_router.CALL_HISTORY[start_hist:]
    m_footer = format_models_footer(calls)
    reply_lines = [
        f"📎 **Web Clipper → {dest_label}**",
        f"### {title}",
        f"Теги: {tags_str} · [Открыть источник]({clip['url']})",
    ]
    if user_comment:
        reply_lines.append(f"\n> *Комментарий:* {user_comment}")
    reply_lines.append("\n" + summary_md)
    reply_lines.append(
        f"\n---\n*Сохранено `{kb_size:.1f} КБ` полного текста в* `{rel_path}` "
        f"*(команды: `!перенеси`, `!отмена`; добавь `!лайк` к ссылке для `liked_news`)*"
    )
    if m_footer:
        reply_lines.append("\n" + m_footer)
    matrix_send_room(room, "\n".join(reply_lines))
    send_obsidian_run_log(f"Web Clipper: {title[:40]}", calls, result_summary=f"{vault_key}: `{rel_path}` ({kb_size:.1f} КБ)", total_sec=time.time() - req_t0)


# --- КАРТИНКИ (M.IMAGE -> VISION + OBSIDIAN ATTACHMENTS) ---
def extract_image_caption_and_ext(content):
    info = content.get("info") or {}
    mime = (info.get("mimetype") or "").lower().split(";")[0].strip()
    body = (content.get("body") or "").strip()
    fname = (content.get("filename") or "").strip()

    ext = MIME_TO_EXT.get(mime, "")
    if not ext:
        cand = pathlib.Path(fname or body).suffix.lower()
        ext = cand if cand in IMAGE_EXTS else ".jpg"

    caption = ""
    if fname and body and body != fname:
        caption = body
    elif body:
        looks_like_fname = bool(re.fullmatch(r"[\w\-. ()]+\.(?:jpe?g|png|webp|gif|heic|heif|bmp)", body, re.I))
        if not looks_like_fname:
            caption = body
    return caption, ext, mime


def prepare_vision_jpeg(image_path: pathlib.Path, tmpdir: pathlib.Path):
    preview = tmpdir / "vision_preview.jpg"
    try:
        subprocess.run(
            ["ffmpeg", "-nostdin", "-y", "-i", str(image_path),
             "-vf", "scale='min(1280,iw)':-2", "-frames:v", "1", "-q:v", "4", str(preview)],
            capture_output=True, check=True, timeout=25,
        )
        if preview.exists() and preview.stat().st_size > 0:
            return [("image/jpeg", base64.b64encode(preview.read_bytes()).decode("ascii"))]
    except Exception as e:
        log(f"ffmpeg vision resize warning: {e}")

    try:
        raw = image_path.read_bytes()
        if len(raw) <= 3_500_000:
            ext = image_path.suffix.lower()
            mime = {".png": "image/png", ".webp": "image/webp", ".gif": "image/gif"}.get(ext, "image/jpeg")
            return [(mime, base64.b64encode(raw).decode("ascii"))]
    except Exception:
        pass
    return None


def handle_image_event(content, room):
    mxc_url = content.get("url")
    if not mxc_url:
        return
    req_t0 = time.time()
    start_hist = len(llm_router.CALL_HISTORY)
    caption, ext, _ = extract_image_caption_and_ext(content)
    relates = content.get("m.relates_to") or {}
    caption = strip_matrix_reply_fallback(caption, bool(relates.get("m.in_reply_to")))

    matrix_send_room(room, f"*Сохраняю и анализирую изображение...*{busy_suffix()}")

    with tempfile.TemporaryDirectory() as tmpdir_str:
        tmpdir = pathlib.Path(tmpdir_str)
        raw_img = tmpdir / f"matrix_img{ext}"
        download_mxc(mxc_url, raw_img)

        final_img = raw_img
        final_ext = ext
        if ext in {".heic", ".heif"}:
            conv = tmpdir / "matrix_img.jpg"
            try:
                subprocess.run(["ffmpeg", "-nostdin", "-y", "-i", str(raw_img), "-q:v", "2", str(conv)], capture_output=True, check=True, timeout=25)
                if conv.exists() and conv.stat().st_size > 0:
                    final_img = conv
                    final_ext = ".jpg"
            except Exception as e:
                log(f"HEIC convert warning: {e}")

        vision_images = prepare_vision_jpeg(final_img, tmpdir)

        llm_router.EXHAUSTED_MODELS.clear()
        llm_router.EXHAUSTED_MODEL_IDS.clear()

        d_handled, d_reply, cal_evs, todo_add_ids, todo_chk_ids, cult_ids, also_save_note, note_text = (
            False, "", [], [], [], [], True, caption
        )
        if caption and is_diana_trigger(caption):
            d_handled, d_reply, cal_evs, todo_add_ids, todo_chk_ids, cult_ids, also_save_note, note_text = maybe_handle_diana_assistant(
                caption, images=vision_images
            )

        if d_handled and not also_save_note:
            if cal_evs or todo_add_ids or todo_chk_ids or cult_ids:
                save_last_action(
                    None, None, caption, "image",
                    calendar_events=cal_evs, added_culture_ids=cult_ids,
                    todo_added_ids=todo_add_ids, todo_checked_ids=todo_chk_ids,
                )
                d_reply += "\n\n---\n*(Команда `!отмена` — отменить изменения)*"
            calls = llm_router.CALL_HISTORY[start_hist:]
            m_footer = format_models_footer(calls)
            if m_footer:
                d_reply += f"\n\n{m_footer}"
            matrix_send_room(room, d_reply)
            send_obsidian_run_log(
                "Дайана по изображению", calls,
                result_summary=f"календарь +{len(cal_evs)}, задачи +{len(todo_add_ids)}/✓{len(todo_chk_ids)}, culture +{len(cult_ids)}",
                total_sec=time.time() - req_t0,
            )
            return

        forced_vault, clean_caption = extract_forced_vault(note_text or "")
        user_desc = (
            f"Подпись пользователя к изображению: {clean_caption}"
            if clean_caption
            else "Пользователь отправил изображение без текстовой подписи. Проанализируй изображение, подбери хранилище, короткий заголовок, теги и краткое полезное описание."
        )

        _, vault_key, title, tags, content_md, _, _ = route_and_format_note(
            user_desc, forced_vault=forced_vault, source_type="image", images=vision_images, allow_todo=False
        )

        now = dt.datetime.now(TZ_MSK)
        img_filename = f"{now.strftime('%Y-%m-%d_%H-%M-%S')}_{safe_filename(title)}{final_ext}"
        full_md = f"![[{img_filename}]]\n\n{content_md}".strip()

        rel_path = save_and_push_note(
            vault_key, title, tags, full_md, clean_caption or title,
            source_type="image", calendar_events=cal_evs, added_culture_ids=cult_ids,
            todo_added_ids=todo_add_ids, todo_checked_ids=todo_chk_ids,
            attachment_files=[(final_img, img_filename)],
        )
        tags_str = ", ".join(f"`#{t}`" for t in tags)
        calls = llm_router.CALL_HISTORY[start_hist:]
        m_footer = format_models_footer(calls)

        parts = []
        if d_handled and d_reply:
            parts.append(d_reply + "\n\n---")
        parts.append(
            f"🖼️ **Изображение сохранено → {VAULTS[vault_key]['label']}**\n"
            f"### {title}\nТеги: {tags_str}\n\n{content_md}"
        )
        parts.append(f"\n---\n*Заметка:* `{rel_path}` · *Файл:* `attachments/{img_filename}` *(команды: `!перенеси`, `!отмена`)*")
        if m_footer:
            parts.append("\n" + m_footer)
        matrix_send_room(room, "\n".join(parts))
        send_obsidian_run_log(f"Изображение: {title[:40]}", calls, result_summary=f"{vault_key}: `{rel_path}`", total_sec=time.time() - req_t0)


# --- ОБЫЧНЫЕ ЗАМЕТКИ И АВТО-ДЕТЕКТ ЗАДАЧ (5 КОЛОНОК) ---
def parse_vault_header_output(raw_out, forced_vault=None, default_title="Заметка из Matrix", default_tags=None, has_diana=False):
    if raw_out.startswith("```"):
        raw_out = re.sub(r"^```[a-zA-Z]*\n?", "", raw_out)
        raw_out = re.sub(r"\n?```$", "", raw_out).strip()

    parsed_vault, parsed_title, parsed_tags, content_md = "", "", [], ""
    m_split = re.split(r"\n---\s*\n", raw_out, maxsplit=1)
    if len(m_split) == 2:
        header_part, body_part = m_split[0], m_split[1].strip()
        for line in header_part.splitlines():
            m_v = re.match(r"^VAULT:\s*(.+)$", line.strip(), re.I)
            m_t = re.match(r"^TITLE:\s*(.+)$", line.strip(), re.I)
            m_g = re.match(r"^TAGS:\s*(.+)$", line.strip(), re.I)
            if m_v:
                parsed_vault = m_v.group(1).strip().lower()
            elif m_t:
                parsed_title = m_t.group(1).strip().strip('"*')
            elif m_g:
                parsed_tags = [re.sub(r"[^a-zA-Zа-яА-Я0-9_-]", "", x.strip().lstrip("#")) for x in m_g.group(1).split(",") if x.strip()]
        content_md = body_part
    else:
        content_md = raw_out

    vault_key = forced_vault or ("science" if "science" in parsed_vault else ("general" if "general" in parsed_vault else "general"))
    if vault_key not in VAULTS or not VAULTS[vault_key]["dir"].is_dir():
        vault_key = "general"

    title = parsed_title or default_title
    tags = [t for t in parsed_tags if t] or list(default_tags or (["дайана"] if has_diana else ["заметка"]))
    if has_diana and "дайана" not in tags:
        tags.append("дайана")
    return vault_key, title, tags, content_md


def route_and_format_note(raw_text, forced_vault=None, source_type="text", images=None, allow_todo=True):
    text = raw_text.strip()
    if OBSIDIAN_FORCE_RE.search(text):
        text = OBSIDIAN_FORCE_RE.sub(" ", text).strip()
        allow_todo = False
    if not forced_vault:
        forced_vault, text = extract_forced_vault(text)
    if forced_vault:
        allow_todo = False

    has_diana, diana_ctx = build_diana_research_context(text)
    if has_diana:
        allow_todo = False

    vault_instr = (
        f"Используй строго хранилище \"{forced_vault}\"."
        if forced_vault else
        "Определи хранилище:\n"
        "- \"science\": чистая математика, теория игр, COMSOC, графы/гиперграфы, доказательство теоремы/леммы, научная статья, формулы на доске, преподавание в вузе.\n"
        "- \"general\": идея для видео/ролика на YouTube, сценарий, шутка, интересный факт, история, мысль о кино/музыке/жизни, фото, бытовые впечатления."
    )

    if source_type == "voice":
        source_hint = "Входной материал — расшифровка голосовой заметки. Убери слова-паразиты и исправь опечатки распознавания речи."
    elif source_type == "image":
        source_hint = (
            "Входной материал — фотография/скриншот и подпись пользователя. "
            "Если на фото математика/доска/книга — перенеси формулы в LaTeX ($...$ / $$...$$). "
            "Если бытовая сцена/чай/мем — сохрани живую подпись пользователя и добавь 1–2 лаконичных предложения."
        )
    else:
        source_hint = "Входной материал — письменная текстовая заметка. Бережно сохрани мысль, ссылки, код, списки и формулы LaTeX."

    todo_rule = ""
    if allow_todo:
        todo_rule = (
            "\nПРАВИЛО 1 — КИНО И МУЗЫКА (`ACTION: culture`):\n"
            "Если пользователь хочет добавить фильм, сериал, мультфильм, музыкальный альбом или артиста к просмотру/прослушиванию/в список ожидания "
            "(напр.: «надо посмотреть фильм ...», «добавь в список ожидания сериал ...», «послушать альбом ...»), "
            "КАТЕГОРИЧЕСКИ НЕ КЛАДИ ЭТО В БЫТОВЫЕ ЗАДАЧИ! Верни строго:\n"
            "ACTION: culture\n"
            "---\n"
            '{"media_type": "movie|music", "title": "название", "orig_title": "", "creator": "режиссёр или исполнитель если известен", "status": "queued|waiting", "needs_lookup": true, "search_query": "запрос для поиска"}\n'
            "(status='waiting' если сказано «список ожидания / жду выхода / ещё не вышел», иначе 'queued').\n"
            "\nПРАВИЛО 2 — ПЛАНИРОВЩИК 5 КОЛОНОК (`ACTION: todo`):\n"
            "Если это конкретная задача, покупка или подарок в вишлист знакомого — НЕ создавай отдельный файл, а верни `ACTION: todo` с точным тегом колонки:\n"
            "- `[наука]` — математика, исследования, преподавание, семинары, лекции, проверка контрольных/работ;\n"
            "- `[ютуб]` — конкретные задачи по съёмке, монтажу, сценарию, превью видео;\n"
            "- `[покупки]` — купить что-то себе или в дом;\n"
            "- `[вишлист | Имя]` — подарок или хотелка знакомого (напр. `- [вишлист | Вася] Механическая клавиатура`);\n"
            "- `[быт]` — только обычные личные/бытовые дела (уборка, документы, врачи, поездки), которые НЕ подходят под категории выше!\n"
            "Формат:\nACTION: todo\n---\n- [наука] Проверить контрольные\n"
            "ВАЖНО: Развёрнутые идеи для YouTube, сценарии, математические идеи/доказательства, шутки, факты и вопросы — это ВСЕГДА обычная заметка (`ACTION: note`), даже если внутри есть слово «надо»!\n"
        )

    sys_p = (
        "Ты умный редактор и маршрутизатор заметок для двух хранилищ Obsidian пользователя.\n\n"
        f"{vault_instr}\n\n"
        f"{source_hint}\n"
        f"{todo_rule}\n"
        "Правила оформления заметки (`ACTION: note`):\n"
        "1) Если \"general\": выбери 1–3 тега из [\"идея-для-сценария\", \"ютуб\", \"шутка\", \"факт\", \"мысль\", \"культура\", \"задача\", \"жизнь\", \"фото\"].\n"
        "2) Если \"science\": выбери 1–3 тега из [\"математика\", \"теория-игр\", \"comsoc\", \"гиперграфы\", \"рекомендации\", \"идея-доказательства\", \"лемма\", \"преподавание\", \"семинар\"]; формулы в LaTeX ($...$ и $$...$$).\n\n"
        "Придумай короткий понятный заголовок (3–6 слов, без символов / : * ? \" < > |).\n"
        "ОСОБОЕ ПРАВИЛО «ДАЙАНА»: Если ниже приведён блок [ЗАПРОС К ДАЙАНЕ И РЕЗУЛЬТАТЫ ПОИСКА], добавь тег `дайана`, "
        "оформи вопрос пользователя, а затем через пустую строку callout `> [!info] 🔎 Ответ Дайаны` с ответом и 1–3 ссылками.\n\n"
        "ФОРМАТ ОТВЕТА ДЛЯ ЗАМЕТКИ (СТРОГО без JSON и без ```):\n"
        "ACTION: note\n"
        "VAULT: science или general\n"
        "TITLE: Короткий заголовок заметки\n"
        "TAGS: тег1, тег2, тег3\n"
        "---\n"
        "(Полный текст заметки в Markdown)"
    )

    llm_input = f"{text}\n\n[ЗАПРОС К ДАЙАНЕ И РЕЗУЛЬТАТЫ ПОИСКА]:\n{diana_ctx}" if has_diana else text
    task_lbl = {"voice": "Голосовая заметка", "image": "Изображение (Vision)", "text": "Текстовая заметка"}.get(source_type, "Obsidian Note")
    raw_out = call_llm(sys_p, llm_input, task_name=task_lbl, images=images).strip()

    cleaned_raw_out = raw_out
    if cleaned_raw_out.startswith("```"):
        cleaned_raw_out = re.sub(r"^```[a-zA-Z]*\n?", "", cleaned_raw_out)
        cleaned_raw_out = re.sub(r"\n?```$", "", cleaned_raw_out).strip()

    if allow_todo and re.match(r"^ACTION:\s*culture\b", cleaned_raw_out, re.I):
        c_obj = parse_json_obj(cleaned_raw_out, {})
        if c_obj and (c_obj.get("title") or c_obj.get("creator") or c_obj.get("search_query")):
            return "culture", "general", "", [], "", text, [c_obj]

    if allow_todo and re.match(r"^ACTION:\s*todo\b", cleaned_raw_out, re.I):
        parts = re.split(r"\n---\s*\n", cleaned_raw_out, maxsplit=1)
        body = parts[1] if len(parts) == 2 else ""
        todo_items = []
        col_map = {
            "быт": "life", "life": "life", "дела": "life", "tasks": "life",
            "наука": "science", "science": "science", "учеба": "science", "преподавание": "science",
            "ютуб": "youtube", "youtube": "youtube",
            "покупки": "shopping", "shopping": "shopping",
            "вишлист": "wishlist", "wishlist": "wishlist", "подарок": "wishlist",
        }
        for ln in body.splitlines():
            ln = ln.strip()
            if not ln:
                continue
            m_it = re.match(r"^(?:[-*•]\s*)?(?:\[([^\]]+)\]\s*)?(.+)$", ln)
            if m_it:
                tag_raw = (m_it.group(1) or "быт").strip()
                item_txt = m_it.group(2).strip()
                person = ""
                if "|" in tag_raw:
                    sec_part, person_part = tag_raw.split("|", 1)
                    tag_raw = sec_part.strip()
                    person = person_part.strip()
                col_key = col_map.get(tag_raw.lower(), "life")
                if item_txt:
                    todo_items.append({"column_key": col_key, "title": item_txt, "person": person})
        if todo_items:
            return "todo", "general", "", [], "", text, todo_items

    default_tags = ["фото"] if source_type == "image" else (["дайана"] if has_diana else ["заметка"])
    vault_key, title, tags, content_md = parse_vault_header_output(
        cleaned_raw_out, forced_vault=forced_vault, default_title="Заметка из Matrix", default_tags=default_tags, has_diana=has_diana
    )
    if not content_md:
        content_md = text
    return "note", vault_key, title, tags, content_md, text, []


def save_last_action(
    vault_key=None,
    rel_path=None,
    raw_text="",
    source_type="text",
    calendar_events=None,
    attachments=None,
    added_paper_ids=None,
    added_culture_ids=None,
    todo_added_ids=None,
    todo_checked_ids=None,
):
    info = json.dumps({
        "vault": vault_key,
        "rel_path": rel_path,
        "attachments": attachments or [],
        "raw_text": raw_text,
        "source_type": source_type,
        "calendar_events": calendar_events or [],
        "added_paper_ids": added_paper_ids or [],
        "added_culture_ids": added_culture_ids or [],
        "todo_added_ids": todo_added_ids or [],
        "todo_checked_ids": todo_checked_ids or [],
    }, ensure_ascii=False)
    with get_db() as con:
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('last_obsidian_note', ?)", (info,))
        con.commit()


def save_and_push_note(
    vault_key, title, tags, content_md, raw_text, source_type="voice",
    calendar_events=None, subdir_override=None, extra_frontmatter=None,
    attachment_files=None, added_paper_ids=None, added_culture_ids=None,
    todo_added_ids=None, todo_checked_ids=None,
):
    vcfg = VAULTS[vault_key]
    vault_dir = vcfg["dir"]
    inbox_sub = subdir_override if subdir_override is not None else vcfg["inbox"]

    now = dt.datetime.now(TZ_MSK)
    dt_str = now.strftime("%Y-%m-%d %H:%M")
    file_prefix = now.strftime("%Y-%m-%d_%H-%M-%S")
    fname = f"{file_prefix}_{safe_filename(title)}.md"

    with _vault_git_lock(vault_key):
        try:
            git_run(vault_dir, ["pull", "--rebase", "-X", "theirs", "--autostash"])
        except Exception as e:
            log(f"Git pull warning in {vault_key}: {e}")

        target_dir = vault_dir / inbox_sub if inbox_sub else vault_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        file_path = target_dir / fname
        rel_path = file_path.relative_to(vault_dir).as_posix()

        rel_attachments = []
        if attachment_files:
            att_dir = target_dir / "attachments"
            att_dir.mkdir(parents=True, exist_ok=True)
            for src_p, dest_name in attachment_files:
                dst_p = att_dir / dest_name
                shutil.copy2(src_p, dst_p)
                rel_attachments.append(dst_p.relative_to(vault_dir).as_posix())

        tags_yaml = ", ".join(tags)
        md_lines = [
            "---",
            f"created: \"{dt_str}\"",
            f"source: matrix-{source_type}",
            f"vault: {vault_key}",
        ]
        for k, v in (extra_frontmatter or {}).items():
            if v:
                md_lines.append(f"{k}: {json.dumps(str(v), ensure_ascii=False)}")
        md_lines.extend([f"tags: [{tags_yaml}]", "---", "", f"# {title}", "", content_md])
        if source_type == "voice" and raw_text:
            md_lines.extend(["", "---", "<details>", "<summary>Исходная дословная расшифровка</summary>", "", raw_text, "", "</details>"])

        file_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

        git_run(vault_dir, ["add", rel_path, *rel_attachments])
        git_run(vault_dir, ["commit", "-m", f"Matrix note ({vault_key}): {title}"])
        git_pull_and_push_safe(vault_dir)
    log(f"Успешно отправлено в GitHub ({vault_key}): {rel_path}")

    save_last_action(
        vault_key, rel_path, raw_text, source_type,
        calendar_events=calendar_events, attachments=rel_attachments,
        added_paper_ids=added_paper_ids, added_culture_ids=added_culture_ids,
        todo_added_ids=todo_added_ids, todo_checked_ids=todo_checked_ids,
    )
    return rel_path


def undo_last_note():
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='last_obsidian_note'").fetchone()
    if not row or not row["v"]:
        return None
    data = json.loads(row["v"])
    removed_parts = []

    for ev in data.get("calendar_events") or []:
        try:
            gcal_sync.delete_calendar_event(ev.get("calendar_id") or GCAL_ID, ev["gcal_event_id"])
            removed_parts.append(f"Событие из календаря (`{ev['gcal_event_id']}`)")
        except Exception as e:
            removed_parts.append(f"Ошибка удаления события: {e}")

    paper_ids = data.get("added_paper_ids") or []
    if paper_ids:
        with get_db() as con:
            for pid in paper_ids:
                con.execute("DELETE FROM papers_queue WHERE id=?", (pid,))
                con.execute("DELETE FROM seen WHERE uid=?", (pid,))
                removed_parts.append(f"Статья с articles.example.com (`{pid}`)")
            con.commit()

    culture_ids = data.get("added_culture_ids") or []
    if culture_ids:
        with get_db() as con:
            for cid in culture_ids:
                row_c = con.execute("SELECT title FROM culture_queue WHERE id=?", (cid,)).fetchone()
                cname = row_c["title"] if row_c else cid
                con.execute("DELETE FROM culture_queue WHERE id=?", (cid,))
                removed_parts.append(f"Карточка с culture.example.com («{cname}»)")
            con.commit()

    todo_add_ids = data.get("todo_added_ids") or []
    todo_chk_ids = data.get("todo_checked_ids") or []
    if todo_add_ids or todo_chk_ids:
        for tid in todo_add_ids:
            tasks_sync.delete_task(int(tid))
        for tid in todo_chk_ids:
            tasks_sync.update_task(int(tid), status="todo")
        try:
            tasks_sync.sync_obsidian_todo(do_push=True, pull_first=True)
        except Exception:
            pass
        removed_parts.append(f"Задачи в plan.example.com / Obsidian (удалено {len(todo_add_ids)}, возвращено {len(todo_chk_ids)})")

    vault_key = data.get("vault")
    rel_path = data.get("rel_path")
    attachments = data.get("attachments") or []
    if vault_key and (rel_path or attachments):
        vault_dir = VAULTS[vault_key]["dir"]
        with _vault_git_lock(vault_key):
            git_run(vault_dir, ["pull", "--rebase", "-X", "theirs", "--autostash"])
            to_rm = [p for p in ([rel_path] + attachments) if p and (vault_dir / p).exists()]
            if to_rm:
                git_run(vault_dir, ["rm", "-f", *to_rm])
                git_run(vault_dir, ["commit", "-m", f"Remove Matrix note: {rel_path or to_rm[0]}"])
                git_pull_and_push_safe(vault_dir)
        removed_parts.append(f"{VAULTS[vault_key]['label']} -> `{rel_path}`")

    with get_db() as con:
        con.execute("DELETE FROM state WHERE k='last_obsidian_note'")
        con.commit()
    return "; ".join(removed_parts) if removed_parts else None


def move_last_note_to_other_vault():
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='last_obsidian_note'").fetchone()
    if not row or not row["v"]:
        return None
    data = json.loads(row["v"])
    old_vault = data.get("vault")
    old_rel = data.get("rel_path")
    if not (old_vault and old_rel):
        return None
    new_vault = "science" if old_vault == "general" else "general"
    if not VAULTS[new_vault]["dir"].is_dir():
        raise RuntimeError(f"Папка второго хранилища {VAULTS[new_vault]['dir']} ещё не склонирована.")

    old_dir = VAULTS[old_vault]["dir"]
    source_type = data.get("source_type", "text")
    attachments = data.get("attachments") or []

    with tempfile.TemporaryDirectory() as tmpdir_str:
        tmpdir = pathlib.Path(tmpdir_str)
        saved_atts = []
        with _vault_git_lock(old_vault):
            git_run(old_dir, ["pull", "--rebase", "-X", "theirs", "--autostash"])
            old_md_text = (old_dir / old_rel).read_text(encoding="utf-8") if (old_dir / old_rel).exists() else ""
            for att_rel in attachments:
                att_src = old_dir / att_rel
                if att_src.exists():
                    tmp_copy = tmpdir / att_src.name
                    shutil.copy2(att_src, tmp_copy)
                    saved_atts.append((tmp_copy, att_src.name))

            to_rm = [p for p in ([old_rel] + attachments) if p and (old_dir / p).exists()]
            if to_rm:
                git_run(old_dir, ["rm", "-f", *to_rm])
                git_run(old_dir, ["commit", "-m", f"Move note to {new_vault}: {old_rel}"])
                git_pull_and_push_safe(old_dir)

        raw_text = data.get("raw_text") or ""
        cal_evs = data.get("calendar_events") or []
        paper_ids = data.get("added_paper_ids") or []
        cult_ids = data.get("added_culture_ids") or []

        if source_type == "clip" and old_md_text:
            m_title = re.search(r"^#\s+(.+)$", old_md_text, re.M)
            title = m_title.group(1).strip() if m_title else pathlib.Path(old_rel).stem
            body_after_h1 = re.split(r"^#\s+.+\n+", old_md_text, maxsplit=1, flags=re.M)[-1].strip()
            tags = ["веб-клиппинг", "математика" if new_vault == "science" else "мысль"]
            new_rel = save_and_push_note(
                new_vault, title, tags, body_after_h1, raw_text,
                source_type="clip", calendar_events=cal_evs, added_paper_ids=paper_ids, added_culture_ids=cult_ids
            )
            return new_vault, title, tags, body_after_h1[:1200] + ("\n\n*(полный клиппинг перенесён)*" if len(body_after_h1) > 1200 else ""), new_rel

        _, _, title, tags, content_md, _, _ = route_and_format_note(
            raw_text, forced_vault=new_vault, source_type=("text" if source_type == "image" else source_type), allow_todo=False
        )
        if saved_atts:
            embeds = "\n".join(f"![[{name}]]" for _, name in saved_atts)
            content_md = f"{embeds}\n\n{content_md}".strip()

        new_rel = save_and_push_note(
            new_vault, title, tags, content_md, raw_text,
            source_type=source_type, calendar_events=cal_evs, attachment_files=saved_atts,
            added_paper_ids=paper_ids, added_culture_ids=cult_ids,
        )
        return new_vault, title, tags, content_md, new_rel


def process_user_input(raw_text, room, source_type="text", extra_log_notes=None):
    req_t0 = time.time()
    start_hist = len(llm_router.CALL_HISTORY)
    llm_router.EXHAUSTED_MODELS.clear()
    llm_router.EXHAUSTED_MODEL_IDS.clear()

    urls = []
    if source_type == "text":
        arxiv_ids = []
        for m in ARXIV_URL_RE.finditer(raw_text):
            aid = m.group(1)
            if aid not in arxiv_ids:
                arxiv_ids.append(aid)
        if arxiv_ids:
            process_arxiv_input(raw_text, arxiv_ids, room, start_hist, req_t0)
            return

        urls = [u for u in extract_urls(raw_text) if not ARXIV_URL_RE.match(u)]
        force_clip = bool(LIKED_CMD_RE.search(raw_text) or YT_MAT_CMD_RE.search(raw_text) or OBSIDIAN_FORCE_RE.search(raw_text))
        if urls and (force_clip or not is_diana_trigger(raw_text)):
            process_web_clip_input(raw_text, urls[0], room, start_hist, req_t0)
            return

    d_handled, d_reply, cal_evs, todo_add_ids, todo_chk_ids, cult_ids, also_save_note, note_text = maybe_handle_diana_assistant(raw_text)
    if not d_handled and urls:
        process_web_clip_input(raw_text, urls[0], room, start_hist, req_t0)
        return
    if d_handled and not also_save_note:
        if cal_evs or todo_add_ids or todo_chk_ids or cult_ids:
            save_last_action(
                None, None, raw_text, source_type,
                calendar_events=cal_evs, added_culture_ids=cult_ids,
                todo_added_ids=todo_add_ids, todo_checked_ids=todo_chk_ids,
            )
            d_reply += "\n\n---\n*(Команда `!отмена` — отменить изменения)*"
        if source_type == "voice":
            d_reply += f"\n\n> *Расшифровка:* {raw_text}"
        calls = llm_router.CALL_HISTORY[start_hist:]
        m_footer = format_models_footer(calls)
        if m_footer:
            d_reply += f"\n\n{m_footer}"
        matrix_send_room(room, d_reply)
        send_obsidian_run_log(
            "Дайана: Ассистент (план / календарь / culture)", calls,
            result_summary=f"календарь +{len(cal_evs)}, задачи +{len(todo_add_ids)}/✓{len(todo_chk_ids)}, culture +{len(cult_ids)}",
            total_sec=time.time() - req_t0, extra_notes=extra_log_notes,
        )
        return

    action_kind, vault_key, title, tags, content_md, clean_raw, todo_items = route_and_format_note(
        note_text, source_type=source_type, allow_todo=(not d_handled)
    )

    if action_kind == "culture" and todo_items:
        added_c_ids = []
        c_lines = []
        for c_item in todo_items:
            if c_item.get("needs_lookup", True):
                c_item = resolve_culture_item_via_searx(c_item, raw_text)
            c_res = upsert_culture_item(c_item)
            if not c_res:
                continue
            if not c_res["existed"]:
                added_c_ids.append(c_res["id"])
            ico = "🎬" if c_res["media_type"] == "movie" else "🎵"
            st_ru = CULTURE_STATUS_RU.get(c_res["status"], c_res["status"])
            cr_part = f" ({c_res['creator']})" if c_res.get("creator") else ""
            c_lines.append(f"- {ico} Добавлено на [culture.example.com](https://culture.example.com) → **{st_ru}**: **«{c_res['title']}»**{cr_part}")
        if added_c_ids:
            save_last_action(None, None, raw_text, source_type, added_culture_ids=added_c_ids)
        calls = llm_router.CALL_HISTORY[start_hist:]
        m_footer = format_models_footer(calls)
        rep = ["### 🎬 Дайана — Кино и Музыка (`culture.example.com`)", *c_lines]
        if added_c_ids:
            rep.append("\n*Рейтинги КП/IMDb и описание подтянутся на сайте за ~10–20 сек.*")
        rep.append("---\n*(Команда `!отмена` — удалить из очереди)*")
        if source_type == "voice":
            rep.append(f"> *Расшифровка:* {raw_text}")
        if m_footer:
            rep.append(m_footer)
        matrix_send_room(room, "\n\n".join(rep))
        send_obsidian_run_log("Кино/Музыка (автодетект)", calls, result_summary=f"culture +{len(added_c_ids)}", total_sec=time.time() - req_t0, extra_notes=extra_log_notes)
        return

    if action_kind == "todo" and todo_items:
        added_ids = []
        added_lines = []
        for it in todo_items:
            row, created = tasks_sync.add_task(
                title=it["title"],
                column_key=it["column_key"],
                person=it.get("person") or "",
            )
            col_lbl = tasks_sync.COLUMN_LABELS.get(row["column_key"], row["column_key"])
            pers = f" *(для: {row['person']})*" if row.get("person") else ""
            if created:
                added_ids.append(row["id"])
                added_lines.append(f"- ✅ **{col_lbl}:** {row['title']}{pers}")
            else:
                added_lines.append(f"- ℹ️ Уже есть в **{col_lbl}:** {row['title']}{pers}")

        try:
            tasks_sync.sync_obsidian_todo(do_push=True, pull_first=True)
        except Exception as e:
            log(f"Obsidian todo sync warning: {e}")

        calls = llm_router.CALL_HISTORY[start_hist:]
        m_footer = format_models_footer(calls)
        lines = ["📝 **Добавлено в [plan.example.com](https://plan.example.com) и `Задачи и покупки.md`:**", *added_lines]
        if added_ids:
            save_last_action(None, None, raw_text, source_type, todo_added_ids=added_ids)
        if source_type == "voice":
            lines.append(f"\n> *Расшифровка:* {raw_text}")
        lines.append("\n---\n*(Команда `!отмена` — убрать добавленные пункты; префикс `!заметка` — если нужна отдельная заметка)*")
        if m_footer:
            lines.append("\n" + m_footer)
        matrix_send_room(room, "\n".join(lines))
        send_obsidian_run_log(f"Список задач ({len(added_ids)} нов.)", calls, result_summary=f"plan.example.com + Obsidian (+{len(added_ids)})", total_sec=time.time() - req_t0, extra_notes=extra_log_notes)
        return

    rel_path = save_and_push_note(
        vault_key, title, tags, content_md, clean_raw, source_type=source_type,
        calendar_events=cal_evs, added_culture_ids=cult_ids,
        todo_added_ids=todo_add_ids, todo_checked_ids=todo_chk_ids,
    )
    tags_str = ", ".join(f"`#{t}`" for t in tags)
    calls = llm_router.CALL_HISTORY[start_hist:]
    m_footer = format_models_footer(calls)

    parts = []
    if d_handled and d_reply:
        parts.append(d_reply + "\n\n---")
    parts.append(f"**Хранилище: {VAULTS[vault_key]['label']}**\n### {title}\nТеги: {tags_str}\n\n{content_md}")
    if source_type == "voice":
        parts.append(f"\n> *Расшифровка:* {raw_text}")
    parts.append(f"\n---\n*Файл:* `{rel_path}` *(команды: `!перенеси` — в другое хранилище, `!отмена` — удалить)*")
    if m_footer:
        parts.append("\n" + m_footer)
    matrix_send_room(room, "\n".join(parts))
    send_obsidian_run_log(f"Заметка: {title[:40]}", calls, result_summary=f"{vault_key}: `{rel_path}`", total_sec=time.time() - req_t0, extra_notes=extra_log_notes)


def handle_audio_event(content, room):
    mxc_url = content.get("url")
    if not mxc_url:
        return
    matrix_send_room(room, f"*Слушаю и расшифровываю голосовую заметку...*{busy_suffix()}")
    with tempfile.TemporaryDirectory() as tmpdir:
        audio_file = pathlib.Path(tmpdir) / (content.get("filename") or content.get("body") or "voice.ogg")
        download_mxc(mxc_url, audio_file)
        transcript, w_sec, a_dur = transcribe_audio_local(audio_file)

    if not transcript:
        matrix_send_room(room, "Не удалось распознать речь в аудиосообщении.")
        return

    extra = [f"**Whisper (`{WHISPER_MODEL_SIZE}`):** аудио `{a_dur:.1f} сек` распознано за `{w_sec:.1f} сек`"]
    process_user_input(transcript, room, source_type="voice", extra_log_notes=extra)


def handle_event(ev, room):
    sender = ev.get("sender", "")
    if "digestbot" in sender:
        return
    content = ev.get("content", {})
    relates = content.get("m.relates_to") or {}
    if relates.get("rel_type") == "m.replace":
        return

    msgtype = content.get("msgtype", "")

    if msgtype == "m.text":
        body = strip_matrix_reply_fallback(content.get("body") or "", bool(relates.get("m.in_reply_to")))
        if not body:
            return
        cmd = body.lower()
        if cmd in {"!отмена", "!удали", "!undo", "!delete"}:
            removed = undo_last_note()
            matrix_send_room(room, f"🗑️ Отменено и удалено: {removed}" if removed else "Нет последнего действия для удаления.")
            return

        if cmd in {"!перенеси", "!смени", "!move", "!swap"}:
            req_t0 = time.time()
            start_hist = len(llm_router.CALL_HISTORY)
            matrix_send_room(room, f"*Переношу последнюю заметку в другое хранилище и переформатирую теги...*{busy_suffix()}")
            res = move_last_note_to_other_vault()
            if not res:
                matrix_send_room(room, "Нет последней заметки для переноса.")
                return
            new_vault, title, tags, content_md, new_rel = res
            tags_str = ", ".join(f"`#{t}`" for t in tags)
            calls = llm_router.CALL_HISTORY[start_hist:]
            m_footer = format_models_footer(calls)
            reply = f"**Перенесено в: {VAULTS[new_vault]['label']}**\n### {title}\nТеги: {tags_str}\n\n{content_md}\n\n---\n*Файл в GitHub:* `{new_rel}`" + (f"\n\n{m_footer}" if m_footer else "")
            matrix_send_room(room, reply)
            send_obsidian_run_log(f"Перенос заметки: {title[:35]}", calls, result_summary=f"перенесено в {new_vault}: `{new_rel}`", total_sec=time.time() - req_t0)
            return

        b_sfx = busy_suffix()
        if ARXIV_URL_RE.search(body):
            matrix_send_room(room, f"*Загружаю статью с arXiv и добавляю на articles.example.com...*{b_sfx}")
        elif extract_urls(body) and (LIKED_CMD_RE.search(body) or YT_MAT_CMD_RE.search(body) or OBSIDIAN_FORCE_RE.search(body) or not is_diana_trigger(body)):
            matrix_send_room(room, f"*Скачиваю и сохраняю страницу (Web Clipper)...*{b_sfx}")
        elif is_diana_trigger(body):
            if CULTURE_HINT_RE.search(body):
                matrix_send_room(room, f"*Дайана проверяет culture.example.com и ищет релиз...*{b_sfx}")
            else:
                matrix_send_room(room, f"*Дайана проверяет календарь, задачи и думает...*{b_sfx}")
        else:
            matrix_send_room(room, f"*Обрабатываю текстовую заметку...*{b_sfx}")

        process_user_input(body, room, source_type="text")

    elif msgtype == "m.image":
        handle_image_event(content, room)

    elif msgtype == "m.audio":
        handle_audio_event(content, room)

    elif msgtype == "m.file":
        info = content.get("info") or {}
        mime = (info.get("mimetype") or "").lower()
        fname = (content.get("filename") or content.get("body") or "").lower()
        suf = pathlib.Path(fname).suffix
        if mime.startswith("image/") or suf in IMAGE_EXTS:
            handle_image_event(content, room)
        elif mime.startswith("audio/") or suf in AUDIO_EXTS:
            handle_audio_event(content, room)
        else:
            matrix_send_room(room, f"Пока умею обрабатывать текст, ссылки (включая arXiv), голосовые и картинки (получен файл `{fname or mime}`).")


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "add-cal":
        if len(sys.argv) < 3:
            sys.exit("Использование: ~/digest/obsidian_bot.py add-cal <CALENDAR_ID_1> [CALENDAR_ID_2 ...]")
        with get_db() as con:
            row = con.execute("SELECT v FROM state WHERE k='gcal_extra_ids'").fetchone()
            saved = json.loads(row["v"]) if (row and row["v"]) else []
            for new_cid in sys.argv[2:]:
                new_cid = new_cid.strip()
                if not new_cid:
                    continue
                cal_enc = urllib.parse.quote(new_cid, safe="")
                meta = gcal_sync._gcal_request("GET", f"/calendars/{cal_enc}/events", params={"maxResults": 1})
                cal_name = meta.get("summary") or new_cid
                if new_cid not in saved and new_cid != GCAL_ID:
                    saved.append(new_cid)
                print(f"✅ Подключён календарь для чтения: «{cal_name}» ({new_cid})")
            con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('gcal_extra_ids', ?)", (json.dumps(saved, ensure_ascii=False),))
            con.commit()
        gcal_sync.invalidate_calendar_cache()
        return

    if len(sys.argv) > 1 and sys.argv[1] == "cli":
        global _CLI_CAPTURE
        _CLI_CAPTURE = []
        raw_cmd = sys.stdin.read().strip() if (len(sys.argv) > 2 and sys.argv[2] == "--stdin") else " ".join(sys.argv[2:]).strip()
        if not raw_cmd:
            print(json.dumps({"ok": False, "error": "Пустая команда"}, ensure_ascii=False))
            return
        try:
            low = raw_cmd.lower()
            if low in {"!отмена", "!удали", "!undo", "!delete"}:
                removed = undo_last_note()
                _CLI_CAPTURE.append(f"🗑️ Отменено и удалено: {removed}" if removed else "Нет последнего действия для отмены.")
            elif low in {"!перенеси", "!смени", "!move", "!swap"}:
                res = move_last_note_to_other_vault()
                if res:
                    nv, ti, tgs, _, nr = res
                    _CLI_CAPTURE.append(f"Перенесено в **{VAULTS[nv]['label']}**: «{ti}» (`{nr}`)")
                else:
                    _CLI_CAPTURE.append("Нет последней заметки для переноса.")
            else:
                process_user_input(raw_cmd, "__CLI__", source_type="text")
            print(json.dumps({"ok": True, "messages": _CLI_CAPTURE}, ensure_ascii=False))
        except Exception as e:
            print(json.dumps({"ok": False, "error": str(e), "messages": _CLI_CAPTURE}, ensure_ascii=False))
        return

    if len(sys.argv) > 1 and sys.argv[1] == "test-gcal":
        all_cals = gcal_sync.get_all_google_read_calendars()
        now_dt = dt.datetime.now(TZ_MSK)
        res = gcal_sync.list_calendar_events(now_dt.isoformat(), (now_dt + dt.timedelta(days=7)).isoformat(), force_refresh=True)
        print(f"✅ Активных Google-календарей: {len(all_cals)} шт. (запись по умолчанию: {GCAL_ID})")
        for cid in all_cals:
            print(f"   • {cid}")
        print(f"📅 Всего событий на ближайшие 7 дней: {len(res['events'])}")
        for e in res["events"][:15]:
            print(f"  - [{e['start']} .. {e['end']}] ({e['calendar_name']}) {e['title']}")
        return

    hs = os.environ["MATRIX_HS"].rstrip("/")
    token = os.environ["MATRIX_TOKEN"]
    room = os.environ["MATRIX_NOTES_ROOM"].strip("'\"")

    since_token = None
    with get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='obsidian_notes_sync_token'").fetchone()
        if row:
            since_token = row["v"]

    log(f"Слушаю комнату заметок Obsidian, Планировщика (5 колонок), Web Clipper, arXiv и Дайаны ({room})...")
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
                    if ev.get("type") == "m.room.message":
                        try:
                            handle_event(ev, room)
                        except Exception as e:
                            log(f"Ошибка обработки сообщения: {e}")
                            try:
                                matrix_send_room(room, f"Ошибка обработки: {e}")
                            except Exception:
                                pass

            if next_batch:
                since_token = next_batch
                with get_db() as con:
                    con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('obsidian_notes_sync_token', ?)", (since_token,))
                    con.commit()
        except Exception as e:
            log(f"Sync retry: {e}")
            time.sleep(8)


if __name__ == "__main__":
    main()
