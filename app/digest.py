#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["feedparser", "httpx", "openai", "pyyaml", "markdown", "pypdf", "fonttools", "fastapi", "uvicorn", "python-multipart"]
# ///
import calendar, datetime as dt, html, json, logging, os, pathlib, re, shutil, sqlite3, subprocess, sys, time, urllib.parse
import feedparser, httpx, markdown, yaml, llm_router
from openai import OpenAI
from pypdf import PdfReader

logging.getLogger("pypdf").setLevel(logging.ERROR)

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
MY_PAPERS_DIR = HOME / "my_papers"
OUT_DIR = HOME / "out"
CFG = yaml.safe_load((HOME / "sources.yaml").read_text(encoding="utf-8"))

DB = sqlite3.connect(HOME / "seen.db", timeout=30)
DB.execute("PRAGMA journal_mode=WAL;")
DB.execute("""CREATE TABLE IF NOT EXISTS pool (
    uid TEXT PRIMARY KEY,
    section TEXT,
    title TEXT,
    body TEXT,
    link TEXT,
    pub_ts INTEGER,
    fetched_ts INTEGER
)""")
DB.execute("CREATE TABLE IF NOT EXISTS seen (uid TEXT PRIMARY KEY, sent_date TEXT)")
DB.execute("""CREATE TABLE IF NOT EXISTS my_papers (
    filename TEXT PRIMARY KEY,
    title TEXT,
    summary TEXT,
    queries_json TEXT,
    added_date TEXT
)""")
DB.execute("""CREATE TABLE IF NOT EXISTS known_ai_models (
    model_id TEXT PRIMARY KEY,
    source TEXT,
    is_free INTEGER,
    name TEXT,
    first_seen TEXT
)""")
DB.execute("""CREATE TABLE IF NOT EXISTS batch_cache (
    cache_key TEXT PRIMARY KEY,
    section TEXT,
    result_json TEXT,
    model_used TEXT,
    log_line TEXT,
    created_date TEXT
)""")
DB.execute("""CREATE TABLE IF NOT EXISTS liked_news_pool (
    rel_path TEXT PRIMARY KEY,
    title TEXT,
    sections TEXT,
    summary_ru TEXT,
    topics_ru TEXT,
    mtime INTEGER,
    added_date TEXT
)""")
DB.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
DB.commit()

BROWSER_UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
BROWSER_HEADERS = {
    "User-Agent": BROWSER_UA,
    "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml, text/html;q=0.9, */*;q=0.8",
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
}
feedparser.USER_AGENT = BROWSER_UA
TODAY = dt.date.today().isoformat()
TOMORROW = (dt.date.today() + dt.timedelta(days=1)).isoformat()
NOW_TS = int(time.time())
PAUSE = float(os.environ.get("DIGEST_PAUSE", "8"))

USED_MODELS = llm_router.USED_MODELS
EXHAUSTED_MODELS = llm_router.EXHAUSTED_MODELS

# Подробная телеметрия работы всех моделей за запуск
TASK_LOGS = llm_router.TASK_LOGS    # список строк: какая модель какую задачу выполнила (и какие отбились перед ней)
MODEL_STATS = llm_router.MODEL_STATS  # {label: {"ok": 0, "limit_err": 0, "other_err": 0, "total_sec": 0.0}}

HEALTH = {
    "ok": [],
    "fallback": [],
    "failed": [],
}

# Ключевые модели вашего сетапа (декабрь 2026), за доступностью которых следит утренний радар
def _sync_watched_from_cascade():
    cfg = llm_router.load_cascade_config()
    mods = [m for m in cfg.get("models") or [] if m.get("enabled", True)]
    paid = list(cfg.get("watched_paid") or [])
    free_or = [m["id"] for m in mods if m["provider"] == "openrouter" and m["id"].endswith(":free")]
    g_free = [m["id"] for m in mods if m["provider"] == "google"]
    z_free = [m["id"] for m in mods if m["provider"] == "zai"]
    order_str = " -> ".join(f"{i+1}) {m['title']}" for i, m in enumerate(mods))
    return paid, free_or, z_free, g_free, order_str

WATCHED_PAID_MATH, WATCHED_FREE_OR, WATCHED_ZAI_FREE, WATCHED_GOOGLE_FREE, _LIVE_CASCADE_DESC = _sync_watched_from_cascade()
FRONTIER_VENDORS = ("anthropic/", "openai/", "google/", "deepseek/", "qwen/", "x-ai/", "z-ai/", "moonshotai/", "meta/")


def _build_cascade_detailed_context():
    """Формирует подробную карту живого каскада Сервера B (позиции, провайдеры, флаги и кэш метрик) для ИИ-радара."""
    cfg = llm_router.load_cascade_config()
    mods = [m for m in (cfg.get("models") or []) if m.get("enabled", True)]
    bench_by_slug = {}
    try:
        import radar_profile as _rp_c
        for b in _rp_c.list_cached_benchmarks():
            parts = []
            if (b.get("manual_note") or "").strip():
                parts.append(f"эталон: {b['manual_note'].strip()}")
            if (b.get("bench_text") or "").strip():
                parts.append(b["bench_text"].strip()[:260])
            if parts:
                bench_by_slug[b["model_key"]] = " | ".join(parts)
    except Exception:
        _rp_c = None

    prov_lbl = {
        "google": "Google API (нужен VPN, ×4 ключа)",
        "openrouter": "OpenRouter :free (Default VPN)",
        "openrouter_paid": "OpenRouter платный $1/д (Default VPN)",
        "zai": "Z.ai (без VPN)",
    }
    lines = ["=== ЖИВОЙ КАСКАД СЕРВЕРА B (llm_cascade.json, ТОЧНЫЙ ПОРЯДОК) ==="]
    for i, m in enumerate(mods, 1):
        prov = m["provider"]
        flags = []
        if m.get("vision"):
            flags.append("Vision")
        if prov == "google" and isinstance(m.get("keys"), dict):
            kdesc = []
            for ks in ("1", "2", "3", "4"):
                kc = m["keys"].get(ks) or {}
                if not kc.get("enabled", True):
                    continue
                kf = [
                    "Элита" if kc.get("elite", m.get("elite", False)) else "",
                    "Резерв" if kc.get("reserve", m.get("reserve", False)) else "Общ",
                ]
                kdesc.append(f"#{ks}:{'+'.join(x for x in kf if x)}")
            flag_str = ", ".join(flags + ["; ".join(kdesc)]) if kdesc else ", ".join(flags)
        else:
            if m.get("elite"):
                flags.insert(0, "Элита")
            if m.get("reserve"):
                flags.append("Резерв")
            else:
                flags.append("Общ")
            flag_str = ", ".join(flags)

        bench_s = ""
        if _rp_c is not None:
            mk, _, _, _, _ = _rp_c._clean_model_lookup(m.get("id") or "")
            if mk in bench_by_slug:
                bench_s = f"\n    Метрики: {bench_by_slug[mk]}"
        lines.append(f"#{i}. **{m['title']}** (`{m['id']}`, {prov_lbl.get(prov, prov)}) [{flag_str}]{bench_s}")
    return "\n".join(lines)

def init_model_stat(label):
    if label not in MODEL_STATS:
        MODEL_STATS[label] = {"ok": 0, "limit_err": 0, "other_err": 0, "total_sec": 0.0}

def normalize_feed_url(u):
    u = (u or "").strip()
    if u.startswith("@"):
        return f"https://t.me/s/{u[1:].strip('/')}"
    if re.match(r"^(?:https?://)?t\.me/(?!s/)([A-Za-z0-9_]+)/?$", u):
        ch = u.rstrip("/").split("/")[-1]
        return f"https://t.me/s/{ch}"
    return u

def clean(s, n=1200):
    s = html.unescape(s or "")
    s = re.sub(r"<br\s*/?>", " ", s, flags=re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) <= n:
        return s
    cut = s[:n].rsplit(" ", 1)[0]
    return (cut or s[:n]) + "…"

def make_tg_title(channel, body, max_len=210):
    first_sent = re.split(r"(?<=[.!?])\s+", body)[0].strip()
    if len(first_sent) > max_len:
        first_sent = first_sent[:max_len].rsplit(" ", 1)[0].rstrip(",;:-") + "…"
    return f"[{channel}] {first_sent}"

def norm_title(s):
    return re.sub(r"[^a-zа-яё0-9]+", "", (s or "").lower())

def short_err(e):
    s = str(e).strip().splitlines()[0] if str(e) else "ошибка соединения"
    m_code = re.search(r"'(4\d\d|5\d\d)\s+([^']+)'", s)
    if m_code:
        return f"HTTP {m_code.group(1)} {m_code.group(2)}"
    if "Name or service not known" in s or "nodename nor servname" in s:
        return "DNS не найден"
    if "handshake operation timed out" in s or "ConnectTimeout" in s or "ReadTimeout" in s or "timed out" in s.lower():
        return "таймаут соединения"
    if "Server disconnected" in s:
        return "сервер разорвал соединение"
    if "Connection refused" in s:
        return "соединение отклонено"
    return s[:110]

def short_host(url):
    url = normalize_feed_url(url)
    p = urllib.parse.urlparse(url)
    if p.netloc == "t.me":
        return f"@{p.path.strip('/').split('/')[-1]}"
    return p.netloc.replace("www.", "")

def smart_http_get(url, timeout=22):
    has_env_proxy = any(os.environ.get(k) for k in ("ALL_PROXY", "HTTPS_PROXY", "HTTP_PROXY", "all_proxy", "https_proxy", "http_proxy"))
    try:
        with httpx.Client(headers=BROWSER_HEADERS, timeout=timeout, follow_redirects=True, trust_env=True) as client:
            r = client.get(url)
            r.raise_for_status()
            return r
    except Exception as first_err:
        if has_env_proxy:
            try:
                with httpx.Client(headers=BROWSER_HEADERS, timeout=timeout, follow_redirects=True, trust_env=False) as direct_client:
                    r = direct_client.get(url)
                    r.raise_for_status()
                    return r
            except Exception:
                pass
        raise first_err

def llm(system, user, tier="general", task_name="Задача", only_elite=False, allow_paid=True):
    return llm_router.call_llm_sequential(system, user, tier=tier, task_name=task_name, only_elite=only_elite, allow_paid=allow_paid)

def _try_json_loads(txt: str):
    if not txt:
        return None
    try:
        return json.loads(txt)
    except Exception:
        pass
    cleaned = re.sub(r",\s*([}\]])", r"\1", txt)
    try:
        return json.loads(cleaned)
    except Exception:
        return None


def _unwrap_list_from_dict(obj):
    if isinstance(obj, list):
        return obj
    if isinstance(obj, dict):
        for k in ("items", "selected", "results", "news", "articles", "picked", "data"):
            v = obj.get(k)
            if isinstance(v, list):
                return v
        for v in obj.values():
            if isinstance(v, list) and v and isinstance(v[0], dict):
                return v
        if any(k in obj for k in ("n", "index", "id", "summary", "summary_ru")):
            return [obj]
    return None


def _scan_raw_decode(txt: str, open_chars):
    dec = json.JSONDecoder()
    cleaned = re.sub(r",\s*([}\]])", r"\1", txt)
    for src in (txt, cleaned):
        for ch in open_chars:
            pos = 0
            while True:
                idx = src.find(ch, pos)
                if idx == -1:
                    break
                try:
                    obj, _ = dec.raw_decode(src, idx)
                    return obj
                except Exception:
                    pos = idx + 1
    return None


def _recover_ranked_items_loose(txt: str):
    """Поштучно вытаскивает валидные JSON-объекты (или regex-блоки), если целиком массив сломался."""
    dec = json.JSONDecoder()
    items = []
    pos = 0
    while True:
        idx = txt.find("{", pos)
        if idx == -1:
            break
        try:
            obj, end_pos = dec.raw_decode(txt, idx)
            if isinstance(obj, dict) and any(k in obj for k in ("n", "index", "id", "num", "idx")):
                items.append(obj)
            pos = max(idx + 1, end_pos)
            continue
        except Exception:
            pos = idx + 1
    if items:
        return items

    # Крайний фоллбэк: неэкранированные кавычки внутри summary/why
    pat = re.compile(
        r'"(?:n|index|id)"\s*:\s*"?\[?(\d+)\]?"?'
        r'.*?"score"\s*:\s*"?(\d+)(?:/\d+)?"?'
        r'.*?"(?:summary|summary_ru)"\s*:\s*"(.*?)"\s*,\s*"(?:why|why_ru|reason)"\s*:\s*"(.*?)"\s*[,}]',
        re.S | re.I,
    )
    for m in pat.finditer(txt):
        items.append({
            "n": int(m.group(1)),
            "score": int(m.group(2)),
            "summary": m.group(3).replace('\"', '"').strip(),
            "why": m.group(4).replace('\"', '"').strip(),
        })
    return items


def parse_json_obj(s, default):
    if not s or not isinstance(s, str):
        return default
    raw = re.sub(r"<think>[\s\S]*?</think>", "", s, flags=re.I).strip()
    want_list = isinstance(default, list)

    # 1. Быстрый путь для чистого JSON (включая batch_cache)
    direct = _try_json_loads(raw)
    if direct is not None:
        if want_list:
            unw = _unwrap_list_from_dict(direct)
            if unw is not None:
                return unw
        else:
            return direct

    # 2. Сначала пробуем блоки ```json ... ```
    candidates = [m.group(1).strip() for m in re.finditer(r"```(?:json)?\s*([\s\S]*?)```", raw, re.I)]
    candidates.append(raw)
    open_order = ("[", "{") if want_list else ("{", "[")

    for cand in candidates:
        obj = _try_json_loads(cand)
        if obj is None:
            obj = _scan_raw_decode(cand, open_order)
        if obj is not None:
            if want_list:
                unw = _unwrap_list_from_dict(obj)
                if unw is not None:
                    return unw
            else:
                return obj

    # 3. Поштучное восстановление списка, если в одном элементе битая кавычка
    if want_list:
        rec = _recover_ranked_items_loose(raw)
        if rec:
            return rec
    return default


def _parse_int_field(val, fallback=None):
    if isinstance(val, bool):
        return fallback
    if isinstance(val, (int, float)):
        return int(round(val))
    m = re.search(r"\d+", str(val or ""))
    return int(m.group(0)) if m else fallback

# --- РАДАР ИИ-МОДЕЛЕЙ (Флагманы, Бенчмарки, Бесплатные API и Локальные 16/24 ГБ) ---
HF_NOISE_RE = re.compile(
    r"(abliterated|uncensored|heretic|nsfw|roleplay|erotica|waifu|hentai|caveman|loop4|finetune-test|merge-|gguf-imatrix|"
    r"cellgemma|medgemma|txgemma|biogemma|shieldgemma|protein|genomic|biomed|clinical|medical|radiology|chem-|dna-|rna-)",
    re.I,
)
OR_WRAPPER_SUFFIXES = (":batch", ":tee", ":nitro", ":floor", ":online", ":exacto", ":extended")

def _is_non_chat_or_model(mid, mobj):
    low = mid.lower()
    if any(tok in low for tok in ("decider", "decision", "span-01", "classify", "jev-", "clef", "embed", "rerank", "transcribe", "whisper", "tts", "image", "nano-banana", "imagen", "veo", "flux", "sora")):
        return True
    arch = mobj.get("architecture") or {}
    out_mods = arch.get("output_modalities") or []
    if out_mods and "text" not in out_mods:
        return True
    return False

def _fetch_google_live_models():
    """Получает живой список generateContent-моделей Gemini/Gemma напрямую из Google AI Studio API через Throne."""
    gem_key = os.environ.get("GEMINI_API_KEY", "").strip().strip("'\"")
    if not gem_key:
        return [], "не задан GEMINI_API_KEY"
    try:
        import throne_vpn
        if not throne_vpn.ensure_gemini_vpn():
            return [], "нет живого VPN-сервера для Google API"
        url = f"https://generativelanguage.googleapis.com/v1beta/models?key={gem_key}&pageSize=200"
        with httpx.Client(timeout=20, proxy="http://127.0.0.1:2080") as c:
            r = c.get(url)
            r.raise_for_status()
            data = r.json().get("models", [])
        models = []
        for m in data:
            methods = m.get("supportedGenerationMethods") or []
            if "generateContent" not in methods:
                continue
            mid = (m.get("name") or "").replace("models/", "").strip()
            if not mid or not mid.startswith(("gemini-", "gemma-")):
                continue
            if any(x in mid.lower() for x in ("-tts", "-image", "-live", "robotics", "computer-use", "deep-research", "nano-banana")):
                continue
            models.append((mid, m.get("displayName") or mid))
        return models, ""
    except Exception as e:
        return [], short_err(e)


def _fetch_zai_free_models():
    """Читает официальную таблицу цен Z.ai (docs.z.ai/guides/overview/pricing) и выделяет полностью бесплатные (Free/Free) модели."""
    found = {}
    for url in ("https://docs.z.ai/guides/overview/pricing.md", "https://docs.z.ai/guides/overview/pricing"):
        try:
            r = smart_http_get(url, timeout=18)
            txt = r.text
            # 1) Markdown-таблица (pricing.md): | GLM-4.7-Flash | Free | Free | Free | Free |
            for ln in txt.splitlines():
                if "|" not in ln or "glm" not in ln.lower():
                    continue
                cells = [re.sub(r"[`*<>]", "", c).strip() for c in ln.strip().strip("|").split("|")]
                if len(cells) >= 3:
                    m_name = re.search(r"\b(GLM-[A-Za-z0-9.\-]+)\b", cells[0], re.I)
                    if m_name:
                        rest = [c.lower() for c in cells[1:]]
                        if rest[0] == "free" and rest[-1] == "free" and not any("$" in c for c in rest):
                            mid = m_name.group(1).lower()
                            found[mid] = m_name.group(1)
            # 2) HTML-таблица (фоллбэк): <tr><td>GLM-4.7-Flash</td><td>Free</td>...</tr>
            if not found:
                for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", txt, re.I | re.S):
                    tds = [re.sub(r"<[^>]+>", "", td).strip() for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.I | re.S)]
                    if len(tds) >= 3:
                        m_name = re.search(r"\b(GLM-[A-Za-z0-9.\-]+)\b", tds[0], re.I)
                        if m_name:
                            rest = [c.lower() for c in tds[1:]]
                            if rest[0] == "free" and rest[-1] == "free" and not any("$" in c for c in rest):
                                mid = m_name.group(1).lower()
                                found[mid] = m_name.group(1)
            if found:
                break
        except Exception:
            continue
    return sorted(found.items())


def _fetch_opencode_free_models():
    """Получает живой список бесплатных моделей OpenCode Console (CLI `opencode models` + публичные каталоги)."""
    found = {}
    try:
        proc = subprocess.run(["opencode", "models"], capture_output=True, text=True, timeout=15)
        if proc.returncode == 0:
            for line in proc.stdout.splitlines():
                line = line.strip()
                if line.startswith("opencode/"):
                    mid = line.split("/", 1)[1].strip()
                    if "free" in mid.lower() or "pickle" in mid.lower():
                        found[mid] = mid
    except Exception:
        pass

    for ep in ("https://opencode.ai/zen/v1/models", "https://opencode.ai/inference/openai/v1/models"):
        try:
            r = smart_http_get(ep, timeout=15)
            j = r.json()
            items = j.get("data", []) if isinstance(j, dict) else (j if isinstance(j, list) else [])
            for it in items:
                mid = (it.get("id") or "").strip()
                if not mid:
                    continue
                low = mid.lower()
                pr = it.get("pricing") or {}
                zero_price = (pr and float(pr.get("input", pr.get("prompt", 1)) or 0) == 0 and float(pr.get("output", pr.get("completion", 1)) or 0) == 0)
                if "free" in low or "pickle" in low or zero_price:
                    found[mid] = it.get("name") or mid
            if found:
                break
        except Exception:
            continue
    return sorted(found.items())

def _parse_hf_params_and_tier(repo_id, mobj):
    """
    Оценивает реальный размер локальной модели и раскладывает по 2 тирам:
      - tier = '16gb': веса <= ~10.5 ГБ (Ноутбук A 16 ГБ с ОС/браузером + MacBook 24 ГБ)
      - tier = '24gb': веса ~10.5–18.2 ГБ (MacBook Pro 24 ГБ Unified Memory)
    """
    short_name = repo_id.split("/", 1)[-1]
    low = repo_id.lower()

    params_b = 0.0
    st = mobj.get("safetensors") or {}
    gg = mobj.get("gguf") or {}
    if isinstance(st, dict) and st.get("total"):
        params_b = float(st["total"]) / 1e9
    elif isinstance(gg, dict) and gg.get("total"):
        params_b = float(gg["total"]) / 1e9

    m_act = re.search(r"[-_]A(\d+(?:\.\d+)?)B\b", short_name, re.I)
    active_b = float(m_act.group(1)) if m_act else 0.0

    # Для упакованных квантов (Strata/INT4/Ternary/GGUF) метаданные safetensors могут занижать число параметров —
    # приоритет отдаём явному числу параметров в названии (напр. 35B, 27B, 15B, E4B).
    name_sizes = [float(x) for x in re.findall(r"(?<![A-Za-z0-9.])(\d+(?:\.\d+)?)B\b", short_name, re.I)]
    if not name_sizes:
        name_sizes = [float(x) for x in re.findall(r"(?<![A-Za-z0-9])E(\d+(?:\.\d+)?)B\b", short_name, re.I)]
    if name_sizes:
        params_b = max(name_sizes)

    if params_b < 1.5:
        return None

    is_ternary = any(tok in low for tok in ("ternary", "bitnet", "1.58", "bonsai"))
    if is_ternary and params_b <= 55.0:
        est_gb = max(1.8, params_b * 0.31)
        tier = "16gb" if est_gb <= 10.5 else "24gb"
        tier_lbl = "Ноут 16 ГБ / Mac 24 ГБ" if tier == "16gb" else "Mac 24 ГБ"
        return params_b, tier, f"~{est_gb:.1f} ГБ, ternary/1.58-bit · {tier_lbl}"

    if active_b > 0 and active_b <= 6.5 and params_b <= 42.0:
        if params_b <= 17.5:
            est_gb = params_b * 0.62
            return params_b, "16gb", f"~{est_gb:.1f} ГБ, Q4, акт. {active_b:g}B · Ноут 16 ГБ / Mac 24 ГБ"
        est_q4 = params_b * 0.56
        est_iq3 = params_b * 0.42
        est_gb = est_iq3 if est_q4 > 17.5 else est_q4
        if est_gb <= 18.0:
            q_lbl = "IQ3/IQ4" if est_q4 > 17.5 else "Q4_K_M"
            return params_b, "24gb", f"~{est_gb:.1f} ГБ, {q_lbl}, акт. {active_b:g}B · Mac 24 ГБ"
        return None

    if params_b <= 16.5:
        est_gb = params_b * 0.65
        return params_b, "16gb", f"~{est_gb:.1f} ГБ, Q4_K_M · Ноут 16 ГБ / Mac 24 ГБ"
    if params_b <= 32.5:
        est_gb = params_b * 0.56
        if est_gb <= 18.2:
            return params_b, "24gb", f"~{est_gb:.1f} ГБ, IQ4_XS/Q4 · Mac 24 ГБ"
    return None

def _canonical_hf_key(repo_id):
    name = repo_id.split("/", 1)[-1]
    name = re.sub(r"[-_](?:GGUF|MLX|FP8|FP16|AWQ|EXL2|GPTQ|Strata|GSQ[-_]RCO|llama[_-]?cpp|Instruct|Chat|it|qat|i1|UD)$", "", name, flags=re.I)
    name = re.sub(r"[-_](?:GGUF|MLX|Strata|GSQ[-_]RCO|Instruct|Chat|it)$", "", name, flags=re.I)
    return re.sub(r"[^a-z0-9]+", "", name.lower())

def _fetch_hf_local_models():
    """Ищет актуальные трендовые локальные open-weight модели под Ноут 16 ГБ (веса <=10.5 ГБ) и MacBook 24 ГБ (веса <=18 ГБ)."""
    queries = [
        [
            ("filter", "gguf"), ("pipeline_tag", "text-generation"),
            ("sort", "trendingScore"), ("direction", "-1"), ("limit", "60"),
            ("expand[]", "trendingScore"), ("expand[]", "likes"), ("expand[]", "downloads"),
            ("expand[]", "createdAt"), ("expand[]", "tags"), ("expand[]", "gguf"), ("expand[]", "safetensors"),
        ],
        [
            ("pipeline_tag", "text-generation"),
            ("sort", "trendingScore"), ("direction", "-1"), ("limit", "55"),
            ("expand[]", "trendingScore"), ("expand[]", "likes"), ("expand[]", "downloads"),
            ("expand[]", "createdAt"), ("expand[]", "tags"), ("expand[]", "gguf"), ("expand[]", "safetensors"),
        ],
    ]
    preferred_orgs = {"qwen", "google", "meta-llama", "mistralai", "microsoft", "openbmb", "nvidia", "deepseek-ai", "zai-org", "ibm-granite", "liquidai", "prism-ml", "thinkingmachines", "unsloth", "ggml-org", "bartowski"}
    by_canon = {}
    fetched_any = False

    for params in queries:
        try:
            url = "https://huggingface.co/api/models?" + urllib.parse.urlencode(params)
            r = smart_http_get(url, timeout=20)
            items = r.json()
            if not isinstance(items, list):
                continue
            fetched_any = True
            for m in items:
                rid = (m.get("id") or "").strip()
                if not rid or "/" not in rid:
                    continue
                if HF_NOISE_RE.search(rid):
                    continue
                likes = int(m.get("likes") or 0)
                tscore = float(m.get("trendingScore") or 0)
                if likes < 30 and tscore < 12:
                    continue
                fit = _parse_hf_params_and_tier(rid, m)
                if not fit:
                    continue
                params_b, tier, ram_est = fit
                canon = _canonical_hf_key(rid)
                if not canon:
                    continue
                org = rid.split("/", 1)[0].lower()
                is_gguf = ("gguf" in rid.lower()) or ("gguf" in (m.get("tags") or []))
                rank_bonus = (25 if org in preferred_orgs else 0) + (8 if is_gguf else 0)
                score = tscore + min(likes, 1500) * 0.03 + rank_bonus
                rec = {
                    "id": rid,
                    "canon": canon,
                    "params_b": params_b,
                    "tier": tier,
                    "ram_est": ram_est,
                    "likes": likes,
                    "trending": tscore,
                    "created": (m.get("createdAt") or "")[:10],
                    "is_gguf": is_gguf,
                    "score": score,
                }
                if canon not in by_canon or score > by_canon[canon]["score"]:
                    by_canon[canon] = rec
        except Exception as e:
            print(f"[HF local radar warning] {short_err(e)}", file=sys.stderr)

    if not fetched_any:
        return [], "не удалось обратиться к Hugging Face API"
    ranked = sorted(by_canon.values(), key=lambda x: (-x["trending"], -x["score"]))
    return ranked[:14], ""

def _extract_hf_readme_benchmarks(repo_id):
    """Вытаскивает таблицу/строки бенчмарков из README.md карточки на Hugging Face."""
    try:
        r = smart_http_get(f"https://huggingface.co/{repo_id}/raw/main/README.md", timeout=12)
        txt = r.text[:40000]
        bench_re = re.compile(
            r"(gpqa|aime|frontiermath|hle|humanity|imo|cmo|math-?500|swe-?bench|livecode|terminal-?bench|mmlu-?pro|arc-?agi|benchmark|eval|\|\s*---)",
            re.I,
        )
        picked = []
        for ln in txt.splitlines():
            s = ln.strip()
            if not s:
                continue
            if bench_re.search(s) or (s.startswith("|") and re.search(r"\b\d{1,3}\.\d", s)):
                picked.append(s)
        if picked:
            return "\n".join(picked[:35])[:2400]
    except Exception:
        pass
    return ""

def _search_model_benchmarks(model_name, hf_repo_id=""):
    """Собирает реальные научные и кодовые бенчмарки новинки из карточки HF, Artificial Analysis и SearXNG."""
    chunks = []
    if hf_repo_id:
        hf_tb = _extract_hf_readme_benchmarks(hf_repo_id)
        if hf_tb:
            chunks.append(f"[HF Model Card {hf_repo_id}]:\n{hf_tb}")

    try:
        import radar_profile as _rp
        or_bm_txt = _rp.find_or_benchmark(model_name)
        if or_bm_txt:
            chunks.append(or_bm_txt)
        aa_txt = _rp.find_aa_benchmark(model_name)
        if aa_txt:
            chunks.append(aa_txt)
    except Exception:
        pass

    clean_name = re.sub(r"(:free|-free|-GGUF|-Strata|-it)$", "", model_name.split("/")[-1], flags=re.I).replace("-", " ").strip()
    if clean_name:
        try:
            with httpx.Client(timeout=12, trust_env=False) as c:
                sr = c.get("http://127.0.0.1:8097/search", params={"q": f"{clean_name} benchmark GPQA SWE-bench", "format": "json"})
                for it in sr.json().get("results", [])[:4]:
                    t = (it.get("title") or "").strip()
                    cnt = (it.get("content") or "").strip()
                    if cnt:
                        chunks.append(f"- {t}: {cnt[:300]}")
        except Exception:
            pass
    return "\n".join(chunks)[:3000]

def run_ai_models_radar():
    """
    Проверяет каталоги OpenRouter, Google Gemini API, OpenCode Console, Hugging Face (16 ГБ / 24 ГБ RAM) и SearXNG:
    1) Статус платных флагманов математики и бесплатного каскада Сервера B.
    2) Появление/исчезновение моделей на OpenRouter, Google, OpenCode и новых локальных моделей под 16 ГБ и 24 ГБ ОЗУ.
    3) Поиск и сводка реальных научных и кодовых бенчмарков для новых моделей.
    """
    global WATCHED_PAID_MATH, WATCHED_FREE_OR, WATCHED_ZAI_FREE, WATCHED_GOOGLE_FREE, _LIVE_CASCADE_DESC
    WATCHED_PAID_MATH, WATCHED_FREE_OR, WATCHED_ZAI_FREE, WATCHED_GOOGLE_FREE, _LIVE_CASCADE_DESC = _sync_watched_from_cascade()
    out = ["## 🤖 Радар ИИ-моделей: Флагманы, Бенчмарки, Бесплатные API и Локальные (16 / 24 ГБ)", ""]
    is_dry = bool(os.environ.get("DRY_RUN") or os.environ.get("HUNT_ONLY_ELITE"))

    # --- A. OpenRouter (3 попытки + фоллбэк VPN, без обрыва всего радара) ---
    or_models = []
    or_err = ""
    for or_try in range(1, 4):
        try:
            if or_try == 3:
                try:
                    import throne_vpn
                    throne_vpn.ensure_general_vpn(prefer_default=False)
                except Exception:
                    pass
            r = smart_http_get("https://openrouter.ai/api/v1/models", timeout=28)
            or_models = r.json().get("data", [])
            if or_models:
                HEALTH["ok"].append("OpenRouter Models API")
                or_err = ""
                break
            or_err = "пустой ответ каталога"
        except Exception as e:
            or_err = short_err(e)
            if or_try < 3:
                time.sleep(2.5)

    or_by_id = {m.get("id", ""): m for m in or_models if m.get("id")}
    missing_paid = []
    price_notes = []
    missing_free_or = []
    new_frontier = []
    new_free_or = []
    new_or_meta = {}
    current_free_or_chat = set()
    gone_free_or = []

    if or_models:
        for mid in WATCHED_PAID_MATH:
            if mid not in or_by_id:
                missing_paid.append(f"`{mid}` (пропала из OpenRouter!)")
            else:
                pr = or_by_id[mid].get("pricing") or {}
                p_in = float(pr.get("prompt") or 0) * 1e6
                p_out = float(pr.get("completion") or 0) * 1e6
                price_notes.append(f"`{mid.split('/')[-1]}` (${p_in:g}/${p_out:g})")

        missing_free_or = [f"`{mid}` (больше нет в `:free` на OpenRouter!)" for mid in WATCHED_FREE_OR if mid not in or_by_id]

        known_or_rows = DB.execute("SELECT model_id, is_free FROM known_ai_models WHERE source='openrouter'").fetchall()
        is_first_or = (len(known_or_rows) == 0)
        known_or_ids = {r[0] for r in known_or_rows}
        known_or_free_ids = {r[0] for r in known_or_rows if int(r[1] or 0) == 1}
        recent_cutoff = NOW_TS - 10 * 86400

        for m in or_models:
            mid = m.get("id", "")
            mname = m.get("name", mid)
            created = int(m.get("created") or 0)
            pr = m.get("pricing") or {}
            ctx_len = int(m.get("context_length") or 0)
            ctx_lbl = f"{ctx_len // 1000}k" if ctx_len >= 1000 else (str(ctx_len) if ctx_len else "?")
            in_mods = (m.get("architecture") or {}).get("input_modalities") or []
            vis_lbl = "Vision" if "image" in in_mods else "text"
            meta_s = f"ctx {ctx_lbl}, {vis_lbl}"

            is_free = 1 if (mid.endswith(":free") or (float(pr.get("prompt") or 1) == 0 and float(pr.get("completion") or 1) == 0)) else 0
            is_chat_free = is_free and (not _is_non_chat_or_model(mid, m))
            if is_chat_free:
                current_free_or_chat.add(mid)

            is_new = (mid not in known_or_ids) if not is_first_or else (created >= recent_cutoff)
            if is_new:
                new_or_meta[mid] = meta_s
                if is_chat_free:
                    new_free_or.append((mid, mname))
                elif (
                    not is_free
                    and mid.startswith(FRONTIER_VENDORS)
                    and not mid.endswith(OR_WRAPPER_SUFFIXES)
                    and not _is_non_chat_or_model(mid, m)
                ):
                    p_in = float(pr.get("prompt") or 0) * 1e6
                    p_out = float(pr.get("completion") or 0) * 1e6
                    new_frontier.append((mid, mname, f"${p_in:g}/${p_out:g}, {meta_s}"))

            if not is_dry:
                DB.execute("INSERT OR IGNORE INTO known_ai_models VALUES (?, 'openrouter', ?, ?, ?)",
                           (mid, 1 if is_chat_free else 0, mname, TODAY))

        gone_free_or = sorted(mid for mid in known_or_free_ids if mid not in current_free_or_chat and mid != "openrouter/free")
        if not is_dry and gone_free_or:
            DB.executemany("DELETE FROM known_ai_models WHERE model_id=? AND source='openrouter'", [(u,) for u in gone_free_or])
        DB.commit()
    else:
        HEALTH["failed"].append(f"OpenRouter Models API ({or_err})")

    # --- B. Google Gemini API ---
    google_live, google_err = _fetch_google_live_models()
    google_live_ids = {mid for mid, _ in google_live}
    missing_google = []
    new_google = []
    if google_live:
        HEALTH["ok"].append(f"Google Gemini API ({len(google_live)} мод.)")
        missing_google = [f"`{mid}` (нет в Google API!)" for mid in WATCHED_GOOGLE_FREE if mid not in google_live_ids]
        known_g_rows = DB.execute("SELECT model_id FROM known_ai_models WHERE source='google'").fetchall()
        is_first_g = (len(known_g_rows) == 0)
        known_g_ids = {r[0].replace("google-api:", "") for r in known_g_rows}
        for mid, mname in google_live:
            if not is_first_g and mid not in known_g_ids:
                new_google.append((mid, mname))
            if not is_dry:
                is_g_free = 1 if any(k in mid for k in ("hydrogen", "flash", "gemma")) else 0
                DB.execute("INSERT OR IGNORE INTO known_ai_models VALUES (?, 'google', ?, ?, ?)",
                           (f"google-api:{mid}", is_g_free, mname, TODAY))
        DB.commit()
    elif google_err:
        HEALTH["fallback"].append(f"Google Models API ({google_err})")

    # --- C. OpenCode Console (бывший Zen) ---
    oc_free_live = _fetch_opencode_free_models()
    oc_live_ids = {mid for mid, _ in oc_free_live}
    new_oc_free = []
    gone_oc_free = []
    if oc_free_live:
        HEALTH["ok"].append(f"OpenCode Console ({len(oc_free_live)} free)")
        known_oc_rows = DB.execute("SELECT model_id FROM known_ai_models WHERE source='opencode'").fetchall()
        is_first_oc = (len(known_oc_rows) == 0)
        known_oc_ids = {r[0].replace("opencode:", "") for r in known_oc_rows}
        for mid, mname in oc_free_live:
            if not is_first_oc and mid not in known_oc_ids:
                new_oc_free.append((mid, mname))
            if not is_dry:
                DB.execute("INSERT OR IGNORE INTO known_ai_models VALUES (?, 'opencode', 1, ?, ?)",
                           (f"opencode:{mid}", mname, TODAY))
        if not is_first_oc:
            gone_oc_free = sorted(mid for mid in known_oc_ids if mid not in oc_live_ids)
            if not is_dry and gone_oc_free:
                DB.executemany("DELETE FROM known_ai_models WHERE model_id=? AND source='opencode'", [(f"opencode:{u}",) for u in gone_oc_free])
        DB.commit()

    # --- C2. Z.ai API (бесплатные модели) ---
    zai_free_live = _fetch_zai_free_models()
    zai_live_ids = {mid for mid, _ in zai_free_live}
    missing_zai = []
    new_zai_free = []
    gone_zai_free = []
    if zai_free_live:
        HEALTH["ok"].append(f"Z.ai Pricing ({len(zai_free_live)} free)")
        missing_zai = [f"`{mid}` (больше не Free на Z.ai!)" for mid in WATCHED_ZAI_FREE if mid not in zai_live_ids]
        known_z_rows = DB.execute("SELECT model_id FROM known_ai_models WHERE source='zai'").fetchall()
        is_first_z = (len(known_z_rows) == 0)
        known_z_ids = {r[0].replace("zai:", "") for r in known_z_rows}
        for mid, mname in zai_free_live:
            if not is_first_z and mid not in known_z_ids:
                new_zai_free.append((mid, mname))
            if not is_dry:
                DB.execute("INSERT OR IGNORE INTO known_ai_models VALUES (?, 'zai', 1, ?, ?)",
                           (f"zai:{mid}", mname, TODAY))
        if not is_first_z:
            gone_zai_free = sorted(mid for mid in known_z_ids if mid not in zai_live_ids)
            if not is_dry and gone_zai_free:
                DB.executemany("DELETE FROM known_ai_models WHERE model_id=? AND source='zai'", [(f"zai:{u}",) for u in gone_zai_free])
        DB.commit()

    # --- D. Локальные модели под Ноут 16 ГБ и MacBook 24 ГБ (Hugging Face API) ---
    hf_local_top, hf_err = _fetch_hf_local_models()
    new_hf_local = []
    if hf_local_top:
        HEALTH["ok"].append(f"HuggingFace Local 16/24GB ({len(hf_local_top)} мод.)")
        known_hf_rows = DB.execute("SELECT model_id FROM known_ai_models WHERE source IN ('hf_local16', 'hf_local')").fetchall()
        is_first_hf = (len(known_hf_rows) == 0)
        known_hf_canons = {re.sub(r"^hf(?:16|local):", "", r[0]) for r in known_hf_rows}
        recent_hf_cut = (dt.date.today() - dt.timedelta(days=21)).isoformat()
        for rec in hf_local_top:
            is_new_hf = (rec["canon"] not in known_hf_canons) if not is_first_hf else (rec["created"] >= recent_hf_cut or rec["trending"] >= 15)
            if is_new_hf:
                new_hf_local.append(rec)
            if not is_dry:
                DB.execute("INSERT OR IGNORE INTO known_ai_models VALUES (?, 'hf_local', 1, ?, ?)",
                           (f"hflocal:{rec['canon']}", rec["id"], TODAY))
        DB.commit()
    elif hf_err:
        HEALTH["fallback"].append(f"HuggingFace Local ({hf_err})")

    # --- Сводка по статусам ---
    all_missing = missing_paid + missing_free_or + missing_google + missing_zai
    _live_cfg = llm_router.load_cascade_config()
    _live_titles = [m["title"] for m in (_live_cfg.get("models") or []) if m.get("enabled", True)]
    _live_casc_short = ", ".join(_live_titles[:10]) + (f" (+{len(_live_titles) - 10})" if len(_live_titles) > 10 else "")
    if all_missing:
        out.append("- ⚠️ **Изменения в рабочих моделях стека:** " + "; ".join(all_missing))
    else:
        out.append("- ✅ **Рабочий стек в строю:** все платные флагманы математики (`" + "`, `".join(m.split("/")[-1] for m in WATCHED_PAID_MATH) + f"`) и живой каскад Сервера B (`{_live_casc_short}`) активны.")
    if or_models:
        out.append("- **Цены математического ядра ($ за 1M вх./вых.):** " + ", ".join(price_notes))
        if new_frontier:
            nf_str = "; ".join(f"`{mid}` ({name}, {price})" for mid, name, price in new_frontier[:8])
            out.append(f"- 🆕 **Новые платные модели топ-лабораторий (OpenRouter):** {nf_str}")
        else:
            out.append("- **Новые платные флагманы (OpenRouter):** за сутки текстовых релизов у топ-лабораторий не появилось.")

        or_free_bits = []
        if new_free_or:
            or_free_bits.append("🆕 добавились: " + ", ".join(f"`{mid}`" for mid, _ in new_free_or[:8]))
        if gone_free_or:
            or_free_bits.append("🔻 ушли из `:free`: " + ", ".join(f"`{mid}`" for mid in gone_free_or[:8]))
        if or_free_bits:
            out.append(f"- 🎁 **Бесплатные чат-модели OpenRouter (всего `{len(current_free_or_chat)}`):** " + " | ".join(or_free_bits))
        else:
            out.append(f"- **Бесплатные чат-модели OpenRouter:** без изменений за сутки (доступно `{len(current_free_or_chat)}` шт.).")
    else:
        out.append(f"- ⚠️ **OpenRouter API временно недоступен** после 3 попыток ({or_err}) — остальные платформы проверены ниже.")

    if google_live:
        if new_google:
            out.append("- 🆕 **Новые модели в Google Gemini API:** " + ", ".join(f"`{mid}` ({nm})" for mid, nm in new_google[:8]))
        else:
            g_top = ", ".join(f"`{mid}`" for mid in WATCHED_GOOGLE_FREE if mid in google_live_ids)
            out.append(f"- **Google Gemini API (`{len(google_live)}` текстовых мод.):** новых релизов за сутки нет; в строю {g_top}.")
    else:
        out.append(f"- **Google Gemini API:** проверка каталога пропущена ({google_err}).")

    if oc_free_live:
        oc_bits = []
        if new_oc_free:
            oc_bits.append("🆕 новые: " + ", ".join(f"`{mid}`" for mid, _ in new_oc_free[:8]))
        if gone_oc_free:
            oc_bits.append("🔻 убраны: " + ", ".join(f"`{mid}`" for mid in gone_oc_free[:8]))
        cur_oc_str = ", ".join(f"`{mid}`" for mid, _ in oc_free_live[:14])
        if oc_bits:
            out.append(f"- 💻 **Бесплатные в OpenCode Console (`{len(oc_free_live)}` шт.):** " + " | ".join(oc_bits) + f" (всего: {cur_oc_str})")
        else:
            out.append(f"- 💻 **Бесплатные в OpenCode Console (`{len(oc_free_live)}` шт.):** без изменений ({cur_oc_str}).")
    else:
        out.append("- 💻 **OpenCode Console:** публичный JSON-каталог не отдал список (проверяю новости через поиск SearXNG ниже).")

    if zai_free_live:
        z_bits = []
        if new_zai_free:
            z_bits.append("🆕 новые: " + ", ".join(f"`{nm}`" for _, nm in new_zai_free))
        if gone_zai_free:
            z_bits.append("🔻 убраны: " + ", ".join(f"`{u}`" for u in gone_zai_free))
        cur_z_str = ", ".join(f"`{nm}`" for _, nm in zai_free_live)
        if z_bits:
            out.append(f"- ⚡ **Бесплатные на Z.ai API (`{len(zai_free_live)}` шт.):** " + " | ".join(z_bits) + f" (всего: {cur_z_str})")
        else:
            out.append(f"- ⚡ **Бесплатные на Z.ai API (`{len(zai_free_live)}` шт.):** без изменений ({cur_z_str}).")
    else:
        out.append("- ⚡ **Z.ai API:** не удалось спарсить таблицу цен `docs.z.ai`.")

    if hf_local_top:
        loc_16 = [r for r in new_hf_local if r["tier"] == "16gb"][:4]
        loc_24 = [r for r in new_hf_local if r["tier"] == "24gb"][:4]
        if loc_16:
            s16 = "; ".join(f"[`{r['id']}`](https://huggingface.co/{r['id']}) ({r['ram_est']}, ♥{r['likes']})" for r in loc_16)
            out.append(f"- 🏠 **Локальные новинки — Ноут 16 ГБ (веса ≤10.5 ГБ):** {s16}")
        if loc_24:
            s24 = "; ".join(f"[`{r['id']}`](https://huggingface.co/{r['id']}) ({r['ram_est']}, ♥{r['likes']})" for r in loc_24)
            out.append(f"- 🍎 **Локальные новинки — MacBook 24 ГБ (веса ~11–18 ГБ):** {s24}")
        if not loc_16 and not loc_24:
            hf_top_str = "; ".join(f"`{r['id']}` ({r['ram_est']})" for r in hf_local_top[:4])
            out.append(f"- 🏠 **Локальные модели (16 / 24 ГБ ОЗУ):** громких новинок за сутки нет (в топе HF: {hf_top_str}).")
    else:
        out.append(f"- 🏠 **Локальные модели (16 / 24 ГБ ОЗУ):** каталог HF временно недоступен ({hf_err}).")

    # --- E0. Проверка моделей моих агентов на OpenRouter и OpenCode ---
    # Детектор реальных скидок / скачков цен OpenRouter (>=15% к вчерашнему снимку)
    price_diffs = []
    try:
        prev_row = DB.execute("SELECT v FROM state WHERE k='or_price_snapshot'").fetchone()
        prev_prices = json.loads(prev_row[0]) if (prev_row and prev_row[0]) else {}
        cur_prices = {}
        watch_set = set(WATCHED_PAID_MATH)
        try:
            import radar_profile as _rp_tmp
            watch_set |= set(_rp_tmp.extract_openrouter_check_ids())
        except Exception:
            pass
        for mid, mobj in or_by_id.items():
            if not (mid in watch_set or mid.startswith(FRONTIER_VENDORS)):
                continue
            if mid.endswith(":free") or mid.endswith(OR_WRAPPER_SUFFIXES):
                continue
            pr = mobj.get("pricing") or {}
            p_in = round(float(pr.get("prompt") or 0) * 1e6, 4)
            p_out = round(float(pr.get("completion") or 0) * 1e6, 4)
            if p_in <= 0 and p_out <= 0:
                continue
            cur_prices[mid] = [p_in, p_out]
            if prev_prices and mid in prev_prices:
                old_in, old_out = float(prev_prices[mid][0]), float(prev_prices[mid][1])
                in_chg = ((p_in - old_in) / old_in) if old_in >= 0.05 else 0.0
                out_chg = ((p_out - old_out) / old_out) if old_out >= 0.05 else 0.0
                if abs(in_chg) >= 0.15 or abs(out_chg) >= 0.15:
                    tag_dir = "СКИДКА" if (p_in + p_out) < (old_in + old_out) else "ПОДОРОЖАНИЕ"
                    prio_mark = 0 if mid in watch_set else 1
                    price_diffs.append((prio_mark, f"- [{tag_dir}] `{mid}`: `${old_in:g}/${old_out:g}` → **`${p_in:g}/${p_out:g}`** за 1M"))
        price_diffs.sort(key=lambda x: x[0])
        price_diffs = [x[1] for x in price_diffs[:12]]
        if not is_dry and cur_prices:
            DB.execute("INSERT OR REPLACE INTO state VALUES ('or_price_snapshot', ?)", (json.dumps(cur_prices),))
            DB.commit()
    except Exception as e:
        print(f"[OR price diff warning] {e}", file=sys.stderr)

    rp_mod = None
    profile_ctx = ""
    tools_news = ""
    deals_news = ""
    try:
        import radar_profile as rp_mod
        prof_data = rp_mod.load_radar_profile()
        if not is_dry:
            rp_mod.refresh_stack_benchmarks(force=False, or_by_id=or_by_id)
        profile_ctx = rp_mod.build_radar_profile_prompt_context()
        days_lbl = dt.date.today().strftime("%B %Y")
        tools_news = rp_mod.fetch_tools_news(prof_data.get("tools") or [], days_label=days_lbl, is_dry=is_dry)
        deals_news = rp_mod.fetch_subscriptions_and_deals(prof_data.get("subscriptions_watch"), days_back=4, is_dry=is_dry)

        # Проверяем модели из агентов в OpenRouter (только если OpenRouter ответил)
        wp_set = set(WATCHED_PAID_MATH)
        ag_or_missing = []
        ag_or_prices = []
        for aid in (rp_mod.extract_openrouter_check_ids(prof_data) if or_by_id else []):
            if aid in wp_set:
                continue
            if aid in or_by_id:
                pr = or_by_id[aid].get("pricing") or {}
                p_in = float(pr.get("prompt") or 0) * 1e6
                p_out = float(pr.get("completion") or 0) * 1e6
                ag_or_prices.append(f"`{aid.split('/')[-1]}` (${p_in:g}/${p_out:g})")
            else:
                ag_or_missing.append(f"`{aid}` (не найдена в OpenRouter!)")
        if ag_or_prices:
            out.append("- **Цены остальных моделей из ролей (OpenRouter):** " + ", ".join(ag_or_prices))
        if ag_or_missing:
            out.append("- ⚠️ **Внимание по моделям из ролей:** " + "; ".join(ag_or_missing))
        if oc_free_live:
            oc_ag_missing = [f"`opencode/{x}`" for x in rp_mod.extract_opencode_agent_ids(prof_data) if x not in oc_live_ids]
            if oc_ag_missing:
                out.append("- ⚠️ **Внимание по OpenCode Zen (бесплатные агенты):** пропали " + ", ".join(oc_ag_missing))
    except Exception as e:
        print(f"[Radar profile warning] {e}", file=sys.stderr)

    # --- E. Сбор реальных научных и кодовых бенчмарков по новинкам (до 10 моделей) ---
    bench_targets = []
    seen_bt = set()
    def _add_bt(name, kind, hf_id=""):
        k = name.lower()
        if k not in seen_bt and len(bench_targets) < 12:
            seen_bt.add(k)
            bench_targets.append((name, kind, hf_id))

    for mid, mname, _ in new_frontier[:2]:
        _add_bt(mid, "платная новинка OpenRouter")
    for mid, mname in new_free_or[:4]:
        tag_in = " (уже подключена в llm_router.py)" if mid in WATCHED_FREE_OR else ""
        _add_bt(mid, f"новая :free OpenRouter{tag_in}")
    for mid, mname in new_google[:2]:
        _add_bt(mid, "новинка Google Gemini API")
    for mid, mname in new_oc_free[:1]:
        _add_bt(mid, "новая free OpenCode Console (НЕ для llm_router.py)")
    for mid, mname in new_zai_free[:2]:
        _add_bt(mname, "новая free Z.ai API")
    # Берём по 2-3 лучшие модели из обоих локальных тиров (16 ГБ и 24 ГБ)
    for rec in [r for r in new_hf_local if r["tier"] == "16gb"][:2]:
        _add_bt(rec["id"], f"локальная ({rec['ram_est']})", hf_id=rec["id"])
    for rec in [r for r in new_hf_local if r["tier"] == "24gb"][:2]:
        _add_bt(rec["id"], f"локальная ({rec['ram_est']})", hf_id=rec["id"])
    for rec in new_hf_local:
        _add_bt(rec["id"], f"локальная ({rec['ram_est']})", hf_id=rec["id"])

    bench_evidence_blocks = []
    for b_name, b_kind, b_hf in bench_targets:
        ev = _search_model_benchmarks(b_name, hf_repo_id=b_hf)
        or_m_extra = f" | {new_or_meta[b_name]}" if b_name in new_or_meta else ""
        if ev:
            bench_evidence_blocks.append(f"=== {b_name} [{b_kind}{or_m_extra}] ===\n{ev}")
        else:
            bench_evidence_blocks.append(f"=== {b_name} [{b_kind}{or_m_extra}] ===\n(бенчмарки в поиске и карточке не найдены)")

    searx_parts = []
    searx_queries = [
        "new LLM release benchmark FrontierMath GPQA SWE-bench LiveCodeBench December 2026",
        "best local LLM 16GB 24GB RAM GGUF release benchmark Qwen Gemma MiniCPM Bonsai 2026",
    ]
    try:
        with httpx.Client(timeout=12, trust_env=False) as c:
            for sq in searx_queries:
                sr = c.get("http://127.0.0.1:8097/search", params={"q": sq, "format": "json"})
                for it in sr.json().get("results", [])[:4]:
                    searx_parts.append(f"- {it.get('title')}: {it.get('content')}")
    except Exception:
        pass
    searx_ai_news = "\n".join(searx_parts[:8])

    already_in_router_new = [mid for mid, _ in new_free_or if mid in WATCHED_FREE_OR]

    sys_p = (
        f"Сегодня {TODAY}. Ты личный аналитик ИИ-инструментов и моделей для математика-исследователя и разработчика.\n"
        "Тебе передан ПОДРОБНЫЙ профиль текущего стека пользователя: агенты и их роли, браузерные подписки, "
        "УЖЕ УСТАНОВЛЕННЫЕ локальные модели на MacBook Pro (24 ГБ) и Omarchy (16 ГБ), кэш бенчмарков текущих моделей, "
        "а также живой каскад Сервера B (llm_router.py).\n\n"
        f"Живой каскад Сервера B (ВСЕ УЖЕ подключены): {_LIVE_CASCADE_DESC}.\n\n"
        "СТРОГИЕ ПРАВИЛА:\n"
        "1) Приводи ТОЛЬКО числа бенчмарков и цен, которые явно есть в переданных данных (HF Card / SearXNG / Кэш метрик). Ничего не выдумывай! Если цифр нет — так и пиши.\n"
        "2) НЕ предлагай добавлять модели, которые уже есть в агентах, браузере, локальных моделях или каскаде Сервера B.\n"
        "3) Каждую значимую новинку сравнивай именно с БЛИЖАЙШЕЙ твоей моделью в КОНКРЕТНОЙ роли (по бенчмаркам ИМЕННО этой роли + цене/лимитам/Vision/anti-hallucination).\n\n"
        "Сформируй чёткий и компактный отчёт по-русски ровно из **5 разделов**:\n"
        "**1. Сравнение облачных новинок с твоим стеком:** по каждой значимой новой модели (платные, :free, Google, OpenCode, Z.ai) — 1–2 строки: `Новинка (ключевые цифры, цена, ctx/Vision)` vs `Твоя модель в роли «X» (цифры из кэша)` → вердикт **`Заменить`** / **`В тест`** / **`Пропустить`** и почему. Если облачных новинок нет — 1 строка.\n"
        "**2. Локальные новинки vs установленные (MacBook 24 ГБ / Omarchy 16 ГБ):** новинки `≤10.5 ГБ` сравнивай ТОЛЬКО с уже установленными на **Omarchy** (`qwen3.5:9b`, `qwen3.5:4b`, `gemma4:12b`, `Nanbeige4.3-3B`); новинки `11–18 ГБ` — ТОЛЬКО с установленной на **MacBook Pro** (`muse-glimmer-1.5` 15.7 GB). Прямо пиши вердикт.\n"
        "**3. Обновления ИИ-инструментов (кратко):** для каждого `[НОВЫЙ РЕЛИЗ]` дай **ОДНО короткое предложение** на русском (версия + главная пользовательская польза + ссылка). **КАТЕГОРИЧЕСКИ НЕ перечисляй коммиты, PR-номера, авторов и мелкие технические бамп-релизы** (типа `rc` / `bump`). Если есть только старые `[актуальный]` — 1 строка «Новых заметных релизов нет.»\n"
        "**4. Подписки, условия пользования, скидки и агрегаторы:** выдели ТОЛЬКО реально полезные для пользователя факты из блоков изменения цен OpenRouter и новостей подписок/HN/поиска: изменение ToS или правил (например, разрешение/запрет использовать подписку Google/OpenAI/Anthropic/Copilot в OpenCode и сторонних CLI), изменения лимитов/квот, скидки (≥15%), промо-недели, новые выгодные подписки/coding plans и роутеры-агрегаторы — **обязательно со ссылками**. Отбрасывай нерелевантный шум и рекламу. Если значимых новостей нет — 1 строка «Заметных изменений условий подписок, скидок и акций за последние дни не зафиксировано.»\n"
        "**5. Место новых бесплатных моделей в каскаде Сервера B (`llm_cascade.json`):** для КАЖДОЙ новой бесплатной модели (OpenRouter `:free`, Google Gemini API, Z.ai free — пропусти те, что уже есть в каскаде; для моделей OpenCode Console одной пометкой укажи, что они только для OpenCode на MacBook и в `llm_router.py` не подключаются) дай точную рекомендацию:\n"
        "  - `model_id` → **`Добавить перед #K «Название» (после #K-1 «Название»)`** / **`В тест перед Z.ai`** / **`Пропустить`**;\n"
        "  - Рекомендуемые флаги: `[Элита / без Элиты]`, `[Резерв / Общ]`, `[Vision / text]` (помни: `Элита` пускает в ночного охотника и выше платных `$1/д`; `Резерв` бережёт лимит от новостей/кино и пускает только в науку/PDF/Дайану; OpenRouter `:free` и Z.ai работают даже при падении Google VPN);\n"
        "  - Короткое обоснование (1–2 строки) **строго по бенчмаркам, контексту, Vision и известной стабильности**. Если цифр бенчмарков нет — так и пиши: «метрик пока нет → в тест без Элиты». Если новых бесплатных моделей за сутки нет — 1 строка «Новых бесплатных моделей для каскада сегодня не появилось.»"
    )
    cascade_ctx = _build_cascade_detailed_context()
    user_p = (
        (profile_ctx + "\n\n" if profile_ctx else "")
        + cascade_ctx + "\n\n"
        + "=== НОВИНКИ И ИЗМЕНЕНИЯ ЗА СУТКИ ===\n"
        f"Новые платные (OR): {new_frontier[:8]}\n"
        f"Новые :free (OR): {[(mid, nm, new_or_meta.get(mid, '')) for mid, nm in new_free_or[:8]]} (из них УЖЕ в llm_router.py: {already_in_router_new}) | Пропавшие :free (OR): {gone_free_or[:6]}\n"
        f"Пропавшие из рабочего стека: {all_missing}\n"
        f"Новые Google Gemini API: {new_google[:6]}\n"
        f"OpenCode Console free: {[m for m, _ in oc_free_live[:14]]} (новые: {new_oc_free}, убраны: {gone_oc_free})\n"
        f"Z.ai API free: {[nm for _, nm in zai_free_live]} (новые: {new_zai_free}, убраны: {gone_zai_free})\n"
        f"Локальные новинки — Omarchy 16 ГБ (≤10.5 ГБ): {[(r['id'], r['ram_est'], r['likes']) for r in new_hf_local if r['tier']=='16gb'][:4]}\n"
        f"Локальные новинки — MacBook 24 ГБ (~11–18 ГБ): {[(r['id'], r['ram_est'], r['likes']) for r in new_hf_local if r['tier']=='24gb'][:4]}\n\n"
        "=== ДАННЫЕ БЕНЧМАРКОВ НОВИНОК (HF / Artificial Analysis / SearXNG) ===\n"
        + ("\n\n".join(bench_evidence_blocks) if bench_evidence_blocks else "(новых моделей для проверки бенчмарков сегодня нет)")
        + "\n\n=== РЕЛИЗЫ ИИ-ИНСТРУМЕНТОВ (GitHub API) ===\n"
        + (tools_news or "(свежих релизов инструментов не найдено)")
        + "\n\n=== ИЗМЕНЕНИЯ ЦЕН OPENROUTER (>=15% К ВЧЕРАШНЕМУ ДНЮ) ===\n"
        + ("\n".join(price_diffs) if price_diffs else "(заметных изменений цен не зафиксировано)")
        + "\n\n=== ПОДПИСКИ, УСЛОВИЯ ПОЛЬЗОВАНИЯ, СКИДКИ И АГРЕГАТОРЫ (HN + SearXNG) ===\n"
        + (deals_news or "(свежих новостей по подпискам и скидкам не найдено)")
        + f"\n\n=== ОБЩИЕ НОВОСТИ SearXNG ===\n{searx_ai_news}"
    )
    try:
        verdict = llm(sys_p, user_p, tier="math", task_name="Радар ИИ-моделей (сравнение со стеком + инструменты)")
        out.append("")
        out.append(verdict.strip())
    except Exception:
        pass

    out.append("")
    return out


# --- Индексация папки ~/vault-git/liked_news из Obsidian ---
LIKED_NEWS_DIR = pathlib.Path(os.environ.get("OBSIDIAN_VAULT_DIR", pathlib.Path.home() / "vault-git")).expanduser() / "liked_news"

def sync_liked_news():
    """
    Делает git pull в общем хранилище Obsidian, сканирует папку liked_news/,
    удаляет из базы убранные заметки и индексирует новые клиппинги.
    """
    vault_root = LIKED_NEWS_DIR.parent
    if not vault_root.is_dir():
        return
    try:
        import fcntl
        with open("/tmp/server_b_vault_git.lock", "a") as _lf:
            fcntl.flock(_lf, fcntl.LOCK_EX)
            try:
                subprocess.run(["git", "pull", "--rebase", "-X", "theirs", "--autostash"],
                               cwd=vault_root, capture_output=True, text=True, timeout=30)
            finally:
                fcntl.flock(_lf, fcntl.LOCK_UN)
    except Exception:
        pass

    LIKED_NEWS_DIR.mkdir(parents=True, exist_ok=True)
    actual_files = {}
    for p in sorted(LIKED_NEWS_DIR.rglob("*")):
        if p.is_file() and p.suffix.lower() in {".md", ".txt"} and not p.name.startswith("."):
            rel = p.relative_to(LIKED_NEWS_DIR).as_posix()
            actual_files[rel] = (p, int(p.stat().st_mtime))

    # Удаляем из базы заметки, которые пользователь удалил из папки liked_news
    known_rows = DB.execute("SELECT rel_path, mtime, title FROM liked_news_pool").fetchall()
    known_map = {r[0]: (int(r[1] or 0), r[2]) for r in known_rows}
    for db_rel, (_, old_title) in list(known_map.items()):
        if db_rel not in actual_files:
            DB.execute("DELETE FROM liked_news_pool WHERE rel_path=?", (db_rel,))
            DB.commit()
            msg = f"🗑️ Удалена из ориентиров дайджеста заметка `liked_news/{db_rel}` («{old_title}»)"
            print(msg, flush=True)
            llm_router.send_log_to_matrix(msg)

    # Индексируем новые или изменённые заметки
    for rel, (p, mtime) in actual_files.items():
        if rel in known_map and known_map[rel][0] == mtime:
            continue
        raw = p.read_text(encoding="utf-8", errors="ignore").strip()
        if len(raw) < 30:
            continue
        print(f"[Liked News] Индексирую заметку из Obsidian: liked_news/{rel}...", flush=True)
        sys_p = (
            "Ты аналитик интересов читателя. На входе заметка или сохранённая веб-статья (клиппинг) из папки liked_news в Obsidian.\n"
            "Определи:\n"
            "1) title: понятный заголовок этой новости или статьи;\n"
            "2) sections: массив из 1–2 подходящих рубрик дайджеста из списка: "
            "[\"world_news\", \"habr\", \"tech\", \"nplus1\", \"cinema\", \"music\"];\n"
            "3) summary_ru: краткая суть материала (1–2 предложения по-русски);\n"
            "4) topics_ru: какие именно темы, сюжеты, технологии, авторы или угол подачи здесь интересны читателю (1 предложение).\n"
            'Ответь СТРОГО валидным JSON-объектом: {"title": "...", "sections": ["habr"], "summary_ru": "...", "topics_ru": "..."}'
        )
        try:
            ans = llm_router.call_llm_sequential(
                sys_p,
                f"Файл: {rel}\n\nТекст:\n{raw[:5000]}",
                tier="general",
                task_name=f"Индексация liked_news: {p.stem[:35]}",
                only_elite=False,
                notify_logs=True,
            )
            res = parse_json_obj(ans, {})
            title = (res.get("title") or p.stem).strip()
            secs = res.get("sections") or ["world_news", "habr", "tech"]
            if isinstance(secs, list):
                secs_str = ", ".join(str(s).strip() for s in secs if s)
            else:
                secs_str = str(secs)
            summary_ru = (res.get("summary_ru") or clean(raw, 250)).strip()
            topics_ru = (res.get("topics_ru") or "").strip()
            DB.execute("INSERT OR REPLACE INTO liked_news_pool VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (rel, title, secs_str, summary_ru, topics_ru, mtime, TODAY))
            DB.commit()
            llm_router.send_log_to_matrix(
                f"📌 **Добавлен новый ориентир из `Obsidian -> liked_news`:**\n"
                f"- Заметка: **«{title}»** (`{rel}`)\n"
                f"- Рубрики: `{secs_str}`\n"
                f"- Суть: {summary_ru}\n"
                f"- Ключевые темы: *{topics_ru}*"
            )
        except Exception as e:
            print(f"[Liked News error] {rel}: {e}", file=sys.stderr)

def get_culture_ratings_context(section_id):
    """
    Забирает живые оценки (1-10) из вкладки «Оценено» и вишлист («Жду выхода» / «В очереди»)
    с сайта culture.example.com для рубрик cinema и music. Вкладку «Скрыто» (rejected) полностью игнорирует!
    """
    if section_id not in {"cinema", "music"}:
        return ""
    mtype = "movie" if section_id == "cinema" else "music"
    try:
        high = DB.execute(
            "SELECT title, creator, genre, user_rating, user_note FROM culture_queue WHERE media_type=? AND status='done' AND user_rating >= 7 ORDER BY user_rating DESC, updated_at DESC LIMIT 25",
            (mtype,)
        ).fetchall()
        waiting = DB.execute(
            "SELECT title, creator, status FROM culture_queue WHERE media_type=? AND status IN ('waiting', 'queued') ORDER BY updated_at DESC LIMIT 20",
            (mtype,)
        ).fetchall()
        low = DB.execute(
            "SELECT title, creator, user_rating, user_note FROM culture_queue WHERE media_type=? AND status='done' AND user_rating >= 1 AND user_rating <= 5 ORDER BY updated_at DESC LIMIT 12",
            (mtype,)
        ).fetchall()
    except Exception:
        return ""

    if not (high or waiting or low):
        return ""

    lines = ["", "ВКУСОВОЙ ПРОФИЛЬ И ОЦЕНКИ ЧИТАТЕЛЯ С САЙТА culture.example.com:"]
    if high:
        lines.append("1) Высоко оценённые читателем (ориентируйся на этих авторов, жанры и эстетику):")
        for title, creator, genre, rate, note in high:
            cr = f" ({creator})" if creator else ""
            gn = f" [{genre}]" if genre else ""
            nt = f" — отзыв читателя: «{note}»" if note else ""
            lines.append(f"   - «{title}»{cr}{gn}: оценка **{rate}/10**{nt}")
    if waiting:
        lines.append("2) Сейчас в списке ожидания («Жду выхода» / «В очереди») — новости об этих проектах и артистах бери с высшим приоритетом (5/5):")
        w_items = [f"«{t}»" + (f" ({c})" if c else "") for t, c, _ in waiting]
        lines.append("   - " + ", ".join(w_items))
    if low:
        lines.append("3) Произведения, которым читатель после просмотра/прослушивания поставил низкую оценку (1–5/10):")
        l_items = [f"«{t}» ({r}/10)" + (f" — «{n}»" if n else "") for t, _, r, n in low]
        lines.append("   - " + ", ".join(l_items))

    lines.append(
        "ПРАВИЛО ИСПОЛЬЗОВАНИЯ ОЦЕНОК culture.example.com:\n"
        "- Если новость, рецензия или новый релиз связаны с любимыми авторами/жанрами из п.1 или ожидаемыми проектами из п.2 — давай высший балл (5/5) и в поле \"why\" явно укажи, с какой позицией с culture.example.com это перекликается!\n"
        "- При этом обязательно отбирай и новые крупные релизы/рецензии по общему профилю рубрики, чтобы расширять кругозор читателя."
    )
    return "\n".join(lines)

def get_liked_news_context(section_id):
    """Формирует блок контекста по сохранённым заметкам из liked_news И оценкам с culture.example.com."""
    culture_ctx = get_culture_ratings_context(section_id)
    rows = DB.execute(
        "SELECT title, sections, summary_ru, topics_ru FROM liked_news_pool ORDER BY added_date DESC LIMIT 30"
    ).fetchall()
    if not rows:
        return culture_ctx.strip()
    matched = [r for r in rows if section_id in (r[1] or "") or not r[1]]
    if not matched:
        matched = rows[:8]
    lines = [
        "ЭТАЛОННЫЕ ЗАМЕТКИ ЧИТАТЕЛЯ ИЗ ПАПКИ OBSIDIAN (liked_news):",
        "Ниже перечислены новости и статьи, которые читатель лично сохранил себе как образцово интересные:"
    ]
    for title, _, summ, top in matched[:15]:
        t_part = f" [Чем зацепило: {top}]" if top else ""
        lines.append(f"- «{title}»: {summ}{t_part}")
    lines.append(
        "\nПРАВИЛО ИСПОЛЬЗОВАНИЯ liked_news:\n"
        "1) Оценивай кандидатов КАК по общему профилю рубрики, ТАК и по согласованности с этими заметками из liked_news.\n"
        "2) Если кандидат продолжает тему, сюжет, технологию или перекликается с заметкой из liked_news — давай ему высокий приоритет (5/5) и в поле \"why\" укажи, с какой заметкой из liked_news он согласуется!\n"
        "3) При этом НЕ ограничивайся только темами из liked_news: важные новые события и сильные статьи по общему профилю рубрики тоже обязательно отбирай!"
    )
    return ("\n".join(lines) + "\n" + culture_ctx).strip()


# --- 1. Контекст прочитанных статей для arXiv ---
def get_my_papers_context():
    DB.execute("""CREATE TABLE IF NOT EXISTS papers_queue (
        id TEXT PRIMARY KEY, title TEXT, authors TEXT, pub_date TEXT, link TEXT, pdf_url TEXT,
        abstract TEXT, summary_ru TEXT, why_ru TEXT, deep_dive_ru TEXT, status TEXT,
        source_tag TEXT, badge_text TEXT, queries_json TEXT, score INTEGER DEFAULT 5,
        priority INTEGER DEFAULT 2, topic_tags TEXT DEFAULT '',
        created_at TEXT, updated_at TEXT
    )""")
    rows = DB.execute("SELECT id, title, summary_ru, queries_json FROM papers_queue WHERE status='read' ORDER BY updated_at DESC LIMIT 30").fetchall()
    all_known = DB.execute("SELECT title FROM papers_queue").fetchall()
    known_titles = {norm_title(r[0]) for r in all_known if r[0]}
    if not rows:
        return "", [], known_titles
    lines = ["Прочитанные статьи читателя (категория «Прочитано»), на которые нужно ориентироваться:"]
    extra_queries = []
    for pid, title, summary, qjson in rows:
        lines.append(f"- «{title}»: {summary}")
        known_titles.add(norm_title(title))
        try:
            extra_queries.extend(json.loads(qjson or "[]"))
        except Exception:
            pass
    return "\n".join(lines), extra_queries, known_titles

# --- 2. Сбор RSS, Telegram-каналов и arXiv ---
def entry_timestamp(e):
    for attr in ("published_parsed", "updated_parsed"):
        t = e.get(attr)
        if t:
            try:
                return int(calendar.timegm(t))
            except Exception:
                pass
    return NOW_TS

def try_fetch_single_url(raw_url, sid, cutoff, kw, ex):
    url = normalize_feed_url(raw_url)
    if "://t.me/s/" in url:
        channel = url.rstrip("/").split("/")[-1]
        r = smart_http_get(url, timeout=22)
        page = r.text
        blocks = page.split('class="tgme_widget_message_wrap')
        if len(blocks) <= 1:
            raise RuntimeError("лента Telegram пуста или недоступна")
        parsed_count = 0
        for b in blocks[1:]:
            m_post = re.search(r'data-post="([^"]+)"', b)
            m_text = re.search(r'class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', b, re.S)
            if not m_post or not m_text:
                continue
            post_id = m_post.group(1)
            body = clean(m_text.group(1), 1100)
            if len(body) < 35:
                continue
            parsed_count += 1
            pub_ts = NOW_TS
            m_time = re.search(r'<time[^>]+datetime="([^"]+)"', b)
            if m_time:
                try:
                    pub_ts = int(dt.datetime.fromisoformat(m_time.group(1)).timestamp())
                except Exception:
                    pass
            if pub_ts < cutoff:
                continue
            title = make_tg_title(channel, body)
            text_low = f"{title} {body}".lower()
            if kw and not any(k in text_low for k in kw):
                continue
            if any(k in text_low for k in ex):
                continue
            uid = f"tg:{post_id}"
            link = f"https://t.me/{post_id}"
            DB.execute("INSERT OR IGNORE INTO pool VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (uid, sid, title, body, link, pub_ts, NOW_TS))
        if parsed_count == 0:
            raise RuntimeError("не найдено текстовых постов")
        return parsed_count
    else:
        r = smart_http_get(url, timeout=22)
        feed = feedparser.parse(r.content)
        if not feed.entries:
            raise RuntimeError("RSS пуст или некорректен")
        for e in feed.entries[:55]:
            uid = e.get("id") or e.get("link")
            if not uid:
                continue
            if "habr.com" in uid:
                uid = uid.split("?")[0].rstrip("/")
            pub_ts = entry_timestamp(e)
            if pub_ts < cutoff:
                continue
            title = clean(e.get("title"), 350)
            body = clean(e.get("summary") or e.get("description"), 1100)
            text_low = f"{title} {body}".lower()
            if kw and not any(k in text_low for k in kw):
                continue
            if any(k in text_low for k in ex):
                continue
            link = (e.get("link") or uid).split("?")[0] if "habr.com" in (e.get("link") or "") else (e.get("link") or uid)
            DB.execute("INSERT OR IGNORE INTO pool VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (uid, sid, title, body, link, pub_ts, NOW_TS))
        return len(feed.entries)

def fetch_rss_section(sec):
    sid = sec["id"]
    cutoff = NOW_TS - int(sec.get("window_days", 7)) * 86400
    kw = [k.lower() for k in sec.get("keywords", [])]
    ex = [k.lower() for k in sec.get("exclude", [])]

    for item in sec.get("feeds", []):
        if isinstance(item, str):
            name = short_host(item)
            urls = [item]
        else:
            name = item.get("name") or short_host(item["urls"][0])
            urls = item.get("urls", [])

        first_err = ""
        last_err = ""
        succeeded = False
        for idx, url in enumerate(urls):
            try:
                try_fetch_single_url(url, sid, cutoff, kw, ex)
                succeeded = True
                if idx == 0:
                    HEALTH["ok"].append(name)
                else:
                    msg = f"{name} (резерв `{short_host(url)}`, т.к. основной: {first_err})"
                    HEALTH["fallback"].append(msg)
                    print(f"[Fallback OK] {msg}")
                break
            except Exception as e:
                err_txt = short_err(e)
                if idx == 0:
                    first_err = err_txt
                last_err = err_txt
                print(f"[Сбой источника] {name} ({short_host(url)}): {err_txt}", file=sys.stderr)

        if not succeeded:
            HEALTH["failed"].append(f"{name} ({first_err or last_err})")
    DB.commit()

def fetch_arxiv_section(sec, extra_queries, known_titles):
    sid = sec["id"]
    days = int(sec.get("window_days", 365))
    cutoff = NOW_TS - days * 86400
    start_dt = (dt.date.today() - dt.timedelta(days=days)).strftime("%Y%m%d0000")
    end_dt = dt.date.today().strftime("%Y%m%d2359")

    base_queries = list(sec.get("arxiv_queries", []))
    all_queries = base_queries + extra_queries

    row = DB.execute("SELECT v FROM state WHERE k='arxiv_day_counter'").fetchone()
    day_idx = (int(row[0]) + 1) if (row and str(row[0]).isdigit()) else 0
    DB.execute("INSERT OR REPLACE INTO state VALUES ('arxiv_day_counter', ?)", (str(day_idx),))
    DB.commit()

    api_ok = 0
    last_err = ""
    for idx, q in enumerate(all_queries):
        full_q = f"({q}) AND submittedDate:[{start_dt} TO {end_dt}]"
        if (day_idx + idx) % 2 == 0:
            sort_by, start_offset = "submittedDate", 0
        else:
            sort_by, start_offset = "relevance", ((day_idx // 2) * 20) % 120

        params = {
            "search_query": full_q,
            "start": start_offset,
            "max_results": 25,
            "sortBy": sort_by,
            "sortOrder": "descending",
        }
        url = "https://export.arxiv.org/api/query?" + urllib.parse.urlencode(params)
        try:
            r = smart_http_get(url, timeout=30)
            feed = feedparser.parse(r.content)
            if feed.entries:
                api_ok += 1
        except Exception as e:
            last_err = short_err(e)
            print(f"Ошибка arXiv API: {last_err}", file=sys.stderr)
            time.sleep(4)
            continue

        for e in feed.entries:
            raw_id = e.get("id") or ""
            if "/abs/" not in raw_id:
                continue
            base_arxiv_id = re.sub(r"v\d+$", "", raw_id.split("/abs/")[-1])
            uid = f"arxiv:{base_arxiv_id}"
            title = clean(e.get("title"), 350)
            nt = norm_title(title)
            if nt and any(nt == kt or (len(kt) > 20 and (nt in kt or kt in nt)) for kt in known_titles):
                continue
            pub_ts = entry_timestamp(e)
            if pub_ts < cutoff:
                continue
            authors = ", ".join(a.get("name", "") for a in e.get("authors", [])[:4])
            if len(e.get("authors", [])) > 4:
                authors += " et al."
            summary = clean(e.get("summary"), 1400)
            body = f"Authors: {authors}. Abstract: {summary}"
            link = f"https://arxiv.org/abs/{base_arxiv_id}"
            DB.execute("INSERT OR IGNORE INTO pool VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (uid, sid, title, body, link, pub_ts, NOW_TS))
        DB.commit()
        time.sleep(3.5)

    if api_ok > 0:
        HEALTH["ok"].append(f"arXiv API ({api_ok}/{len(all_queries)} запр.)")
    else:
        fb_ok = 0
        for fb_url in sec.get("fallback_rss", []):
            try:
                try_fetch_single_url(fb_url, sid, cutoff, [], [])
                fb_ok += 1
            except Exception as e:
                last_err = short_err(e)
        DB.commit()
        if fb_ok > 0:
            HEALTH["fallback"].append(f"arXiv (резерв `rss.arxiv.org`, т.к. API: {last_err or 'пусто'})")
        else:
            HEALTH["failed"].append(f"arXiv ({last_err or 'недоступен'})")

# --- 3. Отбор и ранжирование рубрик ---
SLOT_WEEKDAYS = {
    "morning": {0, 1, 2, 3, 4, 5, 6},  # Ежедневно
    "midday":  {0, 4, 5},              # Только Пн (0), Пт (4), Сб (5)
    "evening": {0, 1, 2, 3, 4, 5, 6},  # Ежедневно
}
try:
    import digest_control as _dc_mod
    SLOT_WEEKDAYS.update(_dc_mod.get_slot_weekdays())
except Exception:
    _dc_mod = None

def next_slot_date(slot, after_today=False):
    allowed = SLOT_WEEKDAYS.get(slot) or {0, 1, 2, 3, 4, 5, 6}
    d = dt.date.today()
    if after_today or (OUT_DIR / f"{d.isoformat()}_{slot}.md").exists():
        d += dt.timedelta(days=1)
    while d.weekday() not in allowed:
        d += dt.timedelta(days=1)
    return d.isoformat()

def target_date_for_section(sec):
    if not os.environ.get("HUNT_ONLY_ELITE"):
        return TODAY
    return next_slot_date(sec.get("slot", "morning"), after_today=False)

HABR_REMOVED_MARKERS = (
    "снят с публикации",
    "материал был снят",
    "публикация скрыта",
    "доступ к публикации закрыт",
    "страница не найдена",
    "в черновиках",
    "article was removed",
    "unpublished",
)


def _check_habr_article_alive(url: str):
    """Проверяет, что статья на habr.com не снята с публикации (403/404/410)."""
    if not url or "habr.com/" not in url.lower():
        return True, ""
    headers = {
        "User-Agent": BROWSER_UA,
        "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ru-RU,ru;q=0.9",
    }
    for trust_env in (False, True):
        try:
            with httpx.Client(headers=headers, timeout=12.0, follow_redirects=True, trust_env=trust_env) as client:
                with client.stream("GET", url) as r:
                    st = r.status_code
                    buf = bytearray()
                    for chunk in r.iter_bytes():
                        buf.extend(chunk)
                        if len(buf) >= 32768:
                            break
                    body_low = buf.decode("utf-8", errors="ignore").lower()
            if st in (404, 410):
                return False, f"HTTP {st}"
            if st == 403:
                if any(m in body_low for m in HABR_REMOVED_MARKERS) or "habr" in body_low:
                    return False, "HTTP 403 (снята с публикации / модерация)"
                continue
            if st == 200:
                if any(m in body_low for m in ("материал был снят с публикации", "публикация скрыта")):
                    return False, "снята с публикации (soft-403)"
                return True, ""
            return True, ""
        except Exception:
            continue
    return True, ""


def _purge_removed_article(uid: str, section: str):
    """Полностью удаляет снятую статью из seen, pool и batch_cache, чтобы она смогла прийти снова после возврата."""
    DB.execute("DELETE FROM seen WHERE uid=?", (uid,))
    DB.execute("DELETE FROM pool WHERE uid=?", (uid,))
    rows = DB.execute("SELECT cache_key, result_json FROM batch_cache WHERE section=?", (section,)).fetchall()
    for ckey, rjson in rows:
        obj = parse_json_obj(rjson, None)
        if not isinstance(obj, dict):
            continue
        old_picked = obj.get("picked") or []
        old_uids = obj.get("all_uids") or []
        new_picked = [x for x in old_picked if x.get("uid") != uid]
        new_uids = [u for u in old_uids if u != uid]
        if len(new_picked) != len(old_picked) or len(new_uids) != len(old_uids):
            if not new_uids and not new_picked:
                DB.execute("DELETE FROM batch_cache WHERE cache_key=?", (ckey,))
            else:
                obj["picked"] = new_picked
                obj["all_uids"] = new_uids
                DB.execute("UPDATE batch_cache SET result_json=? WHERE cache_key=?", (json.dumps(obj, ensure_ascii=False), ckey))
    DB.commit()


def rank_section(sec, extra_profile="", known_titles=None):
    sid = sec["id"]
    tier = sec.get("tier", "general")
    detailed = sec.get("detailed_summary", False)
    cutoff = NOW_TS - int(sec.get("window_days", 7)) * 86400
    max_cand = int(sec.get("max_candidates", 60))
    max_items = int(sec.get("max_items", 7))
    chunk_size = 10 if detailed else 20
    only_elite = bool(os.environ.get("HUNT_ONLY_ELITE"))

    target_dt = target_date_for_section(sec)
    # 1. Загружаем уже решённые пакеты из batch_cache для целевой даты выпуска
    cached_rows = DB.execute(
        "SELECT cache_key, result_json, model_used, log_line FROM batch_cache WHERE created_date=? AND section=? ORDER BY cache_key",
        (target_dt, sid)
    ).fetchall()

    scored = []
    low_rejected_uids = set()
    evaluated_uids = set()

    for ckey, rjson, mod_used, lline in cached_rows:
        obj = parse_json_obj(rjson, {})
        if isinstance(obj, dict) and "picked" in obj:
            for item in obj.get("picked", []):
                if int(item.get("score", 3)) >= 3:
                    scored.append(item)
                else:
                    low_rejected_uids.add(item["uid"])
            for u in obj.get("all_uids", []):
                evaluated_uids.add(u)
                if u not in {x["uid"] for x in obj.get("picked", [])}:
                    low_rejected_uids.add(u)
            # При финальной отправке дайджеста учитываем все пакеты из ночного кэша в общей статистике моделей!
            if not only_elite:
                if mod_used:
                    USED_MODELS.add(mod_used)
                    llm_router.init_model_stat(mod_used)
                    llm_router.MODEL_STATS[mod_used]["ok"] += 1
                    m_sec = re.search(r"за `([\d.]+) сек`", lline or "")
                    if m_sec:
                        llm_router.MODEL_STATS[mod_used]["total_sec"] += float(m_sec.group(1))
                if lline:
                    tagged_line = lline if "(из кэша" in lline else (lline + " *(из кэша охотника)*")
                    if tagged_line not in TASK_LOGS:
                        TASK_LOGS.append(tagged_line)

    # 2. Смотрим, остались ли в пуле непроверенные кандидаты в пределах дневной квоты max_cand
    rows = DB.execute("""
        SELECT uid, title, body, link, pub_ts FROM pool
        WHERE section = ? AND pub_ts >= ? AND uid NOT IN (SELECT uid FROM seen)
        ORDER BY pub_ts DESC LIMIT ?
    """, (sid, cutoff, max_cand)).fetchall()

    all_candidates = []
    for r in rows:
        nt = norm_title(r[1])
        if known_titles and nt and any(nt == kt or (len(kt) > 20 and (nt in kt or kt in nt)) for kt in known_titles):
            DB.execute("INSERT OR IGNORE INTO seen VALUES (?, ?)", (r[0], TODAY))
            continue
        all_candidates.append({"uid": r[0], "title": r[1], "body": r[2], "link": r[3],
                               "date": dt.date.fromtimestamp(r[4]).isoformat()})
    DB.commit()

    remaining_quota = max(0, max_cand - len(evaluated_uids))
    unevaluated = [c for c in all_candidates if c["uid"] not in evaluated_uids][:remaining_quota]

    total_chunks = len(cached_rows) + ((len(unevaluated) + chunk_size - 1) // chunk_size if unevaluated else 0)
    failures = 0

    if unevaluated:
        len_instr = (
            "подробное пояснение по-русски на 3–5 предложений: о чём именно работа, какая модель/метод используется и какой конкретно результат получен"
            if detailed else
            "чёткая и информативная суть по-русски на 2 предложения"
        )
        profile = f"{CFG.get('general_profile', '')}\n\n{sec.get('profile', '')}\n\n{extra_profile}".strip()
        sys_prompt = (
            f"Ты редактор рубрики «{sec['title']}» персонального дайджеста.\n"
            f"{profile}\n\n"
            f"Тебе дан список кандидатов с индексами [0], [1]... Выбери лучшие и строго подходящие под критерии "
            f"(целевое количество: от {sec.get('min_items', 4)} до {max_items} штук). "
            f"Оцени каждую подходящую публикацию от 1 до 5 (где 5 — идеально попадает в интересы читателя). "
            f"СТРОГОЕ ПРАВИЛО: Поля summary и why пиши ИСКЛЮЧИТЕЛЬНО НА РУССКОМ ЯЗЫКЕ (даже если источник на английском). "
            f"В поле summary описывай ТОЛЬКО содержание самой статьи-кандидата [n] из её текста (категорически запрещено приписывать кандидату содержание других статей!). "
            f"Если кандидат [n] не относится к теме рубрики — НЕ включай его в ответ. "
            f'Ответь СТРОГО валидным JSON-массивом без обёрток: [{{"n": 0, "score": 5, "summary": "{len_instr}", '
            f'"why": "почему выбрано / связь с темами или прочитанными статьями"}}]'
        )

        start_chunk_num = len(cached_rows) + 1
        for offset_idx, i in enumerate(range(0, len(unevaluated), chunk_size)):
            c_idx = start_chunk_num + offset_idx
            chunk = unevaluated[i:i + chunk_size]
            ckey = f"{target_dt}:{sid}:chunk_{c_idx:02d}"
            listing = "\n\n".join(f"[{j}] ({it['date']}) {it['title']}\n{it['body']}" for j, it in enumerate(chunk))
            t_name = f"Рубрика «{sid}» (пакет {c_idx}/{total_chunks}, {len(chunk)} шт.)"

            chunk_picked = []
            picked_indices = set()
            parse_failed = False
            raw_ans = ""

            for parse_try in range(2):
                try:
                    raw_ans = llm(sys_prompt, listing, tier=tier, task_name=t_name, only_elite=only_elite, allow_paid=not (only_elite and os.environ.get("HUNT_FREE_ELITE_ONLY", "1") == "1"))
                    data = parse_json_obj(raw_ans, [])
                except llm_router.EliteBusyError as e:
                    print(f"[Hunt отложено] {t_name}: {e}", file=sys.stderr)
                    failures += 1
                    parse_failed = True
                    break
                except Exception as e:
                    print(f"Ошибка ранжирования {sid}: {e}", file=sys.stderr)
                    failures += 1
                    parse_failed = True
                    break

                chunk_picked = []
                picked_indices = set()
                if isinstance(data, list):
                    for d in data:
                        if not isinstance(d, dict):
                            continue
                        try:
                            raw_idx = None
                            for k_n in ("n", "index", "id", "num", "idx"):
                                if k_n in d and d[k_n] is not None:
                                    raw_idx = d[k_n]
                                    break
                            idx = _parse_int_field(raw_idx, None)
                            if idx is None or idx < 0 or idx >= len(chunk) or idx in picked_indices:
                                continue
                            it = chunk[idx]
                            sc = _parse_int_field(d.get("score"), 3)
                            sc = max(1, min(5, sc if sc is not None else 3))
                            picked_indices.add(idx)
                            resolved_item = {
                                **it,
                                "score": sc,
                                "summary": str(d.get("summary") or d.get("summary_ru") or d.get("text") or "").strip(),
                                "why": str(d.get("why") or d.get("why_ru") or d.get("reason") or "").strip(),
                            }
                            chunk_picked.append(resolved_item)
                        except (KeyError, ValueError, TypeError, IndexError):
                            continue

                if chunk_picked or len((raw_ans or "").strip()) < 120:
                    parse_failed = False
                    break

                bad_mod = llm_router.LAST_USED_MODEL
                snippet = " ".join((raw_ans or "")[:320].split())
                warn_msg = f"- `[Parse WARNING]` ⚠️ **{t_name}**: `{bad_mod}` вернула `{len(raw_ans)} симв.`, но 0 валидных JSON-элементов (`{snippet[:180]}...`)"
                print(warn_msg, file=sys.stderr, flush=True)
                TASK_LOGS.append(warn_msg)
                parse_failed = True
                if parse_try == 0 and bad_mod:
                    llm_router.EXHAUSTED_MODELS.add(bad_mod)
                    continue
                break

            if parse_failed:
                failures += 1
                if only_elite:
                    break
                continue

            for resolved_item in chunk_picked:
                if int(resolved_item.get("score", 3)) >= 3:
                    scored.append(resolved_item)
                else:
                    low_rejected_uids.add(resolved_item["uid"])
            for j, it in enumerate(chunk):
                if j not in picked_indices:
                    low_rejected_uids.add(it["uid"])

            if not os.environ.get("DRY_RUN"):
                cache_payload = {
                    "picked": chunk_picked,
                    "all_uids": [it["uid"] for it in chunk],
                }
                last_log = TASK_LOGS[-1] if TASK_LOGS else ""
                last_mod = llm_router.LAST_USED_MODEL
                DB.execute("INSERT OR REPLACE INTO batch_cache VALUES (?, ?, ?, ?, ?, ?)",
                           (ckey, sid, json.dumps(cache_payload, ensure_ascii=False), last_mod, last_log, target_dt))
                DB.commit()

    # Для науки и аналитики (arxiv, habr, nplus1) сначала старые внутри одного балла; для новостей — сначала свежие
    if detailed or tier == "math":
        scored.sort(key=lambda x: (-x["score"], x["date"]))
    else:
        scored.sort(key=lambda x: (x["score"], x["date"]), reverse=True)

    # Убираем возможные дубли по uid, сохраняя порядок
    uniq_scored = []
    seen_uids_in_scored = set()
    for it in scored:
        if it["uid"] not in seen_uids_in_scored:
            seen_uids_in_scored.add(it["uid"])
            uniq_scored.append(it)
    scored = uniq_scored
    removed_uids = set()
    if not only_elite:
        selected = []
        remaining_after = []
        for it in scored:
            if len(selected) < max_items:
                if "habr.com/" in (it.get("link") or "").lower():
                    alive, reason = _check_habr_article_alive(it["link"])
                    if not alive:
                        removed_uids.add(it["uid"])
                        if not os.environ.get("DRY_RUN"):
                            _purge_removed_article(it["uid"], sid)
                        log_msg = f"- `[Проверка Хабра]` 🗑️ Снята с публикации ({reason}): «{it['title'][:70]}» — удалена из `pool`/`seen`/`batch_cache`"
                        print(log_msg, flush=True)
                        TASK_LOGS.append(log_msg)
                        continue
                selected.append(it)
            else:
                remaining_after.append(it)
    else:
        selected = scored[:max_items]
        remaining_after = scored[max_items:]

    seen_now = ({it["uid"] for it in selected} | low_rejected_uids) - removed_uids
    if sec.get("mark_all_seen", False):
        seen_now |= ({it["uid"] for it in all_candidates} | evaluated_uids) - removed_uids

    if not os.environ.get("DRY_RUN") and not only_elite:
        DB.executemany("INSERT OR IGNORE INTO seen VALUES (?, ?)", [(u, TODAY) for u in seen_now])
        # Сохраняем отличные статьи (score >= 4), не поместившиеся в сегодняшний лимит max_items, в резерв на завтра!
        if not sec.get("mark_all_seen", False):
            overflow = [it for it in remaining_after if int(it.get("score", 0)) >= 4 and it["uid"] not in seen_now and it["uid"] not in removed_uids]
            if overflow:
                next_dt = next_slot_date(sec.get("slot", "morning"), after_today=True)
                res_key = f"{next_dt}:{sid}:chunk_00_reserve"
                res_payload = {"picked": overflow, "all_uids": [it["uid"] for it in overflow]}
                res_log = f"- `[Резерв]` **Рубрика «{sid}»** → перенесено `{len(overflow)} шт.` (4/5 и 5/5) из предыдущего отбора"
                DB.execute("INSERT OR REPLACE INTO batch_cache VALUES (?, ?, ?, ?, ?, ?)",
                           (res_key, sid, json.dumps(res_payload, ensure_ascii=False), "Резерв флагмана", res_log, next_dt))
        DB.commit()

    return selected, failures


def server_status():
    parts = []
    bat = pathlib.Path("/sys/class/power_supply/BAT0")
    try:
        parts.append(f"батарея {(bat / 'capacity').read_text().strip()}% ({(bat / 'status').read_text().strip()})")
    except OSError:
        pass
    temps = []
    for z in pathlib.Path("/sys/class/thermal").glob("thermal_zone*/temp"):
        try:
            temps.append(int(z.read_text()) / 1000)
        except (OSError, ValueError):
            pass
    if temps:
        parts.append(f"темп. до {max(temps):.0f} °C")
    parts.append(f"диск своб. {shutil.disk_usage('/').free / 1e9:.0f} ГБ")
    try:
        parts.append(f"аптайм {float(pathlib.Path('/proc/uptime').read_text().split()[0]) / 86400:.1f} сут")
    except (OSError, ValueError):
        pass
    return "Сервер B: " + ", ".join(parts)

def build_telemetry_message(slot_title, total_picked):
    """Формирует второе отдельное сообщение с подробным отчётом о работе моделей и источников."""
    lines = [f"## 📊 Лог работы ИИ-моделей и источников — {slot_title} ({TODAY})", ""]

    lines.append("### 1. Пошаговое выполнение задач моделями")
    if TASK_LOGS:
        lines.extend(TASK_LOGS)
    else:
        lines.append("- Запросов к языковым моделям в этом запуске не потребовалось.")
    lines.append("")

    lines.append("### 2. Сводная статистика по моделям")
    if MODEL_STATS:
        for label, st in sorted(MODEL_STATS.items(), key=lambda x: (-x[1]["ok"], x[0])):
            ok = st["ok"]
            lim = st["limit_err"]
            oth = st["other_err"]
            avg_t = (st["total_sec"] / ok) if ok > 0 else 0.0
            if ok == 0 and lim == 0 and oth == 0:
                continue
            lines.append(
                f"- **`{label}`**: выполнено задач: **{ok}** | отказов по лимиту (429): **{lim}** | "
                f"прочих сбоев: **{oth}**" + (f" | среднее время ответа: `{avg_t:.1f} сек`" if ok > 0 else "")
            )
    else:
        lines.append("- Нет данных.")
    lines.append("")

    n_ok = len(HEALTH["ok"])
    n_fb = len(HEALTH["fallback"])
    n_fail = len(HEALTH["failed"])
    total = n_ok + n_fb + n_fail
    lines.append("### 3. Доступность источников")
    if n_fail == 0 and n_fb == 0:
        lines.append(f"- ✅ **Все проверенные источники доступны с первой попытки ({n_ok}/{total}).**")
    else:
        lines.append(f"- ✅ **Напрямую с основного адреса:** {n_ok} из {total}")
        if n_fb > 0:
            lines.append(f"- 🔄 **Сработал резерв (fallback) [{n_fb}]:** " + "; ".join(HEALTH["fallback"]))
        if n_fail > 0:
            lines.append(f"- ❌ **Не удалось получить доступ [{n_fail}]:** " + "; ".join(HEALTH["failed"]))
    lines.append("")
    lines.append("---")
    lines.append(f"*Отобрано материалов в выпуск: {total_picked} | {server_status()}*")
    return "\n".join(lines) + "\n"

def matrix_send(md, to_logs=False):
    hs = os.environ["MATRIX_HS"].rstrip("/")
    token = os.environ["MATRIX_TOKEN"]
    room_env = os.environ.get("MATRIX_LOGS_ROOM") if to_logs else None
    room = (room_env or os.environ["MATRIX_ROOM"]).strip("'\"")
    chunks, cur = [], ""
    for line in md.split("\n"):
        if len(cur) + len(line) > 18000:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    if cur.strip():
        chunks.append(cur)
    with httpx.Client(timeout=30, trust_env=False) as client:
        for c in chunks:
            url = (f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}"
                   f"/send/m.room.message/{time.time_ns()}")
            body = {"msgtype": "m.text", "body": c, "format": "org.matrix.custom.html",
                    "formatted_body": markdown.markdown(c)}
            client.put(url, json=body, headers={"Authorization": f"Bearer {token}"}).raise_for_status()
            time.sleep(1)



def inspect_queue_state():
    """Возвращает подробную структуру текущей очереди задач по ВСЕМ рубрикам (наука, новости, культура)."""
    import papers_web
    with papers_web.get_db() as con:
        pdfs = [dict(r) for r in con.execute(
            "SELECT id, title FROM papers_queue WHERE deep_dive_ru LIKE '⏳%' AND status != 'rejected'"
        ).fetchall()]
        unenriched = [dict(r) for r in con.execute(
            "SELECT id, title, status FROM papers_queue WHERE (COALESCE(enriched, 0) = 0 OR topic_tags IS NULL OR topic_tags = '' OR summary_ru IS NULL OR length(summary_ru) < 200) AND status != 'rejected'"
        ).fetchall()]

    paused_slots = {sk for sk in ("morning", "midday", "evening") if _dc_mod and _dc_mod.is_slot_paused(sk)}
    h_cfg = (_dc_mod.load_digest_schedule().get("hunter") or {}) if _dc_mod else {}
    os.environ["HUNT_FREE_ELITE_ONLY"] = "1" if bool(h_cfg.get("free_elite_only", True)) else "0"
    pdf_fb_hr = int(h_cfg.get("pdf_fallback_hour", 6))
    if "midday" in paused_slots:
        unenriched = []

    sections_state = []
    for sec in CFG["sections"]:
        sid = sec["id"]
        if sec.get("slot", "morning") in paused_slots:
            continue
        cutoff = NOW_TS - int(sec.get("window_days", 7)) * 86400
        max_cand = int(sec.get("max_candidates", 55))
        detailed = sec.get("detailed_summary", False)
        chunk_size = 10 if detailed else 20

        slot = sec.get("slot", "morning")
        target_dt = next_slot_date(slot, after_today=False)
        slot_done_today = (target_dt != TODAY)
        if sid == "world_news" and slot_done_today and dt.datetime.now().hour < 21:
            sections_state.append({
                "id": sid, "slot": slot, "title": sec["title"],
                "candidates": 0, "total_chunks": 0, "done_chunks": 0, "rem_chunks": 0, "models": [],
            })
            continue
        done_rows = DB.execute(
            "SELECT cache_key, result_json, model_used FROM batch_cache WHERE created_date=? AND section=? ORDER BY cache_key",
            (target_dt, sid)
        ).fetchall()
        eval_uids = set()
        for _, rjson, _ in done_rows:
            obj = parse_json_obj(rjson, {})
            if isinstance(obj, dict):
                eval_uids.update(obj.get("all_uids", []))

        rows = DB.execute("""
            SELECT uid FROM pool
            WHERE section = ? AND pub_ts >= ? AND uid NOT IN (SELECT uid FROM seen)
            ORDER BY pub_ts DESC LIMIT ?
        """, (sid, cutoff, max_cand)).fetchall()
        rem_quota = max(0, max_cand - len(eval_uids))
        uneval_cnt = len([r for r in rows if r[0] not in eval_uids][:rem_quota])
        rem_chunks = (uneval_cnt + chunk_size - 1) // chunk_size if uneval_cnt else 0
        total_chunks = len(done_rows) + rem_chunks

        sections_state.append({
            "id": sid,
            "slot": sec.get("slot", "morning"),
            "title": sec["title"],
            "candidates": len(eval_uids) + uneval_cnt,
            "total_chunks": total_chunks,
            "done_chunks": len(done_rows),
            "rem_chunks": rem_chunks,
            "models": [r[2] for r in done_rows if r[2]],
        })

    return {"pdfs": pdfs, "unenriched": unenriched, "sections": sections_state}

def format_queue_report(st, header="📋 Состояние очереди задач на Сервере B"):
    lines = [f"## {header} ({dt.datetime.now().strftime('%Y-%m-%d %H:%M')})", ""]
    liked_cnt = DB.execute("SELECT count(*) FROM liked_news_pool").fetchone()[0]
    try:
        cult_rated = DB.execute("SELECT count(*) FROM culture_queue WHERE (status='done' AND user_rating > 0) OR status IN ('waiting','queued')").fetchone()[0]
    except Exception:
        cult_rated = 0
    lines.append(f"- 📌 **Ориентиров вкуса:** в `Obsidian -> liked_news`: `{liked_cnt} шт.` | оценок и ожиданий на `culture.example.com`: `{cult_rated} шт.`")
    lines.append("")
    lines.append(f"### 1. Глубокие разборы полного PDF в очереди: **{len(st['pdfs'])} шт.**")
    if st["pdfs"]:
        for p in st["pdfs"]:
            lines.append(f"- ⏳ `{p['id']}` — {p['title']}")
    else:
        lines.append("- ✅ Нет ожидающих разборов PDF.")
    lines.append("")

    lines.append(f"### 2. Карточки статей на сайте, ждущие саммари/тегов: **{len(st['unenriched'])} шт.**")
    if st["unenriched"]:
        for p in st["unenriched"][:10]:
            lines.append(f"- ⏳ [{p['status']}] {p['title']}")
    else:
        lines.append("- ✅ Все карточки статей на сайте полностью обогащены.")
    lines.append("")

    lines.append("### 3. Пакеты рубрик дайджеста на сегодня (Утро / День / Вечер):")
    for s in st["sections"]:
        rem = s["rem_chunks"]
        status_ico = "✅ Готово" if (rem == 0 and s["total_chunks"] > 0) else (f"⏳ В очереди пакетов: {rem}" if rem > 0 else "⚪ Нет новых кандидатов")
        mods = f" (выполнили: {', '.join(sorted(set(s['models'])))})" if s["models"] else ""
        lines.append(f"- **[{s['slot']}] {s['id']}** (кандидатов: {s['candidates']}): решено **{s['done_chunks']} из {s['total_chunks']}** пакетов — {status_ico}{mods}")
    lines.append("")
    return "\n".join(lines)

def run_night_cards_slot():
    import papers_web, culture_web
    paused_slots = {sk for sk in ("morning", "midday", "evening") if _dc_mod and _dc_mod.is_slot_paused(sk)}
    print(f"[Night Cards Slot {dt.datetime.now().strftime('%H:%M')}] Запуск обновления карточек и Радара «Жду выхода»...", flush=True)
    llm_router.reset_telemetry()
    checked_w = 0
    verified_w = 0
    unenr_c = []
    if "evening" not in paused_slots:
        checked_w = culture_web.run_waiting_projects_radar(max_items=50)
        verified_w = culture_web.verify_waiting_radar_candidates(max_items=15, only_elite=False)
        with culture_web.get_db() as con:
            unenr_c = [dict(r) for r in con.execute("SELECT * FROM culture_queue WHERE (enriched = 0 OR COALESCE(clarify_requested, 0) = 1) AND status != 'rejected' ORDER BY COALESCE(clarify_requested, 0) DESC, updated_at DESC LIMIT 15").fetchall()]
        for r in unenr_c:
            if r.get("clarify_requested"):
                culture_web.clarify_culture_item(r["id"])
            else:
                culture_web.enrich_culture_item(r)
    unenr_p = []
    if "midday" not in paused_slots:
        with papers_web.get_db() as con:
            unenr_p = [dict(r) for r in con.execute("SELECT * FROM papers_queue WHERE COALESCE(enriched, 0) = 0 AND status != 'rejected' ORDER BY updated_at DESC LIMIT 10").fetchall()]
        for r in unenr_p:
            papers_web.enrich_single_paper(r)
    rep_lines = [
        f"## 🎬 Обновление карточек и Радара «Жду выхода» ({dt.datetime.now().strftime('%H:%M')})",
        f"- Скрининг «Жду выхода» (Lite): **{checked_w} шт.** | Уточнено сильной моделью: **{verified_w} шт.**",
        f"- Дообогащено новых карточек кино/музыки: **{len(unenr_c)} шт.** | научных статей: **{len(unenr_p)} шт.**",
        "",
        "### Лог обращений к моделям:",
        *(llm_router.TASK_LOGS if llm_router.TASK_LOGS else ["- Все карточки уже были актуальны."]),
    ]
    rep_md = "\n".join(rep_lines)
    print(rep_md, flush=True)
    if not os.environ.get("DRY_RUN"):
        matrix_send(rep_md, to_logs=True)


def run_hourly_hunt():
    now_t = dt.datetime.now()
    now_hour = now_t.hour
    import papers_web, culture_web

    paused_slots = {sk for sk in ("morning", "midday", "evening") if _dc_mod and _dc_mod.is_slot_paused(sk)}
    h_cfg = (_dc_mod.load_digest_schedule().get("hunter") or {}) if _dc_mod else {}
    os.environ["HUNT_FREE_ELITE_ONLY"] = "1" if bool(h_cfg.get("free_elite_only", True)) else "0"
    pdf_fb_hr = int(h_cfg.get("pdf_fallback_hour", 6))

    sync_liked_news()
    my_papers_text, extra_arxiv_queries, known_titles = get_my_papers_context()

    # 1. Скачиваем источники в pool перед началом разбора пакетов для целевого выпуска (TODAY или TOMORROW)
    fetched_notes = []
    for sec in CFG["sections"]:
        sid = sec["id"]
        slot = sec.get("slot", "morning")
        if slot in paused_slots:
            continue
        target_dt = next_slot_date(slot, after_today=False)
        slot_done_today = (target_dt != TODAY)
        # Горячие новости world_news на завтра начинаем собирать и решать только после 21:00 вечера
        if sid == "world_news" and slot_done_today and now_hour < 21:
            continue
        done_for_target = DB.execute("SELECT count(*) FROM batch_cache WHERE created_date=? AND section=? AND cache_key NOT LIKE '%:chunk_00_reserve'", (target_dt, sid)).fetchone()[0]
        last_fetch = DB.execute("SELECT max(fetched_ts) FROM pool WHERE section=?", (sid,)).fetchone()[0] or 0
        if done_for_target == 0 and (NOW_TS - int(last_fetch)) > 4 * 3600:
            before_cnt = DB.execute("SELECT count(*) FROM pool WHERE section=?", (sid,)).fetchone()[0]
            if sec["type"] == "rss":
                fetch_rss_section(sec)
            elif sec["type"] == "arxiv_api":
                fetch_arxiv_section(sec, extra_arxiv_queries, known_titles)
            after_cnt = DB.execute("SELECT count(*) FROM pool WHERE section=?", (sid,)).fetchone()[0]
            diff = after_cnt - before_cnt
            fetched_notes.append(f"`{sid}` (+{diff} новых, всего в базе {after_cnt})")

    before_st = inspect_queue_state()
    total_pending_before = (
        len(before_st["pdfs"])
        + len(before_st["unenriched"])
        + sum(s["rem_chunks"] for s in before_st["sections"])
    )
    if total_pending_before == 0:
        msg = f"## 💤 Почасовой охотник ({dt.datetime.now().strftime('%H:%M')}): вся очередь на сегодня уже решена (0 задач в ожидании)."
        if fetched_notes:
            msg += "\n- 📥 Обновлён пул источников: " + ", ".join(fetched_notes)
        print(msg, flush=True)
        return

    print(f"[Hourly Hunt] В очереди задач: {total_pending_before}. Проверяю доступность флагманов...", flush=True)
    llm_router.reset_telemetry()

    # ЭТАП 1: Глубокие разборы PDF
    for row in before_st["pdfs"]:
        pid = row["id"]
        print(f"[Hourly Hunt -> PDF] Разбираю статью: {row['title']}...", flush=True)
        try:
            dd_text = papers_web.execute_deep_dive_sync(pid, allow_fallback=(now_hour == pdf_fb_hr))
            if dd_text and not dd_text.startswith("⏳"):
                matrix_send(f"🔬 **Готов глубокий разбор PDF на [articles.example.com](https://articles.example.com):**\n«{row['title']}»", to_logs=False)
            else:
                break
        except Exception as e:
            print(f"[Hunt PDF warning] {e}", file=sys.stderr)
            break

    # ЭТАП 2: Карточки статей на сайте
    if before_st["unenriched"]:
        llm_router.EXHAUSTED_MODELS.clear()
        llm_router.EXHAUSTED_MODEL_IDS.clear()
        with papers_web.get_db() as con:
            full_rows = [dict(r) for r in con.execute(
                "SELECT * FROM papers_queue WHERE (COALESCE(enriched, 0) = 0 OR topic_tags IS NULL OR topic_tags = '' OR summary_ru IS NULL OR length(summary_ru) < 200) AND status != 'rejected' ORDER BY CASE status WHEN 'queued' THEN 1 WHEN 'suggested' THEN 2 ELSE 3 END"
            ).fetchall()]
        for r in full_rows:
            papers_web.enrich_single_paper(r)
            with papers_web.get_db() as con:
                chk = con.execute("SELECT enriched FROM papers_queue WHERE id=?", (r["id"],)).fetchone()
            if not chk or not chk[0]:
                break

    # ЭТАП 3 (СТУПЕНЬ 1): СТРОГО НАУКА (сначала arxiv, затем habr и nplus1)
    os.environ["HUNT_ONLY_ELITE"] = "1"
    SCIENCE_ORDER = {"arxiv": 0, "habr": 1, "nplus1": 2}
    pending_sec_ids = {s["id"] for s in before_st["sections"] if s["rem_chunks"] > 0}

    science_secs = sorted(
        [s for s in CFG["sections"] if s["id"] in SCIENCE_ORDER and s["id"] in pending_sec_ids],
        key=lambda s: SCIENCE_ORDER[s["id"]]
    )
    for sec in science_secs:
        llm_router.EXHAUSTED_MODELS.clear()
        llm_router.EXHAUSTED_MODEL_IDS.clear()
        extra = my_papers_text if sec["id"] == "arxiv" else get_liked_news_context(sec["id"])
        kt = known_titles if sec["id"] == "arxiv" else None
        rank_section(sec, extra, kt)

    # ЖЁСТКИЙ БАРЬЕР: проверяем, полностью ли закрыта очередь по науке (PDF + карточки + arxiv/habr/nplus1)
    mid_st = inspect_queue_state()
    science_remaining = (
        len(mid_st["pdfs"])
        + len(mid_st["unenriched"])
        + sum(s["rem_chunks"] for s in mid_st["sections"] if s["id"] in SCIENCE_ORDER)
    )

    if science_remaining > 0:
        msg_barrier = f"- `[Приоритет науки]` 🛑 В научной очереди осталось `{science_remaining}` задач — новости, культура и радар «Жду выхода» отложены до полного завершения всех научных статей."
        print(msg_barrier, flush=True)
        llm_router.TASK_LOGS.append(msg_barrier)
    else:
        # ЭТАП 4 (СТУПЕНЬ 2): Наука закрыта на 100% — используем все флагманы для новостей, культуры и радара «Жду выхода»!
        other_secs = sorted(
            [s for s in CFG["sections"] if s["id"] not in SCIENCE_ORDER and s["id"] in pending_sec_ids],
            key=lambda s: next_slot_date(s.get("slot", "morning"), after_today=False)
        )
        for sec in other_secs:
            if sec["id"] == "world_news" and (OUT_DIR / f"{TODAY}_morning.md").exists() and now_hour < 21:
                continue
            llm_router.EXHAUSTED_MODELS.clear()
            llm_router.EXHAUSTED_MODEL_IDS.clear()
            extra = get_liked_news_context(sec["id"])
            rank_section(sec, extra, None)

        # Когда и научные, и основные рубрики решены — проверяем на флагманах ожидаемые фильмы/альбомы («Жду выхода»)
        post_other_st = inspect_queue_state()
        other_rem = sum(
            s["rem_chunks"] for s in post_other_st["sections"]
            if s["id"] not in SCIENCE_ORDER and not (s["id"] == "world_news" and (OUT_DIR / f"{TODAY}_morning.md").exists() and now_hour < 21)
        )
        if other_rem == 0 and "evening" not in paused_slots:
            try:
                import culture_web
                llm_router.EXHAUSTED_MODELS.clear()
                llm_router.EXHAUSTED_MODEL_IDS.clear()
                culture_web.run_waiting_projects_radar(max_items=50)
                llm_router.EXHAUSTED_MODELS.clear()
                llm_router.EXHAUSTED_MODEL_IDS.clear()
                culture_web.verify_waiting_radar_candidates(max_items=10, only_elite=True)
            except Exception as e:
                print(f"[Hunt waiting radar warning] {e}", file=sys.stderr)

    after_st = inspect_queue_state()
    completed_logs = [l for l in llm_router.TASK_LOGS if "⏳ Отложено" not in l and "❌ НЕ ВЫПОЛНЕНО" not in l]
    models_used_str = ", ".join(f"`{m}`" for m in sorted(llm_router.USED_MODELS)) or "ни одна элитная модель не ответила (все 503/429)"
    header_title = "🎯 Охотник за флагманами: отчёт о работе" if completed_logs else "⏳ Почасовой охотник: элитные модели пока в 503/429"

    report_lines = [
        f"## {header_title} ({dt.datetime.now().strftime('%H:%M')})",
        f"**Ответили модели в этом часе:** {models_used_str}",
    ]
    if fetched_notes:
        report_lines.append("- **📥 Сбор новых публикаций в пул:** " + ", ".join(fetched_notes))
    report_lines.extend([
        "",
        f"### 1. Действия и обращения к моделям именно в этот час (выполнено: {len(completed_logs)} / попыток: {len(llm_router.TASK_LOGS)}):",
        *(llm_router.TASK_LOGS if llm_router.TASK_LOGS else ["- Запросов не отправлялось."]),
        "",
        format_queue_report(after_st, header="2. Итоговое состояние всей очереди после прогона"),
    ])
    rep_md = "\n".join(report_lines)
    print("\n" + rep_md, flush=True)
    if not os.environ.get("DRY_RUN"):
        matrix_send(rep_md, to_logs=True)


def extract_culture_works_from_digest(sec_id, picked):
    """Отделяет общие новости индустрии от конкретных фильмов/сериалов/альбомов для предложки culture.example.com."""
    mtype = "movie" if sec_id == "cinema" else "music"
    if not picked:
        return []
    listing = "\n\n".join(
        f"[{i}] Заголовок: {re.sub(r'^\[[^\]]+\]\s*', '', it['title']).strip()}\n"
        f"Суть: {it.get('summary', '')}\nПочему: {it.get('why', '')}"
        for i, it in enumerate(picked)
    )
    kind_desc = "конкретный фильм или сериал" if mtype == "movie" else "конкретный музыкальный альбом, EP или заметный релиз"
    sys_p = (
        f"Ты редактор личного трекера culture.example.com. Перед тобой посты вечернего дайджеста ({sec_id}).\n"
        f"Твоя задача — выделить ТОЛЬКО те позиции, где речь идёт про ОДИН {kind_desc}, который имеет смысл добавить в список к просмотру/прослушиванию.\n"
        "СТРОГО ПРОПУСКАЙ (не включай в ответ):\n"
        "- общие новости индустрии, кассовые сборы, рейтинги, скандалы, суды, забастовки, закрытия/продажи студий и стримингов;\n"
        "- интервью, высказывания, некрологи, фестивали в целом, общие подборки/топы («10 лучших фильмов…»), слухи о кастинге без названия проекта;\n"
        "- просто новости «актёр Х снялся / режиссёр Y высказался» без конкретного релиза/рецензии.\n"
        "ВКЛЮЧАЙ только рецензии, обзоры, разборы, свежие релизы или конкретные анонсы/трейлеры ОДНОГО фильма, сериала или альбома.\n"
        "Правила полей:\n"
        "- idx: номер исходного поста [0], [1]...\n"
        "- title: ТОЛЬКО чистое название произведения (без слов «Рецензия:», «Обзор альбома», «Вышел трейлер», без имени канала!).\n"
        "- orig_title: оригинальное название (если иностранное, иначе пусто).\n"
        "- creator: имя режиссёра (для кино) или исполнителя/группы (для музыки), без регалий.\n"
        "- year: 4 цифры года выхода, если известно, иначе пусто.\n"
        "- summary_ru: 2–3 предложения именно о самом произведении (сюжет/звучание/особенности, не «в статье пишут»).\n"
        'Ответь СТРОГО валидным JSON-массивом (может быть пустым []): '
        '[{"idx": 0, "title": "...", "orig_title": "...", "creator": "...", "year": "", "summary_ru": "..."}]'
    )
    try:
        raw = llm(sys_p, listing, tier="general", task_name=f"Фильтр релизов для culture ({sec_id})")
        items = parse_json_obj(raw, [])
    except Exception as e:
        print(f"[Culture digest extract warning] {sec_id}: {e}", file=sys.stderr)
        return []
    if not isinstance(items, list):
        return []
    out = []
    seen_local = set()
    for it in items:
        if not isinstance(it, dict):
            continue
        title = str(it.get("title") or "").strip().strip("«»\"'")
        orig = str(it.get("orig_title") or "").strip().strip("«»\"'")
        nt = norm_title(title)
        if len(nt) < 2 or nt in seen_local:
            continue
        idx = _parse_int_field(it.get("idx"), None)
        src = picked[idx] if (idx is not None and 0 <= idx < len(picked)) else {}
        seen_local.add(nt)
        out.append({
            "media_type": mtype,
            "title": title,
            "orig_title": orig,
            "creator": str(it.get("creator") or "").strip(),
            "year": str(it.get("year") or "").strip(),
            "summary_ru": str(it.get("summary_ru") or src.get("summary") or "").strip(),
            "ext_link": str(src.get("link") or "").strip(),
        })
    return out


SLOT_TITLES = {
    "morning": "🌅 Утренний выпуск (Новости, Хабр, Техника, N+1, ИИ-радар)",
    "midday": "☀️ Дневной математический выпуск (arXiv, Авторы и Цитаты)",
    "evening": "🌆 Вечерний культурный выпуск (Кино и Музыка)",
    "all": "🗞 Полный сводный выпуск",
}

def main():
    slot = (sys.argv[1].lower() if len(sys.argv) > 1 else os.environ.get("DIGEST_SLOT", "morning")).strip()
    if slot != "queue" and not os.environ.get("FORCE_SEND") and not os.environ.get("DRY_RUN"):
        try:
            import digest_control as _dc_chk
            if slot in {"morning", "midday", "evening"} and _dc_chk.is_slot_paused(slot):
                print(f"⏸ Выпуск [{slot}] на паузе (отпуск) — сбор и отправка пропущены.")
                return
            if slot in {"hunt", "all"} and _dc_chk.is_digest_paused():
                print(f"⏸ Все выпуски дайджеста на паузе (отпуск) — запуск [{slot}] пропущен.")
                return
        except Exception:
            pass
    if slot == "queue":
        print(format_queue_report(inspect_queue_state()))
        return
    if slot == "night-cards":
        run_night_cards_slot()
        return
    if slot == "hunt":
        run_hourly_hunt()
        return
    if slot == "radar-test":
        os.environ["DRY_RUN"] = "1"
        print("\n".join(run_ai_models_radar()))
        return
    if slot not in SLOT_TITLES:
        sys.exit(f"Использование: digest.py [morning|midday|evening|all] (передано: {slot})")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out_file = OUT_DIR / f"{TODAY}_{slot}.md"
    if out_file.exists() and not os.environ.get("DRY_RUN") and not os.environ.get("FORCE_SEND"):
        print(f"Выпуск [{slot}] за {TODAY} уже был отправлен ранее ({out_file.name} существует). Пропуск повторного запуска.")
        return
    active_sections = [s for s in CFG["sections"] if slot == "all" or s.get("slot", "morning") == slot]
    sync_liked_news()
    my_papers_text, extra_arxiv_queries, known_titles = get_my_papers_context()

    print(f"Запуск дайджеста [{slot}]: проверка готового кэша и сбор недостающих публикаций...")
    for sec in active_sections:
        cached_cnt = DB.execute("SELECT count(*) FROM batch_cache WHERE created_date=? AND section=? AND cache_key NOT LIKE '%:chunk_00_reserve'", (TODAY, sec["id"])).fetchone()[0]
        if cached_cnt > 0:
            print(f"Рубрика [{sec['id']}]: берём готовые разобранные пакеты из ночного кэша ({cached_cnt} пак.) без повторного опроса RSS!")
            HEALTH["ok"].append(f"{sec['id']} (из кэша охотника)")
            continue
        if sec["type"] == "rss":
            fetch_rss_section(sec)
        elif sec["type"] == "arxiv_api":
            fetch_arxiv_section(sec, extra_arxiv_queries, known_titles)

    lines = [f"# {SLOT_TITLES[slot]} — {TODAY}", ""]
    if slot in {"morning", "all"}:
        try:
            import gcal_sync
            lines.extend(gcal_sync.build_deadlines_digest_section())
        except Exception as e:
            print(f"[Deadlines digest warning] {e}", file=sys.stderr)
    total_picked = 0
    total_failures = 0

    for sec in active_sections:
        extra = my_papers_text if sec["id"] == "arxiv" else get_liked_news_context(sec["id"])
        kt = known_titles if sec["id"] == "arxiv" else None
        picked, fails = rank_section(sec, extra, kt)
        total_failures += fails

        if sec["id"] in {"cinema", "music"} and picked and not os.environ.get("DRY_RUN"):
            mtype = "movie" if sec["id"] == "cinema" else "music"
            DB.execute("""CREATE TABLE IF NOT EXISTS culture_queue (
                id TEXT PRIMARY KEY, media_type TEXT, title TEXT, orig_title TEXT, creator TEXT,
                year TEXT, genre TEXT, imdb_id TEXT, imdb_rating TEXT, kp_id TEXT, kp_rating TEXT,
                ext_link TEXT, spotify_url TEXT DEFAULT '', digital_release TEXT DEFAULT '',
                summary_ru TEXT, status TEXT, release_status TEXT, source_badge TEXT,
                user_rating INTEGER DEFAULT 0, user_note TEXT DEFAULT '', enriched INTEGER DEFAULT 0,
                created_at TEXT, updated_at TEXT
            )""")
            existing_norms = set()
            for r_ex in DB.execute("SELECT title, orig_title FROM culture_queue WHERE media_type=?", (mtype,)).fetchall():
                for v_ex in (r_ex[0], r_ex[1]):
                    nv = norm_title(v_ex)
                    if len(nv) >= 3:
                        existing_norms.add(nv)
            try:
                for r_tb in DB.execute("SELECT norm_title FROM culture_rejected_tombstones WHERE media_type=?", (mtype,)).fetchall():
                    if r_tb[0]:
                        existing_norms.add(r_tb[0])
            except sqlite3.OperationalError:
                pass
            works = extract_culture_works_from_digest(sec["id"], picked)
            for w in works:
                nt_w = norm_title(w["title"])
                no_w = norm_title(w["orig_title"])
                if nt_w in existing_norms or (no_w and no_w in existing_norms):
                    continue
                cid = f"ev:{(no_w or nt_w)[:32]}"
                DB.execute("""INSERT OR IGNORE INTO culture_queue
                    (id, media_type, title, orig_title, creator, year, genre, imdb_id, imdb_rating, kp_id, kp_rating,
                     ext_link, spotify_url, digital_release, summary_ru, status, release_status, source_badge,
                     user_rating, user_note, enriched, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, '', '', '', '', '', ?, '', '', ?, 'suggested', '', 'Из вечернего дайджеста', 0, '', 0, ?, ?)""",
                    (cid, mtype, w["title"], w["orig_title"], w["creator"], w["year"], w["ext_link"], w["summary_ru"], TODAY, TODAY))
                existing_norms.add(nt_w)
                if no_w:
                    existing_norms.add(no_w)
            DB.commit()

        if sec["id"] == "arxiv" and picked:
            for it in picked:
                raw_body = it["body"] or ""
                m_ab = re.match(r"Authors:\s*(.*?)\.\s*Abstract:\s*(.*)", raw_body, re.S)
                p_authors = m_ab.group(1).strip() if m_ab else ""
                p_abstract = m_ab.group(2).strip() if m_ab else raw_body
                DB.execute("""INSERT OR IGNORE INTO papers_queue
                    (id, title, authors, pub_date, link, pdf_url, abstract, summary_ru, why_ru, deep_dive_ru,
                     status, source_tag, badge_text, queries_json, score, priority, topic_tags, enriched, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', 'suggested', 'topic', 'По теме «Прочитано»', '[]', ?, 2, 'game theory, comsoc', 1, ?, ?)""",
                    (it["uid"], it["title"], p_authors, it["date"], it["link"],
                     it["link"].replace("/abs/", "/pdf/") + ".pdf" if "/abs/" in it["link"] else "",
                     p_abstract, it["summary"], it["why"], it["score"], TODAY, TODAY))
            DB.commit()
            try:
                import papers_web
                added_radar = papers_web.scan_authors_and_citations()
                if added_radar:
                    print(f"Радар авторов и цитат добавил новых работ: {added_radar}")
            except Exception as e:
                print(f"Radar scan warning: {e}", file=sys.stderr)

        lines.append(f"## {sec['title']}")
        lines.append("")
        if not picked:
            lines.append("_Новых подходящих материалов в этой рубрике сегодня не нашлось._")
            lines.append("")
            continue
        for it in picked:
            total_picked += 1
            lines.append(
                f"- **[{it['title']}]({it['link']})** `[{it['date']}]` ({it['score']}/5)  \n"
                f"  {it['summary']}  \n"
                f"  *Почему в подборке:* {it['why']}"
            )
        lines.append("")

    if slot in {"morning", "all"}:
        lines.extend(run_ai_models_radar())

    if slot in {"evening", "all"}:
        try:
            import culture_web
            lines.extend(culture_web.build_waiting_radar_digest_section())
        except Exception as e:
            print(f"[Waiting radar digest warning] {e}", file=sys.stderr)

    if slot == "midday":
        lines.append("🔗 *Управление очередью статей, глубокий разбор PDF и BibTeX:* **[articles.example.com](https://articles.example.com)**\n")
    elif slot == "evening":
        lines.append("🔗 *Управление очередью кино/музыки и ваши оценки:* **[culture.example.com](https://culture.example.com)**\n")

    md_main = "\n".join(lines).strip() + "\n"
    md_logs = build_telemetry_message(SLOT_TITLES[slot], total_picked)

    (OUT_DIR / f"{TODAY}_{slot}.md").write_text(md_main + "\n\n" + md_logs, encoding="utf-8")

    if os.environ.get("DRY_RUN"):
        print(md_main)
        print("\n================== ВТОРОЕ СООБЩЕНИЕ (ЛОГ МОДЕЛЕЙ) ==================\n")
        print(md_logs)
        return

    if total_picked == 0 and total_failures > 0:
        raise RuntimeError("Ни одна рубрика не была обработана моделями.")

    # 1. Отправляем сам дайджест
    matrix_send(md_main)
    time.sleep(2)
    # 2. Отправляем отдельным сообщением подробный лог работы моделей и источников
    matrix_send(md_logs, to_logs=True)
    print(f"Выпуск [{slot}] и лог моделей успешно отправлены ({total_picked} материалов).")

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        if not os.environ.get("DRY_RUN") and not os.environ.get("HUNT_ONLY_ELITE"):
            try:
                matrix_send(f"⚠️ Дайджест {TODAY} завершился с ошибкой: {e}")
            except Exception:
                pass
        raise
