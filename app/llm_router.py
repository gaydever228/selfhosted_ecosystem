#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx", "openai"]
# ///
import atexit, contextlib, datetime as dt, fcntl, json, os, pathlib, re, sqlite3, sys, time, urllib.parse, zoneinfo
import httpx
from openai import OpenAI

LOCK_PATH = "/tmp/server_b_llm.lock"
DIGEST_HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
STATS_DB_PATH = DIGEST_HOME / "seen.db"
OR_PRICES_FILE = DIGEST_HOME / "or_prices_cache.json"
_OR_PRICE_CACHE = {"ts": 0.0, "prices": {}}
QUOTA_FILE = pathlib.Path.home() / "digest" / "quota_state.json"
CASCADE_FILE = pathlib.Path.home() / "digest" / "llm_cascade.json"
_CASCADE_CACHE = {"mtime": -1.0, "data": None}

DEFAULT_CASCADE = {
    "models": [
        {"id": "gemini-4-hydrogen",                     "title": "Gemini-4-Hydrogen",          "provider": "google",     "elite": True,  "vision": True,  "enabled": True, "extra": {}},
        {"id": "meta/muse-ember-1.1:free",              "title": "Meta Muse-Ember-1.1 (OR free)", "provider": "openrouter", "elite": True, "vision": True, "enabled": True, "extra": {}},
        {"id": "gemini-3.8-flash",                      "title": "Gemini-3.8-Flash",           "provider": "google",     "elite": True,  "vision": True,  "enabled": True, "extra": {}},
        {"id": "gemini-3.6-flash",                      "title": "Gemini-3.6-Flash",           "provider": "google",     "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "nvidia/nemotron-3.5-super-vl:free",     "title": "Nemotron-3.5-Super-VL (OR free)", "provider": "openrouter", "elite": False, "vision": True, "enabled": True, "extra": {}},
        {"id": "z-ai/glm-5.3:free",                     "title": "GLM-5.3 (OR free)",          "provider": "openrouter", "elite": False, "vision": False, "enabled": True, "extra": {}},
        {"id": "gemini-3.5-flash-lite",                 "title": "Gemini-3.5-Flash-Lite",      "provider": "google",     "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "nvidia/nemotron-3-ultra-550b-a55b:free","title": "Nemotron-3-Ultra-550B (OR free)", "provider": "openrouter", "elite": False, "vision": False, "enabled": True, "extra": {}},
        {"id": "gemma-4-31b-it",                        "title": "Gemma-4-31B-Direct",         "provider": "google",     "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "gemma-4-26b-a4b-it",                    "title": "Gemma-4-26B-Direct",         "provider": "google",     "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "gemini-3.1-flash-lite",                 "title": "Gemini-3.1-Flash-Lite",      "provider": "google",     "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "google/gemma-4-31b-it:free",            "title": "Gemma-4-31B (OR free)",      "provider": "openrouter", "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "google/gemma-4-26b-a4b-it:free",        "title": "Gemma-4-26B-A4B (OR free)",  "provider": "openrouter", "elite": False, "vision": True,  "enabled": True, "extra": {}},
        {"id": "glm-4.7-flash",                         "title": "GLM-4.7-Flash (Z.ai)",       "provider": "zai",        "elite": False, "vision": False, "enabled": True, "extra": {"thinking": {"type": "disabled"}}},
        {"id": "glm-4.6v-flash",                        "title": "GLM-4.6V-Flash (Z.ai Vision)","provider": "zai",       "elite": False, "vision": True,  "enabled": True, "extra": {"thinking": {"type": "disabled"}}},
    ],
    "watched_paid": [
        "anthropic/claude-fable-5.2",
        "google/gemini-4-neon",
        "openai/gpt-6.2-astra",
        "openai/gpt-6.2-sol",
        "google/gemini-4-carbon",
        "anthropic/claude-opus-5.5",
        "anthropic/claude-sonnet-5.5",
        "deepseek/deepseek-v4.1-flash-1214",
    ],
}


def _normalize_cascade_config(raw: dict) -> dict:
    if not isinstance(raw, dict):
        return json.loads(json.dumps(DEFAULT_CASCADE))
    models_out = []
    for item in (raw.get("models") or []):
        if not isinstance(item, dict):
            continue
        mid = str(item.get("id") or "").strip()
        prov = str(item.get("provider") or "").strip().lower()
        if not mid or prov not in {"google", "openrouter", "openrouter_paid", "zai"}:
            continue
        title = str(item.get("title") or mid).strip()[:80]
        extra = item.get("extra") if isinstance(item.get("extra"), dict) else {}
        if prov == "zai" and "thinking" not in extra and item.get("disable_thinking", True):
            extra = {**extra, "thinking": {"type": "disabled"}}
        m_elite = bool(item.get("elite", False))
        m_reserve = bool(item.get("reserve", False))
        m_enabled = bool(item.get("enabled", True))
        rec = {
            "id": mid,
            "title": title,
            "provider": prov,
            "elite": m_elite,
            "reserve": m_reserve,
            "vision": bool(item.get("vision", False)),
            "enabled": m_enabled,
            "extra": extra,
        }
        if prov == "google":
            raw_keys = item.get("keys") if isinstance(item.get("keys"), dict) else {}
            keys_out = {}
            for idx_s in ("1", "2", "3", "4"):
                rk = raw_keys.get(idx_s) if isinstance(raw_keys.get(idx_s), dict) else {}
                keys_out[idx_s] = {
                    "enabled": bool(rk.get("enabled", True)),
                    "elite": bool(rk.get("elite", m_elite)),
                    "reserve": bool(rk.get("reserve", m_reserve)),
                }
            rec["keys"] = keys_out
        models_out.append(rec)
    if not models_out:
        models_out = json.loads(json.dumps(DEFAULT_CASCADE["models"]))
    paid_raw = raw.get("watched_paid")
    if isinstance(paid_raw, list):
        paid_out = [str(x).strip() for x in paid_raw if str(x).strip()]
    else:
        paid_out = list(DEFAULT_CASCADE["watched_paid"])
    return {"models": models_out, "watched_paid": list(dict.fromkeys(paid_out))}


def load_cascade_config() -> dict:
    if not CASCADE_FILE.exists():
        cfg = json.loads(json.dumps(DEFAULT_CASCADE))
        save_cascade_config(cfg)
        return cfg
    try:
        mt = CASCADE_FILE.stat().st_mtime
        if _CASCADE_CACHE["data"] is not None and _CASCADE_CACHE["mtime"] == mt:
            return _CASCADE_CACHE["data"]
        data = _normalize_cascade_config(json.loads(CASCADE_FILE.read_text(encoding="utf-8")))
        _CASCADE_CACHE["mtime"] = mt
        _CASCADE_CACHE["data"] = data
        return data
    except Exception:
        return json.loads(json.dumps(DEFAULT_CASCADE))


def save_cascade_config(raw: dict) -> dict:
    cfg = _normalize_cascade_config(raw)
    CASCADE_FILE.parent.mkdir(parents=True, exist_ok=True)
    CASCADE_FILE.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    try:
        _CASCADE_CACHE["mtime"] = CASCADE_FILE.stat().st_mtime
        _CASCADE_CACHE["data"] = cfg
    except Exception:
        pass
    return cfg


def _quota_key(label: str) -> str:
    return re.sub(r"^\d+(?:\.\d+)?\.\s*", "", (label or "").strip())


def clear_quota_state(label: str = ""):
    if not label:
        save_quota_state({})
        return {}
    st = load_quota_state()
    st.pop(label, None)
    st.pop(_quota_key(label), None)
    save_quota_state(st)
    return st
PAUSE = float(os.environ.get("DIGEST_PAUSE", "4"))
TZ_LA = zoneinfo.ZoneInfo("America/Los_Angeles")
TZ_MSK = zoneinfo.ZoneInfo("Europe/Moscow")

EXHAUSTED_MODELS = set()
EXHAUSTED_MODEL_IDS = set()
USED_MODELS = set()
LAST_USED_MODEL = ""
TASK_LOGS = []
MODEL_STATS = {}
CALL_HISTORY = []
LAST_CALL_DETAIL = {}
_GEMINI_VPN_ACTIVE = False


class EliteBusyError(RuntimeError):
    """Выбрасывается в режиме охоты (only_elite=True), когда все элитные модели в лимите 429 или 503."""
    pass


class LLMLockTimeoutError(RuntimeError):
    """Выбрасывается, если замок /tmp/server_b_llm.lock не освободился за lock_timeout секунд."""
    pass


def _cleanup_vpn_on_exit():
    global _GEMINI_VPN_ACTIVE
    if _GEMINI_VPN_ACTIVE:
        try:
            import throne_vpn
            throne_vpn.ensure_general_vpn(prefer_default=True)
            _GEMINI_VPN_ACTIVE = False
        except Exception:
            pass


atexit.register(_cleanup_vpn_on_exit)


def reset_telemetry():
    global LAST_USED_MODEL, LAST_CALL_DETAIL
    EXHAUSTED_MODELS.clear()
    EXHAUSTED_MODEL_IDS.clear()
    USED_MODELS.clear()
    LAST_USED_MODEL = ""
    LAST_CALL_DETAIL = {}
    TASK_LOGS.clear()
    MODEL_STATS.clear()
    CALL_HISTORY.clear()


def init_model_stat(label):
    if label not in MODEL_STATS:
        MODEL_STATS[label] = {"ok": 0, "limit_err": 0, "other_err": 0, "total_sec": 0.0}


def _clean_key(env_name, default=""):
    return os.environ.get(env_name, default).strip().strip("'\"")


def load_quota_state():
    now = time.time()
    if QUOTA_FILE.exists():
        try:
            data = json.loads(QUOTA_FILE.read_text(encoding="utf-8"))
            cleaned = {k: v for k, v in data.items() if float(v.get("until", 0)) > now}
            if len(cleaned) != len(data):
                save_quota_state(cleaned)
            return cleaned
        except Exception:
            pass
    return {}


def save_quota_state(data):
    try:
        QUOTA_FILE.parent.mkdir(parents=True, exist_ok=True)
        QUOTA_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def next_pacific_midnight_ts():
    now_la = dt.datetime.now(TZ_LA)
    next_mid = (now_la + dt.timedelta(days=1)).replace(hour=0, minute=0, second=20, microsecond=0)
    return next_mid.timestamp()


def next_utc_midnight_ts():
    now_utc = dt.datetime.now(dt.timezone.utc)
    next_mid = (now_utc + dt.timedelta(days=1)).replace(hour=0, minute=0, second=20, microsecond=0)
    return next_mid.timestamp()


def parse_retry_delay_sec(err_str):
    m = re.search(r"Please retry in\s+(?:(\d+)h)?(?:(\d+)m)?([\d.]+)s", err_str, re.I)
    if not m:
        return None
    hrs = int(m.group(1) or 0)
    mins = int(m.group(2) or 0)
    secs = float(m.group(3) or 0)
    return hrs * 3600 + mins * 60 + secs


def classify_limit_error(err_str):
    """
    Возвращает (kind, wait_sec, until_ts):
      kind = 'gone'   -> 404/410 или модель больше не бесплатна (пауза 12 ч)
      kind = 'day'    -> суточный лимит RPD
      kind = 'minute' -> минутный лимит RPM/TPM (ждём до 70 сек)
      kind = 'busy'   -> временная перегрузка 503/UNAVAILABLE (пауза 15 мин)
      kind = 'other'  -> прочая ошибка
    """
    low = err_str.lower()
    retry_sec = parse_retry_delay_sec(err_str)

    if any(w in low for w in ("404", "410", "unavailable for free", "paid version is available", "no longer available")):
        return "gone", 43200, time.time() + 43200

    if any(w in low for w in (
        "503", "service unavailable", "overloaded", "stream timeout",
        '"status": "unavailable"', "'status': 'unavailable'", "currently experiencing high demand",
        "upstream_provider_shared_pool", "temporarily rate-limited upstream", "rate-limited upstream",
    )):
        return "busy", 0, 0

    if any(w in low for w in ("402", "insufficient credits", "openrouter_key_limit", "key limit", "spending limit", "credit limit", "exceeded your current quota", "budget exceeded")):
        until_ts = next_utc_midnight_ts()
        return "day", int(until_ts - time.time()), until_ts

    is_429 = any(w in low for w in ("429", "resource_exhausted", "rate limit", "quota", "free usage limit"))
    if not is_429:
        return "other", 0, 0

    is_daily = (
        any(w in low for w in ("per day", "per-day", "perday", "daily", "limit: 0"))
        or (retry_sec is not None and retry_sec > 300)
    )
    if is_daily:
        if retry_sec and retry_sec > 300:
            until_ts = time.time() + retry_sec + 15
        elif "free-models-per-day" in low or "openrouter" in low:
            until_ts = next_utc_midnight_ts()
        else:
            until_ts = next_pacific_midnight_ts()
        return "day", int(until_ts - time.time()), until_ts

    wait_s = min(70, max(10, int(retry_sec + 3))) if retry_sec is not None else 62
    return "minute", wait_s, time.time() + wait_s


def mark_quota_block(label, kind, until_ts, reason_text):
    st = load_quota_state()
    qk = _quota_key(label) or label
    st.pop(label, None)
    st[qk] = {
        "kind": kind,
        "until": until_ts,
        "until_msk": dt.datetime.fromtimestamp(until_ts, TZ_MSK).strftime("%Y-%m-%d %H:%M:%S МСК"),
        "reason": reason_text,
    }
    save_quota_state(st)


def _split_label_family(label):
    m = re.match(r"^[0-9a-z.]+\.\s*(.+?)\s*\((Google #\d+)\)$", label)
    if m:
        return m.group(1), m.group(2).replace("Google ", "")
    m2 = re.match(r"^[0-9a-z.]+\.\s*(.+)$", label)
    return (m2.group(1) if m2 else label), ""


def summarize_skip_reasons(skip_events):
    """Группирует пропуски/отказы по семейству модели и причине, чтобы лог был компактным и понятным."""
    grouped = []
    index_map = {}
    for label, reason in skip_events:
        fam, key_tag = _split_label_family(label)
        gkey = (fam, reason)
        if gkey not in index_map:
            index_map[gkey] = len(grouped)
            grouped.append([fam, reason, []])
        if key_tag and key_tag not in grouped[index_map[gkey]][2]:
            grouped[index_map[gkey]][2].append(key_tag)

    lines = []
    for fam, reason, keys in grouped:
        if keys:
            k_str = f" ({', '.join(keys)})"
        else:
            k_str = ""
        lines.append(f"`{fam}`{k_str}: {reason}")
    return lines


def send_log_to_matrix(md_text):
    hs = _clean_key("MATRIX_HS").rstrip("/")
    token = _clean_key("MATRIX_TOKEN")
    room = _clean_key("MATRIX_LOGS_ROOM") or _clean_key("MATRIX_ROOM")
    if not (hs and token and room):
        return
    try:
        with httpx.Client(timeout=25, trust_env=False) as client:
            url = (f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}"
                   f"/send/m.room.message/{time.time_ns()}")
            body = {"msgtype": "m.text", "body": md_text, "format": "org.matrix.custom.html",
                    "formatted_body": md_text.replace("\n", "<br>")}
            client.put(url, json=body, headers={"Authorization": f"Bearer {token}"})
    except Exception as e:
        print(f"[Matrix log send warning] {e}", file=sys.stderr)


def _vision_model_ids() -> set:
    cfg = load_cascade_config()
    return {m["id"].lower() for m in cfg["models"] if m.get("vision")}


def get_ranked_providers(tier="general", only_elite=False, allow_paid=True):
    gem_base = "https://generativelanguage.googleapis.com/v1beta/openai/"
    gem_keys = [
        k for k in [
            _clean_key("GEMINI_API_KEY"),
            _clean_key("GEMINI_API_KEY_2"),
            _clean_key("GEMINI_API_KEY_3"),
            _clean_key("GEMINI_API_KEY_4"),
        ] if k
    ]
    or_key = _clean_key("OPENROUTER_API_KEY")
    or_paid_key = _clean_key("OPENROUTER_PAID_KEY")
    zai_key = _clean_key("ZAI_API_KEY")
    zai_base = _clean_key("ZAI_BASE_URL", "https://api.z.ai/api/paas/v4/")

    cfg = load_cascade_config()
    chain = []
    cheap_buckets = []
    pos = 0
    for item in cfg["models"]:
        if not item.get("enabled", True):
            continue
        pos += 1
        prov = item["provider"]
        mid = item["id"]
        mid_l = mid.lower()
        title = item["title"]
        extra = item.get("extra") or {}
        if tier == "cheap":
            if prov == "openrouter_paid":
                continue
            if prov == "google" and gem_keys:
                if "flash-lite" in mid_l:
                    bkt = 0
                elif "gemma" in mid_l:
                    bkt = 1
                else:
                    continue
                keys_cfg = item.get("keys") if isinstance(item.get("keys"), dict) else {}
                for idx, gk in enumerate(gem_keys, 1):
                    kc = keys_cfg.get(str(idx)) or {}
                    if not kc.get("enabled", True):
                        continue
                    if kc.get("elite", item.get("elite", False)) or kc.get("reserve", item.get("reserve", False)):
                        continue
                    cheap_buckets.append((bkt, pos, idx, (f"{pos}.{idx}. {title} (Google #{idx})", gem_base, gk, mid, extra)))
            elif prov == "zai" and zai_key:
                if item.get("elite", False) or item.get("reserve", False):
                    continue
                cheap_buckets.append((2, pos, 0, (f"{pos}. {title}", zai_base, zai_key, mid, extra)))
            elif prov == "openrouter" and or_key:
                if item.get("elite", False) or item.get("reserve", False):
                    continue
                if "glm-5.3" in mid_l:
                    continue
                cheap_buckets.append((3, pos, 0, (f"{pos}. {title}", "https://openrouter.ai/api/v1", or_key, mid, extra)))
            continue

        if prov == "google" and gem_keys:
            keys_cfg = item.get("keys") if isinstance(item.get("keys"), dict) else {}
            for idx, gk in enumerate(gem_keys, 1):
                kc = keys_cfg.get(str(idx)) or {}
                k_en = kc.get("enabled", True)
                k_el = kc.get("elite", item.get("elite", False))
                k_res = kc.get("reserve", item.get("reserve", False))
                if not k_en:
                    continue
                if only_elite and not k_el:
                    continue
                if tier != "math" and k_res:
                    continue
                chain.append((f"{pos}.{idx}. {title} (Google #{idx})", gem_base, gk, mid, extra))
        else:
            if only_elite and not item.get("elite", False):
                continue
            if tier != "math" and item.get("reserve", False):
                continue
            if prov == "openrouter" and or_key:
                chain.append((f"{pos}. {title}", "https://openrouter.ai/api/v1", or_key, mid, extra))
            elif prov == "openrouter_paid" and or_paid_key and allow_paid:
                chain.append((f"{pos}. {title}", "https://openrouter.ai/api/v1", or_paid_key, mid, extra))
            elif prov == "zai" and zai_key:
                chain.append((f"{pos}. {title}", zai_base, zai_key, mid, extra))

    if tier == "cheap":
        cheap_buckets.sort(key=lambda x: (x[0], x[1], x[2]))
        chain = [x[3] for x in cheap_buckets]

    return [p for p in chain if p[0] not in EXHAUSTED_MODELS and p[3] not in EXHAUSTED_MODEL_IDS]


def _ensure_stats_db(con):
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("""CREATE TABLE IF NOT EXISTS llm_calls (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts REAL NOT NULL,
        day_msk TEXT NOT NULL,
        model_id TEXT NOT NULL,
        model_title TEXT NOT NULL,
        provider TEXT NOT NULL,
        label TEXT NOT NULL,
        key_idx INTEGER DEFAULT 0,
        task_name TEXT NOT NULL,
        area TEXT NOT NULL,
        tier TEXT NOT NULL,
        ok INTEGER NOT NULL DEFAULT 1,
        err_kind TEXT DEFAULT '',
        elapsed_sec REAL DEFAULT 0.0,
        prompt_tokens INTEGER DEFAULT 0,
        completion_tokens INTEGER DEFAULT 0,
        reasoning_tokens INTEGER DEFAULT 0,
        chars_in INTEGER DEFAULT 0,
        chars_out INTEGER DEFAULT 0,
        cost_usd REAL DEFAULT 0.0,
        cost_known INTEGER DEFAULT 0
    )""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_ts ON llm_calls(ts)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_model ON llm_calls(model_id, ts)")


@contextlib.contextmanager
def _get_stats_con():
    STATS_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(STATS_DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        _ensure_stats_db(con)
        yield con
    finally:
        con.close()


def classify_task_area(task_name: str, tier: str = "general") -> str:
    low = (task_name or "").strip().lower()
    if low.startswith("разбор pdf:") or ("pdf" in low and ("разбор" in low or "глубок" in low)):
        return "Разбор PDF"
    if "«arxiv»" in low or low.startswith("arxiv") or low.startswith("оценка чтения") or low == "papers web":
        return "arXiv и Статьи"
    if "«habr»" in low or "«nplus1»" in low:
        return "Научпоп и Хабр"
    if "«world_news»" in low or "«tech»" in low:
        return "Новости и Техника"
    if "«cinema»" in low or "«music»" in low:
        return "Дайджест Кино/Муз"
    if "радар ии" in low:
        return "ИИ-радар"
    if low.startswith("дайана:"):
        return "Дайана и План"
    if low.startswith("web clipper") or "liked_news" in low or low in {
        "голосовая заметка", "изображение (vision)", "текстовая заметка", "obsidian note"
    }:
        return "Obsidian и Клиппер"
    if low.startswith(("радар ожидания:", "радар скрининг", "радар подтверждение")):
        return "Радар ожидания"
    if low.startswith(("уточнение:", "обновление:", "длительность:")) or low == "culture web":
        return "Кино и Музыка (сайт)"
    if low.startswith(("twitch", "lan:", "gateway:", "внешн")):
        return "Twitch / LAN API"
    return "Наука (прочее)" if tier == "math" else "Прочее"


def _meta_from_provider(label: str, base: str, model: str, api_key: str = ""):
    b_low = (base or "").lower()
    if "googleapis.com" in b_low:
        prov = "google"
    elif "openrouter.ai" in b_low:
        paid_k = _clean_key("OPENROUTER_PAID_KEY")
        free_k = _clean_key("OPENROUTER_API_KEY")
        if api_key and paid_k and api_key == paid_k and paid_k != free_k:
            prov = "openrouter_paid"
        elif api_key and free_k and api_key == free_k and paid_k != free_k:
            prov = "openrouter"
        else:
            prov = "openrouter" if model.endswith(":free") else "openrouter_paid"
    elif "z.ai" in b_low:
        prov = "zai"
    else:
        prov = "other"
    key_idx = 0
    m_k = re.search(r"\(Google #(\d+)\)\s*$", label or "")
    if m_k:
        key_idx = int(m_k.group(1))
    clean_title = re.sub(r"^\d+(?:\.\d+)?\.\s*", "", label or "")
    clean_title = re.sub(r"\s*\(Google #\d+\)\s*$", "", clean_title).strip() or model
    return prov, key_idx, clean_title


def _extract_usage_info(u):
    if not u:
        return 0, 0, 0, None
    d = {}
    try:
        if isinstance(u, dict):
            d = u
        elif hasattr(u, "model_dump"):
            d = u.model_dump()
        else:
            d = dict(vars(u))
    except Exception:
        d = {}
    extra_d = getattr(u, "model_extra", None)
    if isinstance(extra_d, dict):
        for k, v in extra_d.items():
            d.setdefault(k, v)
    pt = int(d.get("prompt_tokens") or d.get("input_tokens") or 0)
    ct = int(d.get("completion_tokens") or d.get("output_tokens") or 0)
    ctd = d.get("completion_tokens_details") or d.get("output_tokens_details") or {}
    if not isinstance(ctd, dict) and hasattr(ctd, "model_dump"):
        ctd = ctd.model_dump()
    rt = int((ctd or {}).get("reasoning_tokens") or 0)
    raw_cost = d.get("cost")
    cost_usd = None
    if raw_cost is not None:
        try:
            cost_usd = max(0.0, float(raw_cost))
        except Exception:
            cost_usd = None
    return pt, ct, rt, cost_usd


def _get_openrouter_pricing_map():
    now = time.time()
    if _OR_PRICE_CACHE["prices"] and (now - _OR_PRICE_CACHE["ts"]) < 43200:
        return _OR_PRICE_CACHE["prices"]
    if OR_PRICES_FILE.exists():
        try:
            cached = json.loads(OR_PRICES_FILE.read_text(encoding="utf-8"))
            if (now - float(cached.get("ts") or 0)) < 43200 and isinstance(cached.get("prices"), dict):
                _OR_PRICE_CACHE.update({"ts": float(cached["ts"]), "prices": cached["prices"]})
                return _OR_PRICE_CACHE["prices"]
        except Exception:
            pass
    for trust_env in (True, False):
        try:
            with httpx.Client(timeout=6.0, trust_env=trust_env) as c:
                r = c.get("https://openrouter.ai/api/v1/models")
                r.raise_for_status()
                items = r.json().get("data") or []
            prices = {}
            for m in items:
                mid = (m.get("id") or "").strip()
                pr = m.get("pricing") or {}
                if mid and pr:
                    try:
                        prices[mid] = (float(pr.get("prompt") or 0.0), float(pr.get("completion") or 0.0))
                    except Exception:
                        pass
            if prices:
                _OR_PRICE_CACHE.update({"ts": now, "prices": prices})
                try:
                    OR_PRICES_FILE.write_text(json.dumps({"ts": now, "prices": prices}), encoding="utf-8")
                except Exception:
                    pass
                return prices
        except Exception:
            continue
    return _OR_PRICE_CACHE.get("prices") or {}


def _compute_cost_usd(provider: str, model: str, pt: int, ct: int, api_cost):
    if provider in {"google", "openrouter", "zai"}:
        return 0.0, 1
    if api_cost is not None:
        return round(float(api_cost), 8), 1
    if provider == "openrouter_paid":
        prices = _get_openrouter_pricing_map()
        pr = prices.get(model)
        if pr and (pt > 0 or ct > 0):
            est = max(0.0, pt * float(pr[0]) + ct * float(pr[1]))
            return round(est, 8), 1
        return 0.0, 0
    return 0.0, 0


def record_llm_call(
    model_id: str, model_title: str, provider: str, label: str, key_idx: int,
    task_name: str, tier: str, ok: bool, err_kind: str = "", elapsed_sec: float = 0.0,
    prompt_tokens: int = 0, completion_tokens: int = 0, reasoning_tokens: int = 0,
    chars_in: int = 0, chars_out: int = 0, cost_usd: float = 0.0, cost_known: int = 1,
):
    now = time.time()
    day_msk = dt.datetime.fromtimestamp(now, TZ_MSK).strftime("%Y-%m-%d")
    area = classify_task_area(task_name, tier)
    try:
        with _get_stats_con() as con:
            cur = con.execute(
                """INSERT INTO llm_calls
                   (ts, day_msk, model_id, model_title, provider, label, key_idx,
                    task_name, area, tier, ok, err_kind, elapsed_sec,
                    prompt_tokens, completion_tokens, reasoning_tokens,
                    chars_in, chars_out, cost_usd, cost_known)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    now, day_msk, model_id, model_title, provider, label, int(key_idx or 0),
                    (task_name or "")[:140], area, tier or "general", 1 if ok else 0,
                    (err_kind or "")[:24], round(float(elapsed_sec or 0.0), 3),
                    int(prompt_tokens or 0), int(completion_tokens or 0), int(reasoning_tokens or 0),
                    int(chars_in or 0), int(chars_out or 0), float(cost_usd or 0.0), int(cost_known or 0),
                ),
            )
            if (cur.lastrowid or 0) % 100 == 0:
                con.execute("DELETE FROM llm_calls WHERE ts < ?", (now - 365 * 86400,))
            con.commit()
    except Exception as e:
        print(f"[LLM stats write warning] {e}", file=sys.stderr)


def clear_llm_stats(model_id: str = ""):
    with _get_stats_con() as con:
        if model_id:
            con.execute("DELETE FROM llm_calls WHERE model_id=?", (model_id,))
        else:
            con.execute("DELETE FROM llm_calls")
        con.commit()


def get_llm_stats(days: int = 7, recent_limit: int = 50) -> dict:
    days = 7 if days is None else int(days)
    if days != 0:
        days = max(1, min(365, days))
    recent_limit = max(10, min(1000, int(recent_limit or 50)))

    now = time.time()
    now_msk = dt.datetime.now(TZ_MSK)
    if days == 0:
        cut_period = 0.0
    elif days == 1:
        cut_period = (now_msk.replace(minute=0, second=0, microsecond=0) - dt.timedelta(hours=23)).timestamp()
    elif days in (7, 30):
        _sd = now_msk.date() - dt.timedelta(days=days - 1)
        cut_period = dt.datetime(_sd.year, _sd.month, _sd.day, 0, 0, 0, tzinfo=TZ_MSK).timestamp()
    else:
        cut_period = now - days * 86400
    now_utc = dt.datetime.now(dt.timezone.utc)
    today_utc_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()

    cfg = load_cascade_config()
    cascade_meta = {}
    for pos, m in enumerate(cfg.get("models") or [], 1):
        mk = f"{m['id']}|{m['provider']}"
        cascade_meta[mk] = {
            "pos": pos,
            "title": m.get("title") or m["id"],
            "model_id": m["id"],
            "provider": m["provider"],
            "enabled": bool(m.get("enabled", True)),
        }

    with _get_stats_con() as con:
        if days == 0:
            rows = [dict(r) for r in con.execute("SELECT * FROM llm_calls ORDER BY ts DESC, id DESC").fetchall()]
        else:
            min_ts = min(cut_period, today_utc_start) - 60
            rows = [dict(r) for r in con.execute(
                "SELECT * FROM llm_calls WHERE ts >= ? ORDER BY ts DESC, id DESC",
                (min_ts,),
            ).fetchall()]

    models_acc = {}

    def _get_m_acc(mk, mid, mtitle, prov):
        if mk not in models_acc:
            cm = cascade_meta.get(mk)
            models_acc[mk] = {
                "key": mk,
                "model_id": mid,
                "model_title": cm["title"] if cm else (mtitle or mid),
                "provider": prov,
                "in_cascade": bool(cm),
                "cascade_pos": cm["pos"] if cm else 999,
                "ok_period": 0, "fail_period": 0,
                "cost_today_utc": 0.0, "cost_period": 0.0,
                "sum_sec": 0.0, "max_sec": 0.0,
                "tok_s_ct": 0, "tok_s_sec": 0.0,
                "pt_period": 0, "ct_period": 0, "rt_period": 0,
                "areas": {}, "area_costs": {}, "errs": {},
                "by_key": {str(i): {"ok_period": 0, "fail_period": 0, "sum_sec": 0.0} for i in range(1, 5)},
                "last_ok_ts": 0.0, "last_err_ts": 0.0,
            }
        return models_acc[mk]

    for mk, cm in cascade_meta.items():
        if cm["enabled"]:
            _get_m_acc(mk, cm["model_id"], cm["title"], cm["provider"])

    areas_acc = {}
    area_totals = {}
    hourly_acc = [{"hour": h, "ok": 0, "fail": 0, "cost": 0.0, "by_model": {}, "by_area": {}, "errs": {}} for h in range(24)]
    timeline_acc = {}
    model_timeline_acc = {}  # mk -> {tl_key: {"ok":0,"fail":0,"cost":0.0,"sum_sec":0.0}}
    model_hour_acc = {}      # mk -> {h: {"ok":0,"fail":0,"cost":0.0,"sum_sec":0.0,"by_area":{},"errs":{}}}
    model_day_hour_503 = {}  # mk -> {(day_msk, h): [ok_cnt, busy_cnt]}
    sum_ok_p = sum_fail_p = 0
    sum_cost_utc = sum_cost_p = 0.0
    sum_sec_p = sum_toks_ct_p = sum_toks_sec_p = 0.0
    sum_pt_p = sum_ct_p = 0
    recent_out = []
    recent_total = 0

    for r in rows:
        ts = float(r["ts"])
        ok = bool(r["ok"])
        mk = f"{r['model_id']}|{r['provider']}"
        ma = _get_m_acc(mk, r["model_id"], r["model_title"], r["provider"])
        cost_v = float(r["cost_usd"] or 0.0) if ok else 0.0
        el_v = float(r["elapsed_sec"] or 0.0)
        pt_v = int(r["prompt_tokens"] or 0)
        ct_v = int(r["completion_tokens"] or 0)
        rt_v = int(r["reasoning_tokens"] or 0)
        k_str = str(int(r["key_idx"] or 0))

        if ts >= today_utc_start and ok:
            ma["cost_today_utc"] += cost_v
            sum_cost_utc += cost_v

        if ts >= cut_period:
            recent_total += 1
            area = classify_task_area(r["task_name"], r["tier"])
            dt_msk = dt.datetime.fromtimestamp(ts, TZ_MSK)
            hr_msk = dt_msk.hour
            ha = hourly_acc[hr_msk]
            tl_key = dt_msk.strftime("%Y-%m-%d %H") if days == 1 else dt_msk.strftime("%Y-%m-%d")
            tl_lbl = dt_msk.strftime("%H:00") if days == 1 else dt_msk.strftime("%d.%m")
            ta = timeline_acc.setdefault(tl_key, {"key": tl_key, "label": tl_lbl, "ok": 0, "fail": 0, "cost": 0.0, "sum_sec": 0.0})
            ha["by_area"][area] = ha["by_area"].get(area, 0) + 1
            area_totals[area] = area_totals.get(area, 0) + 1
            day_str = dt_msk.strftime("%Y-%m-%d")
            mh = model_hour_acc.setdefault(mk, {h: {"ok": 0, "fail": 0, "cost": 0.0, "sum_sec": 0.0, "by_area": {}, "errs": {}} for h in range(24)})[hr_msk]
            mh["by_area"][area] = mh["by_area"].get(area, 0) + 1
            mt_rec = model_timeline_acc.setdefault(mk, {}).setdefault(tl_key, {"ok": 0, "fail": 0, "cost": 0.0, "sum_sec": 0.0})
            if ok:
                ha["ok"] += 1
                ha["cost"] += cost_v
                ha["by_model"][mk] = ha["by_model"].get(mk, 0) + 1
                ta["ok"] += 1
                ta["cost"] += cost_v
                ta["sum_sec"] += el_v
                mh["ok"] += 1
                mh["cost"] += cost_v
                mh["sum_sec"] += el_v
                mt_rec["ok"] += 1
                mt_rec["cost"] += cost_v
                mt_rec["sum_sec"] += el_v
                dh_pair = model_day_hour_503.setdefault(mk, {}).setdefault((day_str, hr_msk), [0, 0])
                dh_pair[0] += 1
            else:
                ek_c = r["err_kind"] or "other"
                ha["fail"] += 1
                ha["errs"][ek_c] = ha["errs"].get(ek_c, 0) + 1
                ta["fail"] += 1
                mh["fail"] += 1
                mh["errs"][ek_c] = mh["errs"].get(ek_c, 0) + 1
                mt_rec["fail"] += 1
                if ek_c == "busy":
                    dh_pair = model_day_hour_503.setdefault(mk, {}).setdefault((day_str, hr_msk), [0, 0])
                    dh_pair[1] += 1
            aa = areas_acc.setdefault(area, {
                "area": area, "ok": 0, "fail": 0, "sum_sec": 0.0,
                "pt": 0, "ct": 0, "cost_usd": 0.0, "models": {},
            })
            if ok:
                ma["ok_period"] += 1
                ma["cost_period"] += cost_v
                ma["sum_sec"] += el_v
                if el_v > ma["max_sec"]:
                    ma["max_sec"] = el_v
                if ct_v > 0 and el_v > 0.05:
                    ma["tok_s_ct"] += ct_v
                    ma["tok_s_sec"] += el_v
                    sum_toks_ct_p += ct_v
                    sum_toks_sec_p += el_v
                ma["pt_period"] += pt_v
                ma["ct_period"] += ct_v
                ma["rt_period"] += rt_v
                ma["areas"][area] = ma["areas"].get(area, 0) + 1
                ma["area_costs"][area] = ma["area_costs"].get(area, 0.0) + cost_v
                if ts > ma["last_ok_ts"]:
                    ma["last_ok_ts"] = ts
                if r["provider"] == "google" and k_str in ma["by_key"]:
                    ma["by_key"][k_str]["ok_period"] += 1
                    ma["by_key"][k_str]["sum_sec"] += el_v

                aa["ok"] += 1
                aa["sum_sec"] += el_v
                aa["pt"] += pt_v
                aa["ct"] += ct_v
                aa["cost_usd"] += cost_v
                m_entry = aa["models"].setdefault(mk, {
                    "title": ma["model_title"], "model_id": ma["model_id"],
                    "provider": ma["provider"], "cnt": 0, "cost": 0.0,
                })
                m_entry["cnt"] += 1
                m_entry["cost"] += cost_v

                sum_ok_p += 1
                sum_sec_p += el_v
                sum_pt_p += pt_v
                sum_ct_p += ct_v
                sum_cost_p += cost_v
            else:
                ek = r["err_kind"] or "other"
                ma["fail_period"] += 1
                ma["errs"][ek] = ma["errs"].get(ek, 0) + 1
                if ts > ma["last_err_ts"]:
                    ma["last_err_ts"] = ts
                if r["provider"] == "google" and k_str in ma["by_key"]:
                    ma["by_key"][k_str]["fail_period"] += 1
                aa["fail"] += 1
                sum_fail_p += 1

            if len(recent_out) < recent_limit:
                recent_out.append({
                    "time_msk": dt.datetime.fromtimestamp(ts, TZ_MSK).strftime("%d.%m %H:%M:%S"),
                    "area": area,
                    "task_name": r["task_name"],
                    "model_title": ma["model_title"],
                    "model_id": r["model_id"],
                    "provider": r["provider"],
                    "key_idx": int(r["key_idx"] or 0),
                    "ok": ok,
                    "err_kind": r["err_kind"] or "",
                    "elapsed_sec": round(el_v, 1),
                    "prompt_tokens": pt_v,
                    "completion_tokens": ct_v,
                    "cost_usd": round(cost_v, 6),
                    "cost_known": bool(r["cost_known"]),
                })

    by_model = []
    by_model_map = {}
    top_model_title = ""
    top_model_cnt = 0

    for mk, ma in models_acc.items():
        tot_p = ma["ok_period"] + ma["fail_period"]
        if tot_p == 0 and not ma["in_cascade"]:
            continue
        ok_p = ma["ok_period"]
        if ok_p > top_model_cnt:
            top_model_cnt = ok_p
            top_model_title = ma["model_title"]
        areas_list = sorted(
            [{"area": k, "cnt": v, "cost": round(ma["area_costs"].get(k, 0.0), 6)} for k, v in ma["areas"].items()],
            key=lambda x: (-x["cnt"], x["area"]),
        )
        key_clean = None
        if ma["provider"] == "google":
            key_clean = {}
            for ks, kv in ma["by_key"].items():
                key_clean[ks] = {
                    "ok_period": kv["ok_period"],
                    "fail_period": kv["fail_period"],
                    "avg_sec": round(kv["sum_sec"] / kv["ok_period"], 1) if kv["ok_period"] > 0 else 0.0,
                }
        rec = {
            "key": mk,
            "model_id": ma["model_id"],
            "model_title": ma["model_title"],
            "provider": ma["provider"],
            "in_cascade": ma["in_cascade"],
            "cascade_pos": ma["cascade_pos"],
            "ok_period": ok_p,
            "fail_period": ma["fail_period"],
            "success_rate": round(100.0 * ok_p / tot_p, 1) if tot_p > 0 else None,
            "avg_sec": round(ma["sum_sec"] / ok_p, 2) if ok_p > 0 else 0.0,
            "max_sec": round(ma["max_sec"], 1),
            "avg_tok_s": round(ma["tok_s_ct"] / ma["tok_s_sec"], 1) if ma["tok_s_sec"] > 0 else 0.0,
            "avg_tokens_in": round(ma["pt_period"] / ok_p) if ok_p > 0 else 0,
            "avg_tokens_out": round(ma["ct_period"] / ok_p) if ok_p > 0 else 0,
            "prompt_tokens_period": ma["pt_period"],
            "completion_tokens_period": ma["ct_period"],
            "reasoning_tokens_period": ma["rt_period"],
            "avg_cost_usd": round(ma["cost_period"] / ok_p, 6) if ok_p > 0 else 0.0,
            "cost_today_utc": round(ma["cost_today_utc"], 6),
            "cost_period": round(ma["cost_period"], 6),
            "areas": areas_list,
            "err_breakdown": ma["errs"],
            "by_key": key_clean,
            "last_ok_msk": dt.datetime.fromtimestamp(ma["last_ok_ts"], TZ_MSK).strftime("%d.%m %H:%M") if ma["last_ok_ts"] else "",
        }
        by_model.append(rec)
        by_model_map[mk] = rec

    by_model.sort(key=lambda x: (x["cascade_pos"], -x["ok_period"]))

    by_area = []
    for a_name, aa in areas_acc.items():
        top_m = sorted(aa["models"].values(), key=lambda x: -x["cnt"])
        by_area.append({
            "area": a_name,
            "ok": aa["ok"],
            "fail": aa["fail"],
            "avg_sec": round(aa["sum_sec"] / aa["ok"], 2) if aa["ok"] > 0 else 0.0,
            "prompt_tokens": aa["pt"],
            "completion_tokens": aa["ct"],
            "cost_usd": round(aa["cost_usd"], 6),
            "top_models": top_m,
        })
    by_area.sort(key=lambda x: (-x["ok"], -x["cost_usd"], x["area"]))

    # Строим ровную ось времени для timeline
    now_msk = dt.datetime.now(TZ_MSK)
    timeline_out = []
    if days == 1:
        base_hr = now_msk.replace(minute=0, second=0, microsecond=0)
        for off in range(23, -1, -1):
            t_cur = base_hr - dt.timedelta(hours=off)
            tk = t_cur.strftime("%Y-%m-%d %H")
            rec_t = timeline_acc.get(tk) or {"key": tk, "label": t_cur.strftime("%H:00"), "ok": 0, "fail": 0, "cost": 0.0, "sum_sec": 0.0}
            timeline_out.append({
                "key": tk, "label": rec_t["label"], "ok": rec_t["ok"], "fail": rec_t["fail"],
                "cost": round(rec_t["cost"], 6),
                "avg_sec": round(rec_t["sum_sec"] / rec_t["ok"], 1) if rec_t["ok"] > 0 else 0.0,
            })
    elif days in (7, 30):
        today_d = now_msk.date()
        for off in range(days - 1, -1, -1):
            d_cur = today_d - dt.timedelta(days=off)
            dk = d_cur.isoformat()
            rec_t = timeline_acc.get(dk) or {"key": dk, "label": d_cur.strftime("%d.%m"), "ok": 0, "fail": 0, "cost": 0.0, "sum_sec": 0.0}
            timeline_out.append({
                "key": dk, "label": rec_t["label"], "ok": rec_t["ok"], "fail": rec_t["fail"],
                "cost": round(rec_t["cost"], 6),
                "avg_sec": round(rec_t["sum_sec"] / rec_t["ok"], 1) if rec_t["ok"] > 0 else 0.0,
            })
    else:
        for dk in sorted(timeline_acc.keys())[-60:]:
            rec_t = timeline_acc[dk]
            timeline_out.append({
                "key": dk, "label": rec_t["label"], "ok": rec_t["ok"], "fail": rec_t["fail"],
                "cost": round(rec_t["cost"], 6),
                "avg_sec": round(rec_t["sum_sec"] / rec_t["ok"], 1) if rec_t["ok"] > 0 else 0.0,
            })

    active_models_by_ok = sorted([m for m in by_model if m["ok_period"] > 0], key=lambda x: (-x["ok_period"], x["cascade_pos"]))
    top_chart_models = [{"key": m["key"], "title": m["model_title"], "provider": m["provider"]} for m in active_models_by_ok[:6]]

    def _pct(sorted_vals, p: float) -> float:
        n = len(sorted_vals)
        if n == 0:
            return 0.0
        if n == 1:
            return float(sorted_vals[0])
        pos = (n - 1) * p
        lo = int(pos)
        hi = min(n - 1, lo + 1)
        return float(sorted_vals[lo] * (1.0 - (pos - lo)) + sorted_vals[hi] * (pos - lo))

    top_areas_out = [k for k, _ in sorted(area_totals.items(), key=lambda x: (-x[1], x[0]))]

    hourly_out = []
    for ha in hourly_acc:
        hourly_out.append({
            "hour": ha["hour"],
            "ok": ha["ok"],
            "fail": ha["fail"],
            "cost": round(ha["cost"], 6),
            "by_model": ha["by_model"],
            "by_area": ha["by_area"],
            "errs": ha["errs"],
        })

    boxplot_503_out = []
    for m in by_model:
        mk = m["key"]
        dh_map = model_day_hour_503.get(mk)
        if not dh_map:
            continue
        m_tot_ok = m_tot_busy = 0
        hrs_box = []
        for h in range(24):
            ratios = []
            h_ok = h_busy = 0
            for (d_k, hr_k), pair in dh_map.items():
                if hr_k != h:
                    continue
                ok_c, b_c = pair[0], pair[1]
                if ok_c + b_c > 0:
                    h_ok += ok_c
                    h_busy += b_c
                    ratios.append(100.0 * ok_c / (ok_c + b_c))
            m_tot_ok += h_ok
            m_tot_busy += h_busy
            if ratios:
                ratios.sort()
                hrs_box.append({
                    "h": h,
                    "days": len(ratios),
                    "ok": h_ok,
                    "busy": h_busy,
                    "min": round(ratios[0], 1),
                    "q25": round(_pct(ratios, 0.25), 1),
                    "median": round(_pct(ratios, 0.50), 1),
                    "q75": round(_pct(ratios, 0.75), 1),
                    "max": round(ratios[-1], 1),
                    "mean": round(sum(ratios) / len(ratios), 1),
                    "overall": round(100.0 * h_ok / (h_ok + h_busy), 1),
                })
            else:
                hrs_box.append({"h": h, "days": 0, "ok": 0, "busy": 0})
        if m_tot_ok + m_tot_busy > 0:
            boxplot_503_out.append({
                "key": mk,
                "title": m["model_title"],
                "provider": m["provider"],
                "total_ok": m_tot_ok,
                "total_busy": m_tot_busy,
                "overall_rate": round(100.0 * m_tot_ok / (m_tot_ok + m_tot_busy), 1),
                "hours": hrs_box,
            })

    heatmap_models = [m for m in by_model if (m["ok_period"] + m["fail_period"]) > 0][:12]
    heatmap_out = []
    for m in heatmap_models:
        mk = m["key"]
        hmap = model_hour_acc.get(mk) or {}
        cells = []
        for h in range(24):
            c = hmap.get(h) or {"ok": 0, "fail": 0, "sum_sec": 0.0, "errs": {}}
            tot_c = c["ok"] + c["fail"]
            cells.append({
                "h": h,
                "ok": c["ok"],
                "fail": c["fail"],
                "rate": round(100.0 * c["ok"] / tot_c, 1) if tot_c > 0 else None,
                "avg_sec": round(c["sum_sec"] / c["ok"], 1) if c["ok"] > 0 else 0.0,
                "errs": {ek: ev for ek, ev in (c.get("errs") or {}).items() if ev > 0},
            })
        heatmap_out.append({"key": mk, "title": m["model_title"], "provider": m["provider"], "cells": cells})

    timeline_by_model_out = []
    hourly_by_model_out = []
    for m in by_model:
        if (m["ok_period"] + m["fail_period"]) <= 0:
            continue
        mk = m["key"]
        mt_map = model_timeline_acc.get(mk) or {}
        pts_m = []
        for t_base in timeline_out:
            tk = t_base["key"]
            rec_m = mt_map.get(tk) or {"ok": 0, "fail": 0, "cost": 0.0, "sum_sec": 0.0}
            pts_m.append({
                "key": tk,
                "label": t_base["label"],
                "ok": rec_m["ok"],
                "fail": rec_m["fail"],
                "cost": round(rec_m["cost"], 6),
                "avg_sec": round(rec_m["sum_sec"] / rec_m["ok"], 1) if rec_m["ok"] > 0 else 0.0,
            })
        timeline_by_model_out.append({
            "key": mk,
            "title": m["model_title"],
            "provider": m["provider"],
            "ok": m["ok_period"],
            "fail": m["fail_period"],
            "cost": m["cost_period"],
            "points": pts_m,
        })

        mh_map = model_hour_acc.get(mk) or {}
        hrs_m = []
        for h in range(24):
            c = mh_map.get(h) or {"ok": 0, "fail": 0, "cost": 0.0, "by_area": {}}
            hrs_m.append({
                "hour": h,
                "ok": c["ok"],
                "fail": c["fail"],
                "cost": round(c.get("cost", 0.0), 6),
                "by_area": c.get("by_area") or {},
            })
        hourly_by_model_out.append({
            "key": mk,
            "title": m["model_title"],
            "provider": m["provider"],
            "ok": m["ok_period"],
            "fail": m["fail_period"],
            "hours": hrs_m,
        })

    tot_calls_p = sum_ok_p + sum_fail_p
    return {
        "days": days,
        "recent_limit": recent_limit,
        "recent_total": recent_total,
        "charts": {
            "hourly": hourly_out,
            "hourly_by_model": hourly_by_model_out,
            "top_models": top_chart_models,
            "top_areas": top_areas_out,
            "timeline": timeline_out,
            "timeline_by_model": timeline_by_model_out,
            "boxplot_503": boxplot_503_out,
            "heatmap": heatmap_out,
        },
        "summary": {
            "days": days,
            "ok_period": sum_ok_p,
            "fail_period": sum_fail_p,
            "success_rate": round(100.0 * sum_ok_p / tot_calls_p, 1) if tot_calls_p > 0 else None,
            "cost_today_utc": round(sum_cost_utc, 6),
            "cost_period": round(sum_cost_p, 6),
            "avg_sec": round(sum_sec_p / sum_ok_p, 2) if sum_ok_p > 0 else 0.0,
            "avg_tok_s": round(sum_toks_ct_p / sum_toks_sec_p, 1) if sum_toks_sec_p > 0 else 0.0,
            "prompt_tokens_period": sum_pt_p,
            "completion_tokens_period": sum_ct_p,
            "top_model_title": top_model_title,
            "top_model_cnt": top_model_cnt,
        },
        "by_model": by_model,
        "by_model_map": by_model_map,
        "by_area": by_area,
        "recent": recent_out,
    }


def _build_chat_messages(system, user, messages=None, images=None):
    built = []
    has_sys = False
    if messages and isinstance(messages, list):
        for m in messages:
            if not isinstance(m, dict):
                continue
            role = str(m.get("role") or "user").strip().lower()
            if role not in {"system", "user", "assistant"}:
                role = "user"
            if role == "system":
                has_sys = True
            content = m.get("content")
            if content is None:
                continue
            if isinstance(content, list):
                built.append({"role": role, "content": list(content)})
            else:
                built.append({"role": role, "content": str(content)})
    if system and not has_sys:
        built.insert(0, {"role": "system", "content": str(system)})
    if not built or (user and not messages):
        built.append({"role": "user", "content": str(user or "")})

    if images:
        img_parts = [
            {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{b64}"}}
            for mime, b64 in images
        ]
        target_idx = -1
        for idx in range(len(built) - 1, -1, -1):
            if built[idx]["role"] == "user":
                target_idx = idx
                break
        if target_idx == -1:
            built.append({"role": "user", "content": [{"type": "text", "text": ""}, *img_parts]})
        else:
            cur_c = built[target_idx]["content"]
            if isinstance(cur_c, list):
                built[target_idx]["content"] = [*cur_c, *img_parts]
            else:
                built[target_idx]["content"] = [{"type": "text", "text": str(cur_c)}, *img_parts]

    chars_in = 0
    has_img = bool(images)
    for m in built:
        c = m.get("content")
        if isinstance(c, str):
            chars_in += len(c)
        elif isinstance(c, list):
            for part in c:
                if isinstance(part, dict):
                    if part.get("type") == "text":
                        chars_in += len(str(part.get("text") or ""))
                    elif part.get("type") == "image_url":
                        has_img = True
    return built, chars_in, has_img


def call_llm_sequential(
    system, user="", tier="general", task_name="Задача", only_elite=False,
    notify_logs=False, images=None, allow_paid=True,
    messages=None, lock_timeout=None, pause_sec=None, model_filter="",
):
    global LAST_USED_MODEL, LAST_CALL_DETAIL, _GEMINI_VPN_ACTIVE
    chat_messages, chars_in_total, has_images = _build_chat_messages(system, user, messages=messages, images=images)
    eff_pause = PAUSE if pause_sec is None else max(0.0, float(pause_sec))
    lock_file = open(LOCK_PATH, "a")
    if lock_timeout is None:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
    else:
        deadline = time.time() + max(0.1, float(lock_timeout))
        while True:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.time() >= deadline:
                    lock_file.close()
                    raise LLMLockTimeoutError(f"LLM-каскад Сервера B занят другой задачей (ожидание > {lock_timeout}с).")
                time.sleep(0.25)
    pathlib.Path(LOCK_PATH).touch()
    _GEMINI_VPN_ACTIVE = False
    try:
        import throne_vpn
        gemini_vpn_failed = False
        last_err = ""
        failed_chain = []
        skip_events = []
        now_hm = dt.datetime.now(TZ_MSK).strftime("%H:%M:%S")

        for rpm_round in range(2):
            qstate = load_quota_state()
            rpm_waits = []
            providers = get_ranked_providers(tier, only_elite=only_elite, allow_paid=allow_paid)
            if model_filter:
                mf_low = model_filter.strip().lower()
                providers = [p for p in providers if p[3].lower() == mf_low]

            for label, base, key, model, extra in providers:
                init_model_stat(label)
                if label in EXHAUSTED_MODELS or model in EXHAUSTED_MODEL_IDS:
                    continue
                if has_images and (model.lower() not in _vision_model_ids()) and not any(tok in model.lower() for tok in ("gemini-", "gemma-4-", "muse-ember-1.1", "nemotron-3.5-super-vl", "glm-4.6v")):
                    skip_events.append((label, "пропущена (нет поддержки Vision)"))
                    continue

                qinfo = qstate.get(_quota_key(label)) or qstate.get(label)
                if qinfo and float(qinfo.get("until", 0)) > time.time():
                    rem = float(qinfo["until"]) - time.time()
                    until_hm = (qinfo.get("until_msk") or "")[11:16] or "?"
                    q_reason = qinfo.get("reason") or f"лимит ({qinfo.get('kind')})"
                    skip_events.append((label, f"кэш квот: {q_reason} (до {until_hm} МСК)"))
                    if qinfo.get("kind") in {"day", "busy", "gone"}:
                        continue
                    else:
                        rpm_waits.append((rem, label))
                        continue

                is_google = ("googleapis.com" in base)
                if is_google:
                    if gemini_vpn_failed:
                        skip_events.append((label, "пропущена (нет живого VPN для Google)"))
                        continue
                    if not _GEMINI_VPN_ACTIVE:
                        t_vpn0 = time.time()
                        if not throne_vpn.ensure_gemini_vpn():
                            gemini_vpn_failed = True
                            v_prov, v_kidx, v_title = _meta_from_provider(label, base, model, key)
                            record_llm_call(
                                model_id=model, model_title=v_title, provider=v_prov,
                                label=label, key_idx=v_kidx, task_name=task_name, tier=tier,
                                ok=False, err_kind="vpn", elapsed_sec=time.time() - t_vpn0,
                                chars_in=len(system or "") + len(user or ""), chars_out=0,
                                cost_usd=0.0, cost_known=1,
                            )
                            failed_chain.append("Google VPN [нет живого сервера]")
                            skip_events.append((label, "нет живого VPN-сервера для Google"))
                            continue
                        _GEMINI_VPN_ACTIVE = True
                elif _GEMINI_VPN_ACTIVE:
                    throne_vpn.ensure_general_vpn(prefer_default=True)
                    _GEMINI_VPN_ACTIVE = False

                prov, key_idx, clean_title = _meta_from_provider(label, base, model, key)
                chars_in = chars_in_total
                max_vpn_retries = 3 if is_google else 1
                for vpn_try in range(1, max_vpn_retries + 1):
                    read_t = 600.0 if "PDF" in task_name else 180.0
                    req_timeout = httpx.Timeout(connect=20.0, read=read_t, write=60.0, pool=20.0)
                    http_client = httpx.Client(timeout=req_timeout, trust_env=True)
                    client = OpenAI(base_url=base, api_key=key, http_client=http_client, max_retries=0)
                    t0 = time.time()
                    try:
                        print(f"[LLM -> Думает] {task_name} -> {label} (ждём до {int(read_t)}с)...", file=sys.stderr, flush=True)
                        t0 = time.time()
                        create_kwargs = dict(
                            model=model,
                            messages=chat_messages,
                            stream=True,
                        )
                        if extra:
                            create_kwargs["extra_body"] = extra
                        if prov == "openrouter_paid":
                            create_kwargs["max_tokens"] = 24000 if ("PDF" in task_name or "Радар" in task_name) else 16000
                        if is_google:
                            create_kwargs["stream_options"] = {"include_usage": True}
                        stream_resp = client.chat.completions.create(**create_kwargs)
                        chunks = []
                        best_pt = best_ct = best_rt = 0
                        best_cost = None
                        last_finish_reason = ""
                        for ch in stream_resp:
                            u_obj = getattr(ch, "usage", None)
                            if u_obj is not None:
                                pt_c, ct_c, rt_c, c_c = _extract_usage_info(u_obj)
                                if pt_c > best_pt:
                                    best_pt = pt_c
                                if ct_c > best_ct:
                                    best_ct = ct_c
                                if rt_c > best_rt:
                                    best_rt = rt_c
                                if c_c is not None:
                                    best_cost = c_c
                            if ch.choices:
                                if getattr(ch.choices[0], "finish_reason", None):
                                    last_finish_reason = str(ch.choices[0].finish_reason)
                                if ch.choices[0].delta and ch.choices[0].delta.content:
                                    chunks.append(ch.choices[0].delta.content)
                        if last_finish_reason == "length":
                            print(f"[LLM WARNING] Ответ обрезан по max_tokens ({best_ct} tok, reas={best_rt}) на {label} ({task_name})", file=sys.stderr, flush=True)
                        out = "".join(chunks).strip()
                        elapsed = time.time() - t0
                        if out:
                            if best_pt <= 0 and chars_in > 0:
                                best_pt = max(1, chars_in // 4)
                            if best_ct <= 0 and out:
                                best_ct = max(1, len(out) // 4)
                            cost_usd, cost_known = _compute_cost_usd(prov, model, best_pt, best_ct, best_cost)
                            record_llm_call(
                                model_id=model, model_title=clean_title, provider=prov,
                                label=label, key_idx=key_idx, task_name=task_name, tier=tier,
                                ok=True, err_kind="", elapsed_sec=elapsed,
                                prompt_tokens=best_pt, completion_tokens=best_ct, reasoning_tokens=best_rt,
                                chars_in=chars_in, chars_out=len(out),
                                cost_usd=cost_usd, cost_known=cost_known,
                            )
                            USED_MODELS.add(label)
                            LAST_USED_MODEL = label
                            MODEL_STATS[label]["ok"] += 1
                            MODEL_STATS[label]["total_sec"] += elapsed
                            skipped_lines = summarize_skip_reasons(skip_events)
                            LAST_CALL_DETAIL = {
                                "time": now_hm,
                                "task_name": task_name,
                                "model": label,
                                "elapsed": elapsed,
                                "chars": len(out),
                                "prompt_tokens": best_pt,
                                "completion_tokens": best_ct,
                                "cost_usd": cost_usd,
                                "skipped_lines": skipped_lines,
                                "ok": True,
                            }
                            CALL_HISTORY.append(LAST_CALL_DETAIL)
                            if len(CALL_HISTORY) > 60:
                                del CALL_HISTORY[:-60]

                            prefix_fails = f" (после отказа: {', '.join(failed_chain)})" if failed_chain else ""
                            log_line = f"- `[{now_hm}]` **{task_name}** → выполнила `{label}` за `{elapsed:.1f} сек` (ответ: `{len(out)} симв.`){prefix_fails}"
                            TASK_LOGS.append(log_line)
                            print(f"[LLM OK {now_hm}] {task_name} -> {label} ({elapsed:.1f}s, {len(out)} chars)", file=sys.stderr, flush=True)
                            if notify_logs:
                                why_block = (
                                    "\n- **Почему именно она:** выбрана первой по приоритету."
                                    if not skipped_lines
                                    else "\n- **Почему именно она (пропущены выше):**\n  - " + "\n  - ".join(skipped_lines)
                                )
                                send_log_to_matrix(f"✅ **Задача выполнена ИИ:**\n{log_line}{why_block}")
                            if eff_pause > 0:
                                time.sleep(eff_pause)
                            return out
                        else:
                            record_llm_call(
                                model_id=model, model_title=clean_title, provider=prov,
                                label=label, key_idx=key_idx, task_name=task_name, tier=tier,
                                ok=False, err_kind="empty", elapsed_sec=elapsed,
                                chars_in=chars_in, chars_out=0, cost_usd=0.0, cost_known=1,
                            )
                    except Exception as e:
                        elapsed_err = time.time() - t0
                        resp_body = getattr(getattr(e, "response", None), "text", "") or ""
                        err_str = " ".join(f"{e} {resp_body}".split())
                        err_low = err_str.lower()
                        is_geo_block = ("location is not supported" in err_low) or ("failed_precondition" in err_low and "location" in err_low)
                        is_vpn_drop = is_google and (
                            is_geo_block or any(w in err_str for w in (
                                "Connection error", "ConnectError", "ReadError", "ReadTimeout", "timed out", "RemoteProtocolError",
                                "ProxyError", "Server disconnected",
                            ))
                        )
                        if is_vpn_drop and vpn_try < max_vpn_retries:
                            vpn_alive, _ = throne_vpn.check_gemini_works(timeout=5.0)
                            is_hard_timeout = any(w in err_str for w in ("Request timed out", "ReadTimeout", "timed out"))
                            if vpn_alive and not is_hard_timeout and not is_geo_block:
                                print(f"[Google закрыл соединение по таймауту на {label}, но сам VPN-сервер жив -> перехожу к следующей модели без смены VPN]", file=sys.stderr, flush=True)
                                err_str = f"503 Google stream timeout ({err_str})"
                            else:
                                print(f"[Сбой VPN на {label} ({err_str[:80]}) -> меняю VPN-сервер и повторяю этот же ключ ({vpn_try}/{max_vpn_retries})...]", file=sys.stderr, flush=True)
                                record_llm_call(
                                    model_id=model, model_title=clean_title, provider=prov,
                                    label=label, key_idx=key_idx, task_name=task_name, tier=tier,
                                    ok=False, err_kind="vpn", elapsed_sec=elapsed_err,
                                    chars_in=chars_in, chars_out=0, cost_usd=0.0, cost_known=1,
                                )
                                throne_vpn.mark_current_vpn_bad()
                                _GEMINI_VPN_ACTIVE = False
                                if throne_vpn.ensure_gemini_vpn():
                                    _GEMINI_VPN_ACTIVE = True
                                    continue
                                else:
                                    gemini_vpn_failed = True
                                    failed_chain.append(f"{label} [обрыв VPN]")
                                    skip_events.append((label, "обрыв VPN"))
                                    break

                        kind, wait_s, until_ts = classify_limit_error(err_str)
                        record_llm_call(
                            model_id=model, model_title=clean_title, provider=prov,
                            label=label, key_idx=key_idx, task_name=task_name, tier=tier,
                            ok=False, err_kind=kind, elapsed_sec=elapsed_err,
                            chars_in=chars_in, chars_out=0, cost_usd=0.0, cost_known=1,
                        )
                        if kind == "gone":
                            MODEL_STATS[label]["other_err"] += 1
                            reason = "404 модель больше не бесплатна / недоступна (пауза 12 ч)"
                            mark_quota_block(label, "gone", until_ts, reason)
                            EXHAUSTED_MODELS.add(label)
                            EXHAUSTED_MODEL_IDS.add(model)
                            print(f"[Модель недоступна/платная {label} -> отключена на 12 ч: {err_str[:90]}]", file=sys.stderr, flush=True)
                        elif kind == "day":
                            MODEL_STATS[label]["limit_err"] += 1
                            until_hm = dt.datetime.fromtimestamp(until_ts, TZ_MSK).strftime("%H:%M МСК")
                            reason = f"дневной лимит до {until_hm}"
                            mark_quota_block(label, "day", until_ts, reason)
                            EXHAUSTED_MODELS.add(label)
                            if prov == "openrouter_paid":
                                for p_lbl, _, p_key, p_mod, _ in providers:
                                    if p_key == key and not p_mod.endswith(":free"):
                                        mark_quota_block(p_lbl, "day", until_ts, f"лимит $1 ключа до {until_hm}")
                                        EXHAUSTED_MODELS.add(p_lbl)
                            elif prov == "openrouter" and ("free-models-per-day" in err_str.lower()):
                                for p_lbl, _, p_key, p_mod, _ in providers:
                                    if p_key == key and p_mod.endswith(":free"):
                                        mark_quota_block(p_lbl, "day", until_ts, f"дневной пул :free до {until_hm}")
                                        EXHAUSTED_MODELS.add(p_lbl)
                            print(f"[Дневной лимит на {label} -> отключена для всех сервисов до {until_hm}]", file=sys.stderr, flush=True)
                        elif kind == "minute":
                            MODEL_STATS[label]["limit_err"] += 1
                            reason = f"минутный лимит (пауза {wait_s}с)"
                            mark_quota_block(label, "minute", until_ts, reason)
                            rpm_waits.append((wait_s, label))
                            print(f"[Минутный лимит RPM на {label} -> пауза {wait_s}с, пробую следующий ключ]", file=sys.stderr, flush=True)
                        elif kind == "busy":
                            MODEL_STATS[label]["limit_err"] += 1
                            low_e = err_str.lower()
                            reason = (
                                "429 перегрузка пула провайдера (пауза 15 мин)"
                                if any(w in low_e for w in ("upstream_provider_shared_pool", "rate-limited upstream"))
                                else "503 перегрузка модели (пауза 15 мин)"
                            )
                            if "api.z.ai" not in base.lower():
                                EXHAUSTED_MODELS.add(label)
                                EXHAUSTED_MODEL_IDS.add(model)
                                busy_until = time.time() + 900
                                for p_lbl, _, _, p_mod, _ in providers:
                                    if p_mod == model:
                                        mark_quota_block(p_lbl, "busy", busy_until, reason)
                            print(f"[Переключение с {label} ({reason}: {err_str[:90]})]", file=sys.stderr, flush=True)
                        else:
                            MODEL_STATS[label]["other_err"] += 1
                            reason = "недоступна/таймаут"
                            if "api.z.ai" not in base.lower():
                                EXHAUSTED_MODELS.add(label)
                            print(f"[Переключение с {label} ({reason}: {err_str[:90]})]", file=sys.stderr, flush=True)

                        failed_chain.append(f"{label} [{reason}]")
                        skip_events.append((label, f"отказ в запросе: {reason}"))
                        last_err = f"{label}: {err_str[:140]}"
                        time.sleep(1.0)
                        break
                    finally:
                        http_client.close()

            if rpm_round == 0 and rpm_waits:
                min_wait, wait_lbl = min(rpm_waits, key=lambda x: x[0])
                sleep_sec = min(70.0, max(5.0, min_wait + 2.0))
                print(f"[Ожидание минутного лимита RPM ({wait_lbl}): пауза {sleep_sec:.0f} сек и повторная попытка...]", file=sys.stderr, flush=True)
                pathlib.Path(LOCK_PATH).touch()
                time.sleep(sleep_sec)
                pathlib.Path(LOCK_PATH).touch()
                continue
            break

        skipped_lines = summarize_skip_reasons(skip_events)
        LAST_CALL_DETAIL = {
            "time": now_hm,
            "task_name": task_name,
            "model": "",
            "elapsed": 0.0,
            "chars": 0,
            "skipped_lines": skipped_lines,
            "ok": False,
        }
        CALL_HISTORY.append(LAST_CALL_DETAIL)

        if only_elite:
            _qs = load_quota_state()
            q_day_cnt = sum(1 for v in _qs.values() if v.get("kind") == "day")
            q_busy_cnt = sum(1 for v in _qs.values() if v.get("kind") == "busy")
            _qbits = []
            if q_day_cnt:
                _qbits.append(f"{q_day_cnt} кл. в суточном лимите")
            if q_busy_cnt:
                _qbits.append(f"{q_busy_cnt} кл. на паузе 503 (15 мин)")
            msg = f"Топ-модели сейчас заняты/в лимите ({', '.join(failed_chain) or ', '.join(_qbits) or 'все в лимите'}), отложено."
            TASK_LOGS.append(f"- `[{now_hm}]` **{task_name}** → ⏳ Отложено ({msg})")
            if notify_logs:
                send_log_to_matrix(f"⏳ **Задача отложена в очередь флагмана:**\n- `[{now_hm}]` **{task_name}**\n- {msg}")
            raise EliteBusyError(msg)

        TASK_LOGS.append(f"- `[{now_hm}]` **{task_name}** → ❌ НЕ ВЫПОЛНЕНО (все модели вернули отказ: {', '.join(failed_chain)})")
        if notify_logs:
            send_log_to_matrix(f"❌ **Сбой задачи ИИ:**\n- **{task_name}** — все модели вернули отказ:\n  - " + "\n  - ".join(skipped_lines or [last_err]))
        raise RuntimeError(f"Все модели в цепочке вернули отказ ({last_err})")
    finally:
        try:
            pathlib.Path(LOCK_PATH).touch()
            fcntl.flock(lock_file, fcntl.LOCK_UN)
            lock_file.close()
        except Exception:
            pass


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "status":
        st = load_quota_state()
        if not st:
            print("✅ Все модели и ключи свободны (блокировок по лимитам нет).")
        else:
            print("⏳ Текущие блокировки по лимитам (quota_state.json):")
            for lbl, info in sorted(st.items()):
                rem_min = max(0, int((info["until"] - time.time()) / 60))
                print(f"  - {lbl:44s} | {info['kind']:6s} | до {info['until_msk']} (осталось {rem_min} мин) | {info.get('reason','')}")
