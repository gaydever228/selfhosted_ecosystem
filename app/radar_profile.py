#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx"]
# ///
import contextlib, datetime as dt, html, json, os, pathlib, re, sqlite3, sys, time, zoneinfo
import httpx

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
PROFILE_FILE = HOME / "radar_profile.json"
CASCADE_FILE = HOME / "llm_cascade.json"
AA_CACHE_FILE = HOME / "aa_models_cache.json"
OR_BM_CACHE_FILE = HOME / "or_benchmarks_cache.json"
DB_PATH = HOME / "seen.db"
SEARX_LOCAL = "http://127.0.0.1:8097/search"
THRONE_PROXY = "http://127.0.0.1:2080"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))
BROWSER_UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

BENCH_TTL_SEC = 10 * 86400
API_CACHE_TTL_SEC = 12 * 3600
VENDOR_PREFIXES = (
    "google/", "openai/", "anthropic/", "deepseek/", "meta/",
    "mistralai/", "moonshotai/", "z-ai/", "qwen/", "x-ai/", "nvidia/",
)

DEFAULT_RADAR_PROFILE = {
    "agents": [
        {
            "role": "local-coder",
            "model": "glimmer/muse-glimmer-1.5#medium",
            "provider_note": "Локально (glimmer-serve, 15.7 GB, $0)",
            "machine": "MacBook Pro (24 ГБ)",
            "purpose": "Приватный код, скрипты, графики, анонимизация работ (без утечки в облако; быстрый prefill, ~11–12 tok/s, чистый русский).",
            "benchmarks": "SWE-bench, LiveCodeBench, русский язык, размер/RAM",
        },
        {
            "role": "free-coder",
            "model": "opencode/deepseek-v4.1-flash-free",
            "provider_note": "OpenCode Zen ($0, общий дневной лимит)",
            "machine": "MacBook Pro",
            "purpose": "Основной облачный кодер: скрипты, отладка, терминал, техническая проверка .ipynb (без ФИО).",
            "benchmarks": "SWE-bench, Terminal-Bench, LiveCodeBench, AA v5",
        },
        {
            "role": "doc-analyst / explore / general",
            "model": "opencode/muse-ember-1.1-free",
            "provider_note": "OpenCode Zen ($0, 1M контекст, read-only)",
            "machine": "MacBook Pro",
            "purpose": "Чтение огромных логов, папок черновиков и сводка фактов без правки файлов (чтобы стиль не попадал в текст) + быстрый поиск.",
            "benchmarks": "GDP.pdf, AA-Omniscience, контекст 1M, скорость",
        },
        {
            "role": "orchestrator / plan",
            "model": "openai/gpt-6.3-astra",
            "provider_note": "Подписка OpenAI (5ч/нед. лимит)",
            "machine": "MacBook Pro",
            "purpose": "Планирование, поиск через ssearch, раздача задач воркерам (правило 1 файл — 1 агент).",
            "benchmarks": "AA v5, Engineering, Terminal-Bench, instruction following",
        },
        {
            "role": "latex-editor / report-writer / build",
            "model": "openai/gpt-6.2-sol",
            "provider_note": "Подписка OpenAI (5ч/нед. лимит)",
            "machine": "MacBook Pro",
            "purpose": "Статьи .tex/.bib/Beamer, программы курсов, отчёты .docx/.odt, питчи, Vision-проверка графиков _preview/*.png (чистый RU/EN, минимум слопа).",
            "benchmarks": "AA v5, Engineering, Vision/OCR, GDP.pdf, стиль RU/EN",
        },
        {
            "role": "cheap-coder / title / compaction",
            "model": "openrouter/deepseek/deepseek-v4.1-flash-1214",
            "provider_note": "OpenRouter ($0.02/$0.20, no-training)",
            "machine": "MacBook Pro",
            "purpose": "Резерв free-coder при исчерпании Zen + фоновые названия чатов и сжатие контекста.",
            "benchmarks": "SWE-bench, Engineering, GPQA Diamond, цена",
        },
        {
            "role": "math-critic",
            "model": "openrouter/mistralai/mistral-5-flash",
            "provider_note": "OpenRouter EU ($0.105/$0.30, 1M + Vision, no-training)",
            "machine": "MacBook Pro",
            "purpose": "Независимый второй критик для математики, физики, доказательств, графиков и черновиков статей (без реальных ФИО).",
            "benchmarks": "HLE-Diamond, CritPt v2, GPQA Diamond, Engineering, AA-Omniscience",
        },
        {
            "role": "sysadmin",
            "model": "openrouter/moonshotai/kimi-k3.1-pro",
            "provider_note": "OpenRouter ($2/$10, no-training)",
            "machine": "MacBook Pro / Сервер B",
            "purpose": "Серверы, Docker, Nginx, self-host (#1 в Terminal-Bench 4.1, запрет на .env/ключи/rm -rf).",
            "benchmarks": "Terminal-Bench 4.1, Engineering, τ-bench",
        },
        {
            "role": "math-oracle",
            "model": "github-copilot/claude-fable-5.2",
            "provider_note": "GitHub Pro+ (read-only, месячный лимит)",
            "machine": "MacBook Pro",
            "purpose": "Тяжёлый аудит сложных теорем, поиск контрпримеров, выход из тупиков.",
            "benchmarks": "FrontierMath, HLE-Diamond, GPQA Diamond, Engineering, AA v5",
        },
    ],
    "browser_models": [
        {
            "role": "Google AI Pro (браузер + Notebook)",
            "model": "google/gemini-4-neon",
            "purpose": "Огромные PDF-учебники (medium), проверка рукописных сканов контрольных (high), сложная исследовательская математика/физика (xhigh).",
            "benchmarks": "FrontierMath, HLE-Diamond, GPQA Diamond, GDP.pdf, Vision/OCR",
        },
        {
            "role": "AI Studio / $10 кредитов API",
            "model": "google/gemini-4-hydrogen, google/gemini-helium",
            "purpose": "Быстрый конвейерный разбор видео/аудио лекций и пачек PDF.",
            "benchmarks": "GDP.pdf, видео/аудио multimodal, AA v5, Engineering, цена",
        },
    ],
    "local_models": [
        {
            "machine": "MacBook Pro (24 ГБ)",
            "model": "glimmer/muse-glimmer-1.5",
            "quant": "glimmer-serve, 15.7 GB (~11–12 tok/s)",
            "role": "local-coder: приватный код, скрипты, графики, анонимизация работ, чистый русский без утечки в облако.",
        },
        {
            "machine": "Omarchy (16 ГБ)",
            "model": "qwen3.5:9b",
            "quant": "Ollama CPU, q8_0 KV, 16K ctx",
            "role": "local-coder (#medium), vault/Obsidian (#none), images/сортировка картинок (#none).",
        },
        {
            "machine": "Omarchy (16 ГБ)",
            "model": "qwen3.5:4b",
            "quant": "Ollama CPU (резерв при тяжёлом браузере)",
            "role": "Облегчённый local-coder при нехватке ОЗУ.",
        },
        {
            "machine": "Omarchy (16 ГБ)",
            "model": "gemma4:12b",
            "quant": "Ollama CPU, #high, Vision",
            "role": "local-thinker: долгие локальные размышления, русский, Vision (при закрытом браузере).",
        },
        {
            "machine": "Omarchy (16 ГБ)",
            "model": "Nanbeige/Nanbeige4.3-3B-GGUF",
            "quant": "Ollama Q8_0, #high",
            "role": "local-math: быстрая алгебра и олимпиадная математика.",
        },
    ],
    "tools": [
        "OpenCode", "OpenCode Zen", "Ollama", "llama.cpp",
        "MLX", "glimmer-serve", "Claude Code", "LM Studio",
    ],
    "subscriptions_watch": [
        "Google AI Pro", "Antigravity", "OpenCode Zen", "OpenAI ChatGPT Plus",
        "Claude Pro", "GitHub Copilot", "OpenRouter", "Z.ai",
        "Mistral", "NanoGPT", "Synthetic", "Chutes",
    ],
    "preferences": (
        "Качество, точность и минимум галлюцинаций/слопа важнее скорости. "
        "Предлагать замену роли ТОЛЬКО если новинка заметно лучше по профильным бенчмаркам ЭТОЙ роли "
        "или даёт сопоставимое качество значительно дешевле. "
        "Не предлагать модели, которые уже стоят в агентах, браузере, каскаде Сервера B или локально на MacBook/Omarchy."
    ),
}


@contextlib.contextmanager
def _get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        con.execute("PRAGMA journal_mode=WAL;")
        con.execute("""CREATE TABLE IF NOT EXISTS model_benchmarks_cache (
            model_key TEXT PRIMARY KEY,
            model_id TEXT NOT NULL,
            display_name TEXT NOT NULL,
            kind TEXT NOT NULL DEFAULT 'cloud',
            bench_text TEXT DEFAULT '',
            manual_note TEXT DEFAULT '',
            updated_ts REAL DEFAULT 0
        )""")
        yield con
    finally:
        con.close()


def _read_secret(name: str) -> str:
    k = os.environ.get(name, "").strip().strip("'\"")
    if k:
        return k
    env_f = pathlib.Path.home() / ".config" / "digest" / "secrets.env"
    if env_f.exists():
        for ln in env_f.read_text(encoding="utf-8", errors="ignore").splitlines():
            s = ln.strip()
            if s.startswith(name + "="):
                return s.split("=", 1)[1].strip().strip("'\"")
    return ""


def _smart_get(url: str, timeout: float = 18.0, headers: dict = None, params: dict = None, prefer_throne: bool = True):
    hdrs = headers or {"User-Agent": BROWSER_UA}
    attempts = ({"proxy": THRONE_PROXY}, {"trust_env": True}, {"trust_env": False}) if prefer_throne else ({"trust_env": False}, {"proxy": THRONE_PROXY})
    for kw in attempts:
        try:
            with httpx.Client(headers=hdrs, timeout=timeout, follow_redirects=True, **kw) as c:
                r = c.get(url, params=params)
                r.raise_for_status()
                return r
        except Exception:
            continue
    return None


def normalize_radar_profile(raw: dict) -> dict:
    if not isinstance(raw, dict):
        return json.loads(json.dumps(DEFAULT_RADAR_PROFILE))

    def _clean_agents(items):
        out = []
        for it in (items or []):
            if not isinstance(it, dict):
                continue
            role, model = str(it.get("role") or "").strip(), str(it.get("model") or "").strip()
            if role or model:
                out.append({
                    "role": role[:120], "model": model[:180],
                    "provider_note": str(it.get("provider_note") or "").strip()[:140],
                    "machine": str(it.get("machine") or "MacBook Pro").strip()[:80],
                    "purpose": str(it.get("purpose") or "").strip()[:600],
                    "benchmarks": str(it.get("benchmarks") or "").strip()[:260],
                })
        return out

    def _clean_browser(items):
        out = []
        for it in (items or []):
            if not isinstance(it, dict):
                continue
            role, model = str(it.get("role") or "").strip(), str(it.get("model") or "").strip()
            if role or model:
                out.append({
                    "role": role[:120], "model": model[:180],
                    "purpose": str(it.get("purpose") or "").strip()[:500],
                    "benchmarks": str(it.get("benchmarks") or "").strip()[:260],
                })
        return out

    def _clean_local(items):
        out = []
        for it in (items or []):
            if not isinstance(it, dict):
                continue
            model = str(it.get("model") or "").strip()
            if model:
                out.append({
                    "machine": str(it.get("machine") or "Omarchy (16 ГБ)").strip()[:80],
                    "model": model[:180],
                    "quant": str(it.get("quant") or "").strip()[:120],
                    "role": str(it.get("role") or "").strip()[:400],
                })
        return out

    tools_raw = raw.get("tools")
    tools = list(dict.fromkeys(str(x).strip()[:60] for x in tools_raw if str(x).strip())) if isinstance(tools_raw, list) else list(DEFAULT_RADAR_PROFILE["tools"])
    sw_raw = raw.get("subscriptions_watch")
    sw = list(dict.fromkeys(str(x).strip()[:60] for x in sw_raw if str(x).strip())) if isinstance(sw_raw, list) else list(DEFAULT_RADAR_PROFILE["subscriptions_watch"])
    return {
        "agents": _clean_agents(raw.get("agents")),
        "browser_models": _clean_browser(raw.get("browser_models")),
        "local_models": _clean_local(raw.get("local_models")),
        "tools": tools,
        "subscriptions_watch": sw,
        "preferences": str(raw.get("preferences") if raw.get("preferences") is not None else DEFAULT_RADAR_PROFILE["preferences"]).strip()[:1500],
    }


def load_radar_profile() -> dict:
    if not PROFILE_FILE.exists():
        cfg = json.loads(json.dumps(DEFAULT_RADAR_PROFILE))
        save_radar_profile(cfg)
        return cfg
    try:
        return normalize_radar_profile(json.loads(PROFILE_FILE.read_text(encoding="utf-8")))
    except Exception:
        return json.loads(json.dumps(DEFAULT_RADAR_PROFILE))


def save_radar_profile(raw: dict) -> dict:
    cfg = normalize_radar_profile(raw)
    PROFILE_FILE.parent.mkdir(parents=True, exist_ok=True)
    PROFILE_FILE.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return cfg


def _canon_slug(s: str) -> str:
    low = (s or "").strip().lower().split("#", 1)[0].strip()
    for p in ("openrouter/", "opencode/", "github-copilot/", "ollama/hf.co/", "ollama/", "glimmer/", *VENDOR_PREFIXES):
        if low.startswith(p):
            low = low[len(p):]
    low = low.removesuffix(":free").removesuffix("-free").removesuffix("-gguf")
    low = re.sub(r"-\d{4}$", "", low)
    low = re.sub(r"-\d{8}$", "", low)
    return re.sub(r"[^a-z0-9.]+", "-", low).strip("-")


def _extract_mmdd(s: str) -> str:
    low = (s or "").strip().lower().split("#", 1)[0].strip()
    m8 = re.search(r"-20\d{2}(\d{4})$", low)
    if m8:
        return m8.group(1)
    m4 = re.search(r"-(\d{4})$", low)
    if m4:
        return m4.group(1)
    return ""


def _clean_model_lookup(raw_id: str):
    s = (raw_id or "").strip().split("#", 1)[0].strip()
    low = s.lower()
    is_local = low.startswith(("ollama/", "glimmer/"))
    or_cand = ""
    hf_repo = ""
    disp = s

    if low.startswith("ollama/hf.co/"):
        hf_repo = s[len("ollama/hf.co/"):].split(":", 1)[0].strip()
        disp = hf_repo
        is_local = True
    elif low.startswith("ollama/"):
        disp = s[len("ollama/"):].strip()
        is_local = True
    elif low.startswith("glimmer/"):
        disp = s[len("glimmer/"):].strip()
        is_local = True
    elif low.startswith("openrouter/"):
        or_cand = s[len("openrouter/"):].strip()
        disp = or_cand
    elif low.startswith("opencode/"):
        disp = s
    elif low.startswith("github-copilot/"):
        nm = s[len("github-copilot/"):].strip()
        disp = nm
        if "claude" in nm.lower():
            or_cand = f"anthropic/{nm}"
    elif "/" in s and ":" not in s:
        or_cand = s

    mk = _canon_slug(disp) or low
    return mk, disp, or_cand, hf_repo, is_local


def _extract_model_tokens_from_profile(prof: dict):
    targets = {}

    def _add(raw_str: str, kind: str, hint_local: bool = False):
        for part in re.split(r"[,;]+", raw_str or ""):
            pt = part.strip()
            if not pt:
                continue
            mk, disp, or_cand, hf_repo, is_loc = _clean_model_lookup(pt)
            if not mk or len(mk) < 2:
                continue
            if hint_local:
                is_loc = True
                if not hf_repo and "/" in disp and not disp.lower().startswith(("glimmer/", "ollama/")):
                    hf_repo = disp.split(":", 1)[0]
            eff_kind = "local" if is_loc else kind
            if mk not in targets:
                targets[mk] = {
                    "model_key": mk,
                    "model_id": pt.split("#", 1)[0].strip(),
                    "display_name": disp,
                    "kind": eff_kind,
                    "or_candidate": or_cand,
                    "hf_repo": hf_repo,
                }
            else:
                cur = targets[mk]
                if not cur["or_candidate"] and or_cand:
                    cur["or_candidate"] = or_cand
                if not cur["hf_repo"] and hf_repo:
                    cur["hf_repo"] = hf_repo
                if cur["display_name"].startswith("opencode/") and not disp.startswith("opencode/"):
                    cur["display_name"] = disp

    for ag in prof.get("agents") or []:
        _add(ag.get("model") or "", "agent")
    for bm in prof.get("browser_models") or []:
        _add(bm.get("model") or "", "browser")
    for lm in prof.get("local_models") or []:
        _add(lm.get("model") or "", "local", hint_local=True)

    if CASCADE_FILE.exists():
        try:
            cc = json.loads(CASCADE_FILE.read_text(encoding="utf-8"))
            for m in (cc.get("models") or []):
                if not m.get("enabled", True):
                    continue
                if m.get("elite") or m.get("reserve") or m.get("provider") == "openrouter_paid":
                    _add(m.get("id") or "", "cascade")
        except Exception:
            pass
    return list(targets.values())


def extract_openrouter_check_ids(prof: dict = None) -> list:
    p = prof or load_radar_profile()
    ids = []
    for ag in p.get("agents") or []:
        m = (ag.get("model") or "").strip().split("#", 1)[0]
        if m.lower().startswith("openrouter/"):
            ids.append(m[len("openrouter/"):].strip())
        elif m.lower().startswith(("openai/", "anthropic/", "google/", "deepseek/", "mistralai/", "moonshotai/", "z-ai/")):
            ids.append(m)
        elif m.lower().startswith("github-copilot/claude-"):
            ids.append("anthropic/" + m[len("github-copilot/"):].strip())
    for bm in p.get("browser_models") or []:
        for part in re.split(r"[,;]+", bm.get("model") or ""):
            m = part.strip()
            if m.lower().startswith(("google/", "openai/", "anthropic/")):
                ids.append(m)
    return list(dict.fromkeys(x for x in ids if x))


def extract_opencode_agent_ids(prof: dict = None) -> list:
    p = prof or load_radar_profile()
    ids = []
    for ag in p.get("agents") or []:
        m = (ag.get("model") or "").strip().split("#", 1)[0]
        if m.lower().startswith("opencode/"):
            ids.append(m[len("opencode/"):].strip())
    return list(dict.fromkeys(ids))


# --- 1. OPENROUTER OFFICIAL BENCHMARKS API (artificial-analysis + openrouter evals) ---
def load_or_benchmarks_map(force: bool = False) -> dict:
    now = time.time()
    if not force and OR_BM_CACHE_FILE.exists():
        try:
            c = json.loads(OR_BM_CACHE_FILE.read_text(encoding="utf-8"))
            if (now - float(c.get("ts") or 0)) < API_CACHE_TTL_SEC and isinstance(c.get("aa_rows"), list):
                return c
        except Exception:
            pass
    or_key = _read_secret("OPENROUTER_API_KEY")
    if not or_key:
        return {"aa_rows": [], "eval_rows": []}
    hdrs = {"Authorization": f"Bearer {or_key}", "User-Agent": BROWSER_UA}
    aa_rows, eval_rows = [], []

    r1 = _smart_get("https://openrouter.ai/api/v1/benchmarks", params={"source": "artificial-analysis"}, timeout=25.0, headers=hdrs)
    if r1:
        try:
            aa_rows = r1.json().get("data") or []
        except Exception:
            pass

    r2 = _smart_get("https://openrouter.ai/api/v1/benchmarks", params={"source": "openrouter"}, timeout=25.0, headers=hdrs)
    if r2:
        try:
            eval_rows = r2.json().get("data") or []
        except Exception:
            pass

    bundle = {"ts": now, "aa_rows": aa_rows, "eval_rows": eval_rows}
    if aa_rows or eval_rows:
        OR_BM_CACHE_FILE.write_text(json.dumps(bundle, ensure_ascii=False), encoding="utf-8")
    return bundle


def find_or_benchmark(model_name: str, or_bm_bundle: dict = None) -> str:
    b = or_bm_bundle if or_bm_bundle is not None else load_or_benchmarks_map(force=False)
    aa_rows = b.get("aa_rows") or []
    eval_rows = b.get("eval_rows") or []
    if not aa_rows and not eval_rows:
        return ""

    target_slug = _canon_slug(model_name)
    want_mmdd = _extract_mmdd(model_name)
    if not target_slug:
        return ""

    def _match_row(permaslug: str):
        ps_low = (permaslug or "").lower()
        ps_base = _canon_slug(ps_low)
        if ps_base != target_slug:
            # Фоллбэк только для gemini-4-hydrogen <-> gemini-hydrogen
            if ps_base != re.sub(r"^gemini-4-", "gemini-", target_slug):
                return None
        m_d = re.search(r"-(20\d{6})$", ps_low)
        d_str = m_d.group(1) if m_d else "00000000"
        mmdd_exact = 1 if (want_mmdd and d_str.endswith(want_mmdd)) else 0
        return (mmdd_exact, d_str)

    parts = []
    # 1) Artificial Analysis (Max/default composite + 6 Capability Indexes)
    aa_cands = []
    for row in aa_rows:
        if not isinstance(row, dict):
            continue
        ps = row.get("model_permaslug") or ""
        ms = _match_row(ps)
        if not ms:
            continue
        has_intel = 1 if isinstance(row.get("intelligence_index"), (int, float)) else 0
        intel_v = float(row.get("intelligence_index") or -1)
        aa_cands.append((ms[0], has_intel, ms[1], intel_v, row))

    if aa_cands:
        aa_cands.sort(key=lambda x: (x[0], x[1], x[2], x[3]), reverse=True)
        top = aa_cands[0][4]
        bits = []
        for k, lbl in (
            ("intelligence_index", "Intel"),
            ("engineering_index", "Eng"),
            ("economics_index", "Econ"),
            ("finance_and_accounting_index", "Fin"),
            ("strategy_and_ops_index", "Strat"),
            ("legal_index", "Legal"),
            ("healthcare_and_medical_index", "Health"),
            ("cyber_index", "Cyber"),
            ("multilingual_index", "Multi"),
            ("decision_index", "Decis"),
        ):
            v = top.get(k)
            if isinstance(v, (int, float)):
                bits.append(f"{lbl} {v:g}")
        if bits:
            dname = (top.get("display_name") or top.get("model_permaslug") or "").replace(" (Max, Default Fallback)", " (Max)")
            parts.append(f"OR-AA [{dname}]: " + ", ".join(bits))

    # 2) OpenRouter evals (GPQA Diamond, HLE-Search, tau-bench, BrowseComp, WideSearch, DSQA)
    ev_lbl_map = {
        "gpqa_diamond": "GPQA",
        "search_hle": "HLE-Search",
        "tau_bench_verified_airline": "tau-bench",
        "search_browsecomp": "BrowseComp",
        "search_dsqa": "DSQA",
        "search_widesearch": "WideSearch",
    }
    ev_best = {}  # benchmark_type -> (mmdd_exact, d_str, acc, cost)
    for row in eval_rows:
        if not isinstance(row, dict):
            continue
        ps = row.get("model_permaslug") or ""
        ms = _match_row(ps)
        if not ms:
            continue
        btype = row.get("benchmark_type") or ""
        acc = row.get("accuracy")
        if not btype or not isinstance(acc, (int, float)):
            continue
        cand = (ms[0], ms[1], float(acc), row.get("avg_cost_per_task"))
        prev = ev_best.get(btype)
        if not prev or (cand[0], cand[1]) > (prev[0], prev[1]):
            ev_best[btype] = cand

    if ev_best:
        ev_bits = []
        for bt in ("gpqa_diamond", "search_hle", "tau_bench_verified_airline", "search_browsecomp", "search_dsqa", "search_widesearch"):
            if bt in ev_best:
                _, _, acc, c_task = ev_best[bt]
                lbl = ev_lbl_map.get(bt, bt)
                s_item = f"{lbl} {acc * 100:.1f}%"
                if bt == "gpqa_diamond" and isinstance(c_task, (int, float)) and c_task > 0:
                    s_item += f" (${c_task:.3f}/запр)"
                ev_bits.append(s_item)
        if ev_bits:
            parts.append("OR-Eval: " + ", ".join(ev_bits))

    return " ;; ".join(parts)


# --- 2. ARTIFICIAL ANALYSIS API v2 (скорость t/s + локальные модели вроде muse-glimmer-1.5, qwen3.5:9b) ---
def _format_aa_item(it: dict, ver: str = "", slug: str = "") -> str:
    bits = []
    hdr = f"AA v{ver}" if ver else "AA"
    if slug:
        hdr += f" [{slug}]"
    evals = it.get("evaluations") if isinstance(it.get("evaluations"), dict) else {}
    for key, lbl in (
        ("artificial_analysis_intelligence_index", "Intel"),
        ("artificial_analysis_engineering_index", "Eng"),
        ("artificial_analysis_economics_index", "Econ"),
        ("artificial_analysis_finance_and_accounting_index", "Fin"),
        ("artificial_analysis_strategy_and_ops_index", "Strat"),
        ("artificial_analysis_legal_index", "Legal"),
        ("artificial_analysis_healthcare_and_medical_index", "Health"),
    ):
        v = evals.get(key)
        if isinstance(v, (int, float)):
            bits.append(f"{lbl} {v:g}")

    pr = it.get("pricing") if isinstance(it.get("pricing"), dict) else {}
    pi, po = pr.get("price_1m_input_tokens"), pr.get("price_1m_output_tokens")
    if isinstance(pi, (int, float)) and isinstance(po, (int, float)):
        bits.append(f"${pi:g}/${po:g}")

    pv3 = it.get("performance_v3") if isinstance(it.get("performance_v3"), dict) else {}
    spd = None
    for src, k in (
        (pv3, "mean_output_tokens_per_second"),
        (pv3, "output_tokens_per_second"),
        (pv3, "median_output_tokens_per_second"),
        (it, "median_output_tokens_per_second"),
    ):
        v = src.get(k)
        if isinstance(v, (int, float)) and v > 0:
            spd = v
            break
    if spd is not None:
        bits.append(f"{spd:.0f} t/s")
    return f"{hdr}: " + ", ".join(bits) if bits else ""


def load_aa_models_map(force: bool = False) -> dict:
    now = time.time()
    if not force and AA_CACHE_FILE.exists():
        try:
            c = json.loads(AA_CACHE_FILE.read_text(encoding="utf-8"))
            if (now - float(c.get("ts") or 0)) < API_CACHE_TTL_SEC and isinstance(c.get("models"), dict) and len(c["models"]) > 150:
                return c["models"]
        except Exception:
            pass
    api_key = _read_secret("AA_API_KEY")
    if not api_key:
        return {}
    out = {}
    hdrs = {"User-Agent": BROWSER_UA, "x-api-key": api_key}
    for page in range(1, 15):
        r = _smart_get(f"https://artificialanalysis.ai/api/v2/language/models/free?page={page}", timeout=25.0, headers=hdrs)
        if not r:
            break
        try:
            payload = r.json()
        except Exception:
            break
        ver = str(payload.get("intelligence_index_version") or "")
        for it in (payload.get("data") or []):
            if not isinstance(it, dict):
                continue
            slug = str(it.get("slug") or it.get("name") or "").strip()
            if not slug:
                continue
            ftxt = _format_aa_item(it, ver=ver, slug=slug)
            if not ftxt:
                continue
            ev = it.get("evaluations") if isinstance(it.get("evaluations"), dict) else {}
            intel = ev.get("artificial_analysis_intelligence_index")
            nk = re.sub(r"[^a-z0-9]+", "", slug.lower())
            out[nk] = {
                "name": it.get("name") or slug,
                "slug": slug,
                "intel": float(intel) if isinstance(intel, (int, float)) else None,
                "text": ftxt,
            }
        pag = payload.get("pagination") if isinstance(payload.get("pagination"), dict) else {}
        if not bool(pag.get("has_more", payload.get("has_more", False))):
            break
    if out:
        AA_CACHE_FILE.write_text(json.dumps({"ts": now, "models": out}, ensure_ascii=False), encoding="utf-8")
    return out


def _aa_effort_rank(slug_low: str) -> int:
    if "non-reasoning" in slug_low or "nonreasoning" in slug_low:
        return -3
    if re.search(r"(?:^|-)max(?:$|-)", slug_low):
        return 6
    if re.search(r"(?:^|-)xhigh(?:$|-)", slug_low):
        return 5
    if re.search(r"(?:^|-)high(?:$|-)", slug_low):
        return 4
    if re.search(r"(?:^|-)medium(?:$|-)", slug_low):
        return 2
    if re.search(r"(?:^|-)low(?:$|-)", slug_low):
        return 1
    if re.search(r"(?:^|-)minimal(?:$|-)", slug_low):
        return 0
    return 3


def find_aa_benchmark(model_name: str, aa_map: dict = None) -> str:
    amap = aa_map if aa_map is not None else load_aa_models_map(force=False)
    if not amap:
        return ""
    cslug = _canon_slug(model_name).lower()
    if not cslug:
        return ""
    base_dash = re.sub(r"[^a-z0-9]+", "-", cslug).strip("-")
    if not base_dash:
        return ""
    allowed_suffix = re.compile(
        r"^(?:" + re.escape(base_dash) + r")(?:-?(?:max|xhigh|high|medium|low|minimal|reasoning|non-reasoning|instruct|it|preview|chat|\d{4}))*$",
        re.I,
    )
    candidates = []
    for v in amap.values():
        sl_dash = re.sub(r"[^a-z0-9]+", "-", (v.get("slug") or "").lower()).strip("-")
        if sl_dash == base_dash or allowed_suffix.match(sl_dash):
            has_intel = 1 if v.get("intel") is not None else 0
            eff = _aa_effort_rank(sl_dash)
            exact_bonus = 1 if (sl_dash == base_dash or sl_dash.startswith(base_dash + "-")) else 0
            candidates.append((has_intel, eff, exact_bonus, float(v.get("intel") or -1.0), -len(sl_dash), v))

    if not candidates:
        alt = re.sub(r"^gemini-4-", "gemini-", base_dash)
        if alt != base_dash:
            return find_aa_benchmark(alt, aa_map=amap)
        return ""
    candidates.sort(key=lambda x: (x[0], x[1], x[2], x[3], x[4]), reverse=True)
    return candidates[0][5]["text"]


# --- 3. ЧИСТЫЙ ПАРСЕР HUGGING FACE README (HTML <tr> + Markdown таблицы) ---
def _clean_cell_text(s: str) -> str:
    t = html.unescape(re.sub(r"<[^>]+>", " ", s or ""))
    t = re.sub(r"[*`]+", "", t)
    return re.sub(r"\s+", " ", t).strip()


def _hf_readme_bench(repo_id: str) -> str:
    if not repo_id or "/" not in repo_id:
        return ""
    base_repo = re.sub(r"[-_](?:GGUF|MLX|AWQ|EXL2|FP8|GPTQ)$", "", repo_id, flags=re.I)
    repos = [base_repo, repo_id] if base_repo != repo_id else [repo_id]

    bench_re = re.compile(
        r"\b(terminal-?bench|swe-?bench|deepswe|gpqa|aime|hmmt|imo|hle|frontiermath|livecodebench|mmlu-?pro|math-?500|critpt|gdp\.pdf|ifeval|bfcl|arc-?agi|officeqa)\b",
        re.I,
    )
    noise_re = re.compile(r"(gguf|gib|mib|vram|quantiz|bits per|q4_k|q6_k|q8_0|bf16|fp16|download|ollama run|breakthroughs|unlocks)", re.I)

    for rp in repos:
        r = _smart_get(f"https://huggingface.co/{rp}/raw/main/README.md", timeout=14.0, prefer_throne=True)
        if not r:
            continue
        md = r.text[:60000]
        pairs = []
        seen_names = set()

        # 3a. HTML таблицы <tr><td>Название</td><td>Оценка</td>...</tr>
        for tr in re.findall(r"<tr[^>]*>.*?</tr>", md, re.S | re.I):
            cells = [_clean_cell_text(c) for c in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", tr, re.S | re.I)]
            if len(cells) < 2:
                continue
            name, score = cells[0], cells[1]
            if not name or len(name) > 40 or noise_re.search(name) or not bench_re.search(name):
                continue
            if re.fullmatch(r"[\d.,]+%?", score):
                nl = name.lower()
                if nl not in seen_names:
                    seen_names.add(nl)
                    pairs.append(f"{name}: {score}")

        # 3b. Markdown таблицы | Название | Оценка | ... |
        if not pairs:
            for ln in md.splitlines():
                s = ln.strip()
                if not s.startswith("|") or noise_re.search(s) or re.match(r"^\|\s*[-:]+", s):
                    continue
                cells = [_clean_cell_text(c) for c in s.strip("|").split("|")]
                if len(cells) < 2:
                    continue
                name, score = cells[0], cells[1]
                if not name or len(name) > 40 or not bench_re.search(name):
                    continue
                m_sc = re.search(r"\b\d{1,3}(?:\.\d+)?%?\b", score)
                if m_sc and len(score) <= 18:
                    nl = name.lower()
                    if nl not in seen_names:
                        seen_names.add(nl)
                        pairs.append(f"{name}: {m_sc.group(0)}")

        if pairs:
            return "HF: " + ", ".join(pairs[:12])[:600]
    return ""


def fetch_model_bench_snippet(display_name: str, or_info: dict = None, hf_repo: str = "", aa_map: dict = None, or_bm_bundle: dict = None):
    chunks = []
    if or_info:
        pr = or_info.get("pricing") or {}
        try:
            p_in = float(pr.get("prompt") or 0) * 1e6
            p_out = float(pr.get("completion") or 0) * 1e6
            ctx = int(or_info.get("context_length") or 0)
            arch = (or_info.get("architecture") or {}).get("input_modalities") or []
            vis = "Vision" if "image" in arch else "text"
            chunks.append(f"OR: ${p_in:g}/${p_out:g} per 1M, ctx {ctx//1000 if ctx else '?'}k, {vis}")
        except Exception:
            pass

    or_bm_txt = find_or_benchmark(display_name, or_bm_bundle=or_bm_bundle)
    if or_bm_txt:
        chunks.append(or_bm_txt)

    aa_txt = find_aa_benchmark(display_name, aa_map=aa_map)
    if aa_txt:
        # Если OR-AA уже вывел Intel, оставляем из AA v2 скорость/цену без лишнего дубля
        if "OR-AA [" in or_bm_txt:
            m_tail = re.search(r"(\d+\s*t/s)", aa_txt)
            if m_tail:
                chunks.append(f"Speed: {m_tail.group(1)}")
        else:
            chunks.append(aa_txt)

    if hf_repo:
        hf_b = _hf_readme_bench(hf_repo)
        if hf_b:
            chunks.append(hf_b)

    return " ;; ".join(chunks)[:1200], ""


def list_cached_benchmarks() -> list:
    prof = load_radar_profile()
    targets = _extract_model_tokens_from_profile(prof)
    with _get_db() as con:
        rows = {r["model_key"]: dict(r) for r in con.execute("SELECT * FROM model_benchmarks_cache").fetchall()}
    out = []
    seen = set()
    for t in targets:
        mk = t["model_key"]
        seen.add(mk)
        r = rows.get(mk) or {}
        ts = float(r.get("updated_ts") or 0)
        out.append({
            "model_key": mk, "model_id": t["model_id"], "display_name": t["display_name"],
            "kind": t["kind"], "bench_text": r.get("bench_text") or "", "manual_note": r.get("manual_note") or "",
            "updated_msk": dt.datetime.fromtimestamp(ts, TZ_MSK).strftime("%d.%m %H:%M") if ts else "",
            "stale": (time.time() - ts) > BENCH_TTL_SEC,
        })
    for mk, r in rows.items():
        if mk not in seen and (r.get("manual_note") or "").strip():
            ts = float(r.get("updated_ts") or 0)
            out.append({
                "model_key": mk, "model_id": r["model_id"], "display_name": r["display_name"],
                "kind": r["kind"], "bench_text": r.get("bench_text") or "", "manual_note": r.get("manual_note") or "",
                "updated_msk": dt.datetime.fromtimestamp(ts, TZ_MSK).strftime("%d.%m %H:%M") if ts else "",
                "stale": False,
            })
    return out


def save_manual_benchmark_note(model_key: str, manual_note: str, model_id: str = "", display_name: str = "", kind: str = "agent"):
    mk = (model_key or "").strip().lower()
    if not mk:
        raise ValueError("Пустой model_key")
    with _get_db() as con:
        ex = con.execute("SELECT model_key FROM model_benchmarks_cache WHERE model_key=?", (mk,)).fetchone()
        if ex:
            con.execute("UPDATE model_benchmarks_cache SET manual_note=? WHERE model_key=?", ((manual_note or "").strip()[:800], mk))
        else:
            con.execute(
                "INSERT INTO model_benchmarks_cache (model_key, model_id, display_name, kind, bench_text, manual_note, updated_ts) VALUES (?, ?, ?, ?, '', ?, 0)",
                (mk, model_id or mk, display_name or mk, kind, (manual_note or "").strip()[:800]),
            )
        con.commit()


def refresh_stack_benchmarks(force: bool = False, or_by_id: dict = None) -> dict:
    prof = load_radar_profile()
    targets = _extract_model_tokens_from_profile(prof)
    now = time.time()

    with _get_db() as con:
        cached = {r["model_key"]: dict(r) for r in con.execute("SELECT * FROM model_benchmarks_cache").fetchall()}
        valid_keys = {t["model_key"] for t in targets}
        for old_k, old_r in list(cached.items()):
            ck = _canon_slug(old_k)
            if old_k != ck and ck in valid_keys:
                old_note = (old_r.get("manual_note") or "").strip()
                if old_note:
                    cur_r = cached.get(ck)
                    if cur_r and not (cur_r.get("manual_note") or "").strip():
                        con.execute("UPDATE model_benchmarks_cache SET manual_note=? WHERE model_key=?", (old_note, ck))
                con.execute("DELETE FROM model_benchmarks_cache WHERE model_key=?", (old_k,))
            elif old_k not in valid_keys and not (old_r.get("manual_note") or "").strip():
                con.execute("DELETE FROM model_benchmarks_cache WHERE model_key=?", (old_k,))
        con.commit()
        cached = {r["model_key"]: dict(r) for r in con.execute("SELECT * FROM model_benchmarks_cache").fetchall()}

    need = [t for t in targets if force or (now - float((cached.get(t["model_key"]) or {}).get("updated_ts") or 0)) > BENCH_TTL_SEC]
    if not need:
        with_d = sum(1 for t in targets if (cached.get(t["model_key"]) or {}).get("bench_text") or (cached.get(t["model_key"]) or {}).get("manual_note"))
        return {"updated": 0, "with_data": with_d, "total": len(targets), "aa_loaded": 0, "warning": ""}

    if or_by_id is None:
        r = _smart_get("https://openrouter.ai/api/v1/models", timeout=25.0, prefer_throne=True)
        or_by_id = {}
        if r:
            try:
                for m in (r.json().get("data") or []):
                    if m.get("id"):
                        or_by_id[m["id"]] = m
            except Exception:
                pass

    or_bm_bundle = load_or_benchmarks_map(force=force)
    aa_map = load_aa_models_map(force=force)

    updated = 0
    for t in need:
        mk = t["model_key"]
        or_info = or_by_id.get(t["or_candidate"]) if t["or_candidate"] else None
        if not or_info and t["model_id"].lower() in or_by_id:
            or_info = or_by_id[t["model_id"].lower()]
        txt, _ = fetch_model_bench_snippet(t["display_name"], or_info=or_info, hf_repo=t["hf_repo"], aa_map=aa_map, or_bm_bundle=or_bm_bundle)
        with _get_db() as con:
            ex = con.execute("SELECT manual_note FROM model_benchmarks_cache WHERE model_key=?", (mk,)).fetchone()
            keep_note = ex["manual_note"] if ex else ""
            con.execute(
                """INSERT OR REPLACE INTO model_benchmarks_cache
                   (model_key, model_id, display_name, kind, bench_text, manual_note, updated_ts)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (mk, t["model_id"], t["display_name"], t["kind"], txt, keep_note, time.time()),
            )
            con.commit()
        if txt:
            updated += 1

    b_after = list_cached_benchmarks()
    with_d = sum(1 for b in b_after if (b.get("bench_text") or "").strip() or (b.get("manual_note") or "").strip())
    warn = ""
    if not or_bm_bundle.get("aa_rows") and not aa_map:
        warn = "Не удалось загрузить ни OpenRouter Benchmarks API, ни Artificial Analysis API."
    return {
        "updated": updated,
        "with_data": with_d,
        "total": len(targets),
        "aa_loaded": len(or_bm_bundle.get("aa_rows") or []) + len(aa_map),
        "warning": warn,
    }


TOOL_GITHUB_REPOS = {
    "opencode": ["anomalyco/opencode"],
    "llama.cpp": ["ggml-org/llama.cpp"],
    "ollama": ["ollama/ollama"],
    "mlx": ["ml-explore/mlx", "ml-explore/mlx-lm"],
    "mlx-lm": ["ml-explore/mlx-lm"],
    "glimmer-serve": ["meta-models/muse-inference"],
    "muse-inference": ["meta-models/muse-inference"],
    "claude code": ["anthropics/claude-code"],
    "claude-code": ["anthropics/claude-code"],
}
TOOLS_CACHE_FILE = HOME / "tools_releases_cache.json"
TOOLS_SEEN_FILE = HOME / "tools_seen_tags.json"


def _clean_gh_body(body: str, max_len: int = 240) -> str:
    if not body:
        return ""
    lines = []
    for raw_ln in body.splitlines():
        s = raw_ln.strip()
        if not s or s.startswith(("![", "[![", "---", "<!--")):
            continue
        if re.match(r"^#+\s*(full changelog|contributors|downloads|new contributors)", s, re.I):
            break
        if re.match(r"^#+\s*(highlights|overview|what's changed|features|changes)\s*$", s, re.I):
            continue
        s = re.sub(r"\s+by\s+@\S+\s+in\s+https?://\S+", "", s)
        s = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", s)
        s = re.sub(r"https?://\S+", "", s)
        s = re.sub(r"[\(\[]\s*#\d+\s*[\)\]]", "", s)
        s = re.sub(r"\(\s*\)", "", s)
        s = re.sub(r"^(?:#+\s*|[-*•]\s*)", "", s)
        s = re.sub(r"\s+", " ", s).strip(" |;:(")
        if len(s) < 10:
            continue
        lines.append(s)
        if sum(len(x) for x in lines) >= max_len or len(lines) >= 3:
            break
    out = "; ".join(lines)
    return (out[:max_len].rsplit(" ", 1)[0] + "…") if len(out) > max_len else out


def _fetch_gh_repo_latest(repo: str):
    hdrs = {
        "User-Agent": "PersonalDigestRadar/1.0",
        "Accept": "application/vnd.github+json",
    }
    # 1. Пробуем официальный releases/latest
    r = _smart_get(f"https://api.github.com/repos/{repo}/releases/latest", timeout=14.0, headers=hdrs, prefer_throne=True)
    if r:
        try:
            j = r.json()
            tag = (j.get("tag_name") or j.get("name") or "").strip()
            pub = (j.get("published_at") or j.get("created_at") or "").strip()
            url = (j.get("html_url") or f"https://github.com/{repo}/releases").strip()
            summ = _clean_gh_body(j.get("body") or "")
            if tag:
                return {"repo": repo, "tag": tag, "published": pub, "url": url, "summary": summ, "kind": "release"}
        except Exception:
            pass

    # 2. Фоллбэк: если релизов нет (напр. ранний пре-релиз muse-inference), смотрим tags / commits
    r_tags = _smart_get(f"https://api.github.com/repos/{repo}/tags", params={"per_page": 1}, timeout=12.0, headers=hdrs, prefer_throne=True)
    if r_tags:
        try:
            arr = r_tags.json() or []
            if isinstance(arr, list) and arr:
                tag = (arr[0].get("name") or "").strip()
                c_sha = ((arr[0].get("commit") or {}).get("sha") or "")[:7]
                pub, msg = "", f"тег {tag}"
                r_c = _smart_get(f"https://api.github.com/repos/{repo}/commits/{c_sha}", timeout=10.0, headers=hdrs, prefer_throne=True) if c_sha else None
                if r_c:
                    cj = r_c.json()
                    pub = ((cj.get("commit") or {}).get("author") or {}).get("date") or ""
                    msg = (((cj.get("commit") or {}).get("message") or "").splitlines() or [msg])[0][:180]
                if tag:
                    return {"repo": repo, "tag": tag, "published": pub, "url": f"https://github.com/{repo}/releases/tag/{tag}", "summary": msg, "kind": "tag"}
        except Exception:
            pass
    return None


def _iso_age_hours(iso_s: str):
    if not iso_s:
        return None
    try:
        t = dt.datetime.fromisoformat(iso_s.replace("Z", "+00:00"))
        return max(0.0, (dt.datetime.now(dt.timezone.utc) - t).total_seconds() / 3600.0)
    except Exception:
        return None


def fetch_tools_news(tools: list = None, days_label: str = "December 2026", is_dry: bool = False) -> str:
    prof = load_radar_profile()
    tlist = tools if tools is not None else (prof.get("tools") or [])
    if not tlist:
        return ""

    now = time.time()
    gh_cache = {}
    if TOOLS_CACHE_FILE.exists():
        try:
            c = json.loads(TOOLS_CACHE_FILE.read_text(encoding="utf-8"))
            if (now - float(c.get("ts") or 0)) < 6 * 3600 and isinstance(c.get("repos"), dict):
                gh_cache = c["repos"]
        except Exception:
            gh_cache = {}

    seen_tags = {}
    if TOOLS_SEEN_FILE.exists():
        try:
            seen_tags = json.loads(TOOLS_SEEN_FILE.read_text(encoding="utf-8")) or {}
        except Exception:
            seen_tags = {}

    repos_wanted = []
    other_tools = []
    for t in tlist:
        tl = t.strip().lower()
        if tl in TOOL_GITHUB_REPOS:
            for rp_name in TOOL_GITHUB_REPOS[tl]:
                if rp_name not in repos_wanted:
                    repos_wanted.append(rp_name)
        elif tl == "opencode zen":
            continue  # отслеживается вживую через oc_free_live
        else:
            other_tools.append(t.strip())

    fresh_cache = dict(gh_cache)
    cache_dirty = False
    for repo in repos_wanted:
        if repo not in fresh_cache:
            info = _fetch_gh_repo_latest(repo)
            if info:
                fresh_cache[repo] = info
                cache_dirty = True

    if cache_dirty:
        try:
            TOOLS_CACHE_FILE.write_text(json.dumps({"ts": now, "repos": fresh_cache}, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    lines = []
    new_seen = dict(seen_tags)
    for repo in repos_wanted:
        info = fresh_cache.get(repo)
        if not info:
            continue
        tag = info.get("tag") or ""
        pub = (info.get("published") or "")[:10]
        age_h = _iso_age_hours(info.get("published") or "")
        prev_tag = seen_tags.get(repo)
        is_new_tag = (prev_tag is not None and prev_tag != tag)
        is_recent_72h = (age_h is not None and age_h <= 72)
        is_week = (age_h is not None and age_h <= 168)

        if is_new_tag or is_recent_72h:
            badge = "НОВЫЙ РЕЛИЗ"
        elif is_week:
            badge = "недавний"
        else:
            badge = "актуальный"
        summ = f" — {info['summary']}" if info.get("summary") else ""
        lines.append(f"- [{badge}] [`{repo}` **{tag}**]({info['url']}) ({pub or 'дата н/д'}){summ}")
        new_seen[repo] = tag

    if not is_dry and new_seen != seen_tags:
        try:
            TOOLS_SEEN_FILE.write_text(json.dumps(new_seen, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    # Мягкий фоллбэк через SearXNG только для инструментов вне GitHub (например, LM Studio)
    seen_u = set()
    for ot in other_tools[:3]:
        try:
            with httpx.Client(timeout=10.0, trust_env=False) as c:
                r = c.get(SEARX_LOCAL, params={"q": f"{ot} release changelog {days_label}", "format": "json", "language": "en"})
                r.raise_for_status()
                items = r.json().get("results") or []
            for it in items[:2]:
                u = (it.get("url") or "").strip()
                if not u or u in seen_u:
                    continue
                if u.startswith("http:///") or any(bad in u.lower() for bad in ("wikipedia.org", "/download")):
                    continue
                ti = (it.get("title") or "").strip()
                cnt = (it.get("content") or "").strip()
                if ot.lower() not in f"{ti} {cnt}".lower():
                    continue
                seen_u.add(u)
                if cnt:
                    lines.append(f"- [SearXNG · {ot}] [{ti or ot}]({u}): {cnt[:200]}")
        except Exception:
            continue

    return "\n".join(lines[:14])


DEALS_CACHE_FILE = HOME / "deals_news_cache.json"
DEALS_REL_RE = re.compile(
    r"\b(discount|promo|promotion|sale|deal|coupon|free|credit|credits|price|pricing|cheaper|"
    r"subscription|plan|coding plan|tier|limit|limits|quota|terms|tos|policy|allow|allowed|"
    r"ban|banned|block|blocked|restrict|oauth|byok|third[- ]party|antigravity|opencode|zen|"
    r"router|aggregator|openrouter|nanogpt|chutes|synthetic|off|%|refund|deprecated)\b",
    re.I,
)


def fetch_subscriptions_and_deals(watch_terms: list = None, days_back: int = 4, is_dry: bool = False) -> str:
    prof = load_radar_profile()
    terms = watch_terms if watch_terms is not None else (prof.get("subscriptions_watch") or [])
    now = time.time()

    if not is_dry and DEALS_CACHE_FILE.exists():
        try:
            c = json.loads(DEALS_CACHE_FILE.read_text(encoding="utf-8"))
            if (now - float(c.get("ts") or 0)) < 4 * 3600 and c.get("text"):
                return str(c["text"])
        except Exception:
            pass

    cutoff_ts = int(now - max(1, int(days_back)) * 86400)
    items_out = []
    seen_urls = set()
    seen_titles = set()

    def _add(source_lbl: str, title: str, url: str, date_s: str, extra: str = ""):
        ti = re.sub(r"\s+", " ", (title or "").strip())
        if not ti or not url or url in seen_urls:
            return
        tn = re.sub(r"[^a-zа-яё0-9]+", "", ti.lower())
        if tn in seen_titles:
            return
        u_low = url.lower()
        if u_low.startswith("http:///") or any(bad in u_low for bad in ("wikipedia.org", "/download", "amazon.", "ebay.", "openrouter.com.ru", "ru-openrouter.ru")):
            return
        if re.fullmatch(r"https?://(?:www\.)?(?:opencode\.ai|console\.opencode\.ai|openrouter\.ai)(?:/ru)?/?", u_low):
            return
        seen_urls.add(url)
        seen_titles.add(tn)
        ex_s = f" — {extra[:200]}" if extra else ""
        items_out.append(f"- [{source_lbl} · {date_s}] [{ti}]({url}){ex_s}")

    # 1. Hacker News Algolia JSON API (быстро, без капчи, точный фильтр по времени)
    hn_queries = [
        "opencode",
        "openrouter",
        "antigravity",
        "claude code",
        "ai subscription",
        "coding plan",
        "google ai pro",
    ]
    for q in hn_queries:
        r = _smart_get(
            "https://hn.algolia.com/api/v1/search_by_date",
            params={
                "query": q,
                "tags": "story",
                "numericFilters": f"created_at_i>{cutoff_ts}",
                "hitsPerPage": 12,
            },
            timeout=12.0,
            prefer_throne=True,
        )
        if not r:
            continue
        try:
            hits = r.json().get("hits") or []
        except Exception:
            continue
        for h in hits:
            ti = (h.get("title") or "").strip()
            pts = int(h.get("points") or 0)
            cmts = int(h.get("num_comments") or 0)
            if not ti or (pts < 3 and cmts < 2):
                continue
            if not DEALS_REL_RE.search(ti):
                continue
            oid = str(h.get("objectID") or "").strip()
            u = (h.get("url") or "").strip() or (f"https://news.ycombinator.com/item?id={oid}" if oid else "")
            d_s = (h.get("created_at") or "")[:10]
            hn_meta = f"{pts} pts, {cmts} комм."
            if h.get("url") and oid:
                hn_meta += f", HN: https://news.ycombinator.com/item?id={oid}"
            _add("HN", ti, u, d_s, hn_meta)

    # 2. Короткие запросы через SearXNG (bing, en) для акций/скидок/изменений ToS
    month_yr = dt.date.today().strftime("%B %Y")
    sx_queries = [
        f"opencode google subscription antigravity {month_yr}",
        f"openrouter discount promo credits {month_yr}",
        f"ai coding subscription plan deal {month_yr}",
    ]
    if terms:
        custom_bits = [t for t in terms if t.lower() not in {"google ai pro", "antigravity", "opencode zen", "openrouter"}]
        if custom_bits:
            sx_queries.append(f"{custom_bits[0]} {custom_bits[1] if len(custom_bits)>1 else ''} discount promo {month_yr}".strip())

    for sq in sx_queries[:4]:
        try:
            with httpx.Client(timeout=12.0, trust_env=False) as c:
                r = c.get(SEARX_LOCAL, params={"q": sq, "format": "json", "language": "en"})
                r.raise_for_status()
                rows = r.json().get("results") or []
            for it in rows[:4]:
                ti = (it.get("title") or "").strip()
                cnt = (it.get("content") or "").strip()
                u = (it.get("url") or "").strip()
                if not DEALS_REL_RE.search(f"{ti} {cnt}"):
                    continue
                if "2024" in f"{ti} {cnt}" or "2023" in f"{ti} {cnt}":
                    continue
                _add("Web", ti, u, month_yr, cnt)
        except Exception:
            continue
        time.sleep(1.2)

    txt = "\n".join(items_out[:18])
    if txt and not is_dry:
        try:
            DEALS_CACHE_FILE.write_text(json.dumps({"ts": now, "text": txt}, ensure_ascii=False), encoding="utf-8")
        except Exception:
            pass
    return txt


def build_radar_profile_prompt_context() -> str:
    prof = load_radar_profile()
    benches = {b["model_key"]: b for b in list_cached_benchmarks()}

    def _bench_for(raw_id: str) -> str:
        parts = []
        for p in re.split(r"[,;]+", raw_id or ""):
            mk, _, _, _, _ = _clean_model_lookup(p.strip())
            b = benches.get(mk)
            if not b:
                continue
            bits = []
            if (b.get("manual_note") or "").strip():
                bits.append(f"эталон вручную: {b['manual_note'].strip()}")
            if (b.get("bench_text") or "").strip():
                bits.append(b["bench_text"][:500])
            if bits:
                parts.append(f"[{p.strip()}: {' | '.join(bits)}]")
        return " ".join(parts)

    lines = ["=== МОИ ТЕКУЩИЕ АГЕНТЫ, МОДЕЛИ И РОЛИ ==="]
    for ag in prof.get("agents") or []:
        b_str = _bench_for(ag["model"])
        lines.append(
            f"- Агент `{ag['role']}` ({ag['machine']}, {ag['provider_note']}) → `{ag['model']}`\n"
            f"  Зачем: {ag['purpose']}\n"
            f"  Бенчмарки роли: {ag['benchmarks']}" + (f"\n  Кэш метрик: {b_str}" if b_str else "")
        )

    if prof.get("browser_models"):
        lines.append("\n=== БРАУЗЕР / ВНЕШНИЕ ПОДПИСКИ ===")
        for bm in prof["browser_models"]:
            b_str = _bench_for(bm["model"])
            lines.append(f"- {bm['role']} → `{bm['model']}` | Зачем: {bm['purpose']} | Бенчмарки: {bm['benchmarks']}" + (f" | Кэш: {b_str}" if b_str else ""))

    lines.append("\n=== УЖЕ УСТАНОВЛЕННЫЕ ЛОКАЛЬНЫЕ МОДЕЛИ ===")
    for lm in prof.get("local_models") or []:
        b_str = _bench_for(lm["model"])
        lines.append(f"- [{lm['machine']}] `{lm['model']}` ({lm['quant']}) — {lm['role']}" + (f" | Кэш: {b_str}" if b_str else ""))

    if prof.get("tools"):
        lines.append("\n=== ОТСЛЕЖИВАЕМЫЕ ИИ-ИНСТРУМЕНТЫ ===\n- " + ", ".join(prof["tools"]))

    if prof.get("subscriptions_watch"):
        lines.append("\n=== ПОДПИСКИ, УСЛОВИЯ И АГРЕГАТОРЫ (ЧТО МОНИТОРИМ) ===\n- " + ", ".join(prof["subscriptions_watch"]))

    if prof.get("preferences"):
        lines.append("\n=== ПРАВИЛА ПРИНЯТИЯ РЕШЕНИЙ ===\n" + prof["preferences"])

    return "\n".join(lines)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "refresh":
        print(json.dumps(refresh_stack_benchmarks(force=True), ensure_ascii=False, indent=2))
    elif len(sys.argv) > 1 and sys.argv[1] == "dump":
        print(build_radar_profile_prompt_context())
    elif len(sys.argv) > 1 and sys.argv[1] == "tools":
        print(fetch_tools_news(is_dry=True))
    elif len(sys.argv) > 1 and sys.argv[1] == "deals":
        print(fetch_subscriptions_and_deals(is_dry=True))
