#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx"]
# ///
import json, os, pathlib, re, subprocess, sys, time
import httpx

STATE_FILE = pathlib.Path.home() / "digest" / "vpn_state.json"
GEMINI_FAIL_COOLDOWN_SEC = 900  # 15 мин пауза между полными сканами, если ни один узел не прошёл


def _autoload_secrets():
    if "THRONE_KEY" in os.environ and "GEMINI_API_KEY" in os.environ:
        return
    env_file = pathlib.Path.home() / ".config" / "digest" / "secrets.env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip("'\""))


_autoload_secrets()


def get_current_profile_id(st=None):
    try:
        if st is None:
            st = tctl_json(["status"], timeout=8)
        prof = st.get("profile")
        if isinstance(prof, dict) and prof.get("id") is not None and prof.get("running", True):
            return int(prof["id"])
        if st.get("state") == "running" and st.get("last_profile_id") is not None:
            return int(st["last_profile_id"])
    except Exception:
        pass
    return None


def log(msg):
    print(f"[Throne-VPN] {msg}", file=sys.stderr, flush=True)


def load_state():
    if STATE_FILE.exists():
        try:
            st = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if time.time() - float(st.get("bad_ts", 0) or 0) > 1500:
                st["bad_pids"] = []
            st.setdefault("bad_pids", [])
            st.setdefault("gemini_fail_until", 0.0)
            return st
        except Exception:
            pass
    return {"bad_pids": [], "bad_ts": time.time(), "last_gemini_pid": None, "gemini_fail_until": 0.0}


def save_state(st):
    try:
        STATE_FILE.write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
    except Exception:
        pass


def mark_current_vpn_bad():
    """Заносит текущий сбойный сервер в чёрный список, чтобы сразу переключиться на другой."""
    st = load_state()
    bad = set(st.get("bad_pids") or [])
    cur = st.get("last_gemini_pid")
    if cur is not None:
        log(f"Сервер id={cur} дал сбой соединения — заношу в чёрный список и ищу другой...")
        bad.add(cur)
    st["bad_pids"] = list(bad)
    st["bad_ts"] = time.time()
    st["last_gemini_pid"] = None
    save_state(st)


def tctl_json(args, timeout=45):
    r = subprocess.run(["thronectl", "--timeout", f"{timeout}s", "--json", *args],
                       capture_output=True, text=True, timeout=timeout + 5)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or r.stdout or f"thronectl code {r.returncode}").strip())
    out = r.stdout.strip()
    return json.loads(out) if out else {}


def tctl_cmd(args, timeout=60):
    r = subprocess.run(["thronectl", "--timeout", f"{timeout}s", *args],
                       capture_output=True, text=True, timeout=timeout + 5)
    return r.returncode == 0


def ensure_proxy_and_route():
    try:
        st = tctl_json(["status"], timeout=10)
        route_str = str(st.get("route") or "")
        if "Bypass Russia" not in route_str and route_str != "2":
            log("Переключаю маршрут Throne на '2 Bypass Russia'...")
            tctl_cmd(["route", "2"], timeout=10)
        if not st.get("system_proxy", True):
            tctl_cmd(["proxy", "on"], timeout=10)
    except Exception:
        tctl_cmd(["route", "2"], timeout=10)
        tctl_cmd(["proxy", "on"], timeout=10)


def get_groups_and_default():
    groups_raw = tctl_json(["groups"])
    groups = groups_raw if isinstance(groups_raw, list) else groups_raw.get("groups", [])
    if not groups:
        raise RuntimeError("В Throne не найдено групп профилей.")

    default_gid = None
    sub_gid = None
    for g in groups:
        gid = g.get("id")
        gname = (g.get("name") or "").lower()
        is_sub = bool(g.get("url") or g.get("subscription") or "sub" in gname or "liberty" in gname)
        if is_sub and sub_gid is None:
            sub_gid = gid
        elif default_gid is None:
            default_gid = gid

    if default_gid is None:
        default_gid = groups[0].get("id")
    if sub_gid is None and len(groups) > 1:
        sub_gid = [g.get("id") for g in groups if g.get("id") != default_gid][0]

    def_profs_raw = tctl_json(["profiles", "--group", str(default_gid)])
    def_profs = def_profs_raw if isinstance(def_profs_raw, list) else def_profs_raw.get("profiles", [])
    default_pid = def_profs[0].get("id") if def_profs else None

    return default_gid, default_pid, sub_gid


def _pick_gemini_probe_key_and_models():
    gem_key = ""
    for env_k in ("GEMINI_API_KEY", "GEMINI_API_KEY_2", "GEMINI_API_KEY_3", "GEMINI_API_KEY_4"):
        v = os.environ.get(env_k, "").strip().strip("'\"")
        if v:
            gem_key = v
            break
    models = []
    casc_f = STATE_FILE.parent / "llm_cascade.json"
    if casc_f.exists():
        try:
            cfg = json.loads(casc_f.read_text(encoding="utf-8"))
            for m in (cfg.get("models") or []):
                if m.get("enabled", True) and m.get("provider") == "google" and m.get("id"):
                    models.append(str(m["id"]).strip())
                    if len(models) >= 2:
                        break
        except Exception:
            pass
    for fb in ("gemini-4-hydrogen", "gemini-3.6-flash"):
        if fb not in models:
            models.append(fb)
    return gem_key, models


def check_gemini_works(timeout=4.5):
    gem_key, probe_models = _pick_gemini_probe_key_and_models()
    if not gem_key:
        return False, "не задан GEMINI_API_KEY"
    try:
        with httpx.Client(timeout=timeout, proxy="http://127.0.0.1:2080") as c:
            for mid in probe_models[:2]:
                url = f"https://generativelanguage.googleapis.com/v1beta/models/{mid}:countTokens?key={gem_key}"
                r = c.post(url, json={"contents": [{"parts": [{"text": "test " * 60}]}]})
                if r.status_code == 200:
                    return True, "200 OK"
                low = (r.text or "").lower()
                if "location is not supported" in low:
                    return False, "геоблок Google (400)"
                if r.status_code == 404:
                    continue
                if r.status_code == 400:
                    return False, "HTTP 400 (не геоблок)"
                return False, f"HTTP {r.status_code}"
            return False, "HTTP 404 (нет модели для пробы)"
    except Exception:
        return False, "таймаут/нет связи"


def check_general_vpn_works(timeout=7.0):
    try:
        with httpx.Client(timeout=timeout, proxy="http://127.0.0.1:2080") as c:
            r = c.get("https://openrouter.ai/api/v1/models")
            return r.status_code == 200
    except Exception:
        return False


def list_sub_candidates(sub_gid, default_pid=None, do_update=False, bad_pids=None):
    bad_pids = bad_pids or set()
    if do_update:
        if default_pid is not None:
            tctl_cmd(["connect", str(default_pid)], timeout=10)
            time.sleep(0.8)
        log(f"Обновляю подписку группы #{sub_gid} (vpn-subscription)...")
        tctl_cmd(["sub", "update", str(sub_gid)], timeout=45)
        log(f"Измеряю пинг серверов в группе #{sub_gid}...")
        tctl_cmd(["test", "--group", str(sub_gid)], timeout=45)
        time.sleep(3.0)

    profs_raw = tctl_json(["profiles", "--group", str(sub_gid)])
    profs = profs_raw if isinstance(profs_raw, list) else profs_raw.get("profiles", [])

    candidates = []
    for p in profs:
        pid = p.get("id")
        if pid in bad_pids:
            continue
        name = p.get("name") or f"id-{pid}"
        if re.search(r"(🇷🇺|\bru\b|russia|россия|мск|спб|moscow)", name, re.I):
            continue
        lat = int(p.get("latency_ms") or 0)
        is_torrent = 1 if "torrent" in name.lower() else 0
        is_dead_lat = 1 if lat < 0 else 0
        lat_key = lat if lat > 0 else 5000
        candidates.append((is_dead_lat, is_torrent, lat_key, lat, pid, name))

    candidates.sort(key=lambda x: (x[0], x[1], x[2]))
    return candidates


def ensure_gemini_vpn(force=False):
    st = load_state()
    now = time.time()
    fail_until = float(st.get("gemini_fail_until") or 0.0)
    if (not force) and fail_until > now:
        rem_min = max(1, int((fail_until - now + 59) / 60))
        log(f"Пауза подбора VPN для Gemini (осталось ~{rem_min} мин после полного отказа) — пропускаю мгновенно.")
        return False

    if (not force) and os.environ.get("RADAR_FAST_TEST") == "1":
        ok, _ = check_gemini_works(timeout=3.5)
        if not ok:
            log("Режим быстрого теста (RADAR_FAST_TEST): пропускаю полный перебор 30 VPN-серверов.")
        return ok

    ensure_proxy_and_route()
    bad_pids = set(st.get("bad_pids") or [])
    cached_pid = st.get("last_gemini_pid")

    # 1. Проверяем сохранённый рабочий узел
    if cached_pid is not None and cached_pid not in bad_pids:
        if get_current_profile_id() == int(cached_pid):
            ok, _ = check_gemini_works(timeout=4.5)
            if ok:
                return True
        log(f"Проверка сохранённого сервера (id={cached_pid})...")
        if tctl_cmd(["connect", str(cached_pid)], timeout=12):
            tctl_cmd(["proxy", "on"], timeout=5)
            time.sleep(1.1)
            ok, reason = check_gemini_works(timeout=4.5)
            if ok:
                st["gemini_fail_until"] = 0.0
                save_state(st)
                log(f"✅ Сервер id={cached_pid} на связи для Gemini!")
                return True
            log(f"Сохранённый сервер id={cached_pid} перестал отвечать ({reason}).")
            bad_pids.add(cached_pid)
            st["bad_pids"] = list(bad_pids)
            st["last_gemini_pid"] = None
            save_state(st)

    try:
        _, default_pid, sub_gid = get_groups_and_default()
    except Exception as e:
        log(f"Не удалось подключиться к Throne API: {e}")
        return False

    if sub_gid is None:
        return False

    # 2. 2 круга по не-RU серверам с бюджетом времени (чтобы не блокировать LLM-лок на 5 мин)
    scan_t0 = time.time()
    max_scan_sec = 210.0 if force else 95.0
    for attempt in (1, 2):
        if (time.time() - scan_t0) >= max_scan_sec:
            log(f"Исчерпан бюджет времени подбора VPN ({int(max_scan_sec)}с) — выхожу на фоллбэк.")
            break
        do_upd = (attempt == 2)
        if do_upd:
            log("Обновление серверов подписки (попытка #2/2)...")
            bad_pids.clear()
        candidates = list_sub_candidates(sub_gid, default_pid=default_pid, do_update=do_upd, bad_pids=bad_pids)
        if (not force) and attempt == 1:
            alive_cands = [c for c in candidates if c[0] == 0]
            if alive_cands:
                candidates = alive_cands
        if not candidates and attempt == 1:
            continue

        log(f"Проверяю не-RU серверы в группе #{sub_gid}: {len(candidates)} шт. (лимит {int(max_scan_sec)}с)")
        for _, _, _, lat, pid, name in candidates:
            if (time.time() - scan_t0) >= max_scan_sec:
                log(f"Достигнут лимит времени подбора VPN ({int(max_scan_sec)}с) — перехожу на OpenRouter/Z.ai.")
                break
            lat_str = f"{lat} ms" if lat > 0 else ("ошибка пинга" if lat < 0 else "пинг н/д")
            log(f"Проверяю сервер для Gemini: [{pid}] {name} ({lat_str})...")
            if not tctl_cmd(["connect", str(pid)], timeout=10):
                continue
            tctl_cmd(["proxy", "on"], timeout=5)
            time.sleep(0.7)
            ok, reason = check_gemini_works(timeout=3.2)
            if ok:
                log(f"✅ Найден рабочий сервер для Gemini: [{pid}] {name} ({lat_str})!")
                st["last_gemini_pid"] = pid
                st["bad_pids"] = list(bad_pids)
                st["gemini_fail_until"] = 0.0
                save_state(st)
                return True
            else:
                log(f"   ↳ Пропуск [{pid}] {name}: {reason}")
                bad_pids.add(pid)

    log(f"❌ Ни один из серверов группы #{sub_gid} не пропустил запрос к Gemini. Пауза {GEMINI_FAIL_COOLDOWN_SEC // 60} мин, возвращаю Default.")
    st["last_gemini_pid"] = None
    st["bad_pids"] = list(bad_pids)
    st["bad_ts"] = time.time()
    st["gemini_fail_until"] = time.time() + GEMINI_FAIL_COOLDOWN_SEC
    save_state(st)
    if default_pid is not None:
        tctl_cmd(["connect", str(default_pid)], timeout=12)
        tctl_cmd(["proxy", "on"], timeout=5)
    return False


def ensure_general_vpn(prefer_default=True):
    ensure_proxy_and_route()
    try:
        _, default_pid, sub_gid = get_groups_and_default()
        status = tctl_json(["status"])
        cur_pid = get_current_profile_id(status)
    except Exception as e:
        log(f"Throne API недоступен: {e}")
        return check_general_vpn_works()

    if prefer_default and default_pid is not None:
        if cur_pid != int(default_pid):
            log(f"Переключаю Throne на основной профиль Default (id={default_pid})...")
            tctl_cmd(["connect", str(default_pid)], timeout=15)
            tctl_cmd(["proxy", "on"], timeout=5)
            time.sleep(1.2)
        if check_general_vpn_works(timeout=7.0):
            return True
        log("⚠️ Первый профиль (Default) не отвечает! Перехожу к резервному профилю vpn-subscription...")
    else:
        if check_general_vpn_works(timeout=7.0):
            return True

    if sub_gid is not None:
        candidates = list_sub_candidates(sub_gid, default_pid=default_pid, do_update=True)
        for _, _, _, lat, pid, name in candidates:
            if tctl_cmd(["connect", str(pid)], timeout=12):
                tctl_cmd(["proxy", "on"], timeout=5)
                time.sleep(1.1)
                if check_general_vpn_works(timeout=6.0):
                    log(f"✅ Подключён рабочий резервный сервер: [{pid}] {name}!")
                    return True
    return False


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "general"
    if mode == "gemini":
        ok = ensure_gemini_vpn(force=True)
        print("Gemini VPN ready:", ok)
        sys.exit(0 if ok else 1)
    else:
        ok = ensure_general_vpn(prefer_default=True)
        print("General VPN ready:", ok)
        sys.exit(0 if ok else 1)
