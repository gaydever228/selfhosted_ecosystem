#!/usr/bin/env python3
import datetime as dt, json, os, pathlib, re, sqlite3, subprocess, sys, zoneinfo

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "seen.db"
SYSTEMD_DIR = pathlib.Path.home() / ".config" / "systemd" / "user"
TIMER_STAMPS_DIR = pathlib.Path.home() / ".local" / "share" / "systemd" / "timers"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))
TZ_LA = zoneinfo.ZoneInfo("America/Los_Angeles")

DAY_ORDER = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
DAY_TO_PY = {d: i for i, d in enumerate(DAY_ORDER)}

SLOT_META = {
    "morning": {"title": "Утренний (Новости, Хабр, Техника, N+1, ИИ-радар)", "rand_sec": 300},
    "midday":  {"title": "Дневной математический (arXiv, авторы и цитаты)", "rand_sec": 600},
    "evening": {"title": "Вечерний культурный (Кино, Музыка, радар релизов)", "rand_sec": 600},
}


def default_hunter_config():
    return {
        "enabled": True,
        "free_elite_only": True,
        "interval_min": 30,
        "window_start": "19:00",
        "window_end": "17:00",
        "all_day": False,
        "dedicated_04": True,
        "pdf_fallback_hour": 6,
    }


def default_routines_config():
    return {
        "night_cards": {
            "enabled": True,
            "time": "04:00",
            "days": list(DAY_ORDER),
        },
        "db_maintenance": {
            "enabled": True,
            "time": "03:30",
            "days": list(DAY_ORDER),
            "vacuum_day": "Sun",
        },
    }


def default_schedule():
    return {
        "paused": False,
        "hunter_enabled": True,
        "hunter": default_hunter_config(),
        "routines": default_routines_config(),
        "slots": {
            "morning": {
                "enabled": True,
                "paused": False,
                "days": {
                    "Mon": {"on": True,  "time": "08:30"},
                    "Tue": {"on": True,  "time": "09:30"},
                    "Wed": {"on": True,  "time": "08:30"},
                    "Thu": {"on": True,  "time": "09:30"},
                    "Fri": {"on": True,  "time": "07:30"},
                    "Sat": {"on": True,  "time": "09:30"},
                    "Sun": {"on": True,  "time": "09:30"},
                },
            },
            "midday": {
                "enabled": True,
                "paused": False,
                "days": {
                    "Mon": {"on": False, "time": "13:30"},
                    "Tue": {"on": False, "time": "13:30"},
                    "Wed": {"on": False, "time": "13:30"},
                    "Thu": {"on": False, "time": "13:30"},
                    "Fri": {"on": False, "time": "13:30"},
                    "Sat": {"on": True,  "time": "13:30"},
                    "Sun": {"on": False, "time": "13:30"},
                },
            },
            "evening": {
                "enabled": True,
                "paused": False,
                "days": {d: {"on": True, "time": "19:30"} for d in DAY_ORDER},
            },
        },
    }


def _get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT)")
    return con


def _clean_time(val: str, fallback: str) -> str:
    s = str(val or "").strip()
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", s)
    if not m:
        return fallback
    hh, mm = int(m.group(1)), int(m.group(2))
    if 0 <= hh <= 23 and 0 <= mm <= 59:
        return f"{hh:02d}:{mm:02d}"
    return fallback


def _clean_days_list(raw_days, fallback):
    if not isinstance(raw_days, list):
        return list(fallback)
    valid = [d for d in DAY_ORDER if d in raw_days]
    return valid


def normalize_schedule(raw: dict) -> dict:
    base = default_schedule()
    if not isinstance(raw, dict):
        return base
    legacy_global_paused = bool(raw.get("paused", False))
    bh = default_hunter_config()
    rh = raw.get("hunter") if isinstance(raw.get("hunter"), dict) else {}
    iv = int(rh.get("interval_min", bh["interval_min"]) or 30)
    if iv not in {10, 15, 20, 30, 60}:
        iv = 30
    h_en = bool(rh["enabled"]) if "enabled" in rh else bool(raw.get("hunter_enabled", True))

    br = default_routines_config()
    rr = raw.get("routines") if isinstance(raw.get("routines"), dict) else {}
    r_nc = rr.get("night_cards") if isinstance(rr.get("night_cards"), dict) else {}
    r_db = rr.get("db_maintenance") if isinstance(rr.get("db_maintenance"), dict) else {}

    nc_enabled = bool(r_nc["enabled"]) if "enabled" in r_nc else bool(rh.get("dedicated_04", br["night_cards"]["enabled"]))
    v_day = str(r_db.get("vacuum_day") or br["db_maintenance"]["vacuum_day"]).strip()
    if v_day not in DAY_ORDER:
        v_day = "Sun"

    routines_clean = {
        "night_cards": {
            "enabled": nc_enabled,
            "time": _clean_time(r_nc.get("time"), br["night_cards"]["time"]),
            "days": _clean_days_list(r_nc.get("days"), br["night_cards"]["days"]),
        },
        "db_maintenance": {
            "enabled": bool(r_db.get("enabled", br["db_maintenance"]["enabled"])),
            "time": _clean_time(r_db.get("time"), br["db_maintenance"]["time"]),
            "days": _clean_days_list(r_db.get("days"), br["db_maintenance"]["days"]),
            "vacuum_day": v_day,
        },
    }

    hunter_clean = {
        "enabled": h_en,
        "free_elite_only": bool(rh.get("free_elite_only", bh["free_elite_only"])),
        "interval_min": iv,
        "window_start": _clean_time(rh.get("window_start"), bh["window_start"]),
        "window_end": _clean_time(rh.get("window_end"), bh["window_end"]),
        "all_day": bool(rh.get("all_day", bh["all_day"])),
        "dedicated_04": nc_enabled,
        "pdf_fallback_hour": max(0, min(23, int(rh.get("pdf_fallback_hour", bh["pdf_fallback_hour"])))),
    }

    out = {
        "paused": False,
        "hunter_enabled": h_en,
        "hunter": hunter_clean,
        "routines": routines_clean,
        "slots": {},
    }
    raw_slots = raw.get("slots") if isinstance(raw.get("slots"), dict) else {}
    for sk, bslot in base["slots"].items():
        rs = raw_slots.get(sk) if isinstance(raw_slots.get(sk), dict) else {}
        rdays = rs.get("days") if isinstance(rs.get("days"), dict) else {}
        days_clean = {}
        for d in DAY_ORDER:
            bd = bslot["days"][d]
            rd = rdays.get(d) if isinstance(rdays.get(d), dict) else {}
            days_clean[d] = {
                "on": bool(rd.get("on", bd["on"])),
                "time": _clean_time(rd.get("time"), bd["time"]),
            }
        slot_paused = bool(rs["paused"]) if "paused" in rs else legacy_global_paused
        out["slots"][sk] = {
            "enabled": bool(rs.get("enabled", bslot["enabled"])),
            "paused": slot_paused,
            "days": days_clean,
        }
    out["paused"] = all(out["slots"][sk]["paused"] for sk in ("morning", "midday", "evening"))
    return out


def load_digest_schedule() -> dict:
    with _get_db() as con:
        row = con.execute("SELECT v FROM state WHERE k='digest_schedule'").fetchone()
    if row and row["v"]:
        try:
            return normalize_schedule(json.loads(row["v"]))
        except Exception:
            pass
    return default_schedule()


def is_slot_paused(slot_name: str) -> bool:
    cfg = load_digest_schedule()
    if slot_name not in cfg["slots"]:
        return bool(cfg.get("paused", False))
    sl = cfg["slots"][slot_name]
    return bool(sl.get("paused", False)) or (not bool(sl.get("enabled", True)))


def is_digest_paused() -> bool:
    cfg = load_digest_schedule()
    return all(is_slot_paused(sk) for sk in ("morning", "midday", "evening"))


def get_slot_weekdays() -> dict:
    cfg = load_digest_schedule()
    res = {}
    for sk in ("morning", "midday", "evening"):
        sl = cfg["slots"][sk]
        if not sl["enabled"] or sl["paused"]:
            res[sk] = set()
        else:
            res[sk] = {DAY_TO_PY[d] for d in DAY_ORDER if sl["days"][d]["on"]}
    return res


def _build_oncalendar_lines(days_cfg: dict) -> list:
    by_time = {}
    for d in DAY_ORDER:
        if days_cfg[d]["on"]:
            by_time.setdefault(days_cfg[d]["time"], []).append(d)
    lines = []
    for tm, dlist in sorted(by_time.items()):
        if len(dlist) == 7:
            lines.append(f"OnCalendar=*-*-* {tm}:00")
        else:
            lines.append(f"OnCalendar={','.join(dlist)} *-*-* {tm}:00")
    return lines


def _build_routine_timer_unit(desc: str, time_str: str, days_list: list, rand_sec: int = 30) -> str:
    days_clean = [d for d in DAY_ORDER if d in (days_list or [])]
    if len(days_clean) == 7:
        cal = f"OnCalendar=*-*-* {time_str}:00"
    elif days_clean:
        cal = f"OnCalendar={','.join(days_clean)} *-*-* {time_str}:00"
    else:
        cal = f"OnCalendar=*-*-* {time_str}:00"
    return "\n".join([
        "[Unit]",
        f"Description={desc} (managed by plan.example.com)",
        "",
        "[Timer]",
        cal,
        "Persistent=false",
        f"RandomizedDelaySec={int(rand_sec)}",
        "",
        "[Install]",
        "WantedBy=timers.target",
        "",
    ])


def _build_hunter_unit(morning_slot: dict, hunter_cfg: dict = None) -> str:
    h = {**default_hunter_config(), **(hunter_cfg or {})}
    if h.get("all_day"):
        active_hours = list(range(24))
    else:
        sh = int(str(h.get("window_start") or "19:00")[:2])
        eh = int(str(h.get("window_end") or "17:00")[:2])
        if sh <= eh:
            active_hours = list(range(sh, eh + 1))
        else:
            active_hours = list(range(0, eh + 1)) + list(range(sh, 24))
    active_hours = sorted(set(x for x in active_hours if 0 <= x <= 23)) or list(range(24))

    iv = int(h.get("interval_min") or 30)
    mins_map = {
        10: ["05", "15", "25", "35", "45", "55"],
        15: ["05", "20", "35", "50"],
        20: ["05", "25", "45"],
        30: ["05", "35"],
        60: ["15"],
    }
    mins_list = mins_map.get(iv, ["05", "35"])
    hrs_s = "*" if len(active_hours) == 24 else ",".join(f"{hr:02d}" for hr in active_hours)

    return "\n".join([
        "[Unit]",
        "Description=Flagship AI Hunter (Synced via plan.example.com)",
        "",
        "[Timer]",
        f"OnCalendar=*-*-* {hrs_s}:{','.join(mins_list)}:00",
        "Persistent=false",
        "RandomizedDelaySec=25",
        "",
        "[Install]",
        "WantedBy=timers.target",
        "",
    ])


def _systemctl_user(*args):
    return subprocess.run(["systemctl", "--user", *args], capture_output=True, text=True, timeout=20)


def _clear_slot_stamp(slot_name: str):
    if TIMER_STAMPS_DIR.is_dir():
        st = TIMER_STAMPS_DIR / f"stamp-digest@{slot_name}.timer"
        if st.exists():
            try:
                st.unlink()
            except Exception:
                pass


def _google_quota_reset_msk() -> str:
    now_la = dt.datetime.now(TZ_LA)
    next_mid_la = (now_la + dt.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return next_mid_la.astimezone(TZ_MSK).strftime("%H:%M")


def save_and_apply_digest_schedule(new_raw: dict) -> dict:
    prev = load_digest_schedule()
    cfg = normalize_schedule(new_raw)
    with _get_db() as con:
        con.execute("INSERT OR REPLACE INTO state (k, v) VALUES ('digest_schedule', ?)", (json.dumps(cfg, ensure_ascii=False),))
        con.commit()

    if isinstance(new_raw, dict) and "deadline_notify_hour" in new_raw and new_raw.get("deadline_notify_hour") is not None:
        try:
            import gcal_sync
            gcal_sync.save_plan_settings({"deadline_notify_hour": int(new_raw["deadline_notify_hour"])})
        except Exception:
            pass

    SYSTEMD_DIR.mkdir(parents=True, exist_ok=True)
    slot_active_wanted = {}

    for sk in ("morning", "midday", "evening"):
        sl = cfg["slots"][sk]
        prev_sl = prev["slots"][sk]
        if prev_sl.get("paused") and not sl["paused"]:
            _clear_slot_stamp(sk)

        cal_lines = _build_oncalendar_lines(sl["days"])
        t_unit = f"digest@{sk}.timer"
        if cal_lines:
            content = "\n".join([
                "[Unit]",
                f"Description={SLOT_META[sk]['title']} (managed by plan.example.com)",
                "",
                "[Timer]",
                *cal_lines,
                "Persistent=true",
                f"RandomizedDelaySec={SLOT_META[sk]['rand_sec']}",
                "",
                "[Install]",
                "WantedBy=timers.target",
                "",
            ])
            (SYSTEMD_DIR / t_unit).write_text(content, encoding="utf-8")
        slot_active_wanted[t_unit] = (not sl["paused"]) and bool(sl["enabled"]) and bool(cal_lines)

    (SYSTEMD_DIR / "digest-hunter.timer").write_text(_build_hunter_unit(cfg["slots"]["morning"], cfg.get("hunter")), encoding="utf-8")
    any_slot_on = any(slot_active_wanted.values())
    slot_active_wanted["digest-hunter.timer"] = bool(cfg["hunter_enabled"]) and any_slot_on

    r_nc = cfg["routines"]["night_cards"]
    (SYSTEMD_DIR / "digest-night-cards.timer").write_text(
        _build_routine_timer_unit("Nightly Cards & Waiting Radar", r_nc["time"], r_nc["days"], rand_sec=30),
        encoding="utf-8",
    )
    slot_active_wanted["digest-night-cards.timer"] = bool(r_nc["enabled"]) and bool(r_nc["days"]) and any_slot_on

    r_db = cfg["routines"]["db_maintenance"]
    (SYSTEMD_DIR / "db-maintenance.timer").write_text(
        _build_routine_timer_unit("Nightly SQLite & Cache Maintenance", r_db["time"], r_db["days"], rand_sec=45),
        encoding="utf-8",
    )
    slot_active_wanted["db-maintenance.timer"] = bool(r_db["enabled"]) and bool(r_db["days"])

    _systemctl_user("daemon-reload")

    errors = []
    for unit_name, want_on in slot_active_wanted.items():
        if want_on:
            r = _systemctl_user("enable", "--now", unit_name)
            if r.returncode != 0:
                errors.append(f"{unit_name}: {(r.stderr or r.stdout).strip()}")
            else:
                _systemctl_user("restart", unit_name)
        else:
            r = _systemctl_user("disable", "--now", unit_name)
            if r.returncode != 0 and "not loaded" not in (r.stderr or "").lower():
                errors.append(f"{unit_name}: {(r.stderr or r.stdout).strip()}")

    return {"ok": len(errors) == 0, "errors": errors, **get_digest_status()}


def get_digest_status() -> dict:
    cfg = load_digest_schedule()
    units = [
        "digest@morning.timer",
        "digest@midday.timer",
        "digest@evening.timer",
        "digest-hunter.timer",
        "digest-night-cards.timer",
        "db-maintenance.timer",
        "watchdog.timer",
    ]
    timers = {}
    for u in units:
        act = _systemctl_user("is-active", u).stdout.strip()
        nxt = ""
        if act == "active":
            sh = _systemctl_user("show", u, "-p", "NextElapseUSecRealtime", "--value").stdout.strip()
            if sh and sh != "n/a":
                nxt = sh
        timers[u] = {"active": act == "active", "state": act or "inactive", "next": nxt}

    dl_hour = 9
    try:
        import gcal_sync
        dl_hour = int(gcal_sync.load_plan_settings().get("deadline_notify_hour", 9))
    except Exception:
        pass

    return {
        "config": cfg,
        "timers": timers,
        "deadline_notify_hour": dl_hour,
        "quota_resets": {
            "openrouter_msk": "03:00",
            "google_msk": _google_quota_reset_msk(),
        },
    }


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "status":
        print(json.dumps(get_digest_status(), ensure_ascii=False, indent=2))
    elif len(sys.argv) > 1 and sys.argv[1] == "apply":
        print(json.dumps(save_and_apply_digest_schedule(load_digest_schedule()), ensure_ascii=False, indent=2))
