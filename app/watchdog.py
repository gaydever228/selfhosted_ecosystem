#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx"]
# ///
import json, os, pathlib, shutil, subprocess, sys, time, urllib.parse
import httpx

STATE_FILE = pathlib.Path.home() / "digest" / "watchdog_state.json"
EXPECTED_CONTAINERS = {
    "continuwuity", "coturn", "livekit", "matrix-rtc",
    "pingvin-share", "searxng", "vaultwarden", "beszel", "beszel-agent"
}
EXPECTED_USER_SERVICES = {"papers-web.service", "culture-web.service", "obsidian-bot.service", "plan-web.service", "grades-web.service"}

def send_matrix(msg):
    hs = os.environ["MATRIX_HS"].rstrip("/")
    token = os.environ["MATRIX_TOKEN"]
    room = os.environ.get("MATRIX_LOGS_ROOM", os.environ["MATRIX_ROOM"]).strip("'\"")
    url = f"{hs}/_matrix/client/v3/rooms/{urllib.parse.quote(room, safe='')}/send/m.room.message/{time.time_ns()}"
    with httpx.Client(timeout=20, trust_env=False) as c:
        c.put(url, json={"msgtype": "m.text", "body": msg}, headers={"Authorization": f"Bearer {token}"})

def check_issues():
    issues = []
    temps = []
    for z in pathlib.Path("/sys/class/thermal").glob("thermal_zone*/temp"):
        try:
            temps.append(int(z.read_text()) / 1000)
        except Exception:
            pass
    if temps and max(temps) > 76:
        issues.append(f"Высокая температура CPU: {max(temps):.0f} °C")

    try:
        meminfo = pathlib.Path("/proc/meminfo").read_text()
        for line in meminfo.splitlines():
            if line.startswith("MemAvailable:"):
                avail_mb = int(line.split()[1]) / 1024
                if avail_mb < 450:
                    issues.append(f"Мало свободной ОЗУ: {avail_mb:.0f} МБ")
    except Exception:
        pass

    free_gb = shutil.disk_usage("/").free / 1e9
    if free_gb < 15:
        issues.append(f"Мало места на диске: осталось {free_gb:.1f} ГБ")

    bat = pathlib.Path("/sys/class/power_supply/BAT0")
    try:
        status = (bat / "status").read_text().strip()
        cap = int((bat / "capacity").read_text().strip())
        if status == "Discharging" and cap < 90:
            issues.append(f"Пропало питание 220В (работа от батареи)! Заряд: {cap}%")
    except Exception:
        pass

    try:
        r = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True)
        if r.returncode == 0:
            running_c = set(r.stdout.strip().splitlines())
            for c in sorted(EXPECTED_CONTAINERS):
                if c not in running_c:
                    issues.append(f"Остановлен Docker-контейнер: {c}")
        else:
            print(f"Docker ps warning: {r.stderr}", file=sys.stderr)
    except Exception as e:
        print(f"Docker check error: {e}", file=sys.stderr)

    for srv in sorted(EXPECTED_USER_SERVICES):
        r = subprocess.run(["systemctl", "--user", "is-active", srv], capture_output=True, text=True)
        if r.stdout.strip() != "active":
            issues.append(f"Не активен сервис: {srv} ({r.stdout.strip()})")


    # 7. Проверка и автопочинка VPN в Throne (НЕ переключаем на Default, если сейчас работает LLM!)
    lock_file = None
    try:
        import fcntl, throne_vpn
        lock_path = pathlib.Path("/tmp/server_b_llm.lock")
        recent_llm = lock_path.exists() and (time.time() - lock_path.stat().st_mtime < 45)
        lock_file = open(lock_path, "a")
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            has_lock = True
        except BlockingIOError:
            has_lock = False
        if has_lock and not recent_llm:
            try:
                if not throne_vpn.ensure_general_vpn(prefer_default=True):
                    issues.append("Не работает VPN в Throne (не ответил ни Default, ни резервный профиль vpn-subscription)")
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)
        elif has_lock:
            fcntl.flock(lock_file, fcntl.LOCK_UN)
    except Exception as e:
        print(f"VPN watchdog warning: {e}", file=sys.stderr)
    finally:
        if lock_file:
            try:
                lock_file.close()
            except Exception:
                pass

    return issues

def main():
    prev = []
    if STATE_FILE.exists():
        try:
            prev = json.loads(STATE_FILE.read_text())
        except Exception:
            prev = []

    curr = check_issues()
    if curr != prev:
        STATE_FILE.write_text(json.dumps(curr, ensure_ascii=False))
        if curr:
            send_matrix("⚠️ ВНИМАНИЕ (Сервер B — Watchdog):\n- " + "\n- ".join(curr))
        elif prev:
            send_matrix("✅ Сервер B — Watchdog: Все показатели и сервисы вернулись в норму.")

if __name__ == "__main__":
    main()
