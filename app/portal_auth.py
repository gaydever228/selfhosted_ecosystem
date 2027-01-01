import base64, collections, hashlib, hmac, json, os, pathlib, re, struct, time

AUTH_FILE = pathlib.Path.home() / ".config" / "digest" / "grades_auth.json"
COOKIE_NAME = "portal_auth_session"
PORTAL_DOMAIN = os.environ.get("PORTAL_DOMAIN", "example.com").strip().lstrip(".")
COOKIE_MAX_AGE = 180 * 86400
_RATE_BUCKETS = collections.defaultdict(list)
PUBLIC_PATHS = {
    "/favicon.ico", "/favicon.svg", "/apple-touch-icon.png",
    "/icon-192.png", "/icon-512.png",
}


def _load_cfg():
    if AUTH_FILE.exists():
        try:
            return json.loads(AUTH_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}


def _verify_password(password: str, stored_hash: str) -> bool:
    try:
        alg, salt_hex, dk_hex = stored_hash.split("$", 2)
        if alg != "scrypt":
            return False
        salt = bytes.fromhex(salt_hex)
        dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32)
        return hmac.compare_digest(f"scrypt${salt_hex}${dk.hex()}", stored_hash)
    except Exception:
        return False


def _totp_at(secret_b32: str, ts: float, step: int = 30, digits: int = 6) -> str:
    pad = "=" * ((8 - len(secret_b32) % 8) % 8)
    key = base64.b32decode((secret_b32.upper() + pad).encode("ascii"))
    msg = struct.pack(">Q", int(ts // step))
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    off = digest[-1] & 0x0F
    code_int = (struct.unpack(">I", digest[off:off + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return str(code_int).zfill(digits)


def _verify_totp(secret_b32: str, code: str, window: int = 1) -> bool:
    clean = re.sub(r"\s+", "", str(code or ""))
    if not clean.isdigit() or len(clean) != 6:
        return False
    now = time.time()
    return any(hmac.compare_digest(clean, _totp_at(secret_b32, now + d * 30)) for d in range(-window, window + 1))


def _sign_token(username: str, cfg: dict) -> str:
    sec = (cfg.get("cookie_secret") or "fallback") + ":portal_sso_v1"
    payload = {"u": username, "exp": int(time.time()) + COOKIE_MAX_AGE}
    raw = base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8")).decode("ascii")
    sig = hmac.new(sec.encode("utf-8"), raw.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{raw}.{sig}"


def _verify_token(token: str, cfg: dict):
    if not token or "." not in token:
        return None
    try:
        raw, sig = token.rsplit(".", 1)
        sec = (cfg.get("cookie_secret") or "fallback") + ":portal_sso_v1"
        expected = hmac.new(sec.encode("utf-8"), raw.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return None
        data = json.loads(base64.urlsafe_b64decode(raw.encode("ascii")).decode("utf-8"))
        if data.get("exp", 0) < time.time():
            return None
        return data
    except Exception:
        return None


def _parse_cookie(cookie_hdr: str, name: str) -> str:
    for part in (cookie_hdr or "").split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            if k.strip() == name:
                return v.strip()
    return ""


def _login_html(site_title: str) -> bytes:
    html = f"""<!DOCTYPE html>
<html lang="ru" data-theme="miasma">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" type="image/svg+xml" href="/favicon.svg">
<title>Вход — {site_title}</title>
<style>
  :root[data-theme="gruvbox"] {{
    color-scheme: dark;
    --bg: #1d2021; --panel: #282828; --card: #32302f; --card-alt: #3c3836; --border: #504945;
    --text: #ebdbb2; --sub: #a89984; --muted: #d5c4a1;
    --accent: #d79921; --green: #98971a; --amber: #fe8019; --red: #fb4934;
    --purple: #d3869b; --blue: #83a598; --aqua: #8ec07c; --yt-partial: #7ca4c4;
    --on-accent: #1d2021; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="nord"] {{
    color-scheme: dark;
    --bg: #242933; --panel: #2e3440; --card: #3b4252; --card-alt: #434c5e; --border: #4c566a;
    --text: #eceff4; --sub: #9aa5ce; --muted: #d8dee9;
    --accent: #88c0d0; --green: #a3be8c; --amber: #ebcb8b; --red: #bf616a;
    --purple: #b48ead; --blue: #81a1c1; --aqua: #8fbcbb; --yt-partial: #81a1c1;
    --on-accent: #242933; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="everforest"] {{
    color-scheme: dark;
    --bg: #1e2326; --panel: #272e33; --card: #2e383c; --card-alt: #374145; --border: #414b50;
    --text: #d3c6aa; --sub: #859289; --muted: #9da9a0;
    --accent: #a7c080; --green: #83c092; --amber: #dbbc7f; --red: #e67e80;
    --purple: #d699b6; --blue: #7fbbb3; --aqua: #83c092; --yt-partial: #78a2c4;
    --on-accent: #1e2326; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="miasma"] {{
    color-scheme: dark;
    --bg: #1c1c1c; --panel: #222222; --card: #2c2b2a; --card-alt: #353432; --border: #43493a;
    --text: #c2c2b0; --sub: #87875f; --muted: #a8a897;
    --accent: #d7af5f; --green: #5f875f; --amber: #c9a554; --red: #b36d43;
    --purple: #78824b; --blue: #6e857a; --aqua: #78824b; --yt-partial: #6b82a8;
    --on-accent: #1c1c1c; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="rose-pine"] {{
    color-scheme: dark;
    --bg: #191724; --panel: #1f1d2e; --card: #26233a; --card-alt: #2e2b45; --border: #403d52;
    --text: #e0def4; --sub: #908caa; --muted: #c4bfe0;
    --accent: #ebbcba; --green: #6fb0a2; --amber: #f6c177; --red: #eb6f92;
    --purple: #c4a7e7; --blue: #9ccfd8; --aqua: #9ccfd8; --yt-partial: #c4a7e7;
    --on-accent: #191724; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="catppuccin-mocha"] {{
    color-scheme: dark;
    --bg: #1e1e2e; --panel: #181825; --card: #313244; --card-alt: #45475a; --border: #585b70;
    --text: #cdd6f4; --sub: #a6adc8; --muted: #bac2de;
    --accent: #cba6f7; --green: #a6e3a1; --amber: #f9e2af; --red: #f38ba8;
    --purple: #f5c2e7; --blue: #89b4fa; --aqua: #94e2d5; --yt-partial: #89b4fa;
    --on-accent: #1e1e2e; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="tokyo-night"] {{
    color-scheme: dark;
    --bg: #1a1b26; --panel: #16161e; --card: #24283b; --card-alt: #2f3549; --border: #414868;
    --text: #c0caf5; --sub: #9aa5ce; --muted: #a9b1d6;
    --accent: #7aa2f7; --green: #9ece6a; --amber: #e0af68; --red: #f7768e;
    --purple: #bb9af7; --blue: #7dcfff; --aqua: #73daca; --yt-partial: #7dcfff;
    --on-accent: #15161e; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="kanagawa"] {{
    color-scheme: dark;
    --bg: #1f1f28; --panel: #16161d; --card: #2a2a37; --card-alt: #363646; --border: #54546d;
    --text: #dcd7ba; --sub: #938aa9; --muted: #c8c093;
    --accent: #e6c384; --green: #98bb6c; --amber: #ffa066; --red: #e46876;
    --purple: #957fb8; --blue: #7e9cd8; --aqua: #7aa89f; --yt-partial: #7e9cd8;
    --on-accent: #16161d; --hover-bg: rgba(255,255,255,0.035); --dim-bg: rgba(0,0,0,0.20); --other-day-bg: rgba(0,0,0,0.28); --subtle-line: rgba(255,255,255,0.08);
  }}
  :root[data-theme="catppuccin-latte"] {{
    color-scheme: light;
    --bg: #eff1f5; --panel: #e6e9ef; --card: #ffffff; --card-alt: #dce0e8; --border: #bcc0cc;
    --text: #4c4f69; --sub: #6c6f85; --muted: #5c5f77;
    --accent: #8839ef; --green: #40a02b; --amber: #df8e1d; --red: #d20f39;
    --purple: #ea76cb; --blue: #1e66f5; --aqua: #179299; --yt-partial: #1e66f5;
    --on-accent: #eff1f5; --hover-bg: rgba(0,0,0,0.045); --dim-bg: rgba(0,0,0,0.065); --other-day-bg: rgba(0,0,0,0.055); --subtle-line: rgba(0,0,0,0.10);
  }}
  :root[data-theme="rose-pine-dawn"] {{
    color-scheme: light;
    --bg: #faf4ed; --panel: #fffaf3; --card: #f2e9e1; --card-alt: #e9ded4; --border: #cecacd;
    --text: #575279; --sub: #797593; --muted: #6e6a86;
    --accent: #907aa9; --green: #286983; --amber: #ea9d34; --red: #b4637a;
    --purple: #6b5b8c; --blue: #56949f; --aqua: #56949f; --yt-partial: #56949f;
    --on-accent: #fffaf3; --hover-bg: rgba(0,0,0,0.045); --dim-bg: rgba(0,0,0,0.065); --other-day-bg: rgba(0,0,0,0.055); --subtle-line: rgba(0,0,0,0.10);
  }}
  :root[data-theme="gruvbox-light"] {{
    color-scheme: light;
    --bg: #fbf1c7; --panel: #f2e5bc; --card: #f9f5d7; --card-alt: #ebdbb2; --border: #bdae93;
    --text: #3c3836; --sub: #7c6f64; --muted: #504945;
    --accent: #b57614; --green: #79740e; --amber: #af3a03; --red: #9d0006;
    --purple: #8f3f71; --blue: #076678; --aqua: #427b58; --yt-partial: #076678;
    --on-accent: #fbf1c7; --hover-bg: rgba(0,0,0,0.045); --dim-bg: rgba(0,0,0,0.065); --other-day-bg: rgba(0,0,0,0.055); --subtle-line: rgba(0,0,0,0.10);
  }}
  :root[data-theme="catppuccin-latte"] input[type="time"]::-webkit-calendar-picker-indicator,
  :root[data-theme="catppuccin-latte"] input[type="date"]::-webkit-calendar-picker-indicator,
  :root[data-theme="catppuccin-latte"] input[type="datetime-local"]::-webkit-calendar-picker-indicator,
  :root[data-theme="rose-pine-dawn"] input[type="time"]::-webkit-calendar-picker-indicator,
  :root[data-theme="rose-pine-dawn"] input[type="date"]::-webkit-calendar-picker-indicator,
  :root[data-theme="rose-pine-dawn"] input[type="datetime-local"]::-webkit-calendar-picker-indicator,
  :root[data-theme="gruvbox-light"] input[type="time"]::-webkit-calendar-picker-indicator,
  :root[data-theme="gruvbox-light"] input[type="date"]::-webkit-calendar-picker-indicator,
  :root[data-theme="gruvbox-light"] input[type="datetime-local"]::-webkit-calendar-picker-indicator {{
    filter: none; opacity: 0.65;
  }}
  * {{ box-sizing: border-box; }}
  body {{ margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center; padding:18px; background:var(--bg); color:var(--text); font-family:system-ui,-apple-system,sans-serif; }}
  .box {{ width:390px; max-width:100%; background:var(--panel); border:1px solid var(--border); border-radius:11px; padding:26px 24px; box-shadow:0 14px 36px rgba(0,0,0,0.38); }}
  h1 {{ margin:0 0 6px; font-size:1.18rem; font-weight:650; }}
  p {{ margin:0 0 18px; font-size:0.84rem; color:var(--sub); line-height:1.45; }}
  input {{ width:100%; margin-bottom:10px; padding:9px 11px; border-radius:6px; border:1px solid var(--border); background:var(--bg); color:var(--text); font-size:0.92rem; }}
  input:focus {{ outline:none; border-color:var(--accent); }}
  button {{ width:100%; padding:10px; border-radius:6px; border:none; background:var(--accent); color:var(--on-accent); font-size:0.92rem; font-weight:650; cursor:pointer; }}
  button:disabled {{ opacity:0.6; }}
  .err {{ color:var(--red); font-size:0.82rem; min-height:20px; margin:4px 0 8px; }}
  .note {{ margin-top:14px; padding-top:11px; border-top:1px solid var(--border); font-size:0.76rem; color:var(--sub); }}
</style>
</head>
<body>
<div class="box">
  <h1>{site_title}</h1>
  <p>Единый вход для <strong>plan</strong>, <strong>articles</strong> и <strong>culture</strong>. Сессия запомнится в браузере на 180 дней.</p>
  <form id="f" onsubmit="doLogin(event)">
    <input type="text" id="u" autocomplete="username" placeholder="Логин" required>
    <input type="password" id="p" autocomplete="current-password" placeholder="Пароль" required>
    <input type="text" id="t" inputmode="numeric" autocomplete="one-time-code" maxlength="6" placeholder="6-значный код Google Authenticator" required>
    <div class="err" id="e"></div>
    <button type="submit" id="b">Войти</button>
  </form>
  <div class="note">Используются учётные данные преподавателя (как на dm.example.com).</div>
</div>
<script>
document.documentElement.setAttribute('data-theme', localStorage.getItem('papers_theme') || 'miasma');
async function doLogin(ev) {{
  ev.preventDefault();
  const btn = document.getElementById('b');
  const err = document.getElementById('e');
  err.textContent = '';
  btn.disabled = true;
  try {{
    const r = await fetch('/_auth/login', {{
      method: 'POST', headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{
        username: document.getElementById('u').value.trim(),
        password: document.getElementById('p').value,
        totp: document.getElementById('t').value.trim(),
      }})
    }});
    if (!r.ok) {{
      const d = await r.json().catch(() => ({{}}));
      err.textContent = d.detail || 'Ошибка входа';
      return;
    }}
    window.location.replace(window.location.pathname === '/_auth/login' ? '/' : (window.location.pathname + window.location.search + window.location.hash));
  }} catch (e) {{
    err.textContent = 'Сетевая ошибка: ' + e.message;
  }} finally {{
    btn.disabled = false;
  }}
}}
</script>
</body>
</html>"""
    return html.encode("utf-8")


class PortalAuthMiddleware:
    def __init__(self, app, site_title: str = "example.com"):
        self.app = app
        self.site_title = site_title

    async def _send_resp(self, send, status: int, body: bytes, content_type: str, extra_headers=None, is_https: bool = False):
        hdrs = [
            (b"content-type", content_type.encode("ascii")),
            (b"content-length", str(len(body)).encode("ascii")),
            (b"cache-control", b"no-store"),
            (b"x-content-type-options", b"nosniff"),
            (b"referrer-policy", b"same-origin"),
            (b"x-frame-options", b"DENY"),
        ]
        if is_https:
            hdrs.append((b"strict-transport-security", b"max-age=31536000"))
        if extra_headers:
            hdrs.extend(extra_headers)
        await send({"type": "http.response.start", "status": status, "headers": hdrs})
        await send({"type": "http.response.body", "body": body})

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path") or "/"
        method = (scope.get("method") or "GET").upper()
        hdrs_in = {k.lower(): v.decode("latin1") for k, v in (scope.get("headers") or [])}
        host = (hdrs_in.get(b"host") or "").split(":")[0].lower()
        is_https = (hdrs_in.get(b"x-forwarded-proto") == "https")
        client_ip = (hdrs_in.get(b"x-forwarded-for") or "").split(",")[0].strip() or (scope.get("client") or ("unknown", 0))[0]

        if path in PUBLIC_PATHS:
            await self.app(scope, receive, send)
            return

        if path == "/_auth/logout":
            dom = f"; Domain=.{PORTAL_DOMAIN}" if (PORTAL_DOMAIN and (host == PORTAL_DOMAIN or host.endswith("." + PORTAL_DOMAIN))) else ""
            sec = "; Secure" if is_https else ""
            ck = f"{COOKIE_NAME}=; Max-Age=0; Path=/{dom}; HttpOnly; SameSite=Lax{sec}".encode("ascii")
            if method == "POST":
                await self._send_resp(send, 200, b'{"ok":true}', "application/json", [(b"set-cookie", ck)], is_https)
            else:
                await self._send_resp(send, 302, b"", "text/plain", [(b"set-cookie", ck), (b"location", b"/")], is_https)
            return

        if path == "/_auth/login":
            if method == "GET":
                await self._send_resp(send, 200, _login_html(self.site_title), "text/html; charset=utf-8", is_https=is_https)
                return
            if method == "POST":
                now = time.time()
                arr = [t for t in _RATE_BUCKETS[client_ip] if now - t < 300]
                _RATE_BUCKETS[client_ip] = arr
                if len(arr) >= 10:
                    await self._send_resp(send, 429, json.dumps({"detail": "Слишком много попыток. Подождите 5 минут."}, ensure_ascii=False).encode(), "application/json; charset=utf-8", is_https=is_https)
                    return

                chunks = []
                while True:
                    msg = await receive()
                    chunks.append(msg.get("body", b""))
                    if not msg.get("more_body"):
                        break
                try:
                    data = json.loads(b"".join(chunks).decode("utf-8"))
                except Exception:
                    data = {}

                cfg = _load_cfg()
                u = (data.get("username") or "").strip()
                pw = data.get("password") or ""
                tp = data.get("totp") or ""
                ok_u = (u.lower() == (cfg.get("username") or "admin").lower())
                ok_p = bool(cfg.get("password_hash")) and _verify_password(pw, cfg["password_hash"])
                ok_t = bool(cfg.get("totp_secret")) and _verify_totp(cfg["totp_secret"], tp, window=1)

                if not (ok_u and ok_p and ok_t):
                    _RATE_BUCKETS[client_ip].append(time.time())
                    await self._send_resp(send, 401, json.dumps({"detail": "Неверный логин, пароль или код Google Authenticator"}, ensure_ascii=False).encode(), "application/json; charset=utf-8", is_https=is_https)
                    return

                tok = _sign_token(cfg.get("username") or "admin", cfg)
                dom = f"; Domain=.{PORTAL_DOMAIN}" if (PORTAL_DOMAIN and (host == PORTAL_DOMAIN or host.endswith("." + PORTAL_DOMAIN))) else ""
                sec = "; Secure" if is_https else ""
                ck = f"{COOKIE_NAME}={tok}; Max-Age={COOKIE_MAX_AGE}; Path=/{dom}; HttpOnly; SameSite=Lax{sec}".encode("ascii")
                await self._send_resp(send, 200, b'{"ok":true}', "application/json", [(b"set-cookie", ck)], is_https)
                return

        cfg = _load_cfg()
        tok = _parse_cookie(hdrs_in.get(b"cookie") or "", COOKIE_NAME)
        if not _verify_token(tok, cfg):
            if path.startswith("/api/"):
                await self._send_resp(send, 401, json.dumps({"detail": "Требуется авторизация"}, ensure_ascii=False).encode(), "application/json; charset=utf-8", is_https=is_https)
            else:
                await self._send_resp(send, 200, _login_html(self.site_title), "text/html; charset=utf-8", is_https=is_https)
            return

        async def send_wrapped(message):
            if message["type"] == "http.response.start":
                raw_h = list(message.get("headers") or [])
                ex = {k.lower() for k, _ in raw_h}
                extra = [
                    (b"x-content-type-options", b"nosniff"),
                    (b"referrer-policy", b"same-origin"),
                    (b"x-frame-options", b"DENY"),
                ]
                if is_https:
                    extra.append((b"strict-transport-security", b"max-age=31536000"))
                for k, v in extra:
                    if k not in ex:
                        raw_h.append((k, v))
                message = {**message, "headers": raw_h}
            await send(message)

        await self.app(scope, receive, send_wrapped)
