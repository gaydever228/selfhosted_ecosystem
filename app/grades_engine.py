#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["openpyxl", "qrcode"]
# ///
import ast, base64, threading, csv, datetime as dt, hashlib, hmac, io, json, math, os, pathlib, re, secrets, sqlite3, statistics, struct, sys, time, zoneinfo

HOME = pathlib.Path(os.environ.get("DIGEST_HOME", pathlib.Path.home() / "digest"))
DB_PATH = HOME / "grades.db"
AUTH_FILE = pathlib.Path.home() / ".config" / "digest" / "grades_auth.json"
VAPID_PEM_FILE = pathlib.Path.home() / ".config" / "digest" / "grades_vapid.pem"
TZ_MSK = zoneinfo.ZoneInfo(os.environ.get("DIGEST_TZ", "Europe/Moscow"))


def get_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("PRAGMA foreign_keys=ON;")
    return con


def init_db():
    with get_db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS courses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            subtitle TEXT DEFAULT '',
            archived INTEGER DEFAULT 0,
            created_at TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS groups (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            course_id INTEGER NOT NULL REFERENCES courses(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            passcode TEXT NOT NULL UNIQUE COLLATE NOCASE,
            notes TEXT DEFAULT '',
            archived INTEGER DEFAULT 0,
            created_at TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS students (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
            full_name TEXT NOT NULL,
            student_note TEXT DEFAULT '',
            active INTEGER DEFAULT 1,
            sort_order INTEGER DEFAULT 0
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS assessments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            course_id INTEGER NOT NULL REFERENCES courses(id) ON DELETE CASCADE,
            key TEXT NOT NULL,
            title TEXT NOT NULL,
            kind TEXT NOT NULL DEFAULT 'multi',
            max_score REAL DEFAULT 10,
            formula_expr TEXT DEFAULT '',
            visible INTEGER DEFAULT 1,
            sort_order INTEGER DEFAULT 0,
            description TEXT DEFAULT '',
            UNIQUE(course_id, key)
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            assessment_id INTEGER NOT NULL REFERENCES assessments(id) ON DELETE CASCADE,
            key TEXT NOT NULL,
            title TEXT NOT NULL,
            max_score REAL DEFAULT 10,
            col_type TEXT NOT NULL DEFAULT 'input',
            formula_expr TEXT DEFAULT '',
            visible INTEGER DEFAULT 1,
            sort_order INTEGER DEFAULT 0,
            UNIQUE(assessment_id, key)
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS scores (
            student_id INTEGER NOT NULL REFERENCES students(id) ON DELETE CASCADE,
            task_id INTEGER NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
            value REAL,
            status TEXT NOT NULL DEFAULT 'ok',
            comment TEXT DEFAULT '',
            private_comment TEXT DEFAULT '',
            updated_at TEXT,
            PRIMARY KEY (student_id, task_id)
        )""")
        for col_sql in [
            "ALTER TABLE groups ADD COLUMN obsidian_base_path TEXT DEFAULT ''",
            "ALTER TABLE groups ADD COLUMN obsidian_auto_push INTEGER DEFAULT 0",
            "ALTER TABLE groups ADD COLUMN obsidian_last_sync TEXT DEFAULT ''",
            "ALTER TABLE students ADD COLUMN group_label TEXT DEFAULT ''",
            "ALTER TABLE students ADD COLUMN obsidian_rel_path TEXT DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN obsidian_prop TEXT DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN value_type TEXT DEFAULT 'number'",
            "ALTER TABLE tasks ADD COLUMN date_str TEXT DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN topic TEXT DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN description TEXT DEFAULT ''",
            "ALTER TABLE courses ADD COLUMN custom_funcs TEXT DEFAULT ''",
            "ALTER TABLE scores ADD COLUMN text_value TEXT DEFAULT ''",
            "ALTER TABLE groups ADD COLUMN is_frozen INTEGER DEFAULT 0",
            "ALTER TABLE groups ADD COLUMN frozen_snapshot TEXT DEFAULT ''",
            "ALTER TABLE groups ADD COLUMN frozen_at TEXT DEFAULT ''",
            "ALTER TABLE tasks ADD COLUMN options_json TEXT DEFAULT '[]'",
            "ALTER TABLE assessments ADD COLUMN show_total INTEGER DEFAULT 1",
            "ALTER TABLE assessments ADD COLUMN draft_mode INTEGER DEFAULT 0",
            "ALTER TABLE assessments ADD COLUMN draft_formula_expr TEXT DEFAULT ''",
            "ALTER TABLE assessment_templates ADD COLUMN draft_formula_expr TEXT DEFAULT ''",
            "ALTER TABLE scores ADD COLUMN llm_flag INTEGER DEFAULT 0",
            "ALTER TABLE assessments ADD COLUMN show_llm_flag INTEGER DEFAULT 1",
        ]:
            try:
                con.execute(col_sql)
            except sqlite3.OperationalError:
                pass
        con.execute("""CREATE TABLE IF NOT EXISTS materials (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            course_id INTEGER NOT NULL REFERENCES courses(id) ON DELETE CASCADE,
            assessment_id INTEGER REFERENCES assessments(id) ON DELETE CASCADE,
            task_id INTEGER REFERENCES tasks(id) ON DELETE CASCADE,
            category TEXT NOT NULL DEFAULT 'material',
            title TEXT NOT NULL,
            description TEXT DEFAULT '',
            file_path TEXT DEFAULT '',
            vault_rel_path TEXT DEFAULT '',
            orig_filename TEXT DEFAULT '',
            ext_url TEXT DEFAULT '',
            file_size INTEGER DEFAULT 0,
            visible INTEGER DEFAULT 1,
            sort_order INTEGER DEFAULT 0,
            created_at TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS course_templates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            assessments_json TEXT NOT NULL DEFAULT '[]',
            custom_funcs TEXT DEFAULT '',
            created_at TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS assessment_templates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE,
            kind TEXT NOT NULL DEFAULT 'multi',
            max_score REAL DEFAULT 10,
            formula_expr TEXT DEFAULT '',
            description TEXT DEFAULT '',
            tasks_json TEXT NOT NULL DEFAULT '[]',
            custom_funcs TEXT DEFAULT '',
            created_at TEXT
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS push_subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            group_id INTEGER NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
            endpoint TEXT NOT NULL,
            p256dh TEXT NOT NULL,
            auth TEXT NOT NULL,
            muted_scopes TEXT DEFAULT '[]',
            enabled INTEGER DEFAULT 1,
            created_at TEXT,
            updated_at TEXT,
            UNIQUE(group_id, endpoint)
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS assessment_zeroed (
            student_id INTEGER NOT NULL REFERENCES students(id) ON DELETE CASCADE,
            assessment_id INTEGER NOT NULL REFERENCES assessments(id) ON DELETE CASCADE,
            zeroed INTEGER DEFAULT 1,
            reason TEXT DEFAULT '',
            updated_at TEXT,
            PRIMARY KEY (student_id, assessment_id)
        )""")
        con.commit()


init_db()


# =====================================================================
# АУТЕНТИФИКАЦИЯ: scrypt + Google Authenticator (RFC 6238 TOTP) + HMAC куки
# =====================================================================
def hash_password(password: str, salt_hex: str = None) -> str:
    salt = bytes.fromhex(salt_hex) if salt_hex else secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1, dklen=32)
    return f"scrypt${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        alg, salt_hex, dk_hex = stored_hash.split("$", 2)
        if alg != "scrypt":
            return False
        cand = hash_password(password, salt_hex=salt_hex)
        return hmac.compare_digest(cand, stored_hash)
    except Exception:
        return False


def generate_totp_secret() -> str:
    return base64.b32encode(secrets.token_bytes(20)).decode("ascii").rstrip("=")


def totp_code_at(secret_b32: str, ts: float = None, step: int = 30, digits: int = 6) -> str:
    pad = "=" * ((8 - len(secret_b32) % 8) % 8)
    key = base64.b32decode((secret_b32.upper() + pad).encode("ascii"))
    counter = int((ts if ts is not None else time.time()) // step)
    msg = struct.pack(">Q", counter)
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    off = digest[-1] & 0x0F
    code_int = (struct.unpack(">I", digest[off:off + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return str(code_int).zfill(digits)


def verify_totp(secret_b32: str, code: str, window: int = 1) -> bool:
    clean = re.sub(r"\s+", "", str(code or ""))
    if not clean.isdigit() or len(clean) != 6:
        return False
    now = time.time()
    for delta in range(-window, window + 1):
        if hmac.compare_digest(clean, totp_code_at(secret_b32, now + delta * 30)):
            return True
    return False


def load_auth_config():
    if AUTH_FILE.exists():
        try:
            return json.loads(AUTH_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    # Создаём хотя бы cookie_secret, если init-admin ещё не запускался
    AUTH_FILE.parent.mkdir(parents=True, exist_ok=True)
    cfg = {"username": "admin", "password_hash": "", "totp_secret": "", "cookie_secret": secrets.token_hex(32)}
    AUTH_FILE.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    os.chmod(AUTH_FILE, 0o600)
    return cfg


def save_auth_config(cfg: dict):
    AUTH_FILE.parent.mkdir(parents=True, exist_ok=True)
    AUTH_FILE.write_text(json.dumps(cfg, indent=2, ensure_ascii=False), encoding="utf-8")
    os.chmod(AUTH_FILE, 0o600)



def ensure_vapid_keys():
    """Возвращает (pem_path, public_b64), автоматически генерируя P-256 ключи при первом вызове."""
    cfg = load_auth_config()
    pub = (cfg.get("vapid_public_key") or "").strip()
    if pub and VAPID_PEM_FILE.exists():
        return str(VAPID_PEM_FILE), pub

    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives import serialization
    priv = ec.generate_private_key(ec.SECP256R1())
    priv_pem = priv.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("ascii")
    pub_raw = priv.public_key().public_bytes(
        serialization.Encoding.X962,
        serialization.PublicFormat.UncompressedPoint,
    )
    pub_b64 = base64.urlsafe_b64encode(pub_raw).rstrip(b"=").decode("ascii")

    VAPID_PEM_FILE.parent.mkdir(parents=True, exist_ok=True)
    VAPID_PEM_FILE.write_text(priv_pem, encoding="utf-8")
    os.chmod(VAPID_PEM_FILE, 0o600)
    cfg["vapid_public_key"] = pub_b64
    save_auth_config(cfg)
    return str(VAPID_PEM_FILE), pub_b64


def sign_session(payload: dict) -> str:
    cfg = load_auth_config()
    sec = cfg.get("cookie_secret") or "fallback"
    raw = base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8")).decode("ascii")
    sig = hmac.new(sec.encode("utf-8"), raw.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{raw}.{sig}"


def verify_session(token: str):
    if not token or "." not in token:
        return None
    try:
        raw, sig = token.rsplit(".", 1)
        cfg = load_auth_config()
        sec = cfg.get("cookie_secret") or "fallback"
        expected = hmac.new(sec.encode("utf-8"), raw.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return None
        data = json.loads(base64.urlsafe_b64decode(raw.encode("ascii")).decode("utf-8"))
        if data.get("exp", 0) < time.time():
            return None
        return data
    except Exception:
        return None


# =====================================================================
# БЕЗОПАСНЫЙ PYTHON AST-ДВИЖОК ФОРМУЛ (с поддержкой solve_rate, avg_of, auto_weighted)
# =====================================================================
class FormulaError(ValueError):
    pass


def _safe_avg(seq):
    vals = [float(x) for x in seq if x is not None]
    return (sum(vals) / len(vals)) if vals else 0.0


def _safe_median(seq):
    vals = [float(x) for x in seq if x is not None]
    return float(statistics.median(vals)) if vals else 0.0


def _safe_clamp(x, lo, hi):
    return max(float(lo), min(float(hi), float(x)))


def _safe_top_k(seq, k):
    vals = sorted((float(x) for x in seq if x is not None), reverse=True)
    return sum(vals[:max(0, int(k))])


def _safe_bottom_k(seq, k):
    vals = sorted(float(x) for x in seq if x is not None)
    return sum(vals[:max(0, int(k))])


def _safe_roundup(x, ndigits=0):
    d = int(ndigits or 0)
    factor = 10 ** d
    val = float(x)
    if val >= 0:
        return math.ceil(val * factor - 1e-9) / factor
    return math.floor(val * factor + 1e-9) / factor


def _safe_range(*args):
    r = range(*args)
    if len(r) > 500:
        raise FormulaError("Слишком большой range (>500)")
    return r


def _safe_int(x, default=0):
    try:
        return int(float(x)) if isinstance(x, str) else int(x)
    except Exception:
        return default


def _safe_float(x, default=0.0):
    try:
        return float(str(x).replace(",", ".")) if isinstance(x, str) else float(x)
    except Exception:
        return default


def _safe_switch(x, mapping, default=0.0):
    if not isinstance(mapping, dict):
        return default
    if x in mapping:
        return mapping[x]
    try:
        ix = int(float(x)) if isinstance(x, str) else int(x)
        if ix in mapping:
            return mapping[ix]
    except Exception:
        pass
    sx = str(x).strip()
    if sx in mapping:
        return mapping[sx]
    sxl = sx.lower()
    for mk, mv in mapping.items():
        if isinstance(mk, str) and mk.strip().lower() == sxl:
            return mv
    return default


SAFE_FUNCS = {
    "sum": lambda it, start=0: sum(it, start),
    "min": min,
    "max": max,
    "abs": abs,
    "round": round,
    "int": _safe_int,
    "float": _safe_float,
    "len": len,
    "range": _safe_range,
    "enumerate": enumerate,
    "zip": zip,
    "sorted": sorted,
    "avg": _safe_avg,
    "mean": _safe_avg,
    "median": _safe_median,
    "clamp": _safe_clamp,
    "top_k": _safe_top_k,
    "bottom_k": _safe_bottom_k,
    "ceil": math.ceil,
    "roundup": _safe_roundup,
    "switch": _safe_switch,
    "floor": math.floor,
    "sqrt": lambda x: math.sqrt(max(0.0, float(x))),
    "log": lambda x, b=math.e: math.log(max(1e-9, float(x)), b),
    "exp": lambda x: math.exp(_safe_clamp(x, -50, 50)),
    "pow": pow,
}

SAFE_BINOPS = {
    ast.Add: lambda a, b: a + b,
    ast.Sub: lambda a, b: a - b,
    ast.Mult: lambda a, b: a * b,
    ast.Div: lambda a, b: (a / b) if b != 0 else 0.0,
    ast.FloorDiv: lambda a, b: (a // b) if b != 0 else 0.0,
    ast.Mod: lambda a, b: (a % b) if b != 0 else 0.0,
    ast.Pow: lambda a, b: a ** (_safe_clamp(b, -500, 500) if isinstance(a, (int, float)) and abs(a) <= 1.0 else _safe_clamp(b, -20, 20)),
}

SAFE_UNARY = {
    ast.UAdd: lambda a: +a,
    ast.USub: lambda a: -a,
    ast.Not: lambda a: not a,
}

SAFE_CMP = {
    ast.Eq: lambda a, b: a == b,
    ast.NotEq: lambda a, b: a != b,
    ast.Lt: lambda a, b: a < b,
    ast.LtE: lambda a, b: a <= b,
    ast.Gt: lambda a, b: a > b,
    ast.GtE: lambda a, b: a >= b,
    ast.In: lambda a, b: a in b,
    ast.NotIn: lambda a, b: a not in b,
}



class _ReturnSignal(Exception):
    def __init__(self, value):
        self.value = value


class _BreakSignal(Exception):
    pass


class _ContinueSignal(Exception):
    pass


def _eval_ast_expr(node, local_scope, env, steps, max_steps=6000):
    steps[0] += 1
    if steps[0] > max_steps:
        raise FormulaError("Превышен лимит шагов вычисления формулы")

    if isinstance(node, ast.Expression):
        return _eval_ast_expr(node.body, local_scope, env, steps, max_steps)
    if isinstance(node, ast.Constant):
        if isinstance(node.value, (int, float, str, bool)) or node.value is None:
            return node.value
        raise FormulaError("Неподдерживаемая константа")
    if isinstance(node, ast.Name):
        if node.id.startswith("_"):
            raise FormulaError(f"Запрещённое имя: {node.id}")
        if node.id in local_scope:
            return local_scope[node.id]
        if node.id in env:
            return env[node.id]
        raise FormulaError(f"Неизвестная переменная: {node.id}")
    if isinstance(node, ast.BinOp):
        op = SAFE_BINOPS.get(type(node.op))
        if not op:
            raise FormulaError("Неподдерживаемая арифметическая операция")
        return op(
            _eval_ast_expr(node.left, local_scope, env, steps, max_steps),
            _eval_ast_expr(node.right, local_scope, env, steps, max_steps),
        )
    if isinstance(node, ast.UnaryOp):
        op = SAFE_UNARY.get(type(node.op))
        if not op:
            raise FormulaError("Неподдерживаемая унарная операция")
        return op(_eval_ast_expr(node.operand, local_scope, env, steps, max_steps))
    if isinstance(node, ast.BoolOp):
        if isinstance(node.op, ast.And):
            res = True
            for v in node.values:
                res = _eval_ast_expr(v, local_scope, env, steps, max_steps)
                if not res:
                    return res
            return res
        if isinstance(node.op, ast.Or):
            res = False
            for v in node.values:
                res = _eval_ast_expr(v, local_scope, env, steps, max_steps)
                if res:
                    return res
            return res
    if isinstance(node, ast.Compare):
        left = _eval_ast_expr(node.left, local_scope, env, steps, max_steps)
        for op_node, comp_node in zip(node.ops, node.comparators):
            fn = SAFE_CMP.get(type(op_node))
            if not fn:
                raise FormulaError("Неподдерживаемое сравнение")
            right = _eval_ast_expr(comp_node, local_scope, env, steps, max_steps)
            if not fn(left, right):
                return False
            left = right
        return True
    if isinstance(node, ast.IfExp):
        test_v = _eval_ast_expr(node.test, local_scope, env, steps, max_steps)
        branch = node.body if test_v else node.orelse
        return _eval_ast_expr(branch, local_scope, env, steps, max_steps)
    if isinstance(node, (ast.List, ast.Tuple)):
        return [_eval_ast_expr(e, local_scope, env, steps, max_steps) for e in node.elts]
    if isinstance(node, ast.Dict):
        return {
            _eval_ast_expr(k, local_scope, env, steps, max_steps): _eval_ast_expr(v, local_scope, env, steps, max_steps)
            for k, v in zip(node.keys, node.values)
        }
    if isinstance(node, ast.Subscript):
        container = _eval_ast_expr(node.value, local_scope, env, steps, max_steps)
        if isinstance(node.slice, ast.Slice):
            lo = _eval_ast_expr(node.slice.lower, local_scope, env, steps, max_steps) if node.slice.lower else None
            hi = _eval_ast_expr(node.slice.upper, local_scope, env, steps, max_steps) if node.slice.upper else None
            st = _eval_ast_expr(node.slice.step, local_scope, env, steps, max_steps) if node.slice.step else None
            return container[slice(lo, hi, st)]
        idx = _eval_ast_expr(node.slice, local_scope, env, steps, max_steps)
        if isinstance(container, dict):
            return container.get(idx, 0.0)
        return container[idx]
    if isinstance(node, (ast.ListComp, ast.GeneratorExp)):
        return _eval_ast_comp(node.elt, node.generators, 0, local_scope, env, steps, max_steps)
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name):
            raise FormulaError("Вызовы методов объектов запрещены — используй встроенные или свои функции")
        fname = node.func.id
        fn = local_scope.get(fname) or env.get(fname)
        if not callable(fn):
            raise FormulaError(f"Неизвестная функция: {fname}")
        args = [_eval_ast_expr(a, local_scope, env, steps, max_steps) for a in node.args]
        kwargs = {kw.arg: _eval_ast_expr(kw.value, local_scope, env, steps, max_steps) for kw in node.keywords if kw.arg}
        return fn(*args, **kwargs)
    raise FormulaError(f"Запрещённая конструкция Python: {type(node).__name__}")


def _eval_ast_comp(elt, gens, idx, scope, env, steps, max_steps):
    if idx >= len(gens):
        return [_eval_ast_expr(elt, scope, env, steps, max_steps)]
    gen = gens[idx]
    if not isinstance(gen.target, ast.Name):
        raise FormulaError("В генераторе поддерживаются простые переменные (for k in keys)")
    iterable = _eval_ast_expr(gen.iter, scope, env, steps, max_steps)
    if len(iterable) > 300:
        raise FormulaError("Слишком большой цикл в формуле (>300)")
    out = []
    for item in iterable:
        new_scope = dict(scope)
        new_scope[gen.target.id] = item
        if all(_eval_ast_expr(cond, new_scope, env, steps, max_steps) for cond in gen.ifs):
            out.extend(_eval_ast_comp(elt, gens, idx + 1, new_scope, env, steps, max_steps))
    return out


def _exec_ast_stmts(stmts, local_scope, env, steps, max_steps=6000):
    for st in stmts:
        steps[0] += 1
        if steps[0] > max_steps:
            raise FormulaError("Превышен лимит шагов внутри пользовательской функции")
        if isinstance(st, ast.Pass):
            continue
        if isinstance(st, ast.Expr):
            # Разрешаем docstring / выражение без побочных эффектов
            _eval_ast_expr(st.value, local_scope, env, steps, max_steps)
            continue
        if isinstance(st, ast.Return):
            val = _eval_ast_expr(st.value, local_scope, env, steps, max_steps) if st.value is not None else 0.0
            raise _ReturnSignal(val)
        if isinstance(st, ast.Break):
            raise _BreakSignal()
        if isinstance(st, ast.Continue):
            raise _ContinueSignal()
        if isinstance(st, ast.Assign):
            if len(st.targets) != 1 or not isinstance(st.targets[0], ast.Name):
                raise FormulaError("Разрешено присваивание только простым переменным (x = ...)")
            tname = st.targets[0].id
            if tname.startswith("_"):
                raise FormulaError(f"Запрещённое имя переменной: {tname}")
            local_scope[tname] = _eval_ast_expr(st.value, local_scope, env, steps, max_steps)
            continue
        if isinstance(st, ast.AugAssign):
            if not isinstance(st.target, ast.Name):
                raise FormulaError("Разрешено +=/-=/*=/= только для простых переменных")
            tname = st.target.id
            if tname.startswith("_"):
                raise FormulaError(f"Запрещённое имя переменной: {tname}")
            op = SAFE_BINOPS.get(type(st.op))
            if not op:
                raise FormulaError("Неподдерживаемая операция присваивания")
            cur_v = local_scope.get(tname, env.get(tname, 0))
            rhs_v = _eval_ast_expr(st.value, local_scope, env, steps, max_steps)
            local_scope[tname] = op(cur_v, rhs_v)
            continue
        if isinstance(st, ast.If):
            cond = _eval_ast_expr(st.test, local_scope, env, steps, max_steps)
            _exec_ast_stmts(st.body if cond else st.orelse, local_scope, env, steps, max_steps)
            continue
        if isinstance(st, ast.For):
            iterable = _eval_ast_expr(st.iter, local_scope, env, steps, max_steps)
            if len(iterable) > 500:
                raise FormulaError("Цикл for в функции превышает 500 итераций")
            for item in iterable:
                if isinstance(st.target, ast.Name):
                    if st.target.id.startswith("_"):
                        raise FormulaError("Запрещённое имя переменной цикла")
                    local_scope[st.target.id] = item
                elif isinstance(st.target, (ast.Tuple, ast.List)) and all(isinstance(x, ast.Name) for x in st.target.elts):
                    vals_t = list(item)
                    if len(vals_t) != len(st.target.elts):
                        raise FormulaError("Несовпадение числа переменных в распаковке цикла")
                    for nm_node, v_item in zip(st.target.elts, vals_t):
                        local_scope[nm_node.id] = v_item
                else:
                    raise FormulaError("Неподдерживаемая переменная цикла for")
                try:
                    _exec_ast_stmts(st.body, local_scope, env, steps, max_steps)
                except _ContinueSignal:
                    continue
                except _BreakSignal:
                    break
            continue
        raise FormulaError(f"Запрещённая конструкция в функции (строка {getattr(st, 'lineno', '?')}): {type(st).__name__}")


def parse_custom_funcs(code_str: str):
    """Разбирает и проверяет блок пользовательских функций def курса (без выполнения)."""
    code = (code_str or "").strip()
    if not code:
        return {"consts": [], "funcs": [], "names": []}
    if len(code) > 8000:
        raise FormulaError("Код функций слишком длинный (>8000 симв.)")
    try:
        mod = ast.parse(code, mode="exec")
    except SyntaxError as e:
        raise FormulaError(f"Синтаксическая ошибка в функциях (стр. {e.lineno}, поз. {e.offset}): {e.msg}")

    if sum(1 for _ in ast.walk(mod)) > 1200:
        raise FormulaError("Код функций слишком сложный (>1200 узлов AST)")

    consts = []
    funcs = []
    names = []
    for st in mod.body:
        if isinstance(st, ast.FunctionDef):
            if st.name.startswith("_"):
                raise FormulaError(f"Запрещённое имя функции: {st.name}")
            if st.decorator_list:
                raise FormulaError("Декораторы в функциях запрещены")
            if st.args.kwonlyargs or st.args.posonlyargs or st.args.vararg or st.args.kwarg:
                raise FormulaError(f"В функции {st.name} используйте обычные параметры (можно со значениями по умолчанию)")
            funcs.append(st)
            names.append(st.name)
        elif isinstance(st, ast.Assign):
            if len(st.targets) != 1 or not isinstance(st.targets[0], ast.Name) or st.targets[0].id.startswith("_"):
                raise FormulaError("На верхнем уровне разрешены только простые переменные и def")
            consts.append((st.targets[0].id, st.value))
        elif isinstance(st, ast.Expr) and isinstance(st.value, ast.Constant) and isinstance(st.value.value, str):
            continue
        else:
            raise FormulaError(f"На верхнем уровне разрешены только определения def и константы (строка {getattr(st, 'lineno', '?')})")
    return {"consts": consts, "funcs": funcs, "names": names}


def bind_custom_funcs(parsed_bundle: dict, env: dict):
    """Привязывает распарсенные функции к env конкретного студента и добавляет их в env."""
    if not parsed_bundle or (not parsed_bundle.get("consts") and not parsed_bundle.get("funcs")):
        return
    steps = [0]
    depth = [0]
    for cname, cnode in parsed_bundle.get("consts") or []:
        env[cname] = _eval_ast_expr(cnode, {}, env, steps, max_steps=6000)

    for fnode in parsed_bundle.get("funcs") or []:
        arg_names = [a.arg for a in fnode.args.args]
        def_nodes = list(fnode.args.defaults)

        def _make_fn(fn_ast=fnode, p_names=arg_names, d_nodes=def_nodes):
            def _fn(*args, **kwargs):
                depth[0] += 1
                if depth[0] > 16:
                    depth[0] -= 1
                    raise FormulaError(f"Превышена глубина рекурсии в {fn_ast.name}")
                try:
                    lscope = {}
                    # Дефолтные значения вычисляем в текущем env
                    defaults = [_eval_ast_expr(dn, {}, env, steps, max_steps=6000) for dn in d_nodes]
                    n_req = len(p_names) - len(defaults)
                    if len(args) > len(p_names):
                        raise FormulaError(f"Функция {fn_ast.name}() получила слишком много аргументов")
                    for idx, pname in enumerate(p_names):
                        if idx < len(args):
                            lscope[pname] = args[idx]
                        elif pname in kwargs:
                            lscope[pname] = kwargs.pop(pname)
                        elif idx >= n_req:
                            lscope[pname] = defaults[idx - n_req]
                        else:
                            raise FormulaError(f"В функцию {fn_ast.name}() не передан аргумент «{pname}»")
                    if kwargs:
                        raise FormulaError(f"Неизвестный аргумент в {fn_ast.name}(): {next(iter(kwargs))}")
                    try:
                        _exec_ast_stmts(fn_ast.body, lscope, env, steps, max_steps=6000)
                        return 0.0
                    except _ReturnSignal as rs:
                        return rs.value
                finally:
                    depth[0] -= 1
            return _fn

        env[fnode.name] = _make_fn()


def _eval_formula_with_unrounded(expr: str, base_env: dict, parsed_custom_funcs, eff_max: float = 0.0):
    """
    Вычисляет формулу и, если используется целочисленное округление (round / roundup(..., 0) / ceil / floor),
    возвращает (rounded_val, {"unrounded": ..., "round_kind": ..., "capped": ...}).
    """
    rv = eval_safe_formula(expr, base_env)
    if not isinstance(rv, (int, float)):
        return rv, None

    val = round(float(rv), 2)
    expr_s = (expr or "").strip()
    if not expr_s or abs(val - round(val)) > 1e-6:
        return val, None

    rstate = {"kind": None, "arg": None, "calls": 0}

    def _probe_round(x, nd=None):
        if nd is None or int(nd) == 0:
            rstate["calls"] += 1
            rstate["kind"] = "round_py"
            rstate["arg"] = float(x)
            return float(x)
        return round(float(x), int(nd))

    def _probe_roundup(x, nd=0):
        if int(nd or 0) == 0:
            rstate["calls"] += 1
            rstate["kind"] = "ceil"
            rstate["arg"] = float(x)
            return float(x)
        return _safe_roundup(x, nd)

    def _probe_ceil(x):
        rstate["calls"] += 1
        rstate["kind"] = "ceil"
        rstate["arg"] = float(x)
        return float(x)

    def _probe_floor(x):
        rstate["calls"] += 1
        rstate["kind"] = "floor"
        rstate["arg"] = float(x)
        return float(x)

    unr_env = dict(base_env)
    unr_env["round"] = _probe_round
    unr_env["roundup"] = _probe_roundup
    unr_env["ceil"] = _probe_ceil
    unr_env["floor"] = _probe_floor
    bind_custom_funcs(parsed_custom_funcs, unr_env)

    try:
        urv = eval_safe_formula(expr_s, unr_env)
    except FormulaError:
        return val, None

    if not isinstance(urv, (int, float)) or not rstate["kind"]:
        return val, None

    unr_val = round(float(urv), 4)
    raw_arg = round(float(rstate["arg"]), 4) if rstate["arg"] is not None else unr_val
    kind = rstate["kind"]
    int_val = int(round(val))
    capped = (eff_max > 0 and raw_arg > eff_max and abs(unr_val - eff_max) < 1e-4)
    check_v = raw_arg if capped else unr_val

    consistent = False
    if rstate["calls"] == 1:
        if kind == "round_py" and (round(check_v) == int_val or capped):
            consistent = True
        elif kind == "ceil" and (math.ceil(check_v) == int_val or capped):
            consistent = True
        elif kind == "floor" and (math.floor(check_v) == int_val or capped):
            consistent = True

    meta = {
        "unrounded": raw_arg if capped else unr_val,
        "round_kind": kind if consistent else "custom",
        "capped": capped,
    }
    return val, meta


def eval_safe_formula(expr: str, env: dict):
    expr = (expr or "").strip()
    if not expr:
        return None
    if len(expr) > 1200:
        raise FormulaError("Формула слишком длинная (>1200 симв.)")
    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError as e:
        raise FormulaError(f"Синтаксическая ошибка: {e.msg} (поз. {e.offset})")

    if sum(1 for _ in ast.walk(tree)) > 260:
        raise FormulaError("Формула слишком сложная (>260 узлов AST)")

    steps = [0]
    try:
        res = _eval_ast_expr(tree, {}, env, steps, max_steps=6000)
    except FormulaError:
        raise
    except Exception as e:
        raise FormulaError(f"Ошибка вычисления: {e}")
    if isinstance(res, bool):
        return int(res)
    if isinstance(res, (int, float)):
        if math.isnan(res) or math.isinf(res):
            return 0.0
        return round(float(res), 4)
    return res


def _build_math_env(
    val_map, raw_map, max_map, stats_map, ordered_keys,
    extra=None, all_raw_by_student=None, cur_student_id=None,
):
    avg_of = {k: stats_map[k]["avg"] for k in stats_map}
    med_of = {k: stats_map[k]["median"] for k in stats_map}
    solve_rate = {k: stats_map[k]["solve_rate"] for k in stats_map}
    std_of = {k: stats_map[k]["std"] for k in stats_map}
    solved_cnt = {k: stats_map[k]["solved_cnt"] for k in stats_map}
    present_cnt = {k: stats_map[k]["present_cnt"] for k in stats_map}

    def auto_weighted(keys_arg=None, target=10.0, eps=0.15):
        """Автоматические веса по средней решаемости группы: сложнее задача -> выше вес."""
        ks = list(keys_arg) if keys_arg is not None else list(ordered_keys)
        if not ks:
            return 0.0
        weights = {}
        for k in ks:
            sr = float(solve_rate.get(k, 0.0))
            weights[k] = 1.0 / (sr + max(0.01, float(eps)))
        w_sum = sum(weights.values())
        if w_sum <= 0:
            return 0.0
        num = 0.0
        for k in ks:
            m = float(max_map.get(k, 1.0)) or 1.0
            frac = float(val_map.get(k, 0.0)) / m
            num += weights[k] * frac
        return float(target) * (num / w_sum)

    def inv_weight(k, eps=0.15):
        return 1.0 / (float(solve_rate.get(k, 0.0)) + max(0.01, float(eps)))

    def is_present(k):
        return raw_map.get(k) is not None

    def solve_rate_by(task_key, by_key="variant"):
        """Средняя решаемость задачи (0..1) строго внутри того же варианта/группы параметра by_key."""
        if not all_raw_by_student or cur_student_id is None:
            return float(solve_rate.get(task_key, 0.0))
        cur_grp_val = raw_map.get(by_key)
        if cur_grp_val is None or cur_grp_val == "":
            return float(solve_rate.get(task_key, 0.0))

        def _norm_g(v):
            if isinstance(v, float) and v.is_integer():
                return str(int(v))
            return str(v).strip().lower()

        target_g = _norm_g(cur_grp_val)
        scores_in_grp = []
        for s_id, s_raw in all_raw_by_student.items():
            gv = s_raw.get(by_key)
            if gv is None or gv == "" or _norm_g(gv) != target_g:
                continue
            sv = s_raw.get(task_key)
            if sv is not None:
                scores_in_grp.append(float(sv))
        ms = float(max_map.get(task_key, 0.0) or 0.0)
        if not scores_in_grp or ms <= 0:
            return float(solve_rate.get(task_key, 0.0))
        return round((sum(scores_in_grp) / len(scores_in_grp)) / ms, 6)

    def norm_weighted(keys_arg=None, variant_key="variant", skat_key="skat", comp=0.0, default_skat=-1.0, cap=None, ndigits=1):
        """
        Нормированный итог по аналогии с Excel LET/SWITCH/LAMBDA:
        sum(val[k] * clamp(solve_rate_by(k, variant_key) + comp_for_variant, 0.01, 1.0) ** skat).
        """
        ks = list(keys_arg) if keys_arg is not None else list(ordered_keys)
        if not ks:
            return 0.0
        comp_v = _safe_switch(raw_map.get(variant_key), comp, 0.0) if isinstance(comp, dict) else float(comp or 0.0)
        sk_raw = raw_map.get(skat_key) if skat_key else None
        sk = float(sk_raw) if sk_raw is not None else float(default_skat)

        total = 0.0
        for k in ks:
            sr = solve_rate_by(k, variant_key) if (variant_key and raw_map.get(variant_key) is not None) else float(solve_rate.get(k, 0.0))
            mult = _safe_clamp(sr + comp_v, 0.01, 1.0) ** sk
            total += float(val_map.get(k, 0.0)) * mult

        if ndigits is not None:
            total = _safe_roundup(total, int(ndigits))
        if cap is not None:
            total = min(float(cap), total)
        return total

    env = dict(SAFE_FUNCS)
    env.update({
        "val": val_map,
        "raw": raw_map,
        "max_of": max_map,
        "avg_of": avg_of,
        "med_of": med_of,
        "solve_rate": solve_rate,
        "std_of": std_of,
        "solved_cnt": solved_cnt,
        "present_cnt": present_cnt,
        "keys": list(ordered_keys),
        "vals": [val_map.get(k, 0.0) for k in ordered_keys],
        "auto_weighted": auto_weighted,
        "inv_weight": inv_weight,
        "is_present": is_present,
        "solve_rate_by": solve_rate_by,
        "norm_weighted": norm_weighted,
    })
    for k, v in val_map.items():
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", k) and k not in env:
            env[k] = v
    if extra:
        env.update(extra)
    return env



def _compute_task_weights_for_assessment(
    a: dict, tlist: list, students: list,
    task_vals: dict, task_raw: dict, eff_raw_for_stats: dict,
    max_map_t: dict, task_stats_a: dict, input_keys: list, param_keys: list,
    parsed_custom_funcs: dict,
):
    """
    Возвращает {(student_id, task_key): (weight, weighted_value)} для работы,
    если в самой работе или в её formula-подколонке используется взвешивающая формула.
    """
    if a.get("kind") != "multi" or not input_keys:
        return {}

    is_draft = bool(int(a.get("draft_mode") or 0))
    target_expr = ((a.get("draft_formula_expr") or "").strip() if is_draft else (a.get("formula_expr") or "").strip())
    # Если итог работы ссылается просто на формулу подколонки (напр. norm_itog) или пуст — ищем formula-подколонку
    ft_by_key = {t["key"]: (t.get("formula_expr") or "").strip() for t in tlist if t.get("col_type") == "formula" and (t.get("formula_expr") or "").strip()}
    if not target_expr:
        if ft_by_key:
            target_expr = list(ft_by_key.values())[-1]
    elif target_expr in ft_by_key:
        target_expr = ft_by_key[target_expr]

    if not target_expr:
        return {}

    # Проверяем, есть ли явная пользовательская функция mult / weight / multiplier
    mult_fn_ast = None
    if parsed_custom_funcs:
        for fn_node in parsed_custom_funcs.get("funcs") or []:
            if fn_node.name in {"mult", "weight", "multiplier"}:
                mult_fn_ast = fn_node
                break

    # Проверяем, стоит ли вообще считать веса (чтобы для простой суммы sum(vals) не плодить ×1.0)
    is_plain_sum = target_expr.replace(" ", "") in {"sum(vals)", "round(sum(vals),2)", "round(sum(vals),1)"}
    if is_plain_sum and not mult_fn_ast:
        return {}

    out = {}
    for s in students:
        sid = s["id"]
        s_raw = task_raw[sid]
        s_vals = task_vals[sid]

        # Подготавливаем env для вычисления весов этого студента
        w_env = _build_math_env(
            s_vals, s_raw, max_map_t, task_stats_a, input_keys,
            all_raw_by_student=eff_raw_for_stats, cur_student_id=sid,
        )
        bind_custom_funcs(parsed_custom_funcs, w_env)

        # Вариант 1: вызываем пользовательскую функцию mult(...) напрямую, если формула её использует или она объявлена
        use_mult_fn = bool(mult_fn_ast and (mult_fn_ast.name in target_expr or any(f"{mult_fn_ast.name}(" in ex for ex in ft_by_key.values()) or any(fn_n in target_expr for fn_n in (parsed_custom_funcs.get("names") or []))))
        if use_mult_fn:
            fn_obj = w_env.get(mult_fn_ast.name)
            p_names = [arg.arg for arg in mult_fn_ast.args.args]
            n_req = len(p_names) - len(mult_fn_ast.args.defaults)
            for tk in input_keys:
                rv = s_raw.get(tk)
                if rv is None:
                    continue
                call_kwargs = {}
                ok_args = True
                for idx, pn in enumerate(p_names):
                    pnl = pn.lower()
                    if pnl in {"k", "key", "task", "task_key"}:
                        call_kwargs[pn] = tk
                    elif pn in s_raw:
                        pv = s_raw.get(pn)
                        if pv is not None:
                            call_kwargs[pn] = pv
                        elif idx < n_req:
                            ok_args = False
                            break
                    elif idx < n_req:
                        ok_args = False
                        break
                if not ok_args:
                    continue
                try:
                    w = float(fn_obj(**call_kwargs))
                    out[(sid, tk)] = (round(w, 4), round(float(rv) * w, 2))
                except Exception:
                    continue
            continue

        # Вариант 2: универсальная проба без округления roundup (F(0.01*e_k) - F(0)) / 0.01
        probe_vals = dict(s_vals)
        for ik in input_keys:
            probe_vals[ik] = 0.0
        p_env0 = _build_math_env(
            probe_vals, s_raw, max_map_t, task_stats_a, input_keys,
            all_raw_by_student=eff_raw_for_stats, cur_student_id=sid,
        )
        p_env0["roundup"] = lambda x, nd=0: float(x)
        p_env0["round"] = lambda x, nd=0: float(x)
        bind_custom_funcs(parsed_custom_funcs, p_env0)
        try:
            f0 = float(eval_safe_formula(target_expr, p_env0) or 0.0)
        except Exception:
            continue

        for tk in input_keys:
            rv = s_raw.get(tk)
            if rv is None:
                continue
            pv = dict(probe_vals)
            pv[tk] = 0.01
            p_env1 = _build_math_env(
                pv, s_raw, max_map_t, task_stats_a, input_keys,
                all_raw_by_student=eff_raw_for_stats, cur_student_id=sid,
            )
            p_env1["roundup"] = lambda x, nd=0: float(x)
            p_env1["round"] = lambda x, nd=0: float(x)
            bind_custom_funcs(parsed_custom_funcs, p_env1)
            try:
                f1 = float(eval_safe_formula(target_expr, p_env1) or 0.0)
                w = (f1 - f0) / 0.01
                out[(sid, tk)] = (round(w, 4), round(float(rv) * w, 2))
            except Exception:
                continue

    return out


def compute_col_stats(values_with_none, max_score: float):
    present = [float(v) for v in values_with_none if isinstance(v, (int, float)) and not isinstance(v, bool)]
    n_total = len(values_with_none)
    n_pres = len(present)
    if not present:
        return {
            "count": n_total, "present_cnt": 0, "solved_cnt": 0,
            "avg": 0.0, "median": 0.0, "std": 0.0,
            "min": 0.0, "max": 0.0, "q25": 0.0, "q75": 0.0,
            "solve_rate": 0.0, "max_score": float(max_score or 0),
        }
    sp = sorted(present)
    avg_v = sum(sp) / n_pres
    med_v = float(statistics.median(sp))
    std_v = float(statistics.pstdev(sp)) if n_pres > 1 else 0.0
    q25 = sp[max(0, int(0.25 * (n_pres - 1)))]
    q75 = sp[min(n_pres - 1, int(0.75 * (n_pres - 1)))]
    ms = float(max_score or 0)
    sr = (avg_v / ms) if ms > 0 else 0.0
    return {
        "count": n_total,
        "present_cnt": n_pres,
        "solved_cnt": sum(1 for x in sp if x > 0),
        "avg": round(avg_v, 2),
        "median": round(med_v, 2),
        "std": round(std_v, 2),
        "min": round(sp[0], 2),
        "max": round(sp[-1], 2),
        "q25": round(q25, 2),
        "q75": round(q75, 2),
        "solve_rate": round(sr, 4),
        "max_score": ms,
    }


_GB_CACHE_LOCK = threading.Lock()
_GB_CACHE = {}  # (group_id, include_hidden) -> (ts, payload)
_GB_CACHE_TTL = 300.0


def invalidate_gradebook_cache():
    with _GB_CACHE_LOCK:
        _GB_CACHE.clear()


def compute_group_gradebook(group_id: int, include_hidden: bool = False, use_cache: bool = True, ignore_frozen: bool = False):
    key = (int(group_id), bool(include_hidden))
    now = time.time()
    if use_cache and not ignore_frozen:
        with _GB_CACHE_LOCK:
            hit = _GB_CACHE.get(key)
            if hit and (now - hit[0]) < _GB_CACHE_TTL:
                return hit[1]
    res = _compute_group_gradebook_uncached(group_id, include_hidden=include_hidden, ignore_frozen=ignore_frozen)
    if res is not None and not ignore_frozen:
        with _GB_CACHE_LOCK:
            _GB_CACHE[key] = (time.time(), res)
    return res


def _compute_group_gradebook_uncached(group_id: int, include_hidden: bool = False, ignore_frozen: bool = False):
    """
    Вычисляет ПОЛНУЮ ведомость группы (все работы, все подзадачи, формулы с автовесами,
    статистику по каждой задаче и работе, гистограммы, рейтинги студентов).
    """
    with get_db() as con:
        grp = con.execute("""
            SELECT g.*, c.title AS course_title, c.subtitle AS course_subtitle,
                   COALESCE(c.custom_funcs, '') AS custom_funcs
            FROM groups g JOIN courses c ON c.id = g.course_id
            WHERE g.id = ?
        """, (group_id,)).fetchone()
        if not grp:
            return None
        grp = dict(grp)

        # Если таблица заморожена — студентам (include_hidden=False) отдаём сохранённый снимок
        if (not include_hidden) and (not ignore_frozen) and int(grp.get("is_frozen") or 0) == 1 and (grp.get("frozen_snapshot") or "").strip():
            try:
                snap = json.loads(grp["frozen_snapshot"])
                snap.setdefault("group", {})
                snap["group"].pop("is_frozen", None)
                snap["group"].pop("frozen_at", None)
                live_cm = [dict(r) for r in con.execute(
                    "SELECT * FROM materials WHERE course_id=? AND task_id IS NULL AND assessment_id IS NULL AND visible=1 ORDER BY sort_order ASC, id ASC",
                    (grp["course_id"],),
                ).fetchall()]
                snap["course_materials"] = [{
                    "id": m["id"], "course_id": m["course_id"], "assessment_id": None, "task_id": None,
                    "category": m["category"], "title": m["title"], "description": m["description"] or "",
                    "orig_filename": m["orig_filename"] or "",
                    "has_file": bool((m.get("file_path") or "").strip() or (m.get("vault_rel_path") or "").strip()),
                    "ext_url": m["ext_url"] or "", "file_size": int(m.get("file_size") or 0), "visible": 1,
                } for m in live_cm]
                return snap
            except Exception:
                pass

        students = [dict(r) for r in con.execute(
            "SELECT * FROM students WHERE group_id=? AND active=1",
            (group_id,),
        ).fetchall()]
        students.sort(key=lambda r: (r["full_name"] or "").strip().lower())

        inactive_students = []
        if include_hidden:
            inactive_students = [dict(r) for r in con.execute(
                "SELECT id, full_name, group_label, student_note FROM students WHERE group_id=? AND active=0",
                (group_id,),
            ).fetchall()]
            inactive_students.sort(key=lambda r: (r["full_name"] or "").strip().lower())

        a_sql = "SELECT * FROM assessments WHERE course_id=?" + ("" if include_hidden else " AND visible=1") + " ORDER BY sort_order ASC, id ASC"
        assessments = [dict(r) for r in con.execute(a_sql, (grp["course_id"],)).fetchall()]

        tasks_by_assess = {}
        all_task_ids = []
        for a in assessments:
            t_sql = "SELECT * FROM tasks WHERE assessment_id=?" + ("" if include_hidden else " AND visible=1") + " ORDER BY sort_order ASC, id ASC"
            tlist = [dict(r) for r in con.execute(t_sql, (a["id"],)).fetchall()]
            tasks_by_assess[a["id"]] = tlist
            all_task_ids.extend(t["id"] for t in tlist)

        scores_map = {}  # (student_id, task_id) -> dict
        if students and all_task_ids:
            s_ph = ",".join("?" for _ in students)
            t_ph = ",".join("?" for _ in all_task_ids)
            rows = con.execute(
                f"SELECT * FROM scores WHERE student_id IN ({s_ph}) AND task_id IN ({t_ph})",
                [s["id"] for s in students] + all_task_ids,
            ).fetchall()
            for r in rows:
                scores_map[(r["student_id"], r["task_id"])] = dict(r)

        zeroed_set = set()
        if students:
            s_ph = ",".join("?" for _ in students)
            for zr in con.execute(
                f"SELECT student_id, assessment_id FROM assessment_zeroed WHERE zeroed=1 AND student_id IN ({s_ph})",
                [s["id"] for s in students],
            ).fetchall():
                zeroed_set.add((zr["student_id"], zr["assessment_id"]))

    # Шаг 1: вычисляем все input & formula задачи внутри каждой работы (multi/single)
    # task_vals[aid][sid][tkey] = numeric_or_none
    task_vals = {}
    task_raw = {}
    task_stats = {}
    assess_vals = {s["id"]: {} for s in students}
    task_weights = {}
    variant_stats_by_assess = {}
    assess_raw = {s["id"]: {} for s in students}
    assess_formula_meta = {s["id"]: {} for s in students}
    pre_zero_task = {}
    pre_zero_assess = {s["id"]: {} for s in students}
    assess_stats = {}
    formula_errors = {}
    parsed_custom_funcs = None
    if (grp.get("custom_funcs") or "").strip():
        try:
            parsed_custom_funcs = parse_custom_funcs(grp["custom_funcs"])
        except FormulaError as fe:
            formula_errors["custom_funcs"] = str(fe)

    for a in assessments:
        aid = a["id"]
        akey = a["key"]
        tlist = tasks_by_assess.get(aid, [])
        if a["kind"] == "formula":
            continue

        task_vals[aid] = {s["id"]: {} for s in students}
        task_raw[aid] = {s["id"]: {} for s in students}
        task_stats[aid] = {}

        input_tasks = [t for t in tlist if t["col_type"] == "input"]
        param_tasks = [t for t in tlist if t["col_type"] in {"param", "select"}]
        formula_tasks = [t for t in tlist if t["col_type"] == "formula"]
        input_keys = [t["key"] for t in input_tasks]
        max_map_t = {t["key"]: float(t["max_score"] or 0) for t in tlist}

        # 1a. Собираем сырые баллы input, param и статусы ячеек
        pres_keys = [t["key"] for t in param_tasks if t["key"].lower() not in {"skat", "cheat", "penalty"}]
        has_pres_param = bool(pres_keys)
        task_stat_flags = {s["id"]: {} for s in students}
        eff_raw_for_stats = {s["id"]: {} for s in students}

        for t in input_tasks + param_tasks:
            tk = t["key"]
            for s in students:
                sc = scores_map.get((s["id"], t["id"]))
                if sc and sc["value"] is not None:
                    v = float(sc["value"])
                elif sc and (sc.get("text_value") or "").strip():
                    v = sc["text_value"].strip()
                else:
                    v = None
                st_flag = (sc["status"] if sc else "ok") or "ok"
                task_raw[aid][s["id"]][tk] = v
                task_vals[aid][s["id"]][tk] = v if isinstance(v, str) else (float(v) if v is not None else 0.0)
                task_stat_flags[s["id"]][tk] = st_flag

        # Определяем присутствие на работе: если заполнен параметр варианта (или другой параметр кроме ската),
        # значит студент пришёл — пустые задачи считаются как 0.0 для статистики и итогов!
        param_present = {}
        student_present = {}
        for s in students:
            sid = s["id"]
            p_pres = has_pres_param and any(task_raw[aid][sid].get(pk) is not None for pk in pres_keys)
            param_present[sid] = p_pres
            student_present[sid] = p_pres or any(task_raw[aid][sid].get(ik) is not None for ik in input_keys)

        zeroed_sids = {s["id"] for s in students if a["kind"] == "multi" and (s["id"], aid) in zeroed_set}

        # Сначала строим исходные (до обнуления) эффективные массивы, если кто-то обнулён
        orig_task_raw = {s["id"]: dict(task_raw[aid][s["id"]]) for s in students} if zeroed_sids else None
        orig_task_vals = {s["id"]: dict(task_vals[aid][s["id"]]) for s in students} if zeroed_sids else None
        orig_eff_raw = {s["id"]: {} for s in students} if zeroed_sids else None
        orig_task_stats = {}

        if zeroed_sids:
            pre_zero_task[aid] = {}
            for zsid in zeroed_sids:
                pre_zero_task[aid][zsid] = {tk: orig_task_raw[zsid].get(tk) for tk in input_keys}
                for tk in input_keys:
                    task_raw[aid][zsid][tk] = 0.0
                    task_vals[aid][zsid][tk] = 0.0
                student_present[zsid] = True

            for t in input_tasks + param_tasks:
                tk = t["key"]
                is_inp = (t["col_type"] == "input")
                orig_col = []
                for s in students:
                    sid = s["id"]
                    ov = orig_task_raw[sid].get(tk)
                    st_flag = task_stat_flags[sid][tk]
                    if ov is not None:
                        eo = ov
                    elif is_inp and param_present[sid] and st_flag not in {"absent", "excused"}:
                        eo = 0.0
                    else:
                        eo = None
                    orig_eff_raw[sid][tk] = eo
                    orig_col.append(eo)
                orig_task_stats[tk] = compute_col_stats(orig_col, t["max_score"])

        for t in input_tasks + param_tasks:
            tk = t["key"]
            is_inp = (t["col_type"] == "input")
            col_list = []
            for s in students:
                sid = s["id"]
                v = task_raw[aid][sid][tk]
                st_flag = task_stat_flags[sid][tk]
                if is_inp and sid in zeroed_sids:
                    eff_v = 0.0
                elif v is not None:
                    eff_v = v
                elif is_inp and param_present[sid] and st_flag not in {"absent", "excused"}:
                    eff_v = 0.0
                else:
                    eff_v = None
                eff_raw_for_stats[sid][tk] = eff_v
                col_list.append(eff_v)
            task_stats[aid][tk] = compute_col_stats(col_list, t["max_score"])

        # 1b. Вычисляем подколонки-формулы внутри этой работы (в порядке sort_order)
        for ft in formula_tasks:
            tk = ft["key"]
            if zeroed_sids:
                for s in students:
                    sid = s["id"]
                    o_env = _build_math_env(
                        orig_task_vals[sid], orig_task_raw[sid], max_map_t, orig_task_stats, input_keys,
                        all_raw_by_student=orig_eff_raw, cur_student_id=sid,
                    )
                    bind_custom_funcs(parsed_custom_funcs, o_env)
                    try:
                        orv = eval_safe_formula(ft["formula_expr"], o_env)
                        onum = float(orv) if isinstance(orv, (int, float)) else 0.0
                    except FormulaError:
                        onum = 0.0
                    o_pres = (not input_keys) or param_present[sid] or any(orig_task_raw[sid].get(ik) is not None for ik in input_keys)
                    oval_opt = round(onum, 4) if o_pres else None
                    orig_task_raw[sid][tk] = oval_opt
                    orig_eff_raw[sid][tk] = oval_opt
                    orig_task_vals[sid][tk] = onum if o_pres else 0.0
                    if sid in zeroed_sids:
                        pre_zero_task[aid][sid][tk] = oval_opt

            col_list = []
            for s in students:
                sid = s["id"]
                if sid in zeroed_sids:
                    val_opt = 0.0
                    task_raw[aid][sid][tk] = 0.0
                    eff_raw_for_stats[sid][tk] = 0.0
                    task_vals[aid][sid][tk] = 0.0
                    col_list.append(0.0)
                    continue
                env = _build_math_env(
                    task_vals[aid][sid], task_raw[aid][sid], max_map_t, task_stats[aid], input_keys,
                    all_raw_by_student=eff_raw_for_stats, cur_student_id=sid,
                )
                bind_custom_funcs(parsed_custom_funcs, env)
                try:
                    rv = eval_safe_formula(ft["formula_expr"], env)
                    num = float(rv) if isinstance(rv, (int, float)) else 0.0
                except FormulaError as fe:
                    formula_errors[f"task:{ft['id']}"] = str(fe)
                    num = 0.0
                any_inp = (not input_keys) or student_present[sid]
                val_opt = round(num, 4) if any_inp else None
                task_raw[aid][sid][tk] = val_opt
                eff_raw_for_stats[sid][tk] = val_opt
                task_vals[aid][sid][tk] = num if any_inp else 0.0
                col_list.append(val_opt)
            task_stats[aid][tk] = compute_col_stats(col_list, ft["max_score"])

        # 1c. Вычисляем итог по самой работе (multi / single)
        a_col_list = []
        a_val_by_sid = {}
        is_draft = bool(int(a.get("draft_mode") or 0))
        draft_expr = (a.get("draft_formula_expr") or "").strip()
        active_expr = draft_expr if is_draft else (a.get("formula_expr") or "").strip()
        show_total = (int(a["show_total"]) if a.get("show_total") is not None else 1) == 1
        hide_total_now = (not include_hidden) and (a["kind"] == "multi") and (not show_total)

        eff_max = float(a["max_score"] or 0)
        if a["kind"] == "multi":
            if is_draft and not draft_expr:
                eff_max = sum(float(t["max_score"] or 0) for t in input_tasks)
            elif (not active_expr) and eff_max <= 0:
                eff_max = sum(float(t["max_score"] or 0) for t in input_tasks)

        orig_weights = {}
        if zeroed_sids and not hide_total_now:
            orig_weights = _compute_task_weights_for_assessment(
                a, tlist, students, orig_task_vals, orig_task_raw, orig_eff_raw,
                max_map_t, orig_task_stats, input_keys, [t["key"] for t in param_tasks], parsed_custom_funcs,
            )

        for s in students:
            sid = s["id"]
            if a["kind"] == "single":
                if input_tasks:
                    tk0 = input_tasks[0]["key"]
                    rv = task_raw[aid][sid].get(tk0)
                    assess_raw[sid][akey] = rv
                    assess_vals[sid][akey] = float(rv) if rv is not None else 0.0
                    a_col_list.append(rv)
                    a_val_by_sid[sid] = rv
                else:
                    assess_raw[sid][akey] = None
                    assess_vals[sid][akey] = 0.0
                    a_col_list.append(None)
                    a_val_by_sid[sid] = None
            elif sid in zeroed_sids:
                raw_pz_sum = round(sum(
                    float(orig_task_raw[sid][tk])
                    for tk in input_keys
                    if isinstance(orig_task_raw[sid].get(tk), (int, float))
                ), 2)
                if active_expr:
                    pz_env = _build_math_env(
                        orig_task_vals[sid], orig_task_raw[sid], max_map_t, orig_task_stats, input_keys,
                        all_raw_by_student=orig_eff_raw, cur_student_id=sid,
                    )
                    bind_custom_funcs(parsed_custom_funcs, pz_env)
                    try:
                        pz_out = eval_safe_formula(active_expr, pz_env)
                        pz_tot = round(float(pz_out), 2) if isinstance(pz_out, (int, float)) else 0.0
                    except FormulaError:
                        pz_tot = 0.0
                else:
                    pz_tot = raw_pz_sum
                pre_zero_assess[sid][akey] = {
                    "total": pz_tot,
                    "raw_sum": raw_pz_sum,
                    "weights": {tk: orig_weights.get((sid, tk)) for tk in input_keys if (sid, tk) in orig_weights},
                }
                assess_raw[sid][akey] = 0.0
                assess_vals[sid][akey] = 0.0
                a_col_list.append(0.0)
                a_val_by_sid[sid] = 0.0
            else:
                any_pres = student_present[sid]
                expr = active_expr
                if expr:
                    env = _build_math_env(
                        task_vals[aid][sid], task_raw[aid][sid], max_map_t, task_stats[aid], input_keys,
                        all_raw_by_student=eff_raw_for_stats, cur_student_id=sid,
                    )
                    bind_custom_funcs(parsed_custom_funcs, env)
                    try:
                        out_v = eval_safe_formula(expr, env)
                        num = float(out_v) if isinstance(out_v, (int, float)) else 0.0
                    except FormulaError as fe:
                        formula_errors[f"assess:{aid}"] = str(fe)
                        num = 0.0
                    val_opt = round(num, 2) if any_pres else None
                else:
                    num = round(sum(task_vals[aid][sid].get(tk, 0.0) for tk in input_keys), 2)
                    val_opt = num if any_pres else None

                assess_raw[sid][akey] = val_opt
                assess_vals[sid][akey] = float(val_opt) if val_opt is not None else 0.0
                a_col_list.append(val_opt)
                a_val_by_sid[sid] = val_opt

        if hide_total_now:
            for s in students:
                assess_raw[s["id"]][akey] = None
                assess_vals[s["id"]][akey] = 0.0
                a_val_by_sid[s["id"]] = None
            assess_stats[akey] = compute_col_stats([], eff_max)
            task_weights[aid] = {}
        else:
            assess_stats[akey] = compute_col_stats(a_col_list, eff_max)
            task_weights[aid] = _compute_task_weights_for_assessment(
                a, tlist, students, task_vals[aid], task_raw[aid], eff_raw_for_stats,
                max_map_t, task_stats[aid], input_keys, [t["key"] for t in param_tasks], parsed_custom_funcs,
            )
            if zeroed_sids:
                for zsid in zeroed_sids:
                    for tk in input_keys:
                        task_weights[aid].pop((zsid, tk), None)
        a["effective_max_score"] = eff_max

        # 1d. Статистика по каждому варианту отдельно (для карусели в шапке и строк таблицы КР)
        if a["kind"] == "multi" and students:
            var_task = next(
                (t for t in tlist if t["col_type"] in {"select", "param"} and t["key"].lower() in {"variant", "var", "variant_1", "вариант"}),
                None,
            )
            if var_task is None:
                var_task = next(
                    (t for t in tlist if t["col_type"] == "select" and t["key"].lower() not in {"skat", "cheat", "penalty"}),
                    None,
                )
            if var_task is not None:
                def _norm_var_lbl(v):
                    if v is None or v == "":
                        return ""
                    if isinstance(v, float) and v.is_integer():
                        return str(int(v))
                    return str(v).strip()

                by_low = {}
                for s in students:
                    lbl = _norm_var_lbl(task_raw[aid][s["id"]].get(var_task["key"]))
                    if lbl:
                        by_low.setdefault(lbl.lower(), []).append((lbl, s["id"]))

                if len(by_low) >= 2:
                    try:
                        cfg_opts = [str(x).strip() for x in json.loads(var_task.get("options_json") or "[]") if str(x).strip()]
                    except Exception:
                        cfg_opts = []
                    ordered_vars = []
                    seen_low = set()
                    for opt in cfg_opts:
                        ol = opt.lower()
                        if ol in by_low and ol not in seen_low:
                            ordered_vars.append((opt, [sid for _, sid in by_low[ol]]))
                            seen_low.add(ol)
                    def _nat_k(item):
                        lbl = item[1][0][0]
                        return (0, float(lbl)) if re.fullmatch(r"-?\d+(?:\.\d+)?", lbl) else (1, lbl.lower())
                    for ol, pairs in sorted(by_low.items(), key=_nat_k):
                        if ol not in seen_low:
                            ordered_vars.append((pairs[0][0], [sid for _, sid in pairs]))
                            seen_low.add(ol)

                    v_groups = {}
                    v_labels = []
                    for v_lbl, v_sids in ordered_vars:
                        v_labels.append(v_lbl)
                        vt_stats = {}
                        for t in input_tasks + formula_tasks:
                            vt_stats[t["key"]] = compute_col_stats(
                                [eff_raw_for_stats[sid][t["key"]] for sid in v_sids],
                                t["max_score"],
                            )
                        tot_vals = [] if hide_total_now else [a_val_by_sid[sid] for sid in v_sids]
                        hist_vals = [float(v) for v in tot_vals if isinstance(v, (int, float)) and not isinstance(v, bool)]
                        v_groups[v_lbl] = {
                            "count": len(v_sids),
                            "tasks": vt_stats,
                            "total": compute_col_stats(tot_vals, eff_max),
                            "values": hist_vals,
                        }
                    variant_stats_by_assess[aid] = {
                        "task_key": var_task["key"],
                        "task_title": var_task["title"],
                        "options": v_labels,
                        "groups": v_groups,
                    }

    # Шаг 2: вычисляем итоговые формульные колонки обзорной таблицы (kind='formula')
    non_formula_keys = [a["key"] for a in assessments if a["kind"] != "formula"]
    max_map_a = {a["key"]: float(a.get("effective_max_score") or a.get("max_score") or 0) for a in assessments}

    for a in assessments:
        if a["kind"] != "formula":
            continue
        akey = a["key"]
        col_list = []
        a_max_f = float(a["max_score"] or 0)
        for s in students:
            # Передаём также словарь sub[akey][tkey] для доступа к отдельным задачам любой работы из общей формулы!
            sub_dict = {
                oa["key"]: dict(task_vals.get(oa["id"], {}).get(s["id"], {}))
                for oa in assessments if oa["kind"] != "formula"
            }
            env = _build_math_env(
                assess_vals[s["id"]], assess_raw[s["id"]], max_map_a, assess_stats, non_formula_keys,
                extra={"sub": sub_dict},
            )
            bind_custom_funcs(parsed_custom_funcs, env)
            try:
                val, fmeta = _eval_formula_with_unrounded(a["formula_expr"], env, parsed_custom_funcs, a_max_f)
                if isinstance(val, (int, float)):
                    assess_raw[s["id"]][akey] = val
                    assess_vals[s["id"]][akey] = val
                    if fmeta:
                        assess_formula_meta[s["id"]][akey] = fmeta
                    col_list.append(val)
                else:
                    assess_raw[s["id"]][akey] = val
                    assess_vals[s["id"]][akey] = val
                    col_list.append(None)
            except FormulaError as fe:
                formula_errors[f"assess:{a['id']}"] = str(fe)
                assess_raw[s["id"]][akey] = None
                assess_vals[s["id"]][akey] = 0.0
                col_list.append(None)
        assess_stats[akey] = compute_col_stats(col_list, a["max_score"])
        a["effective_max_score"] = float(a["max_score"] or 0)

    # Шаг 3: собираем чистую структуру для API (без приватных заметок, если include_hidden=False!)
    # Подготавливаем детальные ячейки для студентов
    student_rows = []
    for s in students:
        sid = s["id"]
        overview_cells = {}
        detail_cells = {}
        for a in assessments:
            aid = a["id"]
            akey = a["key"]
            show_llm_a = include_hidden or ((int(a["show_llm_flag"]) if a.get("show_llm_flag") is not None else 1) == 1)
            if a["kind"] == "single" and tasks_by_assess.get(aid):
                t0 = tasks_by_assess[aid][0]
                sc = scores_map.get((sid, t0["id"])) or {}
                llm_v = int(sc.get("llm_flag") or 0) if (sc and show_llm_a) else 0
                overview_cells[akey] = {
                    "value": assess_raw[sid].get(akey),
                    "task_id": t0["id"],
                    "status": sc.get("status") or "ok",
                    "comment": sc.get("comment") or "",
                    **({"llm_flag": llm_v} if llm_v else {}),
                    **({"private_comment": sc.get("private_comment") or ""} if include_hidden else {}),
                }
            else:
                # Сколько комментариев и отметок LLM внутри multi-работы
                cm_cnt = 0
                llm_cnt = 0
                is_zeroed_a = (a["kind"] == "multi" and (sid, aid) in zeroed_set)
                pz_a_info = pre_zero_assess.get(sid, {}).get(akey) if is_zeroed_a else None
                pz_t_map = pre_zero_task.get(aid, {}).get(sid, {}) if is_zeroed_a else {}
                if a["kind"] == "multi":
                    d_map = {}
                    for t in tasks_by_assess.get(aid, []):
                        sc = scores_map.get((sid, t["id"])) or {}
                        if sc.get("comment"):
                            cm_cnt += 1
                        t_llm = int(sc.get("llm_flag") or 0) if (sc and show_llm_a) else 0
                        if t_llm:
                            llm_cnt += 1
                        w_pair = task_weights.get(aid, {}).get((sid, t["key"]))
                        pz_val = pz_t_map.get(t["key"]) if is_zeroed_a else None
                        pz_wp = (pz_a_info.get("weights") or {}).get(t["key"]) if pz_a_info else None
                        d_map[t["key"]] = {
                            "task_id": t["id"],
                            "value": task_raw[aid][sid].get(t["key"]),
                            "weight": w_pair[0] if w_pair else None,
                            "weighted_value": w_pair[1] if w_pair else None,
                            "status": sc.get("status") or "ok",
                            "comment": sc.get("comment") or "",
                            **({"zeroed": True, **({"pre_zero_value": pz_val} if pz_val is not None else {}), **({"pre_zero_weight": pz_wp[0], "pre_zero_weighted": pz_wp[1]} if pz_wp else {})} if (is_zeroed_a and t["col_type"] in {"input", "formula"}) else {}),
                            **({"llm_flag": t_llm} if t_llm else {}),
                            **({"private_comment": sc.get("private_comment") or ""} if include_hidden else {}),
                        }
                    detail_cells[aid] = d_map
                _st_flag = 1 if (a.get("show_total") is None or int(a.get("show_total")) == 1) else 0
                hide_tot_stu = (not include_hidden and a["kind"] == "multi" and _st_flag == 0)
                fmeta = assess_formula_meta.get(sid, {}).get(akey) if a["kind"] == "formula" else None
                overview_cells[akey] = {
                    "value": assess_raw[sid].get(akey),
                    "comments_count": cm_cnt,
                    **({"zeroed": True, "pre_zero_raw_sum": pz_a_info["raw_sum"], **({"pre_zero_total": pz_a_info["total"]} if not hide_tot_stu else {})} if (is_zeroed_a and pz_a_info) else {}),
                    **({"unrounded": fmeta["unrounded"], "round_kind": fmeta["round_kind"], **({"capped": True} if fmeta.get("capped") else {})} if fmeta else {}),
                    **({"llm_count": llm_cnt} if llm_cnt else {}),
                    **({"total_hidden": True} if hide_tot_stu else {}),
                }

        s_obj = {
            "id": sid,
            "full_name": s["full_name"],
            "group_label": s.get("group_label") or "",
            "sort_order": s["sort_order"],
            "overview": overview_cells,
            "details": detail_cells,
        }
        if include_hidden:
            s_obj["student_note"] = s["student_note"] or ""
            s_obj["active"] = int(s.get("active") if s.get("active") is not None else 1)
        student_rows.append(s_obj)

    # Загружаем учебные материалы (литература курса + задачи/материалы семинаров)
    with get_db() as con:
        m_sql = "SELECT * FROM materials WHERE course_id=?" + ("" if include_hidden else " AND visible=1") + " ORDER BY sort_order ASC, id ASC"
        all_mats = [dict(r) for r in con.execute(m_sql, (grp["course_id"],)).fetchall()]

    def _pub_mat(m):
        return {
            "id": m["id"],
            "course_id": m["course_id"],
            "assessment_id": m["assessment_id"],
            "task_id": m["task_id"],
            "category": m["category"],
            "title": m["title"],
            "description": m["description"] or "",
            "orig_filename": m["orig_filename"] or "",
            "has_file": bool((m.get("file_path") or "").strip() or (m.get("vault_rel_path") or "").strip()),
            "ext_url": m["ext_url"] or "",
            "file_size": int(m.get("file_size") or 0),
            "visible": int(m.get("visible") if m.get("visible") is not None else 1),
            **({"vault_rel_path": m.get("vault_rel_path") or ""} if include_hidden else {}),
        }

    course_materials = [_pub_mat(m) for m in all_mats if m["task_id"] is None and m["assessment_id"] is None]
    mats_by_assess = {}
    mats_by_task = {}
    for m in all_mats:
        pm = _pub_mat(m)
        if m["task_id"] is not None:
            mats_by_task.setdefault(m["task_id"], []).append(pm)
        elif m["assessment_id"] is not None:
            mats_by_assess.setdefault(m["assessment_id"], []).append(pm)

    assess_payload = []
    for a in assessments:
        aid = a["id"]
        t_payload = []
        for t in tasks_by_assess.get(aid, []):
            st = task_stats.get(aid, {}).get(t["key"], {})
            try:
                _opts = json.loads(t.get("options_json") or "[]")
                if not isinstance(_opts, list):
                    _opts = []
            except Exception:
                _opts = []
            _opts = [str(x).strip() for x in _opts if str(x).strip()]
            if include_hidden:
                t_out = {**t}
            else:
                t_out = {
                    "id": t["id"], "assessment_id": t["assessment_id"], "key": t["key"],
                    "title": t["title"], "max_score": t["max_score"], "col_type": t["col_type"],
                    "visible": t["visible"], "sort_order": t["sort_order"],
                    "value_type": t.get("value_type") or "number",
                    "date_str": t.get("date_str") or "", "topic": t.get("topic") or "",
                    "description": t.get("description") or "",
                }
            t_payload.append({**t_out, "options": _opts, "stats": st, "materials": mats_by_task.get(t["id"], [])})
        if include_hidden:
            a_out = {**a, "formula_error": formula_errors.get(f"assess:{aid}", "")}
        else:
            raw_desc = (a.get("description") or "").strip()
            clean_desc = "" if raw_desc.startswith("Синхронизировано из Obsidian") else raw_desc
            a_out = {
                "id": a["id"], "course_id": a["course_id"], "key": a["key"],
                "title": a["title"], "kind": a["kind"], "max_score": a["max_score"],
                "effective_max_score": a.get("effective_max_score", a["max_score"]),
                "visible": a["visible"], "sort_order": a["sort_order"],
                "show_total": (1 if (a.get("show_total") is None or int(a.get("show_total")) == 1) else 0),
                "draft_mode": int(a.get("draft_mode") or 0),
                "description": clean_desc, "formula_error": "",
            }
        assess_payload.append({
            **a_out,
            "tasks": t_payload,
            "materials": mats_by_assess.get(aid, []),
            "stats": assess_stats.get(a["key"], {}),
            "variant_stats": variant_stats_by_assess.get(aid),
        })

    with get_db() as con:
        sub_cnt = con.execute("SELECT count(*) FROM push_subscriptions WHERE group_id=? AND enabled=1", (group_id,)).fetchone()[0]
    grp_out = {
        "id": grp["id"],
        "course_id": grp["course_id"],
        "course_title": grp["course_title"],
        "course_subtitle": grp["course_subtitle"],
        "name": grp["name"],
    }
    if include_hidden:
        grp_out["is_frozen"] = int(grp.get("is_frozen") or 0)
        grp_out["frozen_at"] = grp.get("frozen_at") or ""
        grp_out["passcode"] = grp["passcode"]
        grp_out["notes"] = grp["notes"] or ""
        grp_out["obsidian_base_path"] = grp.get("obsidian_base_path") or ""
        grp_out["obsidian_auto_push"] = int(grp.get("obsidian_auto_push") or 0)
        grp_out["obsidian_last_sync"] = grp.get("obsidian_last_sync") or ""
        grp_out["custom_funcs"] = grp.get("custom_funcs") or ""
        grp_out["custom_func_names"] = (parsed_custom_funcs.get("names") if parsed_custom_funcs else [])
        grp_out["push_subscribers"] = int(sub_cnt)

    return {
        "group": grp_out,
        "assessments": assess_payload,
        "course_materials": course_materials,
        "students": student_rows,
        **({"inactive_students": inactive_students} if include_hidden else {}),
        "formula_errors": formula_errors,
    }


# =====================================================================
# ЭКСПОРТ В CSV (UTF-8 BOM) И EXCEL (.XLSX с комментариями и статистикой)
# =====================================================================
def export_group_csv(group_id: int, assessment_id: int = None) -> bytes:
    gb = compute_group_gradebook(group_id, include_hidden=True)
    if not gb:
        raise ValueError("Группа не найдена")

    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")

    if assessment_id:
        a = next((x for x in gb["assessments"] if x["id"] == assessment_id), None)
        if not a:
            raise ValueError("Работа не найдена")
        headers = ["Студент", "Группа"] + [f"{t['title']} (/{t['max_score']:g})" if (t.get("col_type") not in {"param", "select"} and t["max_score"]) else t["title"] for t in a["tasks"]] + [f"Итог: {a['title']}"]
        w.writerow(headers)
        for s in gb["students"]:
            dmap = s["details"].get(assessment_id, {})
            row = [s["full_name"], s.get("group_label") or ""]
            for t in a["tasks"]:
                cell = dmap.get(t["key"], {})
                v = cell.get("value")
                row.append("Н" if cell.get("status") == "absent" else ("" if v is None else v))
            ov = s["overview"].get(a["key"], {}).get("value")
            row.append("" if ov is None else ov)
            w.writerow(row)
    else:
        headers = ["Студент", "Группа"] + [a["title"] for a in gb["assessments"]]
        w.writerow(headers)
        for s in gb["students"]:
            row = [s["full_name"], s.get("group_label") or ""]
            for a in gb["assessments"]:
                v = s["overview"].get(a["key"], {}).get("value")
                row.append("" if v is None else v)
            w.writerow(row)

    return ("\ufeff" + buf.getvalue()).encode("utf-8")


def export_group_xlsx(group_id: int) -> bytes:
    import openpyxl
    from openpyxl.comments import Comment
    from openpyxl.styles import Alignment, Font, PatternFill

    gb = compute_group_gradebook(group_id, include_hidden=True)
    if not gb:
        raise ValueError("Группа не найдена")

    wb = openpyxl.Workbook()
    hdr_font = Font(bold=True, color="FFFFFF")
    hdr_fill = PatternFill("solid", fgColor="3C3836")
    stat_fill = PatternFill("solid", fgColor="EFEBD8")
    bold_font = Font(bold=True)

    # Лист 1: Общая ведомость
    ws = wb.active
    ws.title = "Общая ведомость"
    ws.freeze_panes = "B2"
    headers = ["Студент", "Группа"] + [a["title"] for a in gb["assessments"]]
    ws.append(headers)
    for col_i in range(1, len(headers) + 1):
        c = ws.cell(1, col_i)
        c.font = hdr_font
        c.fill = hdr_fill
        c.alignment = Alignment(horizontal="center")

    for r_idx, s in enumerate(gb["students"], start=2):
        ws.cell(r_idx, 1, s["full_name"])
        ws.cell(r_idx, 2, s.get("group_label") or "")
        for c_idx, a in enumerate(gb["assessments"], start=3):
            cell_data = s["overview"].get(a["key"], {})
            v = cell_data.get("value")
            cell = ws.cell(r_idx, c_idx, "Н" if cell_data.get("status") == "absent" else v)
            cm_parts = []
            if cell_data.get("zeroed"):
                cm_parts.append(f"[Работа обнулена; до обнуления: {cell_data.get('pre_zero_total', '—')}]")
            if cell_data.get("llm_flag"):
                cm_parts.append("[Следы LLM]")
            if cell_data.get("comment"):
                cm_parts.append(cell_data["comment"])
            if cm_parts:
                cell.comment = Comment("\n".join(cm_parts), "Преподаватель")

    stat_row = len(gb["students"]) + 3
    ws.cell(stat_row, 1, "Среднее по группе").font = bold_font
    ws.cell(stat_row + 1, 1, "Медиана").font = bold_font
    for c_idx, a in enumerate(gb["assessments"], start=3):
        st = a.get("stats") or {}
        c1 = ws.cell(stat_row, c_idx, st.get("avg", 0))
        c2 = ws.cell(stat_row + 1, c_idx, st.get("median", 0))
        c1.fill = stat_fill
        c2.fill = stat_fill

    ws.column_dimensions["A"].width = 30
    for c_idx in range(2, len(headers) + 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(c_idx)].width = 16

    # Отдельные листы для каждой многозадачной работы (КР-1, ДЗ и т.д.) с Excel-комментариями
    for a in gb["assessments"]:
        if a["kind"] != "multi" or not a["tasks"]:
            continue
        sh_name = re.sub(r'[:\\/?*\[\]]', "_", a["title"])[:30] or f"Work_{a['id']}"
        aws = wb.create_sheet(title=sh_name)
        aws.freeze_panes = "B2"
        ahdrs = ["Студент"] + [f"{t['title']} (/{t['max_score']:g})" if (t.get("col_type") not in {"param", "select"} and t["max_score"]) else t["title"] for t in a["tasks"]] + [f"Итог ({a['title']})"]
        aws.append(ahdrs)
        for ci in range(1, len(ahdrs) + 1):
            c = aws.cell(1, ci)
            c.font = hdr_font
            c.fill = hdr_fill
            c.alignment = Alignment(horizontal="center")

        for r_idx, s in enumerate(gb["students"], start=2):
            aws.cell(r_idx, 1, s["full_name"])
            dmap = s["details"].get(a["id"], {})
            for ci, t in enumerate(a["tasks"], start=2):
                cd = dmap.get(t["key"], {})
                val = "Н" if cd.get("status") == "absent" else cd.get("value")
                ec = aws.cell(r_idx, ci, val)
                cm_parts = []
                if cd.get("zeroed"):
                    cm_parts.append(f"[Работа обнулена; до обнуления: {cd.get('pre_zero_value', '—')}]")
                if cd.get("llm_flag"):
                    cm_parts.append("[Следы LLM]")
                if cd.get("comment"):
                    cm_parts.append(cd["comment"])
                if cm_parts:
                    ec.comment = Comment("\n".join(cm_parts), "Преподаватель")
            aws.cell(r_idx, len(a["tasks"]) + 2, s["overview"].get(a["key"], {}).get("value")).font = bold_font

        sr = len(gb["students"]) + 3
        aws.cell(sr, 1, "Средний балл").font = bold_font
        aws.cell(sr + 1, 1, "Решаемость (%)").font = bold_font
        for ci, t in enumerate(a["tasks"], start=2):
            st = t.get("stats") or {}
            aws.cell(sr, ci, st.get("avg", 0)).fill = stat_fill
            aws.cell(sr + 1, ci, round(st.get("solve_rate", 0) * 100, 1)).fill = stat_fill
        aws.column_dimensions["A"].width = 30
        for ci in range(2, len(ahdrs) + 1):
            aws.column_dimensions[openpyxl.utils.get_column_letter(ci)].width = 16

    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()


def _detect_report_assessment_key(assessments: list, kind: str) -> str:
    for a in assessments:
        hay = f"{a.get('title') or ''} {a.get('key') or ''}".lower()
        if kind == "kr1" and re.search(r"(?:^|[^а-яёa-z])(?:кр|kr)[\s_-]*1(?:$|[^0-9])", hay):
            return a["key"]
        if kind == "kr2" and re.search(r"(?:^|[^а-яёa-z])(?:кр|kr)[\s_-]*2(?:$|[^0-9])", hay):
            return a["key"]
        if kind == "sem" and re.search(r"семинар|семестр|seminar|(?:^|[^а-яёa-z])sem(?:$|[^а-яёa-z])", hay):
            return a["key"]
        if kind == "alpha" and re.search(r"alpha|альфа|итог|total", hay):
            return a["key"]
    if kind == "alpha":
        f_cols = [a["key"] for a in assessments if a.get("kind") == "formula"]
        if f_cols:
            return f_cols[-1]
    return ""


def export_group_xlsx_report(
    group_id: int,
    kr1_key: str = "__auto__",
    kr2_key: str = "__auto__",
    sem_key: str = "__auto__",
    alpha_key: str = "__auto__",
    group_label_filter: str = "",
    group_header: str = "",
    empty_as_zero: bool = False,
    include_subgroup_col: bool = False,
):
    """Формирует чистый однолистовой Excel-отчёт без формул и доп. листов: кр1, кр2, семестр, alpha (целое)."""
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

    gb = compute_group_gradebook(group_id, include_hidden=True)
    if not gb:
        raise ValueError("Группа не найдена")

    asses = gb["assessments"]
    valid_keys = {a["key"] for a in asses}
    def _resolve_rk(raw_k, kind):
        if raw_k is None or raw_k == "__auto__":
            return _detect_report_assessment_key(asses, kind)
        return raw_k if raw_k in valid_keys else ""

    k_kr1 = _resolve_rk(kr1_key, "kr1")
    k_kr2 = _resolve_rk(kr2_key, "kr2")
    k_sem = _resolve_rk(sem_key, "sem")
    k_alp = _resolve_rk(alpha_key, "alpha")

    gl_flt = (group_label_filter or "").strip()
    students = list(gb["students"])
    if gl_flt:
        students = [s for s in students if (s.get("group_label") or "").strip() == gl_flt]
    students.sort(key=lambda s: (s.get("full_name") or "").strip().lower().replace("ё", "е"))

    distinct_gls = sorted({(s.get("group_label") or "").strip() for s in students if (s.get("group_label") or "").strip()})
    eff_grp_title = (group_header or "").strip() or gl_flt or (", ".join(distinct_gls) if distinct_gls else (gb["group"].get("name") or ""))

    wb = openpyxl.Workbook()
    ws = wb.active
    sh_name = re.sub(r'[:\\/?*\[\]]', "_", eff_grp_title)[:30].strip() or "Ведомость"
    ws.title = sh_name

    headers = ["Студент"] + (["группа"] if include_subgroup_col else []) + ["кр1", "кр2", "семестр", "alpha"]
    n_cols = len(headers)

    thin = Side(style="thin", color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    hdr_font = Font(bold=True, color="FFFFFF")
    hdr_fill = PatternFill("solid", fgColor="3C3836")
    title_font = Font(bold=True, size=12)

    ws.cell(1, 1, f"Группа: {eff_grp_title}").font = title_font
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=n_cols)
    ws.cell(1, 1).alignment = Alignment(horizontal="left", vertical="center")
    ws.row_dimensions[1].height = 24

    for ci, h in enumerate(headers, start=1):
        c = ws.cell(2, ci, h)
        c.font = hdr_font
        c.fill = hdr_fill
        c.border = border
        c.alignment = Alignment(horizontal=("left" if ci == 1 else "center"), vertical="center")
    ws.row_dimensions[2].height = 21

    def _pure_num(raw_v, force_int: bool = False):
        if raw_v is None or raw_v == "":
            return 0 if empty_as_zero else None
        if isinstance(raw_v, bool):
            return int(raw_v)
        if isinstance(raw_v, (int, float)):
            fv = float(raw_v)
            if force_int:
                return int(round(fv))
            return int(fv) if fv.is_integer() else round(fv, 2)
        return None

    col_keys = [k_kr1, k_kr2, k_sem, k_alp]
    for r_off, s in enumerate(students, start=3):
        c_name = ws.cell(r_off, 1, s["full_name"])
        c_name.border = border
        c_name.alignment = Alignment(horizontal="left", vertical="center")

        ci = 2
        if include_subgroup_col:
            c_g = ws.cell(r_off, ci, (s.get("group_label") or "").strip())
            c_g.border = border
            c_g.alignment = Alignment(horizontal="center", vertical="center")
            ci += 1

        ov = s.get("overview") or {}
        for idx_k, akey in enumerate(col_keys):
            is_alpha = (idx_k == 3)
            raw_v = ov.get(akey, {}).get("value") if akey else None
            val = _pure_num(raw_v, force_int=is_alpha)
            cell = ws.cell(r_off, ci, val)
            cell.border = border
            cell.alignment = Alignment(horizontal="center", vertical="center")
            cell.number_format = "0" if is_alpha else "General"
            ci += 1

    ws.freeze_panes = "B3"
    ws.column_dimensions["A"].width = 34
    col_i = 2
    if include_subgroup_col:
        ws.column_dimensions[openpyxl.utils.get_column_letter(col_i)].width = 14
        col_i += 1
    for _ in range(4):
        ws.column_dimensions[openpyxl.utils.get_column_letter(col_i)].width = 13
        col_i += 1

    out = io.BytesIO()
    wb.save(out)
    return out.getvalue(), eff_grp_title


# =====================================================================
# ШАБЛОНЫ И ПЕРЕНОС КОНФИГУРАЦИИ РАБОТ (КР1 -> КР2 / между курсами)
# =====================================================================
def list_assessment_templates():
    with get_db() as con:
        rows = con.execute("SELECT * FROM assessment_templates ORDER BY id DESC").fetchall()
    out = []
    for r in rows:
        d = dict(r)
        try:
            d["tasks"] = json.loads(d.get("tasks_json") or "[]")
        except Exception:
            d["tasks"] = []
        out.append(d)
    return out


def save_assessment_as_template(assessment_id: int, name: str, include_funcs: bool = True):
    name = (name or "").strip()
    if not name:
        raise ValueError("Введите название шаблона")
    with get_db() as con:
        a = con.execute("SELECT * FROM assessments WHERE id=?", (assessment_id,)).fetchone()
        if not a:
            raise ValueError("Работа не найдена")
        a = dict(a)
        c = con.execute("SELECT custom_funcs FROM courses WHERE id=?", (a["course_id"],)).fetchone()
        custom_funcs = (c["custom_funcs"] or "") if (c and include_funcs) else ""
        t_rows = con.execute("SELECT * FROM tasks WHERE assessment_id=? ORDER BY sort_order ASC, id ASC", (assessment_id,)).fetchall()
        tasks_spec = []
        for t in t_rows:
            td = dict(t)
            try:
                opts = json.loads(td.get("options_json") or "[]")
                if not isinstance(opts, list):
                    opts = []
            except Exception:
                opts = []
            tasks_spec.append({
                "key": td["key"],
                "title": td["title"],
                "max_score": float(td["max_score"] or 0),
                "col_type": td["col_type"],
                "formula_expr": td.get("formula_expr") or "",
                "options": opts,
                "visible": int(td["visible"] if td["visible"] is not None else 1),
                "sort_order": int(td["sort_order"] or 0),
                "description": td.get("description") or "",
            })
        now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
        raw_desc = (a.get("description") or "").strip()
        clean_desc = "" if raw_desc.startswith("Синхронизировано из Obsidian") else raw_desc
        tjson = json.dumps(tasks_spec, ensure_ascii=False)
        ex = con.execute("SELECT id FROM assessment_templates WHERE lower(name)=lower(?)", (name,)).fetchone()
        if ex:
            con.execute(
                """UPDATE assessment_templates
                   SET name=?, kind=?, max_score=?, formula_expr=?, draft_formula_expr=?, description=?, tasks_json=?, custom_funcs=?, created_at=?
                   WHERE id=?""",
                (name, a["kind"], float(a["max_score"] or 0), a.get("formula_expr") or "", a.get("draft_formula_expr") or "", clean_desc, tjson, custom_funcs, now, ex["id"]),
            )
            tid = ex["id"]
        else:
            cur = con.execute(
                """INSERT INTO assessment_templates (name, kind, max_score, formula_expr, draft_formula_expr, description, tasks_json, custom_funcs, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (name, a["kind"], float(a["max_score"] or 0), a.get("formula_expr") or "", a.get("draft_formula_expr") or "", clean_desc, tjson, custom_funcs, now),
            )
            tid = cur.lastrowid
        con.commit()
    return {"id": tid, "name": name, "tasks_count": len(tasks_spec)}


def delete_assessment_template(tpl_id: int):
    with get_db() as con:
        con.execute("DELETE FROM assessment_templates WHERE id=?", (tpl_id,))
        con.commit()


def _load_config_bundle(source_assessment_id: int = None, template_id: int = None):
    if source_assessment_id:
        with get_db() as con:
            a = con.execute("SELECT * FROM assessments WHERE id=?", (source_assessment_id,)).fetchone()
            if not a:
                raise ValueError("Исходная работа не найдена")
            a = dict(a)
            c = con.execute("SELECT custom_funcs FROM courses WHERE id=?", (a["course_id"],)).fetchone()
            t_rows = con.execute("SELECT * FROM tasks WHERE assessment_id=? ORDER BY sort_order ASC, id ASC", (source_assessment_id,)).fetchall()
        tasks_spec = []
        for t in t_rows:
            td = dict(t)
            try:
                opts = json.loads(td.get("options_json") or "[]")
            except Exception:
                opts = []
            tasks_spec.append({
                "key": td["key"],
                "title": td["title"],
                "max_score": float(td["max_score"] or 0),
                "col_type": td["col_type"],
                "formula_expr": td.get("formula_expr") or "",
                "options": opts if isinstance(opts, list) else [],
                "visible": int(td["visible"] if td["visible"] is not None else 1),
                "sort_order": int(td["sort_order"] or 0),
                "description": td.get("description") or "",
            })
        raw_desc = (a.get("description") or "").strip()
        return {
            "kind": a["kind"],
            "max_score": float(a["max_score"] or 0),
            "formula_expr": a.get("formula_expr") or "",
            "draft_formula_expr": a.get("draft_formula_expr") or "",
            "description": "" if raw_desc.startswith("Синхронизировано из Obsidian") else raw_desc,
            "tasks": tasks_spec,
            "custom_funcs": (c["custom_funcs"] or "") if c else "",
        }
    if template_id:
        with get_db() as con:
            r = con.execute("SELECT * FROM assessment_templates WHERE id=?", (template_id,)).fetchone()
            if not r:
                raise ValueError("Шаблон не найден")
            d = dict(r)
        try:
            tasks_spec = json.loads(d.get("tasks_json") or "[]")
        except Exception:
            tasks_spec = []
        return {
            "kind": d["kind"],
            "max_score": float(d["max_score"] or 0),
            "formula_expr": d.get("formula_expr") or "",
            "draft_formula_expr": d.get("draft_formula_expr") or "",
            "description": d.get("description") or "",
            "tasks": tasks_spec,
            "custom_funcs": d.get("custom_funcs") or "",
        }
    raise ValueError("Укажите исходную работу или шаблон")


def apply_config_to_assessment(
    target_assessment_id: int,
    source_assessment_id: int = None,
    template_id: int = None,
    add_missing: bool = True,
    apply_funcs: bool = False,
):
    if source_assessment_id and int(source_assessment_id) == int(target_assessment_id):
        raise ValueError("Нельзя применить работу саму к себе")
    bundle = _load_config_bundle(source_assessment_id=source_assessment_id, template_id=template_id)
    src_tasks = bundle.get("tasks") or []

    def _role_tag(key_s, title_s):
        hay = f"{key_s} {title_s}".lower()
        if re.search(r"(вариант|variant|var)", hay):
            return "variant"
        if re.search(r"(скат|skat|cheat|штраф|penalty)", hay):
            return "skat"
        return ""

    stats = {"updated": 0, "added": 0, "funcs_updated": False}
    with get_db() as con:
        tgt_a = con.execute("SELECT * FROM assessments WHERE id=?", (target_assessment_id,)).fetchone()
        if not tgt_a:
            raise ValueError("Целевая работа не найдена")
        tgt_a = dict(tgt_a)

        # 1. Обновляем формулу и max_score у целевой работы (не затирая её title и description из Obsidian)
        new_desc = tgt_a.get("description") or ""
        if (not new_desc.strip()) and bundle.get("description"):
            new_desc = bundle["description"]
        con.execute(
            "UPDATE assessments SET max_score=?, formula_expr=?, draft_formula_expr=?, description=? WHERE id=?",
            (float(bundle["max_score"] or 0), bundle.get("formula_expr") or "", bundle.get("draft_formula_expr") or "", new_desc, target_assessment_id),
        )

        # 2. При необходимости подтягиваем пользовательские def-функции курса
        if apply_funcs and (bundle.get("custom_funcs") or "").strip():
            con.execute("UPDATE courses SET custom_funcs=? WHERE id=?", (bundle["custom_funcs"], tgt_a["course_id"]))
            stats["funcs_updated"] = True

        # 3. Умное сопоставление колонок: (а) key -> (б) title -> (в) роль variant/skat -> (г) позиция внутри input / param+select / formula
        tgt_rows = [dict(r) for r in con.execute("SELECT * FROM tasks WHERE assessment_id=? ORDER BY sort_order ASC, id ASC", (target_assessment_id,)).fetchall()]
        used_tgt_ids = set()
        matches = []  # (src_task, tgt_task_or_None, matched_by_pos_only)

        # Пасс 1: точное совпадение key / lower(title) / role (variant, skat)
        unmatched_src = []
        for st in src_tasks:
            sk = (st.get("key") or "").strip().lower()
            st_title = (st.get("title") or "").strip().lower()
            s_role = _role_tag(sk, st_title)
            hit = next((t for t in tgt_rows if t["id"] not in used_tgt_ids and t["key"].lower() == sk), None)
            if hit is None and st_title:
                hit = next((t for t in tgt_rows if t["id"] not in used_tgt_ids and (t["title"] or "").strip().lower() == st_title), None)
            if hit is None and s_role:
                hit = next((t for t in tgt_rows if t["id"] not in used_tgt_ids and _role_tag(t["key"], t["title"]) == s_role), None)
            if hit is not None:
                used_tgt_ids.add(hit["id"])
                matches.append((st, hit, False))
            else:
                unmatched_src.append(st)

        # Пасс 2: позиционное сопоставление для переименованных задач (напр. kr1_1..5 -> kr2_1..5)
        for st in unmatched_src:
            sct = st.get("col_type") or "input"
            if sct == "input":
                cand_types = {"input"}
            elif sct in {"select", "param"}:
                cand_types = {"select", "param"}
            else:
                cand_types = {"formula"}
            hit = next((t for t in tgt_rows if t["id"] not in used_tgt_ids and t["col_type"] in cand_types), None)
            if hit is not None:
                used_tgt_ids.add(hit["id"])
                matches.append((st, hit, True))
            else:
                matches.append((st, None, False))

        used_keys_in_tgt = {t["key"].lower(): t["id"] for t in tgt_rows}
        mx_sort = max([int(t["sort_order"] or 0) for t in tgt_rows] + [0])

        for st, hit, by_pos in matches:
            opts_j = json.dumps(st.get("options") or [], ensure_ascii=False)
            sct = st.get("col_type") or "input"
            s_max = float(st.get("max_score") or 0)
            s_f = st.get("formula_expr") or ""
            s_vis = int(st["visible"] if st.get("visible") is not None else 1)

            if hit is not None:
                # Если это variant или skat и целевой ключ другой (напр. kr2_variant), выравниваем key на 'variant'/'skat' (если свободно), чтобы формулы работали без правки!
                new_key = hit["key"]
                src_k = (st.get("key") or "").strip()
                if src_k in {"variant", "skat"} and new_key.lower() != src_k and (src_k not in used_keys_in_tgt or used_keys_in_tgt[src_k] == hit["id"]):
                    used_keys_in_tgt.pop(new_key.lower(), None)
                    used_keys_in_tgt[src_k] = hit["id"]
                    new_key = src_k

                con.execute(
                    """UPDATE tasks
                       SET key=?, col_type=?, max_score=?, formula_expr=?, options_json=?, visible=?
                       WHERE id=?""",
                    (new_key, sct, s_max, s_f, opts_j, s_vis, hit["id"]),
                )
                stats["updated"] += 1
            elif add_missing:
                cand_k = (st.get("key") or "t").strip()
                base_k, sfx = cand_k, 2
                while cand_k.lower() in used_keys_in_tgt:
                    cand_k = f"{base_k}_{sfx}"
                    sfx += 1
                used_keys_in_tgt[cand_k.lower()] = -1
                mx_sort += 10
                con.execute(
                    """INSERT INTO tasks (assessment_id, key, title, max_score, col_type, formula_expr, options_json, visible, sort_order, description)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (target_assessment_id, cand_k, st.get("title") or cand_k, s_max, sct, s_f, opts_j, s_vis, mx_sort, st.get("description") or ""),
                )
                stats["added"] += 1

        con.commit()
    return stats




# =====================================================================
# ОБЩИЕ ШАБЛОНЫ КУРСА / ГРУППЫ (все КР, формулы, семинары и def-функции)
# =====================================================================
def _export_course_bundle(course_id: int):
    with get_db() as con:
        c = con.execute("SELECT * FROM courses WHERE id=?", (course_id,)).fetchone()
        if not c:
            raise ValueError("Курс не найден")
        c = dict(c)
        a_rows = con.execute("SELECT * FROM assessments WHERE course_id=? ORDER BY sort_order ASC, id ASC", (course_id,)).fetchall()
        asses_spec = []
        for a in a_rows:
            ad = dict(a)
            t_rows = con.execute("SELECT * FROM tasks WHERE assessment_id=? ORDER BY sort_order ASC, id ASC", (ad["id"],)).fetchall()
            tasks_spec = []
            for t in t_rows:
                td = dict(t)
                try:
                    opts = json.loads(td.get("options_json") or "[]")
                    if not isinstance(opts, list):
                        opts = []
                except Exception:
                    opts = []
                tasks_spec.append({
                    "key": td["key"],
                    "title": td["title"],
                    "max_score": float(td["max_score"] or 0),
                    "col_type": td["col_type"],
                    "formula_expr": td.get("formula_expr") or "",
                    "options": opts,
                    "visible": int(td["visible"] if td["visible"] is not None else 1),
                    "sort_order": int(td["sort_order"] or 0),
                    "value_type": td.get("value_type") or "number",
                    "topic": td.get("topic") or "",
                    "description": td.get("description") or "",
                })
            raw_desc = (ad.get("description") or "").strip()
            clean_desc = "" if raw_desc.startswith("Синхронизировано из Obsidian") else raw_desc
            asses_spec.append({
                "key": ad["key"],
                "title": ad["title"],
                "kind": ad["kind"],
                "max_score": float(ad["max_score"] or 0),
                "formula_expr": ad.get("formula_expr") or "",
                "draft_formula_expr": ad.get("draft_formula_expr") or "",
                "visible": int(ad["visible"] if ad["visible"] is not None else 1),
                "show_total": int(ad["show_total"] if ad.get("show_total") is not None else 1),
                "draft_mode": int(ad.get("draft_mode") or 0),
                "sort_order": int(ad["sort_order"] or 0),
                "description": clean_desc,
                "tasks": tasks_spec,
            })
        return {
            "custom_funcs": c.get("custom_funcs") or "",
            "assessments": asses_spec,
        }


def list_course_templates():
    with get_db() as con:
        rows = con.execute("SELECT * FROM course_templates ORDER BY id DESC").fetchall()
    out = []
    for r in rows:
        d = dict(r)
        try:
            asses = json.loads(d.get("assessments_json") or "[]")
        except Exception:
            asses = []
        d["assessments"] = asses
        d["assessments_count"] = len(asses)
        d["tasks_count"] = sum(len(a.get("tasks") or []) for a in asses)
        out.append(d)
    return out


def save_course_as_template(course_id: int, name: str):
    name = (name or "").strip()
    if not name:
        raise ValueError("Введите название шаблона")
    bundle = _export_course_bundle(course_id)
    now = dt.datetime.now(TZ_MSK).strftime("%Y-%m-%d %H:%M")
    ajson = json.dumps(bundle["assessments"], ensure_ascii=False)
    with get_db() as con:
        ex = con.execute("SELECT id FROM course_templates WHERE lower(name)=lower(?)", (name,)).fetchone()
        if ex:
            con.execute(
                "UPDATE course_templates SET name=?, assessments_json=?, custom_funcs=?, created_at=? WHERE id=?",
                (name, ajson, bundle["custom_funcs"], now, ex["id"]),
            )
            tid = ex["id"]
        else:
            cur = con.execute(
                "INSERT INTO course_templates (name, assessments_json, custom_funcs, created_at) VALUES (?, ?, ?, ?)",
                (name, ajson, bundle["custom_funcs"], now),
            )
            tid = cur.lastrowid
        con.commit()
    return {"id": tid, "name": name, "assessments_count": len(bundle["assessments"])}


def delete_course_template(tpl_id: int):
    with get_db() as con:
        con.execute("DELETE FROM course_templates WHERE id=?", (tpl_id,))
        con.commit()


def apply_course_template(target_course_id: int, source_course_id: int = None, template_id: int = None):
    if source_course_id and int(source_course_id) == int(target_course_id):
        raise ValueError("Нельзя применить курс сам к себе")
    if source_course_id:
        bundle = _export_course_bundle(int(source_course_id))
    elif template_id:
        with get_db() as con:
            r = con.execute("SELECT * FROM course_templates WHERE id=?", (int(template_id),)).fetchone()
            if not r:
                raise ValueError("Шаблон курса не найден")
            d = dict(r)
        bundle = {
            "custom_funcs": d.get("custom_funcs") or "",
            "assessments": json.loads(d.get("assessments_json") or "[]"),
        }
    else:
        raise ValueError("Укажите исходный курс или шаблон")

    src_asses = bundle.get("assessments") or []
    stats = {"assessments_created": 0, "assessments_updated": 0, "tasks_created": 0}

    with get_db() as con:
        existing_a = [dict(r) for r in con.execute("SELECT * FROM assessments WHERE course_id=? ORDER BY sort_order ASC, id ASC", (target_course_id,)).fetchall()]
        # Если курс свежесозданный и содержит только нетронутую заглушку 'total' без задач — удаляем её, чтобы шаблон встал начисто
        if len(existing_a) == 1 and existing_a[0]["key"] == "total" and existing_a[0]["kind"] == "formula":
            t_cnt = con.execute("SELECT count(*) FROM tasks WHERE assessment_id=?", (existing_a[0]["id"],)).fetchone()[0]
            if t_cnt == 0 and any(sa.get("kind") == "formula" for sa in src_asses):
                con.execute("DELETE FROM assessments WHERE id=?", (existing_a[0]["id"],))
                existing_a = []

        if (bundle.get("custom_funcs") or "").strip():
            con.execute("UPDATE courses SET custom_funcs=? WHERE id=?", (bundle["custom_funcs"], target_course_id))

        by_key = {a["key"].lower(): a for a in existing_a}
        by_title = {(a["title"] or "").strip().lower(): a for a in existing_a}
        used_keys = {a["key"].lower() for a in existing_a}

        for sa in src_asses:
            sk = (sa.get("key") or "col").strip()
            st_title = (sa.get("title") or "").strip()
            hit = by_key.get(sk.lower()) or by_title.get(st_title.lower())
            if hit:
                con.execute(
                    """UPDATE assessments
                       SET max_score=?, formula_expr=?, draft_formula_expr=?, visible=?, show_total=?, sort_order=?
                       WHERE id=?""",
                    (
                        float(sa.get("max_score") or 0), sa.get("formula_expr") or "", sa.get("draft_formula_expr") or "",
                        int(sa["visible"] if sa.get("visible") is not None else 1),
                        int(sa["show_total"] if sa.get("show_total") is not None else 1),
                        int(sa.get("sort_order") or hit["sort_order"]), hit["id"],
                    ),
                )
                aid = hit["id"]
                stats["assessments_updated"] += 1
            else:
                cand_k = sk
                bk, sfx = cand_k, 2
                while cand_k.lower() in used_keys:
                    cand_k = f"{bk}_{sfx}"
                    sfx += 1
                used_keys.add(cand_k.lower())
                cur = con.execute(
                    """INSERT INTO assessments
                       (course_id, key, title, kind, max_score, formula_expr, draft_formula_expr, visible, show_total, draft_mode, sort_order, description)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)""",
                    (
                        target_course_id, cand_k, st_title or cand_k, sa.get("kind") or "multi",
                        float(sa.get("max_score") or 0), sa.get("formula_expr") or "", sa.get("draft_formula_expr") or "",
                        int(sa["visible"] if sa.get("visible") is not None else 1),
                        int(sa["show_total"] if sa.get("show_total") is not None else 1),
                        int(sa.get("sort_order") or 10), sa.get("description") or "",
                    ),
                )
                aid = cur.lastrowid
                stats["assessments_created"] += 1

            ex_tasks = [dict(r) for r in con.execute("SELECT * FROM tasks WHERE assessment_id=? ORDER BY sort_order ASC, id ASC", (aid,)).fetchall()]
            t_by_key = {t["key"].lower(): t for t in ex_tasks}
            t_by_title = {(t["title"] or "").strip().lower(): t for t in ex_tasks}
            used_tkeys = {t["key"].lower() for t in ex_tasks}

            for st in sa.get("tasks") or []:
                tk = (st.get("key") or "t").strip()
                tt = (st.get("title") or "").strip()
                thit = t_by_key.get(tk.lower()) or t_by_title.get(tt.lower())
                opts_j = json.dumps(st.get("options") or [], ensure_ascii=False)
                if thit:
                    con.execute(
                        """UPDATE tasks
                           SET col_type=?, max_score=?, formula_expr=?, options_json=?, visible=?, value_type=?, sort_order=?
                           WHERE id=?""",
                        (
                            st.get("col_type") or "input", float(st.get("max_score") or 0),
                            st.get("formula_expr") or "", opts_j,
                            int(st["visible"] if st.get("visible") is not None else 1),
                            st.get("value_type") or "number", int(st.get("sort_order") or thit["sort_order"]),
                            thit["id"],
                        ),
                    )
                else:
                    ck = tk
                    bk, sfx = ck, 2
                    while ck.lower() in used_tkeys:
                        ck = f"{bk}_{sfx}"
                        sfx += 1
                    used_tkeys.add(ck.lower())
                    con.execute(
                        """INSERT INTO tasks
                           (assessment_id, key, title, max_score, col_type, formula_expr, options_json, visible, sort_order, value_type, topic, description)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (
                            aid, ck, tt or ck, float(st.get("max_score") or 0),
                            st.get("col_type") or "input", st.get("formula_expr") or "", opts_j,
                            int(st["visible"] if st.get("visible") is not None else 1),
                            int(st.get("sort_order") or 10), st.get("value_type") or "number",
                            st.get("topic") or "", st.get("description") or "",
                        ),
                    )
                    stats["tasks_created"] += 1
        con.commit()
    return stats


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "selftest":
        # Тест безопасного AST-движка и автоматических весов по средней решаемости!
        stats = {
            "t1": {"avg": 9.0, "median": 9.5, "std": 1.0, "solve_rate": 0.90, "solved_cnt": 18, "present_cnt": 20},
            "t2": {"avg": 2.0, "median": 1.0, "std": 2.5, "solve_rate": 0.20, "solved_cnt": 6, "present_cnt": 20},
        }
        max_m = {"t1": 10.0, "t2": 10.0}
        env_hard = _build_math_env({"t1": 0.0, "t2": 10.0}, {"t1": 0.0, "t2": 10.0}, max_m, stats, ["t1", "t2"])
        env_easy = _build_math_env({"t1": 10.0, "t2": 0.0}, {"t1": 10.0, "t2": 0.0}, max_m, stats, ["t1", "t2"])
        s_hard = eval_safe_formula("round(auto_weighted(keys, target=10, eps=0.15), 2)", env_hard)
        s_easy = eval_safe_formula("round(auto_weighted(keys, target=10, eps=0.15), 2)", env_easy)
        s_custom = eval_safe_formula("round(10 * sum((1.2 - solve_rate[k]) * (val[k] / max_of[k]) for k in keys) / sum(1.2 - solve_rate[k] for k in keys), 2)", env_hard)
        assert s_hard > s_easy, "Сложная задача должна весить больше лёгкой!"
        # Тест песочницы (запрет опасных вызовов)
        try:
            eval_safe_formula("__import__('os').system('id')", env_hard)
            raise SystemExit("❌ Песочница не заблокировала __import__!")
        except FormulaError:
            pass
        # Тест TOTP
        sec = generate_totp_secret()
        assert verify_totp(sec, totp_code_at(sec)), "TOTP verification failed"
        # Тест формулы с вариантами, компенсацией, скатом и roundup
        all_r = {
            1: {"variant": 1, "skat": -1, "t1": 10.0, "t2": 0.0},
            2: {"variant": 1, "skat": -1, "t1": 10.0, "t2": 0.0},
            3: {"variant": 2, "skat": -1, "t1": 0.0,  "t2": 10.0},
            4: {"variant": 2, "skat": 1,  "t1": 0.0,  "t2": 10.0},  # скат = 1 -> штраф!
            5: {"variant": 2, "skat": -1, "t1": 0.0,  "t2": 0.0},   # понижает solve_rate варианта 2 до 0.667
        }
        e_v1 = _build_math_env({"variant":1,"skat":-1,"t1":10.0,"t2":0.0}, all_r[1], max_m, stats, ["t1","t2"], all_raw_by_student=all_r, cur_student_id=1)
        e_v2_clean = _build_math_env({"variant":2,"skat":-1,"t1":0.0,"t2":10.0}, all_r[3], max_m, stats, ["t1","t2"], all_raw_by_student=all_r, cur_student_id=3)
        e_v2_skat = _build_math_env({"variant":2,"skat":1,"t1":0.0,"t2":10.0}, all_r[4], max_m, stats, ["t1","t2"], all_raw_by_student=all_r, cur_student_id=4)
        f_excel = "min(40, roundup(sum(val[k] * clamp(solve_rate_by(k, 'variant') + switch(int(variant), {1:0.1, 2:0.2}, 0.2), 0.01, 1.0) ** (skat if is_present('skat') else -1) for k in keys), 1))"
        r_clean = eval_safe_formula(f_excel, e_v2_clean)
        r_skat = eval_safe_formula(f_excel, e_v2_skat)
        r_helper = eval_safe_formula("norm_weighted(keys, 'variant', 'skat', {1:0.1, 2:0.2}, -1, cap=40, ndigits=1)", e_v2_clean)
                # Тест присутствия по варианту: студент 6 получил variant=2, но t2=None -> solve_rate_by должен стать (10+10+0+0)/(4*10) = 0.5
        all_r_none = {
            1: {"variant": 2, "t2": 10.0},
            2: {"variant": 2, "t2": None},  # получил вариант, не решил -> 0.0
            3: {"variant": None, "t2": None},  # не пришёл -> не влияет
        }
        eff_r_none = {sid: {"variant": d["variant"], "t2": (d["t2"] if d["t2"] is not None else (0.0 if d["variant"] is not None else None))} for sid, d in all_r_none.items()}
        e_none = _build_math_env({"variant": 2, "t2": 10.0}, all_r_none[1], max_m, stats, ["t2"], all_raw_by_student=eff_r_none, cur_student_id=1)
        assert abs(eval_safe_formula("solve_rate_by('t2', 'variant')", e_none) - 0.5) < 1e-5
        assert r_clean == r_helper and r_clean > r_skat, f"Mismatch: clean={r_clean}, helper={r_helper}, skat={r_skat}"
        # Тест пользовательской def-функции курса (мульти-строчный Python с циклом и вложенным вызовом)
        cf_code = """
def mult(k, variant, skat=-1):
    comp = switch(variant, {1: 0.1, 2: 0.2, "егор": 0.15, "максим": 0.2}, 0.2)
    sr = solve_rate_by(k, 'variant')
    return clamp(sr + comp, 0.01, 1.0) ** skat

def norm_kr(keys, variant):
    sk = skat if is_present('skat') else -1
    s = 0.0
    for k in keys:
        s += val[k] * mult(k, variant, sk)
    return min(40.0, roundup(s, 1))
"""
        parsed_cf = parse_custom_funcs(cf_code)
        bind_custom_funcs(parsed_cf, e_v2_clean)
        r_def_fn = eval_safe_formula("norm_kr(keys, variant)", e_v2_clean)
        assert r_def_fn == r_clean, f"Custom def mismatch: {r_def_fn} != {r_clean}"
        # Тест строковых вариантов ("егор", "максим")
        all_r_str = {
            1: {"variant": "егор", "skat": -1, "t1": 10.0, "t2": 2.0},
            2: {"variant": "Егор", "skat": -1, "t1": 10.0, "t2": 0.0},
            3: {"variant": "максим", "skat": -1, "t1": 0.0, "t2": 10.0},
        }
        e_egor = _build_math_env({"variant": "егор", "skat": -1, "t1": 10.0, "t2": 2.0}, all_r_str[1], max_m, stats, ["t1", "t2"], all_raw_by_student=all_r_str, cur_student_id=1)
        bind_custom_funcs(parsed_cf, e_egor)
        r_egor = eval_safe_formula("norm_kr(keys, variant)", e_egor)
        assert abs(eval_safe_formula("solve_rate_by('t2', 'variant')", e_egor) - 0.1) < 1e-5
        assert r_egor > 10.0, f"Ожидался повышенный балл за сложную t2 для варианта егор, получено {r_egor}"
        # Тест _eval_formula_with_unrounded (round odd/even + ceil)
        e_unr = _build_math_env({"a": 7.35, "b": 8.44}, {"a": 7.35, "b": 8.44}, {"a": 10.0, "b": 10.0}, stats, ["a", "b"])
        v1, m1 = _eval_formula_with_unrounded("round(a)", e_unr, None, 10.0)
        v2, m2 = _eval_formula_with_unrounded("round(b)", e_unr, None, 10.0)
        v3, m3 = _eval_formula_with_unrounded("ceil(a)", e_unr, None, 10.0)
        assert v1 == 7.0 and m1["unrounded"] == 7.35 and m1["round_kind"] == "round_py"
        assert v2 == 8.0 and m2["unrounded"] == 8.44 and m2["round_kind"] == "round_py"
        assert v3 == 8.0 and m3["unrounded"] == 7.35 and m3["round_kind"] == "ceil"
        print(f"✅ grades_engine selftest OK! (решил сложную t2: {s_hard}/10 vs лёгкую t1: {s_easy}/10; custom-формула: {s_custom}/10; TOTP OK)")
