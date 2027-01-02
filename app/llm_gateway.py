#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["fastapi", "uvicorn", "httpx", "openai"]
# ///
"""Локальный LAN-шлюз к ИИ-каскаду Сервера B (llm_router.py + Throne VPN + квоты + телеметрия)."""
import asyncio, fcntl, hmac, ipaddress, os, pathlib, time
import uvicorn, llm_router
from fastapi import Body, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

HOST = os.environ.get("LLM_GATEWAY_HOST", "0.0.0.0").strip()
PORT = int(os.environ.get("LLM_GATEWAY_PORT", "8092"))
ALLOW_PAID_SERVER = os.environ.get("LLM_GATEWAY_ALLOW_PAID", "0").strip() == "1"
DEFAULT_PAUSE = float(os.environ.get("LLM_GATEWAY_PAUSE", "1.0"))
DEFAULT_LOCK_TIMEOUT = float(os.environ.get("LLM_GATEWAY_LOCK_TIMEOUT", "45.0"))

_SERIAL_LOCK = asyncio.Lock()


def _get_token() -> str:
    return os.environ.get("LLM_GATEWAY_TOKEN", "").strip().strip("'\"")


def _is_lan_ip(host: str) -> bool:
    h = (host or "").strip()
    if h.startswith("::ffff:"):
        h = h[7:]
    try:
        ip = ipaddress.ip_address(h)
        return ip.is_private or ip.is_loopback or ip.is_link_local
    except ValueError:
        return False


def _is_llm_lock_busy() -> bool:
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


app = FastAPI(title="Server B Local LLM Cascade Gateway", docs_url=None, redoc_url=None)


@app.middleware("http")
async def lan_and_token_guard(request: Request, call_next):
    client_ip = request.client.host if request.client else ""
    if not _is_lan_ip(client_ip):
        return JSONResponse(status_code=403, content={"detail": "Access allowed from LAN only"})
    expected = _get_token()
    if not expected:
        return JSONResponse(status_code=503, content={"detail": "LLM_GATEWAY_TOKEN is not configured"})
    auth = request.headers.get("authorization") or ""
    given = auth[7:].strip() if auth.lower().startswith("bearer ") else (request.headers.get("x-api-key") or "").strip()
    if not given or not hmac.compare_digest(given, expected):
        return JSONResponse(status_code=401, content={"detail": "Invalid bearer token"})
    return await call_next(request)


@app.get("/health")
def health():
    return {
        "ok": True,
        "busy": _is_llm_lock_busy(),
        "allow_paid": ALLOW_PAID_SERVER,
    }


@app.get("/v1/status")
def gateway_status():
    qstate = llm_router.load_quota_state()
    cfg = llm_router.load_cascade_config()
    active_free = [
        {"id": m["id"], "title": m["title"], "provider": m["provider"], "vision": bool(m.get("vision"))}
        for m in (cfg.get("models") or [])
        if m.get("enabled", True) and (ALLOW_PAID_SERVER or m.get("provider") != "openrouter_paid")
    ]
    return {
        "ok": True,
        "busy": _is_llm_lock_busy(),
        "allow_paid": ALLOW_PAID_SERVER,
        "active_models_count": len(active_free),
        "active_models": active_free,
        "blocked_quotas": qstate,
    }


@app.get("/v1/models")
def openai_list_models():
    cfg = llm_router.load_cascade_config()
    now_i = int(time.time())
    data = [
        {"id": "cascade:cheap", "object": "model", "created": now_i, "owned_by": "server-b"},
        {"id": "cascade:general", "object": "model", "created": now_i, "owned_by": "server-b"},
        {"id": "cascade:math", "object": "model", "created": now_i, "owned_by": "server-b"},
        {"id": "cascade:elite", "object": "model", "created": now_i, "owned_by": "server-b"},
    ]
    for m in (cfg.get("models") or []):
        if m.get("enabled", True) and (ALLOW_PAID_SERVER or m.get("provider") != "openrouter_paid"):
            data.append({"id": m["id"], "object": "model", "created": now_i, "owned_by": m["provider"]})
    return {"object": "list", "data": data}


def _run_cascade_sync(
    system: str,
    user: str,
    messages,
    tier: str,
    task_name: str,
    only_elite: bool,
    allow_paid: bool,
    images,
    lock_timeout: float,
    model_filter: str,
):
    llm_router.EXHAUSTED_MODELS.clear()
    llm_router.EXHAUSTED_MODEL_IDS.clear()
    t0 = time.time()
    text = llm_router.call_llm_sequential(
        system=system,
        user=user,
        messages=messages,
        tier=tier,
        task_name=task_name,
        only_elite=only_elite,
        notify_logs=False,
        images=images,
        allow_paid=allow_paid,
        lock_timeout=lock_timeout,
        pause_sec=DEFAULT_PAUSE,
        model_filter=model_filter,
    )
    detail = dict(llm_router.LAST_CALL_DETAIL or {})
    return {
        "text": text,
        "model": detail.get("model") or llm_router.LAST_USED_MODEL,
        "elapsed_sec": round(float(detail.get("elapsed") or (time.time() - t0)), 2),
        "prompt_tokens": int(detail.get("prompt_tokens") or 0),
        "completion_tokens": int(detail.get("completion_tokens") or 0),
        "cost_usd": float(detail.get("cost_usd") or 0.0),
    }


def _normalize_task_name(raw_name: str) -> str:
    tn = (raw_name or "").strip()[:120]
    if not tn:
        return "LAN: запрос"
    low = tn.lower()
    if not low.startswith(("twitch", "lan:", "gateway:")):
        return f"LAN: {tn}"
    return tn


@app.post("/v1/cascade/chat")
async def cascade_chat(payload: dict = Body(...)):
    system = str(payload.get("system") or "")
    user = str(payload.get("user") or "")
    messages = payload.get("messages")
    if not user and not (isinstance(messages, list) and len(messages) > 0):
        raise HTTPException(400, "Передайте 'user' или непустой массив 'messages'")

    tier = str(payload.get("tier") or "general").strip().lower()
    if tier not in {"cheap", "general", "math"}:
        tier = "general"

    only_elite = bool(payload.get("only_elite", False))
    allow_paid = bool(payload.get("allow_paid", False)) and ALLOW_PAID_SERVER
    task_name = _normalize_task_name(str(payload.get("task_name") or ""))
    model_filter = str(payload.get("model") or "").strip()
    lock_timeout = max(2.0, min(180.0, float(payload.get("lock_timeout") or DEFAULT_LOCK_TIMEOUT)))

    images = None
    raw_imgs = payload.get("images")
    if isinstance(raw_imgs, list) and raw_imgs:
        images = []
        for it in raw_imgs[:6]:
            if isinstance(it, dict) and it.get("b64"):
                images.append((str(it.get("mime") or "image/jpeg"), str(it["b64"])))
            elif isinstance(it, (list, tuple)) and len(it) == 2:
                images.append((str(it[0]), str(it[1])))

    async with _SERIAL_LOCK:
        try:
            res = await asyncio.to_thread(
                _run_cascade_sync,
                system, user, messages, tier, task_name, only_elite, allow_paid, images, lock_timeout, model_filter,
            )
            return {"ok": True, **res}
        except llm_router.LLMLockTimeoutError as e:
            raise HTTPException(503, str(e))
        except llm_router.EliteBusyError as e:
            raise HTTPException(503, str(e))
        except Exception as e:
            raise HTTPException(502, str(e))


@app.post("/v1/chat/completions")
async def openai_chat_completions(payload: dict = Body(...)):
    messages = payload.get("messages")
    if not isinstance(messages, list) or not messages:
        raise HTTPException(400, "messages must be a non-empty list")

    req_model = str(payload.get("model") or "cascade:general").strip()
    tier = "general"
    only_elite = False
    model_filter = ""
    if req_model == "cascade:cheap":
        tier = "cheap"
    elif req_model == "cascade:math":
        tier = "math"
    elif req_model == "cascade:elite":
        tier = "math"
        only_elite = True
    elif req_model == "cascade:general" or not req_model:
        tier = "general"
    else:
        model_filter = req_model

    task_name = _normalize_task_name(str(payload.get("task_name") or payload.get("user") or "LAN: OpenAI API"))
    allow_paid = bool(payload.get("allow_paid", False)) and ALLOW_PAID_SERVER
    lock_timeout = max(2.0, min(180.0, float(payload.get("lock_timeout") or DEFAULT_LOCK_TIMEOUT)))

    async with _SERIAL_LOCK:
        try:
            res = await asyncio.to_thread(
                _run_cascade_sync,
                "", "", messages, tier, task_name, only_elite, allow_paid, None, lock_timeout, model_filter,
            )
        except (llm_router.LLMLockTimeoutError, llm_router.EliteBusyError) as e:
            raise HTTPException(503, str(e))
        except Exception as e:
            raise HTTPException(502, str(e))

    pt = res["prompt_tokens"]
    ct = res["completion_tokens"]
    return {
        "id": f"chatcmpl-sbgw-{int(time.time() * 1000)}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": res["model"],
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": res["text"]},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": pt,
            "completion_tokens": ct,
            "total_tokens": pt + ct,
        },
    }


if __name__ == "__main__":
    uvicorn.run(app, host=HOST, port=PORT, access_log=False)
