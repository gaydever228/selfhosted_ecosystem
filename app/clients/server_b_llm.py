"""
Лёгкий клиент для обращения к ИИ-каскаду Сервера B по локальной сети (без VPN на клиенте).
Нулевые внешние зависимости — работает на стандартном Python 3.11+ (sync и asyncio).

Пример (Twitch-бот на asyncio с переключаемой историей):
    from server_b_llm import ServerBLLM, ChatSession

    llm = ServerBLLM(host="192.168.1.100", port=8092, token="sbgw_...")

    # 1) Одиночный запрос без истории
    reply = await llm.aask(
        system="Ты остроумный бот чата Twitch. Отвечай коротко (1-2 предложения).",
        user="Зритель спросил: что лучше, Arch или Fedora?",
        tier="cheap",
        task_name="Twitch: чат",
    )

    # 2) Диалог с историей (и возможностью в любой момент переключить keep_history=False)
    chat = ChatSession(
        llm,
        system="Ты бот на стриме. Помни контекст беседы.",
        tier="cheap",
        task_name="Twitch: диалог",
        keep_history=True,
        max_turns=8,
    )
    r1 = await chat.asend("Привет, как дела?")
    chat.set_history_mode(False)  # переключить на одиночные запросы без сохранения контекста
    r2 = await chat.asend("Разовый вопрос без истории")
"""
from __future__ import annotations

import asyncio
import json
import os
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


class ServerBLLMError(RuntimeError):
    """Ошибка обращения к LLM-шлюзу Сервера B."""

    def __init__(self, message: str, status_code: int = 0):
        super().__init__(message)
        self.status_code = status_code


@dataclass
class LLMResponse:
    text: str
    model: str
    elapsed_sec: float
    prompt_tokens: int = 0
    completion_tokens: int = 0


class ServerBLLM:
    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        token: str | None = None,
        timeout: float = 120.0,
        default_tier: str = "cheap",
        default_task_name: str = "Twitch: бот",
    ):
        self.host = (host or os.environ.get("SERVER_B_HOST") or "192.168.1.100").strip()
        self.port = int(port or os.environ.get("SERVER_B_LLM_PORT") or 8092)
        self.token = (token or os.environ.get("LLM_GATEWAY_TOKEN") or "").strip()
        self.timeout = float(timeout)
        self.default_tier = default_tier
        self.default_task_name = default_task_name
        self.base_url = f"http://{self.host}:{self.port}"
        # Принудительно обходим системный прокси/VPN для локального запроса к Серверу B
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _request_json(self, method: str, path: str, payload: dict[str, Any] | None = None, timeout: float | None = None) -> dict[str, Any]:
        if not self.token:
            raise ServerBLLMError("Не задан token (передайте token=... или переменную окружения LLM_GATEWAY_TOKEN)")
        url = self.base_url + path
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
        }
        if data is not None:
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=timeout or self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", errors="ignore")
                j = json.loads(body)
                detail = j.get("detail") or body
            except Exception:
                detail = body or str(e)
            raise ServerBLLMError(f"HTTP {e.code}: {detail}", status_code=e.code) from None
        except urllib.error.URLError as e:
            raise ServerBLLMError(f"Нет связи с Сервером B ({self.base_url}): {e.reason}") from None
        except TimeoutError:
            raise ServerBLLMError(f"Таймаут ответа от Сервера B ({timeout or self.timeout}с)") from None

    def health(self, timeout: float = 5.0) -> dict[str, Any]:
        return self._request_json("GET", "/health", timeout=timeout)

    async def ahealth(self, timeout: float = 5.0) -> dict[str, Any]:
        return await asyncio.to_thread(self.health, timeout)

    def status(self, timeout: float = 8.0) -> dict[str, Any]:
        return self._request_json("GET", "/v1/status", timeout=timeout)

    async def astatus(self, timeout: float = 8.0) -> dict[str, Any]:
        return await asyncio.to_thread(self.status, timeout)

    def ask_full(
        self,
        user: str = "",
        system: str = "",
        *,
        messages: list[dict[str, Any]] | None = None,
        tier: str | None = None,
        task_name: str | None = None,
        only_elite: bool = False,
        model: str = "",
        images: list[tuple[str, str]] | None = None,
        lock_timeout: float = 45.0,
        timeout: float | None = None,
    ) -> LLMResponse:
        payload: dict[str, Any] = {
            "system": system,
            "user": user,
            "tier": tier or self.default_tier,
            "task_name": task_name or self.default_task_name,
            "only_elite": bool(only_elite),
            "allow_paid": False,
            "lock_timeout": float(lock_timeout),
        }
        if messages is not None:
            payload["messages"] = messages
        if model:
            payload["model"] = model
        if images:
            payload["images"] = [{"mime": m, "b64": b} for m, b in images]
        d = self._request_json("POST", "/v1/cascade/chat", payload=payload, timeout=timeout)
        return LLMResponse(
            text=str(d.get("text") or ""),
            model=str(d.get("model") or ""),
            elapsed_sec=float(d.get("elapsed_sec") or 0.0),
            prompt_tokens=int(d.get("prompt_tokens") or 0),
            completion_tokens=int(d.get("completion_tokens") or 0),
        )

    def ask(self, user: str, system: str = "", **kwargs: Any) -> str:
        return self.ask_full(user=user, system=system, **kwargs).text

    def chat(self, messages: list[dict[str, Any]], system: str = "", **kwargs: Any) -> str:
        return self.ask_full(system=system, messages=messages, **kwargs).text

    async def aask_full(self, user: str = "", system: str = "", **kwargs: Any) -> LLMResponse:
        return await asyncio.to_thread(self.ask_full, user, system, **kwargs)

    async def aask(self, user: str, system: str = "", **kwargs: Any) -> str:
        res = await self.aask_full(user=user, system=system, **kwargs)
        return res.text

    async def achat(self, messages: list[dict[str, Any]], system: str = "", **kwargs: Any) -> str:
        res = await self.aask_full(system=system, messages=messages, **kwargs)
        return res.text


class ChatSession:
    """Обёртка с переключаемой историей диалога (keep_history=True/False) и авто-обрезкой."""

    def __init__(
        self,
        client: ServerBLLM,
        system: str = "",
        *,
        tier: str | None = None,
        task_name: str | None = None,
        keep_history: bool = True,
        max_turns: int = 10,
        model: str = "",
    ):
        self.client = client
        self.system = system
        self.tier = tier
        self.task_name = task_name
        self.keep_history = bool(keep_history)
        self.max_turns = max(1, int(max_turns))
        self.model = model
        self.history: list[dict[str, str]] = []
        self.last_response: LLMResponse | None = None

    def set_history_mode(self, enabled: bool, clear: bool = False) -> None:
        self.keep_history = bool(enabled)
        if clear:
            self.history.clear()

    def clear(self) -> None:
        self.history.clear()

    def _trim(self) -> None:
        max_msgs = self.max_turns * 2
        if len(self.history) > max_msgs:
            self.history = self.history[-max_msgs:]

    def send(self, user_text: str, **kwargs: Any) -> str:
        kw = {"tier": self.tier, "task_name": self.task_name, "model": self.model, **kwargs}
        if not self.keep_history:
            res = self.client.ask_full(user=user_text, system=self.system, **kw)
            self.last_response = res
            return res.text
        msgs = [*self.history, {"role": "user", "content": user_text}]
        res = self.client.ask_full(system=self.system, messages=msgs, **kw)
        self.last_response = res
        self.history.append({"role": "user", "content": user_text})
        self.history.append({"role": "assistant", "content": res.text})
        self._trim()
        return res.text

    async def asend(self, user_text: str, **kwargs: Any) -> str:
        return await asyncio.to_thread(self.send, user_text, **kwargs)


if __name__ == "__main__":
    import sys
    prompt = " ".join(sys.argv[1:]).strip()
    cli = ServerBLLM()
    if not prompt:
        print(json.dumps(cli.status(), ensure_ascii=False, indent=2))
    else:
        r = cli.ask_full(user=prompt, system="Отвечай кратко по-русски.", tier="cheap", task_name="LAN: CLI тест")
        print(f"[{r.model} | {r.elapsed_sec}s]\n{r.text}")
