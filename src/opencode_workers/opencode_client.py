"""Async HTTP + SSE client for OpenCode v2.6.7 server."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx

from .config import Config


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _write_json_secure(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    tmp.replace(path)


class OpenCodeClient:
    """Manages an OpenCode v2 server connection and wraps its REST + SSE API."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.base_url: str | None = config.server_url
        self.password: str | None = config.server_password
        self.username: str = config.server_username
        self._server_info: dict[str, Any] | None = None
        self._http: httpx.AsyncClient | None = None
        self._lock = asyncio.Lock()

    @property
    def connected(self) -> bool:
        return self.base_url is not None and self._server_info is not None

    @property
    def server_info(self) -> dict[str, Any] | None:
        return self._server_info

    def _auth(self) -> httpx.BasicAuth | None:
        if self.password:
            return httpx.BasicAuth(self.username, self.password)
        return None

    def _make_client(self, timeout: float = 30.0) -> httpx.AsyncClient:
        assert self.base_url is not None
        return httpx.AsyncClient(
            base_url=self.base_url,
            auth=self._auth(),
            timeout=timeout,
        )

    async def close(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    async def _probe_url(self, url: str, password: str | None) -> dict[str, Any] | None:
        auth = httpx.BasicAuth(self.username, password) if password else None
        try:
            async with httpx.AsyncClient(base_url=url, auth=auth, timeout=2.5) as c:
                r = await c.get("/api/info")
                if r.status_code == 200:
                    return r.json()
        except Exception:
            return None
        return None

    async def ensure_connected(self, timeout_sec: float = 15.0) -> dict[str, Any]:
        """Connect to an existing OpenCode v2 server or spawn a persistent local one."""
        async with self._lock:
            if self._http is not None and self.base_url:
                info = await self._probe_url(self.base_url, self.password)
                if info is not None:
                    self._server_info = info
                    return info
                await self._http.aclose()
                self._http = None
                self._server_info = None

            # 1. Explicit env-configured server
            if self.config.server_url:
                info = await self._probe_url(self.config.server_url, self.config.server_password)
                if info is None:
                    raise RuntimeError(f"Cannot reach OpenCode server at {self.config.server_url}")
                self.base_url = self.config.server_url
                self.password = self.config.server_password
                self._server_info = info
                self._http = self._make_client()
                return info

            # 2. Reuse saved managed server from server.json
            state_path = self.config.server_state_path
            if state_path.exists():
                try:
                    saved = json.loads(state_path.read_text(encoding="utf-8"))
                    url = saved.get("url")
                    pw = saved.get("password")
                    if url:
                        info = await self._probe_url(url, pw)
                        if info is not None:
                            self.base_url = url
                            self.password = pw
                            self._server_info = info
                            self._http = self._make_client()
                            return info
                except Exception:
                    pass

            # 3. Spawn a new detached `opencode serve` process
            self.config.ensure_dirs()
            port = self.config.server_port or _pick_free_port()
            pw = self.config.server_password or secrets.token_urlsafe(24)
            url = f"http://127.0.0.1:{port}"
            env = os.environ.copy()
            env["OPENCODE_SERVER_PASSWORD"] = pw
            env["OPENCODE_SERVER_USERNAME"] = self.username

            log_file = self.config.server_log_path.open("ab")
            try:
                proc = subprocess.Popen(
                    ["opencode", "serve", "--hostname", "127.0.0.1", "--port", str(port)],
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=log_file,
                    stderr=log_file,
                    start_new_session=True,
                )
            except FileNotFoundError as exc:
                log_file.close()
                raise RuntimeError("`opencode` CLI not found on PATH") from exc
            finally:
                log_file.close()

            _write_json_secure(
                state_path,
                {
                    "url": url,
                    "port": port,
                    "pid": proc.pid,
                    "password": pw,
                    "started_at": time.time(),
                },
            )

            deadline = time.monotonic() + timeout_sec
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(
                        f"`opencode serve` exited early with code {proc.returncode}; see {self.config.server_log_path}"
                    )
                info = await self._probe_url(url, pw)
                if info is not None:
                    self.base_url = url
                    self.password = pw
                    self._server_info = info
                    self._http = self._make_client()
                    sys.stderr.write(f"[opencode-workers] connected to opencode serve at {url} (pid {proc.pid})\n")
                    return info
                await asyncio.sleep(0.2)

            raise RuntimeError(
                f"Timed out waiting for `opencode serve` at {url}; see {self.config.server_log_path}"
            )

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        await self.ensure_connected()
        assert self._http is not None
        r = await self._http.request(method, path, **kwargs)
        if r.status_code >= 400:
            body = r.text[:600]
            raise RuntimeError(f"OpenCode API {method} {path} failed ({r.status_code}): {body}")
        if not r.content:
            return None
        return r.json()

    async def info(self) -> dict[str, Any]:
        return await self._request("GET", "/api/info")

    async def list_models(self, directory: str | None = None) -> list[dict[str, Any]]:
        params: dict[str, Any] = {}
        if directory:
            params["location[directory]"] = directory
        resp = await self._request("GET", "/api/model", params=params or None)
        return list((resp or {}).get("data") or [])

    async def create_session(
        self,
        *,
        directory: str,
        model: dict[str, str],
        title: str | None = None,
        agent: str | None = None,
        permissions: list[dict[str, str]] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "location": {"directory": directory},
            "model": model,
        }
        if title:
            body["title"] = title
        if agent:
            body["agent"] = agent
        if permissions is not None:
            body["permissions"] = permissions
        resp = await self._request("POST", "/api/session", json=body)
        return (resp or {}).get("data") or resp

    async def get_session(self, session_id: str) -> dict[str, Any]:
        resp = await self._request("GET", f"/api/session/{session_id}")
        return (resp or {}).get("data") or resp

    async def list_active_sessions(self) -> dict[str, Any]:
        resp = await self._request("GET", "/api/session/active")
        return dict((resp or {}).get("data") or {})

    async def send_prompt(
        self,
        session_id: str,
        text: str,
        files: list[str] | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"text": text}
        if files:
            body["files"] = [{"uri": Path(f).resolve().as_uri()} for f in files]
        resp = await self._request("POST", f"/api/session/{session_id}/prompt", json=body)
        return (resp or {}).get("data") or {}

    async def interrupt_session(self, session_id: str) -> bool:
        resp = await self._request("POST", f"/api/session/{session_id}/interrupt")
        return bool((resp or {}).get("interrupted", False))

    async def list_messages(self, session_id: str, limit: int = 100) -> list[dict[str, Any]]:
        resp = await self._request(
            "GET",
            f"/api/session/{session_id}/message",
            params={"limit": limit},
        )
        return list((resp or {}).get("data") or [])

    async def get_session_diff(self, session_id: str) -> list[dict[str, Any]]:
        resp = await self._request("GET", f"/api/session/{session_id}/diff")
        return list((resp or {}).get("data") or [])

    async def reply_permission(
        self,
        session_id: str,
        request_id: str,
        decision: str = "always",
    ) -> None:
        await self._request(
            "POST",
            f"/api/session/{session_id}/permission/{request_id}/reply",
            json={"decision": decision},
        )

    async def stream_events(self) -> AsyncIterator[dict[str, Any]]:
        """Yield parsed JSON events from OpenCode's /api/event SSE stream."""
        await self.ensure_connected()
        assert self.base_url is not None
        timeout = httpx.Timeout(connect=10.0, read=None, write=10.0, pool=10.0)
        async with httpx.AsyncClient(base_url=self.base_url, auth=self._auth(), timeout=timeout) as c:
            async with c.stream("GET", "/api/event") as resp:
                if resp.status_code >= 400:
                    text = (await resp.aread()).decode("utf-8", errors="replace")[:400]
                    raise RuntimeError(f"OpenCode SSE /api/event failed ({resp.status_code}): {text}")
                event_name: str | None = None
                data_lines: list[str] = []
                async for line in resp.aiter_lines():
                    if not line:
                        if data_lines:
                            raw = "\n".join(data_lines)
                            data_lines = []
                            try:
                                payload = json.loads(raw)
                            except json.JSONDecodeError:
                                event_name = None
                                continue
                            if isinstance(payload, dict):
                                if event_name and "type" not in payload:
                                    payload["type"] = event_name
                                yield payload
                        event_name = None
                        continue
                    if line.startswith(":"):
                        continue
                    if line.startswith("event:"):
                        event_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip(" "))
