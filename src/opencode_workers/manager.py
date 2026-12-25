"""Worker lifecycle manager, OpenCode SSE v2 consumer, watchdog, and digest builder."""

from __future__ import annotations

import asyncio
import json
import re
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import Config, format_model_ref, parse_model_ref
from .db import WorkerDB
from .git_ops import (
    collect_git_summary,
    compute_file_overlaps,
    get_branch,
    get_head,
    get_repo_root,
    get_diff,
    prepare_worktree,
    sanitize_slug,
)
from .opencode_client import OpenCodeClient

ProgressCallback = Callable[[float, float | None, str], Awaitable[None]]

_VERIFY_CMD_RE = re.compile(
    r"\b("
    r"pytest|python3?\s+-m\s+pytest|"
    r"cargo\s+(?:test|check|clippy|build)|"
    r"npm\s+(?:test|run\s+(?:test|check|lint|typecheck|build))|"
    r"pnpm\s+(?:test|run\s+(?:test|check|lint|typecheck|build))|"
    r"yarn\s+(?:test|check|lint|typecheck|build)|"
    r"bun\s+test|vitest|jest|"
    r"go\s+(?:test|vet|build)|"
    r"ruff\s+check|mypy|tsc|eslint|"
    r"make\s+(?:test|check|lint)|just\s+(?:test|check|lint)"
    r")\b",
    re.IGNORECASE,
)


def _extract_target(tool_name: str, tool_input: dict[str, Any] | None) -> str:
    if not isinstance(tool_input, dict):
        return ""
    for key in ("command", "cmd", "filePath", "file_path", "path", "file", "pattern", "url", "query"):
        val = tool_input.get(key)
        if isinstance(val, str) and val.strip():
            first_line = val.strip().splitlines()[0]
            return first_line[:160]
    for val in tool_input.values():
        if isinstance(val, str) and val.strip():
            first_line = val.strip().splitlines()[0]
            return first_line[:120]
    return ""


def _extract_text_from_content(content: Any) -> str:
    if not isinstance(content, list):
        return ""
    chunks: list[str] = []
    for item in content:
        if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
            chunks.append(item["text"])
    return "\n".join(chunks).strip()


def _extract_error_message(err: Any) -> str:
    if isinstance(err, dict):
        msg = err.get("message") or ""
        etype = err.get("type") or ""
        return f"{etype}: {msg}".strip(": ") if (etype or msg) else json.dumps(err)[:500]
    return str(err)[:500] if err else ""


def _tail_lines(text: str, max_lines: int = 40, max_chars: int = 3000) -> str:
    if not text:
        return ""
    lines = text.splitlines()
    tail = "\n".join(lines[-max_lines:])
    if len(tail) > max_chars:
        tail = tail[-max_chars:]
    return tail


def _normalize_tokens(tokens: dict[str, Any] | None) -> dict[str, int]:
    if not isinstance(tokens, dict):
        return {"input": 0, "output": 0, "reasoning": 0, "cache_read": 0, "cache_write": 0}
    cache = tokens.get("cache") if isinstance(tokens.get("cache"), dict) else {}
    return {
        "input": int(tokens.get("input") or 0),
        "output": int(tokens.get("output") or 0),
        "reasoning": int(tokens.get("reasoning") or 0),
        "cache_read": int(cache.get("read") if "read" in cache else (tokens.get("cache_read") or 0)),
        "cache_write": int(cache.get("write") if "write" in cache else (tokens.get("cache_write") or 0)),
    }


def _cache_hit_pct(tokens: dict[str, int]) -> int:
    total_in = tokens.get("input", 0) + tokens.get("cache_read", 0)
    if total_in <= 0:
        return 0
    return int(round((tokens.get("cache_read", 0) / total_in) * 100))


def _is_verification_command(tool_name: str, target: str) -> bool:
    if not target:
        return False
    if tool_name.lower() in ("shell", "bash", "exec", "command", "terminal"):
        return bool(_VERIFY_CMD_RE.search(target))
    return False


def _extract_exit_code(output_text: str, metadata: dict[str, Any] | None, failed: bool) -> int | None:
    if isinstance(metadata, dict):
        for k in ("exitCode", "exit_code", "exit", "code"):
            v = metadata.get(k)
            if isinstance(v, int):
                return v
    m = re.search(r"exit(?:ed with)?\s+(?:code|status)\s+(-?\d+)", output_text, re.IGNORECASE)
    if m:
        try:
            return int(m.group(1))
        except ValueError:
            pass
    return 1 if failed else 0


@dataclass
class _ActiveState:
    worker_id: str
    session_id: str
    done_event: asyncio.Event = field(default_factory=asyncio.Event)
    outcome: str | None = None
    error: str = ""
    progress_cb: ProgressCallback | None = None
    call_names: dict[str, str] = field(default_factory=dict)
    call_targets: dict[str, str] = field(default_factory=dict)
    call_started: dict[str, float] = field(default_factory=dict)
    text_chunks: list[str] = field(default_factory=list)
    last_assistant_msg_id: str | None = None
    recent_failures: list[str] = field(default_factory=list)
    verification: list[dict[str, Any]] = field(default_factory=list)
    turns: int = 0
    last_event_at: float = field(default_factory=time.time)
    last_progress_sent: float = 0.0
    tokens: dict[str, int] = field(
        default_factory=lambda: {"input": 0, "output": 0, "reasoning": 0, "cache_read": 0, "cache_write": 0}
    )
    warnings: list[dict[str, Any]] = field(default_factory=list)
    completed_steps: int = 0


def _merge_warnings(existing: list[dict[str, Any]], new_warn: dict[str, Any]) -> bool:
    code = new_warn.get("code")
    for idx, w in enumerate(existing):
        if w.get("code") == code:
            if w.get("message") != new_warn.get("message"):
                existing[idx] = new_warn
                return True
            return False
    existing.append(new_warn)
    return True


def _clear_warning(existing: list[dict[str, Any]], code: str) -> bool:
    before = len(existing)
    existing[:] = [w for w in existing if w.get("code") != code]
    return len(existing) != before


def format_worker_digest(
    worker: dict[str, Any],
    *,
    overlaps: list[str] | None = None,
    failure_tail: str = "",
) -> str:
    """Render a compact, high-signal Markdown digest for the orchestrator model."""
    status = worker["status"]
    started = float(worker.get("started_at") or time.time())
    finished = float(worker.get("finished_at") or time.time())
    duration = max(0.0, finished - started)
    tokens = worker.get("tokens") or {}
    cache_pct = _cache_hit_pct(tokens)

    lines = [
        f"### Worker `{worker['name']}` — **{status}** ({duration:.1f}s)",
        f"- **id:** `{worker['id']}` | **session_id:** `{worker['session_id']}`",
        f"- **model:** `{worker['model']}` | **turns:** {worker.get('turns', 0)} | "
        f"**tokens:** in={tokens.get('input', 0)} out={tokens.get('output', 0)} "
        f"reasoning={tokens.get('reasoning', 0)} cache_read={tokens.get('cache_read', 0)} ({cache_pct}%)",
    ]
    if worker.get("branch"):
        wt_part = f" (worktree `{worker['worktree_name']}`)" if worker.get("worktree_name") else ""
        lines.append(f"- **branch:** `{worker['branch']}`{wt_part} | **workdir:** `{worker['workdir']}`")
    else:
        lines.append(f"- **workdir:** `{worker['workdir']}`")

    commits = worker.get("commits") or []
    changed = worker.get("changed_files") or []
    uncommitted = worker.get("uncommitted") or []
    if commits:
        commit_strs = ", ".join(f"`{c['sha']}` {c['subject']}" for c in commits[:6])
        if len(commits) > 6:
            commit_strs += f" (+{len(commits) - 6} more)"
        lines.append(f"- **commits ({len(commits)}):** {commit_strs}")
    else:
        lines.append("- **commits:** none")

    if changed:
        adds = sum(int(f.get("additions", 0)) for f in changed)
        dels = sum(int(f.get("deletions", 0)) for f in changed)
        lines.append(f"- **files changed:** {len(changed)} (+{adds}/-{dels})")
    if uncommitted:
        sample = ", ".join(f"`{u.strip()}`" for u in uncommitted[:6])
        more = f" (+{len(uncommitted) - 6} more)" if len(uncommitted) > 6 else ""
        lines.append(f"- **uncommitted ({len(uncommitted)}):** {sample}{more}")

    if overlaps:
        lines.append(f"- **warning — file overlap with sibling workers:** {', '.join(f'`{p}`' for p in overlaps[:8])}")

    verifs = worker.get("verification") or []
    if verifs:
        vparts = []
        for v in verifs[-4:]:
            icon = "✓" if v.get("ok") else "✗"
            ec = v.get("exit_code")
            ec_str = f" (exit {ec})" if ec is not None else ""
            vparts.append(f"{icon} `{v.get('command', '')[:80]}`{ec_str}")
        lines.append("- **verification:** " + " | ".join(vparts))

    warnings = worker.get("warnings") or []
    if warnings:
        lines.append("- **watchdog warnings:** " + "; ".join(w.get("message", w.get("code", "")) for w in warnings))

    if worker.get("error"):
        lines.append(f"\n**Error:** {worker['error']}")

    if failure_tail:
        lines.append("\n**Last failure output:**\n```\n" + failure_tail + "\n```")

    final_resp = (worker.get("final_response") or "").strip()
    if final_resp:
        if len(final_resp) > 2800:
            final_resp = final_resp[:2800] + "\n... (truncated; use `worker_inspect` for full details)"
        lines.append("\n**Worker handoff:**\n" + final_resp)

    return "\n".join(lines)


class WorkerManager:
    """Orchestrates OpenCode v2 worker sessions with live SSE tracking and SQLite state."""

    def __init__(self, config: Config, db: WorkerDB | None = None, client: OpenCodeClient | None = None) -> None:
        self.config = config
        self.config.ensure_dirs()
        self.db = db or WorkerDB(config.db_path)
        self.client = client or OpenCodeClient(config)
        self._active: dict[str, _ActiveState] = {}  # keyed by session_id
        self._sse_task: asyncio.Task[None] | None = None
        self._watchdog_task: asyncio.Task[None] | None = None
        self._stopping = False
        self._last_sse_error: str = ""
        self._reconciled = False

    async def start(self) -> None:
        """Start background watchdog task (OpenCode server connects lazily on demand)."""
        self._stopping = False
        if self._watchdog_task is None or self._watchdog_task.done():
            self._watchdog_task = asyncio.create_task(self._watchdog_loop(), name="oc-watchdog")

    async def ensure_backend(self) -> dict[str, Any]:
        """Ensure OpenCode server is connected and the SSE ingestion loop is running."""
        info = await self.client.ensure_connected()
        if not self._reconciled:
            self._reconciled = True
            try:
                active = await self.client.list_active_sessions()
                self.db.reconcile_running_workers(set(active.keys()) | set(self._active.keys()))
            except Exception as exc:
                sys.stderr.write(f"[opencode-workers] reconcile warning: {exc}\n")
        if self._sse_task is None or self._sse_task.done():
            self._sse_task = asyncio.create_task(self._sse_loop(), name="oc-sse")
        return info

    async def stop(self) -> None:
        self._stopping = True
        for task in (self._sse_task, self._watchdog_task):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        await self.client.close()
        self.db.close()

    async def _sse_loop(self) -> None:
        backoff = 0.5
        while not self._stopping:
            try:
                async for event in self.client.stream_events():
                    backoff = 0.5
                    self._last_sse_error = ""
                    await self.handle_event(event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_sse_error = str(exc)
                sys.stderr.write(f"[opencode-workers] SSE reconnect after error: {exc}\n")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10.0)

    async def handle_event(self, event: dict[str, Any]) -> None:
        """Process one OpenCode v2 SSE event (public for unit testing)."""
        ev_type = event.get("type") or ""
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        session_id = data.get("sessionID")
        if not session_id:
            return

        state = self._active.get(session_id)
        if state is None:
            return

        now = time.time()
        state.last_event_at = now
        if _clear_warning(state.warnings, "stall"):
            self.db.update_worker(state.worker_id, warnings=state.warnings)

        if ev_type == "permission.asked":
            req_id = data.get("id")
            if req_id:
                asyncio.create_task(self._auto_approve(session_id, req_id))
            return

        if ev_type == "session.step.started":
            state.turns += 1
            msg_id = data.get("assistantMessageID")
            if msg_id and msg_id != state.last_assistant_msg_id:
                state.last_assistant_msg_id = msg_id
                state.text_chunks = []
            if state.turns >= self.config.turn_warn:
                _merge_warnings(
                    state.warnings,
                    {
                        "code": "high_turns",
                        "message": f"turn count {state.turns} (warn threshold {self.config.turn_warn})",
                        "at": now,
                    },
                )
            self.db.update_worker(
                state.worker_id,
                turns=state.turns,
                warnings=state.warnings,
                last_event_at=now,
                current_activity=f"turn {state.turns}: thinking",
            )
            await self._maybe_report_progress(state, f"Turn {state.turns}: thinking")
            return

        if ev_type == "session.tool.input.started":
            call_id = data.get("id") or ""
            tool_name = data.get("name") or "tool"
            if call_id:
                state.call_names[call_id] = tool_name
            return

        if ev_type == "session.tool.called":
            call_id = data.get("id") or str(uuid.uuid4())
            tool_name = state.call_names.get(call_id) or data.get("name") or "tool"
            target = _extract_target(tool_name, data.get("input"))
            state.call_targets[call_id] = target
            state.call_started[call_id] = now
            activity = f"{tool_name}: {target}" if target else tool_name
            self.db.upsert_step(
                worker_id=state.worker_id,
                call_id=call_id,
                tool_name=tool_name,
                status="running",
                target=target,
                started_at=now,
            )
            self.db.update_worker(state.worker_id, current_activity=activity[:180], last_event_at=now)
            await self._maybe_report_progress(state, f"Turn {state.turns} · {activity[:120]}")
            return

        if ev_type == "session.tool.progress":
            call_id = data.get("id") or ""
            meta = data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
            tail = ""
            for k in ("output", "stdout", "tail", "text", "message"):
                if isinstance(meta.get(k), str) and meta[k].strip():
                    tail = _tail_lines(meta[k], max_lines=30, max_chars=3000)
                    break
            if call_id and tail:
                tool_name = state.call_names.get(call_id, "tool")
                self.db.upsert_step(
                    worker_id=state.worker_id,
                    call_id=call_id,
                    tool_name=tool_name,
                    status="running",
                    output_tail=tail,
                )
            self.db.update_worker(state.worker_id, last_event_at=now)
            return

        if ev_type in ("session.tool.success", "session.tool.failed"):
            failed = ev_type == "session.tool.failed"
            call_id = data.get("id") or ""
            tool_name = state.call_names.get(call_id, "tool")
            target = state.call_targets.get(call_id, "")
            start_ts = state.call_started.get(call_id, now)
            dur_ms = max(0, int((now - start_ts) * 1000))
            out_text = _extract_text_from_content(data.get("content"))
            err_text = _extract_error_message(data.get("error")) if failed else ""
            meta = data.get("metadata") if isinstance(data.get("metadata"), dict) else None
            exit_code = _extract_exit_code(out_text, meta, failed) if tool_name.lower() in ("shell", "bash", "exec", "command", "terminal") else None

            if exit_code is not None and exit_code != 0:
                failed = True

            self.db.upsert_step(
                worker_id=state.worker_id,
                call_id=call_id,
                tool_name=tool_name,
                status="failed" if failed else "success",
                target=target,
                output_tail=_tail_lines(out_text, max_lines=50, max_chars=4000),
                error=err_text,
                finished_at=now,
                duration_ms=dur_ms,
            )
            state.completed_steps += 1

            if _is_verification_command(tool_name, target):
                state.verification.append(
                    {
                        "command": target,
                        "ok": not failed,
                        "exit_code": exit_code,
                        "duration_ms": dur_ms,
                        "tail": _tail_lines(out_text or err_text, max_lines=25, max_chars=1800) if failed else "",
                        "at": now,
                    }
                )
                state.verification = state.verification[-12:]
                self.db.update_worker(state.worker_id, verification=state.verification)

            sig = f"{tool_name}:{target[:80]}"
            if failed:
                state.recent_failures.append(sig)
                state.recent_failures = state.recent_failures[-12:]
                streak = 0
                for s in reversed(state.recent_failures):
                    if s == sig:
                        streak += 1
                    else:
                        break
                if streak >= self.config.loop_warn_count:
                    _merge_warnings(
                        state.warnings,
                        {
                            "code": "repeated_failure",
                            "message": f"{streak} consecutive failures on `{target[:60] or tool_name}`",
                            "at": now,
                        },
                    )
                    self.db.update_worker(state.worker_id, warnings=state.warnings)
            else:
                state.recent_failures.clear()
                if _clear_warning(state.warnings, "repeated_failure"):
                    self.db.update_worker(state.worker_id, warnings=state.warnings)

            self.db.update_worker(state.worker_id, last_event_at=now)
            return

        if ev_type == "session.text.ended":
            txt = data.get("text")
            if isinstance(txt, str) and txt.strip():
                state.text_chunks.append(txt)
            return

        if ev_type in ("session.usage.updated", "session.step.ended"):
            toks = data.get("tokens")
            if toks:
                state.tokens = _normalize_tokens(toks)
                self.db.update_worker(state.worker_id, tokens=state.tokens, last_event_at=now)
            return

        if ev_type == "session.execution.succeeded":
            state.outcome = "done"
            state.done_event.set()
            return

        if ev_type == "session.execution.failed":
            state.outcome = "failed"
            state.error = _extract_error_message(data.get("error"))
            state.done_event.set()
            return

        if ev_type == "session.execution.interrupted":
            state.outcome = "aborted"
            reason = data.get("reason") or "interrupted"
            state.error = f"Execution interrupted ({reason})"
            state.done_event.set()
            return

    async def _auto_approve(self, session_id: str, request_id: str) -> None:
        try:
            await self.client.reply_permission(session_id, request_id, "always")
        except Exception as exc:
            sys.stderr.write(f"[opencode-workers] permission reply failed for {session_id}/{request_id}: {exc}\n")

    async def _maybe_report_progress(self, state: _ActiveState, message: str) -> None:
        cb = state.progress_cb
        if cb is None:
            return
        now = time.monotonic()
        if now - state.last_progress_sent < 0.75:
            return
        state.last_progress_sent = now
        try:
            await cb(float(state.turns), None, message)
        except Exception:
            pass

    async def _watchdog_loop(self) -> None:
        while not self._stopping:
            try:
                await asyncio.sleep(10)
                now = time.time()
                for state in list(self._active.values()):
                    if state.done_event.is_set():
                        continue
                    idle_sec = now - state.last_event_at
                    if idle_sec >= self.config.stall_warn_sec:
                        changed = _merge_warnings(
                            state.warnings,
                            {
                                "code": "stall",
                                "message": f"no events for {int(idle_sec)}s (warn threshold {self.config.stall_warn_sec}s)",
                                "at": now,
                            },
                        )
                        if changed:
                            self.db.update_worker(state.worker_id, warnings=state.warnings)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                sys.stderr.write(f"[opencode-workers] watchdog error: {exc}\n")

    def _resolve_prompt(self, prompt: str, brief_file: str | None) -> str:
        parts: list[str] = []
        if brief_file:
            parts.append(Path(brief_file).expanduser().read_text(encoding="utf-8").strip())
        if prompt and prompt.strip():
            parts.append(prompt.strip())
        text = "\n\n".join(p for p in parts if p)
        if not text:
            raise ValueError("Provide either prompt or brief_file")
        return text

    async def _await_completion(self, state: _ActiveState, timeout_sec: int) -> None:
        deadline = time.monotonic() + timeout_sec
        while not state.done_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                state.outcome = "failed"
                state.error = f"Timed out after {timeout_sec}s; interrupted worker"
                try:
                    await self.client.interrupt_session(state.session_id)
                except Exception:
                    pass
                return
            try:
                await asyncio.wait_for(state.done_event.wait(), timeout=min(15.0, remaining))
            except asyncio.TimeoutError:
                # Fallback poll in case an SSE execution-end frame was missed.
                try:
                    active = await self.client.list_active_sessions()
                    if state.session_id not in active and (time.time() - state.last_event_at) > 5.0:
                        sess = await self.client.get_session(state.session_id)
                        outcome = sess.get("outcome")
                        if outcome == "succeeded":
                            state.outcome = "done"
                            state.done_event.set()
                        elif outcome == "failed":
                            state.outcome = "failed"
                            state.done_event.set()
                        elif outcome == "interrupted":
                            state.outcome = "aborted"
                            state.done_event.set()
                except Exception:
                    pass

    async def _finalize_worker(
        self,
        state: _ActiveState,
        workdir: Path,
        base_sha: str | None,
    ) -> tuple[dict[str, Any], str]:
        # Pull authoritative session & latest assistant response from OpenCode API.
        final_response = "".join(state.text_chunks).strip()
        failure_tail = ""
        try:
            sess = await self.client.get_session(state.session_id)
            if sess.get("tokens"):
                state.tokens = _normalize_tokens(sess["tokens"])
            if not final_response:
                msgs = await self.client.list_messages(state.session_id, limit=30)
                for msg in reversed(msgs):
                    if msg.get("type") == "assistant":
                        texts = [
                            c.get("text", "")
                            for c in (msg.get("content") or [])
                            if isinstance(c, dict) and c.get("type") == "text"
                        ]
                        joined = "".join(texts).strip()
                        if joined:
                            final_response = joined
                            break
                    elif msg.get("type") == "idle" and msg.get("error") and not state.error:
                        state.error = _extract_error_message(msg.get("error"))
        except Exception as exc:
            sys.stderr.write(f"[opencode-workers] finalize session fetch warning: {exc}\n")

        for v in reversed(state.verification):
            if not v.get("ok") and v.get("tail"):
                failure_tail = v["tail"]
                break
        if not failure_tail and state.outcome != "done":
            steps = self.db.list_steps(state.worker_id, limit=15)
            for s in reversed(steps):
                if s["status"] == "failed" and (s["output_tail"] or s["error"]):
                    failure_tail = _tail_lines(s["output_tail"] or s["error"], max_lines=30, max_chars=2000)
                    break

        git_summary = await asyncio.to_thread(collect_git_summary, workdir, base_sha)
        now = time.time()
        status = state.outcome or "done"
        self.db.update_worker(
            state.worker_id,
            status=status,
            current_activity="",
            turns=state.turns,
            tokens=state.tokens,
            warnings=state.warnings,
            final_response=final_response,
            error=state.error,
            verification=state.verification,
            commits=git_summary["commits"],
            changed_files=git_summary["changed_files"],
            uncommitted=git_summary["uncommitted"],
            branch=git_summary["branch"],
            finished_at=now,
            last_event_at=now,
        )
        worker = self.db.get_worker(state.worker_id)
        assert worker is not None
        return worker, failure_tail

    async def run_worker(
        self,
        *,
        prompt: str = "",
        repo: str | None = None,
        worktree: str | None = None,
        branch: str | None = None,
        base_ref: str = "HEAD",
        model: str | None = None,
        agent: str | None = None,
        name: str | None = None,
        files: list[str] | None = None,
        brief_file: str | None = None,
        timeout_sec: int | None = None,
        progress_cb: ProgressCallback | None = None,
    ) -> dict[str, Any]:
        full_prompt = self._resolve_prompt(prompt, brief_file)
        await self.ensure_backend()

        base_dir = Path(repo).expanduser().resolve() if repo else Path.cwd().resolve()
        if not base_dir.is_dir():
            raise ValueError(f"Directory does not exist: {base_dir}")

        repo_root = await asyncio.to_thread(get_repo_root, base_dir)
        workdir = base_dir
        wt_name: str | None = None
        wt_branch: str | None = None
        if worktree:
            if repo_root is None:
                raise ValueError(f"worktree requires a git repository (not found in {base_dir})")
            wt_name = sanitize_slug(worktree)
            workdir, wt_branch = await asyncio.to_thread(
                prepare_worktree, repo_root, self.config.worktrees_dir, wt_name, branch, base_ref
            )
        elif repo_root is not None:
            wt_branch = await asyncio.to_thread(get_branch, workdir)

        base_sha = await asyncio.to_thread(get_head, workdir) if repo_root is not None else None
        model_str = (model or self.config.default_model).strip()
        model_ref = parse_model_ref(model_str)
        worker_name = (name or wt_name or f"worker-{uuid.uuid4().hex[:6]}").strip()

        session = await self.client.create_session(
            directory=str(workdir),
            model=model_ref,
            title=worker_name,
            agent=agent,
            permissions=[{"action": "*", "resource": "*", "effect": "allow"}],
        )
        session_id = session["id"]
        worker_id = f"w-{uuid.uuid4().hex[:8]}"
        now = time.time()

        self.db.upsert_worker(
            {
                "id": worker_id,
                "session_id": session_id,
                "name": worker_name,
                "repo_root": str(repo_root) if repo_root else None,
                "workdir": str(workdir),
                "worktree_name": wt_name,
                "branch": wt_branch,
                "base_sha": base_sha,
                "model": format_model_ref(model_ref),
                "status": "running",
                "current_activity": "starting",
                "turns": 0,
                "prompt": full_prompt[:8000],
                "started_at": now,
                "updated_at": now,
                "last_event_at": now,
            }
        )

        state = _ActiveState(worker_id=worker_id, session_id=session_id, progress_cb=progress_cb)
        self._active[session_id] = state
        try:
            await self.client.send_prompt(session_id, full_prompt, files=files)
            await self._await_completion(state, timeout_sec or self.config.default_timeout_sec)
            worker, failure_tail = await self._finalize_worker(state, workdir, base_sha)
        except Exception as exc:
            self.db.update_worker(
                worker_id,
                status="failed",
                error=str(exc),
                current_activity="",
                finished_at=time.time(),
            )
            raise
        finally:
            self._active.pop(session_id, None)

        overlaps_map = compute_file_overlaps(self.db.list_workers(repo_root=worker.get("repo_root")))
        worker_overlaps = overlaps_map.get(worker["id"], [])
        digest = format_worker_digest(worker, overlaps=worker_overlaps, failure_tail=failure_tail)
        return {"worker": worker, "overlaps": worker_overlaps, "digest": digest}

    async def resume_worker(
        self,
        *,
        worker_id_or_session: str,
        prompt: str = "",
        files: list[str] | None = None,
        brief_file: str | None = None,
        timeout_sec: int | None = None,
        progress_cb: ProgressCallback | None = None,
    ) -> dict[str, Any]:
        full_prompt = self._resolve_prompt(prompt, brief_file)
        await self.ensure_backend()

        existing = self.db.get_worker(worker_id_or_session)
        if existing is not None:
            worker_id = existing["id"]
            session_id = existing["session_id"]
            workdir = Path(existing["workdir"])
            base_sha = existing.get("base_sha")
        else:
            sess = await self.client.get_session(worker_id_or_session)
            session_id = sess["id"]
            loc_dir = (sess.get("location") or {}).get("directory") or str(Path.cwd())
            workdir = Path(loc_dir)
            repo_root = await asyncio.to_thread(get_repo_root, workdir)
            base_sha = await asyncio.to_thread(get_head, workdir) if repo_root else None
            worker_id = f"w-{uuid.uuid4().hex[:8]}"
            now = time.time()
            self.db.upsert_worker(
                {
                    "id": worker_id,
                    "session_id": session_id,
                    "name": sess.get("title") or session_id[:12],
                    "repo_root": str(repo_root) if repo_root else None,
                    "workdir": str(workdir),
                    "base_sha": base_sha,
                    "model": format_model_ref(sess.get("model")) or self.config.default_model,
                    "status": "running",
                    "prompt": full_prompt[:8000],
                    "started_at": now,
                    "updated_at": now,
                    "last_event_at": now,
                }
            )
            existing = self.db.get_worker(worker_id)

        if existing and session_id in self._active:
            # Already running: enqueue straight into OpenCode's durable inbox and wait.
            state = self._active[session_id]
            if progress_cb is not None:
                state.progress_cb = progress_cb
            await self.client.send_prompt(session_id, full_prompt, files=files)
            await self._await_completion(state, timeout_sec or self.config.default_timeout_sec)
            worker = self.db.get_worker(worker_id)
            assert worker is not None
            overlaps_map = compute_file_overlaps(self.db.list_workers(repo_root=worker.get("repo_root")))
            return {
                "worker": worker,
                "overlaps": overlaps_map.get(worker["id"], []),
                "digest": format_worker_digest(worker, overlaps=overlaps_map.get(worker["id"], [])),
            }

        now = time.time()
        self.db.update_worker(
            worker_id,
            status="running",
            current_activity="resuming",
            error="",
            finished_at=None,
            archived=False,
            last_event_at=now,
        )
        state = _ActiveState(
            worker_id=worker_id,
            session_id=session_id,
            progress_cb=progress_cb,
            turns=int((existing or {}).get("turns", 0)),
            tokens=dict((existing or {}).get("tokens") or {"input": 0, "output": 0, "reasoning": 0, "cache_read": 0, "cache_write": 0}),
            verification=list((existing or {}).get("verification") or []),
            warnings=[],
        )
        self._active[session_id] = state
        try:
            await self.client.send_prompt(session_id, full_prompt, files=files)
            await self._await_completion(state, timeout_sec or self.config.default_timeout_sec)
            worker, failure_tail = await self._finalize_worker(state, workdir, base_sha)
        except Exception as exc:
            self.db.update_worker(
                worker_id,
                status="failed",
                error=str(exc),
                current_activity="",
                finished_at=time.time(),
            )
            raise
        finally:
            self._active.pop(session_id, None)

        overlaps_map = compute_file_overlaps(self.db.list_workers(repo_root=worker.get("repo_root")))
        worker_overlaps = overlaps_map.get(worker["id"], [])
        digest = format_worker_digest(worker, overlaps=worker_overlaps, failure_tail=failure_tail)
        return {"worker": worker, "overlaps": worker_overlaps, "digest": digest}

    async def abort_worker(self, worker_id_or_session: str) -> dict[str, Any]:
        worker = self.db.get_worker(worker_id_or_session)
        session_id = worker["session_id"] if worker else worker_id_or_session
        interrupted = False
        try:
            await self.ensure_backend()
            interrupted = await self.client.interrupt_session(session_id)
        except Exception as exc:
            sys.stderr.write(f"[opencode-workers] abort warning: {exc}\n")

        state = self._active.get(session_id)
        if state is not None:
            state.outcome = "aborted"
            state.error = "Aborted by user or orchestrator"
            state.done_event.set()
        if worker is not None:
            self.db.update_worker(
                worker["id"],
                status="aborted",
                current_activity="",
                error="Aborted by user or orchestrator",
                finished_at=time.time(),
            )
        return {
            "ok": True,
            "worker_id": worker["id"] if worker else None,
            "session_id": session_id,
            "interrupted": interrupted,
        }

    async def inspect_worker(
        self,
        worker_id_or_session: str,
        *,
        include_diff: bool = True,
        include_steps: bool = True,
        max_diff_chars: int = 24000,
    ) -> dict[str, Any]:
        worker = self.db.get_worker(worker_id_or_session)
        if worker is None:
            raise ValueError(f"Unknown worker or session ID: {worker_id_or_session}")

        # Refresh git summary when viewing details so file lists stay current even while running.
        workdir = Path(worker["workdir"])
        if workdir.is_dir():
            git_summary = await asyncio.to_thread(collect_git_summary, workdir, worker.get("base_sha"))
            if worker["status"] == "running":
                self.db.update_worker(
                    worker["id"],
                    commits=git_summary["commits"],
                    changed_files=git_summary["changed_files"],
                    uncommitted=git_summary["uncommitted"],
                )
            worker["commits"] = git_summary["commits"]
            worker["changed_files"] = git_summary["changed_files"]
            worker["uncommitted"] = git_summary["uncommitted"]

        result: dict[str, Any] = {"worker": worker}
        if include_steps:
            result["steps"] = self.db.list_steps(worker["id"], limit=200)
        if include_diff and workdir.is_dir():
            result["diff"] = await asyncio.to_thread(get_diff, workdir, worker.get("base_sha"), max_diff_chars)
        overlaps_map = compute_file_overlaps(self.db.list_workers(repo_root=worker.get("repo_root")))
        result["overlaps"] = overlaps_map.get(worker["id"], [])
        return result

    def get_board_snapshot(
        self,
        *,
        repo_root: str | None = None,
        include_archived: bool = False,
    ) -> dict[str, Any]:
        resolved_repo = str(Path(repo_root).expanduser().resolve()) if repo_root else None
        workers = self.db.list_workers(repo_root=resolved_repo, include_archived=include_archived, limit=100)
        overlaps_map = compute_file_overlaps(workers)

        counts = {"running": 0, "done": 0, "failed": 0, "aborted": 0}
        slim_workers: list[dict[str, Any]] = []
        now = time.time()
        for w in workers:
            st = w["status"]
            if st in ("starting", "running"):
                counts["running"] += 1
            elif st in counts:
                counts[st] += 1

            tokens = w.get("tokens") or {}
            verifs = w.get("verification") or []
            last_v = verifs[-1] if verifs else None
            slim_workers.append(
                {
                    "id": w["id"],
                    "session_id": w["session_id"],
                    "name": w["name"],
                    "repo_root": w["repo_root"],
                    "workdir": w["workdir"],
                    "worktree_name": w["worktree_name"],
                    "branch": w["branch"],
                    "model": w["model"],
                    "status": st,
                    "current_activity": w["current_activity"],
                    "turns": w["turns"],
                    "tokens": tokens,
                    "cache_pct": _cache_hit_pct(tokens),
                    "warnings": w.get("warnings") or [],
                    "overlaps": overlaps_map.get(w["id"], []),
                    "commit_count": len(w.get("commits") or []),
                    "file_count": len(w.get("changed_files") or []),
                    "uncommitted_count": len(w.get("uncommitted") or []),
                    "verification_ok": last_v["ok"] if last_v is not None else None,
                    "verification_cmd": last_v["command"][:80] if last_v else "",
                    "error": w["error"],
                    "archived": w["archived"],
                    "started_at": w["started_at"],
                    "finished_at": w["finished_at"],
                    "elapsed_sec": round(max(0.0, (w["finished_at"] or now) - w["started_at"]), 1),
                    "last_event_at": w["last_event_at"],
                }
            )

        return {
            "server": {
                "connected": self.client.connected,
                "url": self.client.base_url,
                "version": (self.client.server_info or {}).get("version"),
                "sse_error": self._last_sse_error,
            },
            "repos": self.db.list_repos(),
            "repo_filter": resolved_repo,
            "counts": counts,
            "workers": slim_workers,
            "timestamp": now,
        }

    def format_board_digest(self, snapshot: dict[str, Any]) -> str:
        c = snapshot["counts"]
        srv = snapshot["server"]
        srv_label = f"connected ({srv['url']})" if srv["connected"] else "standby (starts on first worker)"
        lines = [
            f"OpenCode Workers: **{c['running']} working · {c['done']} done · {c['failed']} failed · {c['aborted']} aborted** | server: {srv_label}"
        ]
        workers = snapshot["workers"][:8]
        if not workers:
            lines.append("No workers recorded yet.")
        else:
            for w in workers:
                flags = []
                if w["warnings"]:
                    flags.append(f"⚠ {len(w['warnings'])} warn")
                if w["overlaps"]:
                    flags.append(f"⚠ overlap({len(w['overlaps'])})")
                if w["verification_ok"] is True:
                    flags.append("checks ✓")
                elif w["verification_ok"] is False:
                    flags.append("checks ✗")
                extra = f" [{', '.join(flags)}]" if flags else ""
                act = f" — {w['current_activity']}" if w["status"] in ("starting", "running") and w["current_activity"] else ""
                lines.append(
                    f"- `{w['name']}` ({w['status']}, {w['elapsed_sec']}s, t={w['turns']}){extra}{act}"
                )
        return "\n".join(lines)
