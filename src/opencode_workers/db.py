"""SQLite persistence layer for OpenCode workers and tool step timelines."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any


def _dumps(value: Any, default: Any) -> str:
    return json.dumps(value if value is not None else default, separators=(",", ":"))


def _loads(raw: str | None, default: Any) -> Any:
    if not raw:
        return default
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return default


_SCHEMA = """
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    repo_root TEXT,
    workdir TEXT NOT NULL,
    worktree_name TEXT,
    branch TEXT,
    base_sha TEXT,
    model TEXT NOT NULL,
    status TEXT NOT NULL,
    current_activity TEXT DEFAULT '',
    turns INTEGER DEFAULT 0,
    tokens_json TEXT DEFAULT '{}',
    warnings_json TEXT DEFAULT '[]',
    prompt TEXT DEFAULT '',
    final_response TEXT DEFAULT '',
    error TEXT DEFAULT '',
    verification_json TEXT DEFAULT '[]',
    commits_json TEXT DEFAULT '[]',
    changed_files_json TEXT DEFAULT '[]',
    uncommitted_json TEXT DEFAULT '[]',
    archived INTEGER DEFAULT 0,
    started_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    finished_at REAL,
    last_event_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_workers_status ON workers(status);
CREATE INDEX IF NOT EXISTS idx_workers_repo ON workers(repo_root);
CREATE INDEX IF NOT EXISTS idx_workers_updated ON workers(updated_at DESC);

CREATE TABLE IF NOT EXISTS worker_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    tool_name TEXT NOT NULL,
    target TEXT DEFAULT '',
    status TEXT NOT NULL,
    output_tail TEXT DEFAULT '',
    error TEXT DEFAULT '',
    started_at REAL NOT NULL,
    finished_at REAL,
    duration_ms INTEGER,
    UNIQUE(worker_id, call_id)
);

CREATE INDEX IF NOT EXISTS idx_steps_worker_seq ON worker_steps(worker_id, seq);
"""

_WORKER_COLUMNS = (
    "id",
    "session_id",
    "name",
    "repo_root",
    "workdir",
    "worktree_name",
    "branch",
    "base_sha",
    "model",
    "status",
    "current_activity",
    "turns",
    "tokens_json",
    "warnings_json",
    "prompt",
    "final_response",
    "error",
    "verification_json",
    "commits_json",
    "changed_files_json",
    "uncommitted_json",
    "archived",
    "started_at",
    "updated_at",
    "finished_at",
    "last_event_at",
)


def _row_to_worker(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    d = dict(row)
    return {
        "id": d["id"],
        "session_id": d["session_id"],
        "name": d["name"],
        "repo_root": d["repo_root"],
        "workdir": d["workdir"],
        "worktree_name": d["worktree_name"],
        "branch": d["branch"],
        "base_sha": d["base_sha"],
        "model": d["model"],
        "status": d["status"],
        "current_activity": d["current_activity"] or "",
        "turns": int(d["turns"] or 0),
        "tokens": _loads(d["tokens_json"], {"input": 0, "output": 0, "reasoning": 0, "cache_read": 0, "cache_write": 0}),
        "warnings": _loads(d["warnings_json"], []),
        "prompt": d["prompt"] or "",
        "final_response": d["final_response"] or "",
        "error": d["error"] or "",
        "verification": _loads(d["verification_json"], []),
        "commits": _loads(d["commits_json"], []),
        "changed_files": _loads(d["changed_files_json"], []),
        "uncommitted": _loads(d["uncommitted_json"], []),
        "archived": bool(d["archived"]),
        "started_at": d["started_at"],
        "updated_at": d["updated_at"],
        "finished_at": d["finished_at"],
        "last_event_at": d["last_event_at"],
    }


def _row_to_step(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "call_id": row["call_id"],
        "seq": row["seq"],
        "tool_name": row["tool_name"],
        "target": row["target"] or "",
        "status": row["status"],
        "output_tail": row["output_tail"] or "",
        "error": row["error"] or "",
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "duration_ms": row["duration_ms"],
    }


class WorkerDB:
    """Thread-safe SQLite store for workers and their step timelines."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False, timeout=10.0)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(_SCHEMA)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def upsert_worker(self, worker: dict[str, Any]) -> None:
        now = time.time()
        values = {
            "id": worker["id"],
            "session_id": worker["session_id"],
            "name": worker["name"],
            "repo_root": worker.get("repo_root"),
            "workdir": worker["workdir"],
            "worktree_name": worker.get("worktree_name"),
            "branch": worker.get("branch"),
            "base_sha": worker.get("base_sha"),
            "model": worker["model"],
            "status": worker["status"],
            "current_activity": worker.get("current_activity", ""),
            "turns": int(worker.get("turns", 0)),
            "tokens_json": _dumps(
                worker.get("tokens"),
                {"input": 0, "output": 0, "reasoning": 0, "cache_read": 0, "cache_write": 0},
            ),
            "warnings_json": _dumps(worker.get("warnings"), []),
            "prompt": worker.get("prompt", ""),
            "final_response": worker.get("final_response", ""),
            "error": worker.get("error", ""),
            "verification_json": _dumps(worker.get("verification"), []),
            "commits_json": _dumps(worker.get("commits"), []),
            "changed_files_json": _dumps(worker.get("changed_files"), []),
            "uncommitted_json": _dumps(worker.get("uncommitted"), []),
            "archived": 1 if worker.get("archived") else 0,
            "started_at": float(worker.get("started_at") or now),
            "updated_at": float(worker.get("updated_at") or now),
            "finished_at": worker.get("finished_at"),
            "last_event_at": float(worker.get("last_event_at") or now),
        }
        cols = ", ".join(_WORKER_COLUMNS)
        placeholders = ", ".join("?" for _ in _WORKER_COLUMNS)
        updates = ", ".join(f"{c}=excluded.{c}" for c in _WORKER_COLUMNS if c != "id")
        sql = f"INSERT INTO workers ({cols}) VALUES ({placeholders}) ON CONFLICT(id) DO UPDATE SET {updates}"
        with self._lock:
            self._conn.execute(sql, [values[c] for c in _WORKER_COLUMNS])
            self._conn.commit()

    def update_worker(self, worker_id: str, **fields: Any) -> None:
        if not fields:
            return
        json_map = {
            "tokens": "tokens_json",
            "warnings": "warnings_json",
            "verification": "verification_json",
            "commits": "commits_json",
            "changed_files": "changed_files_json",
            "uncommitted": "uncommitted_json",
        }
        sets: list[str] = []
        params: list[Any] = []
        for k, v in fields.items():
            if k in json_map:
                sets.append(f"{json_map[k]} = ?")
                default: Any = {} if k == "tokens" else []
                params.append(_dumps(v, default))
            elif k == "archived":
                sets.append("archived = ?")
                params.append(1 if v else 0)
            elif k in _WORKER_COLUMNS:
                sets.append(f"{k} = ?")
                params.append(v)
        if "updated_at" not in fields:
            sets.append("updated_at = ?")
            params.append(time.time())
        if not sets:
            return
        params.append(worker_id)
        sql = f"UPDATE workers SET {', '.join(sets)} WHERE id = ?"
        with self._lock:
            self._conn.execute(sql, params)
            self._conn.commit()

    def get_worker(self, worker_id_or_session: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM workers WHERE id = ? OR session_id = ? LIMIT 1",
                (worker_id_or_session, worker_id_or_session),
            ).fetchone()
        return _row_to_worker(row)

    def get_by_session(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM workers WHERE session_id = ? LIMIT 1",
                (session_id,),
            ).fetchone()
        return _row_to_worker(row)

    def list_workers(
        self,
        repo_root: str | None = None,
        include_archived: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if repo_root:
            clauses.append("repo_root = ?")
            params.append(repo_root)
        if not include_archived:
            clauses.append("archived = 0")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM workers {where} ORDER BY CASE WHEN status IN ('starting', 'running') THEN 0 ELSE 1 END, updated_at DESC LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [w for r in rows if (w := _row_to_worker(r)) is not None]

    def list_repos(self) -> list[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT repo_root FROM workers WHERE repo_root IS NOT NULL AND repo_root != '' ORDER BY repo_root"
            ).fetchall()
        return [r[0] for r in rows]

    def archive_worker(self, worker_id_or_session: str, archived: bool = True) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE workers SET archived = ?, updated_at = ? WHERE id = ? OR session_id = ?",
                (1 if archived else 0, time.time(), worker_id_or_session, worker_id_or_session),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def next_step_seq(self, worker_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM worker_steps WHERE worker_id = ?",
                (worker_id,),
            ).fetchone()
        return int(row[0]) if row else 1

    def upsert_step(
        self,
        worker_id: str,
        call_id: str,
        tool_name: str,
        status: str,
        target: str = "",
        output_tail: str = "",
        error: str = "",
        started_at: float | None = None,
        finished_at: float | None = None,
        duration_ms: int | None = None,
        seq: int | None = None,
    ) -> None:
        now = time.time()
        with self._lock:
            existing = self._conn.execute(
                "SELECT seq, target, started_at, output_tail, error FROM worker_steps WHERE worker_id = ? AND call_id = ?",
                (worker_id, call_id),
            ).fetchone()
            if existing is None:
                if seq is None:
                    row = self._conn.execute(
                        "SELECT COALESCE(MAX(seq), 0) + 1 FROM worker_steps WHERE worker_id = ?",
                        (worker_id,),
                    ).fetchone()
                    seq = int(row[0]) if row else 1
                self._conn.execute(
                    """
                    INSERT INTO worker_steps
                        (worker_id, call_id, seq, tool_name, target, status, output_tail, error, started_at, finished_at, duration_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        worker_id,
                        call_id,
                        seq,
                        tool_name,
                        target,
                        status,
                        output_tail[-4000:],
                        error[-2000:],
                        started_at or now,
                        finished_at,
                        duration_ms,
                    ),
                )
            else:
                new_target = target or existing["target"] or ""
                new_out = output_tail[-4000:] if output_tail else (existing["output_tail"] or "")
                new_err = error[-2000:] if error else (existing["error"] or "")
                start_ts = existing["started_at"] or started_at or now
                computed_ms = duration_ms
                if computed_ms is None and finished_at is not None:
                    computed_ms = max(0, int((finished_at - start_ts) * 1000))
                self._conn.execute(
                    """
                    UPDATE worker_steps
                    SET tool_name = ?, target = ?, status = ?, output_tail = ?, error = ?,
                        finished_at = COALESCE(?, finished_at),
                        duration_ms = COALESCE(?, duration_ms)
                    WHERE worker_id = ? AND call_id = ?
                    """,
                    (
                        tool_name,
                        new_target,
                        status,
                        new_out,
                        new_err,
                        finished_at,
                        computed_ms,
                        worker_id,
                        call_id,
                    ),
                )
            self._conn.commit()

    def list_steps(self, worker_id: str, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM (
                    SELECT * FROM worker_steps WHERE worker_id = ? ORDER BY seq DESC LIMIT ?
                ) ORDER BY seq ASC
                """,
                (worker_id, limit),
            ).fetchall()
        return [_row_to_step(r) for r in rows]

    def reconcile_running_workers(self, active_session_ids: set[str]) -> int:
        """Mark stale 'running'/'starting' workers not present on OpenCode server as failed."""
        now = time.time()
        changed = 0
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, session_id FROM workers WHERE status IN ('starting', 'running')"
            ).fetchall()
            for r in rows:
                if r["session_id"] not in active_session_ids:
                    self._conn.execute(
                        """
                        UPDATE workers
                        SET status = 'failed',
                            error = CASE WHEN error = '' THEN 'Worker session ended while disconnected' ELSE error END,
                            current_activity = '',
                            finished_at = COALESCE(finished_at, ?),
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (now, now, r["id"]),
                    )
                    changed += 1
            if changed:
                self._conn.commit()
        return changed
