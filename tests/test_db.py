from __future__ import annotations

import time
from pathlib import Path

from opencode_workers.db import WorkerDB


def test_worker_crud_and_steps(tmp_path: Path) -> None:
    db = WorkerDB(tmp_path / "workers.db")
    try:
        now = time.time()
        db.upsert_worker(
            {
                "id": "w-1",
                "session_id": "ses_1",
                "name": "feat-a",
                "repo_root": "/repo",
                "workdir": "/wt/feat-a",
                "worktree_name": "feat-a",
                "branch": "oc/feat-a",
                "base_sha": "abc123",
                "model": "opencode-go/deepseek-v4.1-flash",
                "status": "running",
                "started_at": now,
                "updated_at": now,
                "last_event_at": now,
            }
        )
        w = db.get_worker("w-1")
        assert w is not None
        assert w["session_id"] == "ses_1"
        assert db.get_by_session("ses_1")["id"] == "w-1"

        db.upsert_step("w-1", "call_1", "shell", "running", target="pytest -q", started_at=now)
        db.upsert_step(
            "w-1",
            "call_1",
            "shell",
            "success",
            output_tail="3 passed in 0.1s",
            finished_at=now + 1.25,
        )
        steps = db.list_steps("w-1")
        assert len(steps) == 1
        assert steps[0]["status"] == "success"
        assert steps[0]["target"] == "pytest -q"
        assert steps[0]["duration_ms"] >= 1200

        db.archive_worker("w-1", archived=True)
        assert db.list_workers(include_archived=False) == []
        assert len(db.list_workers(include_archived=True)) == 1
    finally:
        db.close()


def test_reconcile_running_workers(tmp_path: Path) -> None:
    db = WorkerDB(tmp_path / "workers.db")
    try:
        now = time.time()
        for idx in (1, 2):
            db.upsert_worker(
                {
                    "id": f"w-{idx}",
                    "session_id": f"ses_{idx}",
                    "name": f"worker-{idx}",
                    "workdir": "/tmp",
                    "model": "opencode-go/deepseek-v4.1-flash",
                    "status": "running",
                    "started_at": now,
                    "updated_at": now,
                    "last_event_at": now,
                }
            )
        changed = db.reconcile_running_workers({"ses_1"})
        assert changed == 1
        assert db.get_worker("w-1")["status"] == "running"
        assert db.get_worker("w-2")["status"] == "failed"
    finally:
        db.close()
