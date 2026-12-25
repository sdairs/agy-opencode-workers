from __future__ import annotations

import time
from pathlib import Path

import pytest

from opencode_workers.config import Config, format_model_ref, parse_model_ref
from opencode_workers.manager import WorkerManager, _ActiveState, format_worker_digest


def test_model_ref_roundtrip() -> None:
    ref = parse_model_ref("opencode-go/deepseek-v4.1-flash#fast")
    assert ref == {"providerID": "opencode-go", "id": "deepseek-v4.1-flash", "variant": "fast"}
    assert format_model_ref(ref) == "opencode-go/deepseek-v4.1-flash#fast"


@pytest.mark.asyncio
async def test_sse_events_verification_and_watchdog_warnings(tmp_path: Path) -> None:
    cfg = Config.from_env(data_dir=tmp_path)
    cfg = Config(
        **{
            **cfg.__dict__,
            "stall_warn_sec": 30,
            "loop_warn_count": 3,
            "turn_warn": 2,
        }
    )
    mgr = WorkerManager(cfg)
    try:
        now = time.time()
        mgr.db.upsert_worker(
            {
                "id": "w-test",
                "session_id": "ses_test",
                "name": "exec-fix",
                "repo_root": "/repo",
                "workdir": "/repo",
                "branch": "oc/exec-fix",
                "model": "opencode-go/deepseek-v4.1-flash",
                "status": "running",
                "started_at": now,
                "updated_at": now,
                "last_event_at": now,
            }
        )
        state = _ActiveState(worker_id="w-test", session_id="ses_test")
        mgr._active["ses_test"] = state

        # Turn 1 + Turn 2 triggers high_turns warning (threshold 2)
        await mgr.handle_event({"type": "session.step.started", "data": {"sessionID": "ses_test", "assistantMessageID": "m1"}})
        await mgr.handle_event({"type": "session.step.started", "data": {"sessionID": "ses_test", "assistantMessageID": "m2"}})

        # Tool input name comes in input.started, args come in tool.called
        for i in range(1, 4):
            cid = f"call_{i}"
            await mgr.handle_event(
                {"type": "session.tool.input.started", "data": {"sessionID": "ses_test", "assistantMessageID": "m2", "id": cid, "name": "shell"}}
            )
            await mgr.handle_event(
                {
                    "type": "session.tool.called",
                    "data": {"sessionID": "ses_test", "assistantMessageID": "m2", "id": cid, "input": {"command": "pytest tests/test_x.py"}, "executed": True},
                }
            )
            await mgr.handle_event(
                {
                    "type": "session.tool.failed",
                    "data": {
                        "sessionID": "ses_test",
                        "assistantMessageID": "m2",
                        "id": cid,
                        "error": {"type": "ExecError", "message": "exit code 1"},
                        "content": [{"type": "text", "text": "AssertionError: boom"}],
                        "executed": True,
                    },
                }
            )

        await mgr.handle_event(
            {
                "type": "session.usage.updated",
                "data": {
                    "sessionID": "ses_test",
                    "cost": 0.01,
                    "tokens": {"input": 1000, "output": 200, "reasoning": 50, "cache": {"read": 3000, "write": 0}},
                },
            }
        )
        await mgr.handle_event(
            {
                "type": "session.text.ended",
                "data": {"sessionID": "ses_test", "assistantMessageID": "m2", "ordinal": 0, "text": "Tests still failing."},
            }
        )
        await mgr.handle_event({"type": "session.execution.succeeded", "data": {"sessionID": "ses_test"}})

        assert state.done_event.is_set()
        assert state.outcome == "done"
        codes = {w["code"] for w in state.warnings}
        assert "high_turns" in codes
        assert "repeated_failure" in codes
        assert len(state.verification) == 3
        assert state.verification[-1]["ok"] is False

        w = mgr.db.get_worker("w-test")
        w["status"] = "done"
        w["finished_at"] = now + 12.0
        digest = format_worker_digest(w, overlaps=["src/a.py"], failure_tail="AssertionError: boom")
        assert "cache_read=3000 (75%)" in digest
        assert "file overlap" in digest
        assert "pytest tests/test_x.py" in digest
        assert "3 consecutive failures" in digest
    finally:
        await mgr.stop()
