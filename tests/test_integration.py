from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
from pathlib import Path

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from opencode_workers.config import Config, parse_model_ref
from opencode_workers.opencode_client import OpenCodeClient


@pytest.mark.skipif(shutil.which("opencode") is None, reason="opencode CLI not installed")
@pytest.mark.asyncio
async def test_live_opencode_v2_api_and_sse(tmp_path: Path) -> None:
    cfg = Config.from_env(data_dir=tmp_path)
    client = OpenCodeClient(cfg)
    pid = None
    try:
        info = await client.ensure_connected(timeout_sec=15.0)
        assert "version" in info
        state = json.loads(cfg.server_state_path.read_text("utf-8"))
        pid = state.get("pid")

        models = await client.list_models(directory=str(tmp_path))
        assert isinstance(models, list)

        # Verify SSE emits server.connected promptly
        got_connected = False

        async def _read_first_event() -> bool:
            async for ev in client.stream_events():
                if ev.get("type") == "server.connected":
                    return True
            return False

        got_connected = await asyncio.wait_for(_read_first_event(), timeout=8.0)
        assert got_connected is True

        # Verify session create, get, diff, and interrupt with v2.6.7 payload contract
        model_ref = parse_model_ref(cfg.default_model)
        if models and isinstance(models[0], dict) and models[0].get("id"):
            model_ref = {
                "providerID": models[0].get("providerID", model_ref["providerID"]),
                "id": models[0]["id"],
            }
        sess = await client.create_session(
            directory=str(tmp_path),
            model=model_ref,
            title="integration-probe",
            permissions=[{"action": "*", "resource": "*", "effect": "allow"}],
        )
        sid = sess["id"]
        assert sid.startswith("ses")

        fetched = await client.get_session(sid)
        assert fetched["id"] == sid

        diffs = await client.get_session_diff(sid)
        assert isinstance(diffs, list)

        interrupted = await client.interrupt_session(sid)
        assert isinstance(interrupted, bool)
    finally:
        await client.close()
        if pid:
            try:
                os.kill(pid, 15)
            except OSError:
                pass


@pytest.mark.asyncio
async def test_mcp_stdio_protocol_and_ui_resource(tmp_path: Path) -> None:
    plugin_root = Path(__file__).resolve().parent.parent
    launcher = plugin_root / "scripts" / "opencode-workers-mcp"
    params = StdioServerParameters(
        command=str(launcher),
        args=["--data-dir", str(tmp_path)],
        env={**os.environ},
    )
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            init = await session.initialize()
            assert init.server_info.name == "opencode-workers"

            tools_resp = await session.list_tools()
            tool_names = {t.name for t in tools_resp.tools}
            for required in (
                "worker_run",
                "worker_resume",
                "worker_board",
                "worker_inspect",
                "worker_abort",
                "worker_worktree",
                "worker_models",
                "ui_snapshot",
                "ui_worker_detail",
                "ui_abort_worker",
                "ui_dismiss_worker",
            ):
                assert required in tool_names

            board_tool = next(t for t in tools_resp.tools if t.name == "worker_board")
            dumped_meta = board_tool.model_dump(by_alias=True, exclude_none=True).get("_meta", {})
            assert dumped_meta["ui"]["resourceUri"] == "ui://opencode-workers/board.html"
            entrypoints = dumped_meta["com.google.antigravity/ui"]["entrypoints"]
            assert {e["type"] for e in entrypoints} == {"aux_pane", "global"}

            resources = await session.list_resources()
            assert any(str(r.uri) == "ui://opencode-workers/board.html" for r in resources.resources)

            res_read = await session.read_resource("ui://opencode-workers/board.html")
            assert res_read.contents
            content0 = res_read.contents[0]
            assert content0.mime_type == "text/html;profile=mcp-app"
            assert "OpenCode Workers" in content0.text

            call_board = await session.call_tool("worker_board", {})
            assert not call_board.is_error
            assert call_board.structured_content is not None
            assert call_board.structured_content["counts"]["running"] == 0

            call_snap = await session.call_tool("ui_snapshot", {})
            assert not call_snap.is_error
            assert "workers" in call_snap.structured_content
