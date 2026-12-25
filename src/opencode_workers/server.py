"""MCP server exposing OpenCode v2 workers and the Desktop App MCP App UI."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

import mcp.types as types
from mcp.server.mcpserver import Context, MCPServer

from .config import Config
from .git_ops import (
    check_merge_conflicts,
    clean_worktree,
    get_repo_root,
    list_worktrees,
    merge_branch,
)
from .manager import WorkerManager
from .ui_builder import build_board_html

BOARD_URI = "ui://opencode-workers/board.html"

BOARD_META: dict[str, Any] = {
    "ui": {"resourceUri": BOARD_URI},
    "com.google.antigravity/ui": {
        "entrypoints": [
            {"type": "aux_pane", "title": "OpenCode Workers"},
            {"type": "global", "title": "OpenCode Workers"},
        ]
    },
}

APP_ONLY_META: dict[str, Any] = {
    "ui": {"visibility": ["app"]},
}

SERVER_INSTRUCTIONS = (
    "Orchestrate OpenCode v2 coding workers via `worker_run`, `worker_resume`, and `worker_board`. "
    "Call `worker_board` once when starting a wave so the user gets the live side-pane view. "
    "Launch parallel workers with distinct `worktree` names so changes stay isolated on `oc/<name>` branches. "
    "Watchdog alerts (stall, repeated_failure, high_turns) are warn-only and surfaced in the digest and UI."
)


def create_server(config: Config) -> tuple[MCPServer, WorkerManager]:
    manager = WorkerManager(config)

    @asynccontextmanager
    async def lifespan(_server: MCPServer):
        await manager.start()
        try:
            yield {"manager": manager}
        finally:
            await manager.stop()

    mcp = MCPServer(
        name="opencode-workers",
        instructions=SERVER_INSTRUCTIONS,
        lifespan=lifespan,
    )

    def _make_progress_cb(ctx: Context):
        async def _cb(progress: float, total: float | None, message: str) -> None:
            await ctx.report_progress(progress, total, message)

        return _cb

    @mcp.resource(
        BOARD_URI,
        name="OpenCode Workers Board",
        mime_type="text/html;profile=mcp-app",
        meta={"ui": {"prefersBorder": False}},
    )
    async def board_resource() -> str:
        return build_board_html(config.ui_html_override)

    @mcp.tool(
        name="worker_board",
        title="OpenCode Workers",
        description="Open or refresh the live OpenCode Workers side-pane board and return a compact status digest.",
        meta=BOARD_META,
    )
    async def worker_board(repo: str | None = None) -> types.CallToolResult:
        snapshot = manager.get_board_snapshot(repo_root=repo)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=manager.format_board_digest(snapshot))],
            structured_content=snapshot,
        )

    @mcp.tool(
        name="worker_run",
        title="Run OpenCode Worker",
        description=(
            f"Start an OpenCode v2 worker (default model `{config.default_model}`, configurable via `model` or "
            "`OC_WORKER_MODEL`) to implement, test, or verify a task. Use `worktree` to isolate parallel workers "
            "on `oc/<worktree>` branches. Returns a compact digest with commits, changed files, verification "
            "receipts, and watchdog warnings."
        ),
    )
    async def worker_run(
        ctx: Context,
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
    ) -> types.CallToolResult:
        res = await manager.run_worker(
            prompt=prompt,
            repo=repo,
            worktree=worktree,
            branch=branch,
            base_ref=base_ref,
            model=model,
            agent=agent,
            name=name,
            files=files,
            brief_file=brief_file,
            timeout_sec=timeout_sec,
            progress_cb=_make_progress_cb(ctx),
        )
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=res["digest"])],
            structured_content={
                "worker_id": res["worker"]["id"],
                "session_id": res["worker"]["session_id"],
                "status": res["worker"]["status"],
                "branch": res["worker"]["branch"],
                "overlaps": res["overlaps"],
                "warnings": res["worker"]["warnings"],
                "verification": res["worker"]["verification"],
                "commits": res["worker"]["commits"],
                "uncommitted": res["worker"]["uncommitted"],
            },
        )

    @mcp.tool(
        name="worker_resume",
        title="Resume OpenCode Worker",
        description=(
            "Send review fixes or follow-up instructions to an existing worker via OpenCode's durable inbox "
            "(accepts either `worker_id` or `session_id`) and return an updated compact digest."
        ),
    )
    async def worker_resume(
        ctx: Context,
        worker_id: str,
        prompt: str = "",
        files: list[str] | None = None,
        brief_file: str | None = None,
        timeout_sec: int | None = None,
    ) -> types.CallToolResult:
        res = await manager.resume_worker(
            worker_id_or_session=worker_id,
            prompt=prompt,
            files=files,
            brief_file=brief_file,
            timeout_sec=timeout_sec,
            progress_cb=_make_progress_cb(ctx),
        )
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=res["digest"])],
            structured_content={
                "worker_id": res["worker"]["id"],
                "session_id": res["worker"]["session_id"],
                "status": res["worker"]["status"],
                "branch": res["worker"]["branch"],
                "overlaps": res["overlaps"],
                "warnings": res["worker"]["warnings"],
                "verification": res["worker"]["verification"],
                "commits": res["worker"]["commits"],
                "uncommitted": res["worker"]["uncommitted"],
            },
        )

    @mcp.tool(
        name="worker_inspect",
        title="Inspect OpenCode Worker",
        description="Inspect a worker's full step timeline, git diff, verification results, and changed files.",
    )
    async def worker_inspect(
        worker_id: str,
        include_diff: bool = True,
        include_steps: bool = True,
        max_diff_chars: int = 24000,
    ) -> types.CallToolResult:
        detail = await manager.inspect_worker(
            worker_id,
            include_diff=include_diff,
            include_steps=include_steps,
            max_diff_chars=max_diff_chars,
        )
        w = detail["worker"]
        parts = [f"### Worker `{w['name']}` (`{w['id']}`, `{w['status']}`)"]
        if detail.get("overlaps"):
            parts.append(f"Overlaps: {', '.join(detail['overlaps'])}")
        if include_steps:
            steps = detail.get("steps") or []
            parts.append(f"\nSteps ({len(steps)}):")
            for s in steps[-40:]:
                icon = "✓" if s["status"] == "success" else ("✗" if s["status"] == "failed" else "●")
                parts.append(f"- {icon} `{s['tool_name']}` {s['target']}")
        if include_diff and detail.get("diff"):
            parts.append("\n```diff\n" + detail["diff"] + "\n```")
        return types.CallToolResult(
            content=[types.TextContent(type="text", text="\n".join(parts))],
            structured_content=detail,
        )

    @mcp.tool(
        name="worker_abort",
        title="Abort OpenCode Worker",
        description="Interrupt a running OpenCode worker cleanly by worker_id or session_id.",
    )
    async def worker_abort(worker_id: str) -> types.CallToolResult:
        res = await manager.abort_worker(worker_id)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=json.dumps(res))],
            structured_content=res,
        )

    @mcp.tool(
        name="worker_worktree",
        title="Manage Worker Worktrees",
        description="List, conflict-check (via git merge-tree), merge, or clean OpenCode worker git worktrees.",
    )
    async def worker_worktree(
        action: Literal["list", "check_conflicts", "merge", "clean"],
        repo: str | None = None,
        name: str | None = None,
        branches: list[str] | None = None,
        base_ref: str = "HEAD",
        all_worktrees: bool = False,
        delete_branch: bool = False,
        force: bool = False,
    ) -> types.CallToolResult:
        base_dir = Path(repo).expanduser().resolve() if repo else Path.cwd().resolve()
        repo_root = await asyncio.to_thread(get_repo_root, base_dir)
        if repo_root is None:
            raise ValueError(f"Not inside a git repository: {base_dir}")

        if action == "list":
            data: Any = {"worktrees": await asyncio.to_thread(list_worktrees, repo_root)}
        elif action == "check_conflicts":
            target_branches = list(branches or [])
            if not target_branches:
                wts = await asyncio.to_thread(list_worktrees, repo_root)
                target_branches = [
                    wt["branch"] for wt in wts if wt.get("branch", "").startswith("oc/")
                ]
            data = await asyncio.to_thread(check_merge_conflicts, repo_root, target_branches, base_ref)
        elif action == "merge":
            target_branch = branches[0] if branches else (f"oc/{name}" if name else None)
            if not target_branch:
                raise ValueError("Provide `name` or `branches` for merge")
            data = await asyncio.to_thread(merge_branch, repo_root, target_branch)
        elif action == "clean":
            data = await asyncio.to_thread(
                clean_worktree,
                repo_root,
                config.worktrees_dir,
                name,
                all_worktrees,
                delete_branch,
                force,
            )
        else:
            raise ValueError(f"Unknown action: {action}")

        return types.CallToolResult(
            content=[types.TextContent(type="text", text=json.dumps(data, indent=2))],
            structured_content=data if isinstance(data, dict) else {"result": data},
        )

    @mcp.tool(
        name="worker_models",
        title="List OpenCode Models",
        description="List the default worker model and available OpenCode models.",
    )
    async def worker_models(repo: str | None = None) -> types.CallToolResult:
        await manager.ensure_backend()
        models = await manager.client.list_models(directory=repo)
        ids = sorted(
            {
                f"{m.get('providerID', '')}/{m.get('id', '')}".strip("/")
                for m in models
                if isinstance(m, dict) and m.get("id")
            }
        )
        default_provider = config.default_model.split("/", 1)[0] if "/" in config.default_model else ""
        prioritized = (
            [m for m in ids if default_provider and m.startswith(f"{default_provider}/")]
            + [m for m in ids if not (default_provider and m.startswith(f"{default_provider}/"))]
        )
        payload = {
            "default": config.default_model,
            "models": prioritized,
            "total_models": len(ids),
        }
        shown = prioritized[:50]
        extra = f"\n... ({len(prioritized) - len(shown)} more)" if len(prioritized) > len(shown) else ""
        text = f"default: {config.default_model}\n" + "\n".join(shown) + extra
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=text)],
            structured_content=payload,
        )

    # --- App-only tools (hidden from orchestrator model) ---

    @mcp.tool(name="ui_snapshot", title="UI Snapshot", meta=APP_ONLY_META)
    async def ui_snapshot(repo: str | None = None, include_archived: bool = False) -> types.CallToolResult:
        snap = manager.get_board_snapshot(repo_root=repo, include_archived=include_archived)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text="ok")],
            structured_content=snap,
        )

    @mcp.tool(name="ui_worker_detail", title="UI Worker Detail", meta=APP_ONLY_META)
    async def ui_worker_detail(worker_id: str) -> types.CallToolResult:
        detail = await manager.inspect_worker(worker_id, include_diff=False, include_steps=True)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text="ok")],
            structured_content=detail,
        )

    @mcp.tool(name="ui_abort_worker", title="UI Abort Worker", meta=APP_ONLY_META)
    async def ui_abort_worker(worker_id: str) -> types.CallToolResult:
        res = await manager.abort_worker(worker_id)
        return types.CallToolResult(
            content=[types.TextContent(type="text", text="ok")],
            structured_content=res,
        )

    @mcp.tool(name="ui_dismiss_worker", title="UI Dismiss Worker", meta=APP_ONLY_META)
    async def ui_dismiss_worker(worker_id: str) -> types.CallToolResult:
        w = manager.db.get_worker(worker_id)
        if w is None:
            return types.CallToolResult(
                content=[types.TextContent(type="text", text="not found")],
                structured_content={"ok": False},
            )
        manager.db.archive_worker(worker_id, archived=not w["archived"])
        return types.CallToolResult(
            content=[types.TextContent(type="text", text="ok")],
            structured_content={"ok": True, "archived": not w["archived"]},
        )

    return mcp, manager


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="opencode-workers-mcp")
    parser.add_argument("--data-dir", help="Persistent state directory for SQLite DB, worktrees, and server state")
    args = parser.parse_args(argv)

    config = Config.from_env(data_dir=args.data_dir)
    mcp, _manager = create_server(config)
    sys.stderr.write(f"[opencode-workers] starting MCP server (data_dir={config.data_dir})\n")
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
