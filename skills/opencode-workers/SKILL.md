---
name: opencode-workers
description: >-
  Orchestrate OpenCode v2 implementation, verification, and release workers via
  the `opencode-workers` MCP tools (`worker_run`, `worker_resume`, `worker_board`,
  `worker_inspect`, `worker_abort`, `worker_worktree`, `worker_models`). Use
  whenever delegating code changes, tests, refactors, parallel waves, or
  build/release work from the primary orchestrator model.
---

# Orchestrating OpenCode v2 Workers

`opencode-workers` talks directly to a persistent local `opencode serve` (v2) daemon over HTTP + SSE, stores live timelines in SQLite, renders a live side-pane board in the Antigravity Desktop App (`worker_board`), and returns compact, high-signal digests directly to the orchestrator.

## 1. Standard Wave Workflow

1. **Open the live side pane once** (returns immediately with a short status digest):
   - `worker_board(repo="/abs/path/to/repo")`
2. **Dispatch workers in parallel** using distinct `worktree` names:
   - `worker_run(repo="...", worktree="feat-a", name="feat-a", prompt="...")`
   - `worker_run(repo="...", worktree="feat-b", name="feat-b", prompt="...")`
   - `worker_run` and `worker_resume` run in the background (`background: "always"`) — stop calling tools after launching a wave and wait for reactive wakeup as each worker finishes.
3. **Save orchestrator tokens on large specs**:
   - Pass `brief_file="/abs/path/to/brief.md"` and/or `files=["/abs/path/to/spec.md"]` instead of pasting hundreds of lines into `prompt`.
4. **Review & iterate cheaply**:
   - Read the compact digest: status, duration, turns, token/cache readout, commits, uncommitted files, verification command exit codes, file-overlap warnings, and watchdog warnings.
   - Use `worker_inspect(worker_id="...")` when you need the full diff or tool step timeline.
   - Send review fixes back to the same warm session via `worker_resume(worker_id="...", prompt="...")`.
5. **Check conflicts, merge, and clean up**:
   - `worker_worktree(action="check_conflicts", repo="...")` — dry-run `git merge-tree` across `oc/*` branches before merging.
   - `worker_worktree(action="merge", repo="...", name="feat-a")` (or merge directly after review).
   - `worker_worktree(action="clean", repo="...", name="feat-a", delete_branch=True)` (or `all_worktrees=True`).

## 2. Writing High-Leverage Worker Briefs

Scope briefs to finish cleanly in ~20–35 turns. Include:

```markdown
## Goal
<1–3 sentences with exact acceptance criteria>

## Context & Design Decisions
- Exact files/symbols: `path/to/file.ext` (`SymbolName`)
- Concrete interfaces, data shapes, invariants already decided

## Scope & Boundaries
- Only modify files needed for this task
- Explicit non-goals

## Verification
- Exact test / lint / check command(s) to run before finishing

## Git & Handoff
- Commit verified changes cleanly with a conventional commit message.
- Do NOT push (unless explicitly authorized).
- Reply concisely with summary, commit SHA(s), verification output, and caveats.
```

## 3. Watchdog Alerts (Warn-Only)

The background watchdog never auto-aborts. When you see a warning on the board or in a digest:
- **`stall`**: No SSE events beyond `OC_WORKER_STALL_WARN_SEC` (default `90s`). Check if a long build is expected; otherwise `worker_inspect` or `worker_abort`.
- **`repeated_failure`**: Consecutive identical tool/command failures (`OC_WORKER_LOOP_WARN_COUNT`, default `4`). Consider aborting and resuming with a clearer hint.
- **`high_turns`**: Turn count hit `OC_WORKER_TURN_WARN` (default `40`). Usually a sign the brief was too broad.

## 4. Other Tools

- `worker_abort(worker_id="...")`: Cleanly interrupt a running OpenCode session.
- `worker_models(repo="...")`: Show the configured default model and available models across your OpenCode providers.
- Override model per task with `model="<provider>/<id>"` (or `<provider>/<id>#<variant>`, e.g. `opencode-go/deepseek-v4.1-flash`).
