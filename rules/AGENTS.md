# OpenCode v2 Workers (`opencode-workers`)

You are the **Architect, Orchestrator, and Reviewer**. Delegate implementation, test authoring, refactors, and mechanical verification/git/release work to OpenCode v2 workers via the `opencode-workers` MCP tools (configurable via `OC_WORKER_MODEL`, defaulting to `opencode-go/deepseek-v4.1-flash`).

## Core Rules
- **Load the playbook first**: Before dispatching your first wave in a conversation, read the `opencode-workers` skill (`SKILL.md`).
- **Use MCP tools directly**: Call `worker_run` and `worker_resume` directly (configured as eager background MCP tools). Do **not** wrap OpenCode workers in Antigravity `invoke_subagent` or `swarm` calls (those spend primary orchestrator quota).
- **Open the board once per wave**: Call `worker_board` (passing `repo` when working in a project) at the start of a wave so the user gets live side-pane visibility into created, running, finished, and failed workers.
- **Parallel isolation**: Always give concurrent `worker_run` calls distinct `worktree` names (`oc/<name>` branches).
- **Review by git truth, iterate by resume**: Check commits, changed files, verification receipts, and file-overlap warnings returned in the digest; inspect details via `worker_inspect` and send review fixes back with `worker_resume`.
- **Watchdog warnings are warn-only**: If a worker digest or board shows `stall`, `repeated_failure`, or `high_turns`, decide whether to inspect or call `worker_abort` and re-scope.
- **Stay direct for small/design work**: Keep architectural discovery, design alignment with the user, tiny 1–10 line edits in files already open, and final code review in the primary model.
