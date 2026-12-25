# OpenCode Workers (Antigravity Plugin)

Use **OpenCode v2** as coding sub-agent workers natively inside **Antigravity**, with live Swarm-style side-pane visibility, isolated git worktrees, verification receipts, and warn-only watchdogs.

## Why?

This plugin turns Antigravity into the **Architect, Orchestrator, and Reviewer** while delegating implementation, test authoring, refactoring, and build/test loops to **OpenCode v2** workers backed by whatever AI subscription or provider you have configured in OpenCode.

That lets you **save your Antigravity quota for frontier reasoning models** (like **Gemini Neon**) for planning, design, and final code review, while offloading high-volume coding work to fast, cost-efficient worker models.

### Recommended Setup

- **Orchestrator (Antigravity):** **Gemini Neon** — architectural discovery, task decomposition, and diff review.
- **Workers (OpenCode):** **OpenCode Go ($10/mo)** with **DeepSeek** (`opencode-go/deepseek-v4.1-flash`, the out-of-the-box default) — fast, very cost-efficient coding workers that stretch both subscriptions a long way.

You can point workers at **any** provider/model configured in OpenCode (`anthropic/*`, `openai/*`, `openrouter/*`, local models, etc.) by setting `OC_WORKER_MODEL` or passing `model="..."` per task.

## Features

- **Direct OpenCode v2 HTTP + SSE integration** — auto-manages a persistent local `opencode serve` daemon (no per-worker cold starts, no buffered CLI output, clean interrupts, durable inbox resume).
- **Native Antigravity MCP App UI** — opens in the Desktop App side pane (`aux_pane`) and left sidebar (`global`) with live worker roster, expandable tool timeline, changed files (click to open in Antigravity's native File Viewer), token/cache stats, and an emergency Abort button.
- **Zero Node.js runtime required** — Python MCP server (`uv` + `mcp>=2.4` + `httpx`) with the official `@modelcontextprotocol/ext-apps@2.2.0` browser SDK vendored into a single self-contained HTML document.
- **Orchestrator-first design**:
  - Eager background tools: `worker_run`, `worker_resume` (`background: "always"`).
  - Compact structured digests: git commit truth, uncommitted paths, file-overlap warnings, and auto-extracted test/check/lint verification receipts.
  - Lazy management tools: `worker_inspect`, `worker_abort`, `worker_worktree` (`list`, `check_conflicts`, `merge`, `clean`), `worker_models`.
- **Warn-only watchdogs** — flags `stall`, `repeated_failure`, and `high_turns` without auto-aborting.

## Prerequisites

- **OpenCode v2** (`opencode` CLI on `PATH`, e.g. `v2.6.7+`, configured with at least one provider)
- **uv** (`https://docs.astral.sh/uv/`)
- **git** (2.38+ recommended for `git merge-tree --write-tree` conflict checks)
- **Antigravity Desktop App** (for the interactive `ui://` MCP App; non-UI clients receive plain-text digests)

## Install

### One-command install (recommended)

Install directly from GitHub without cloning the repo — `uv` automatically bootstraps the Python environment on first launch:

```bash
agy plugin install https://github.com/sdairs/agy-opencode-workers
```

*(Once published to the Antigravity Marketplace, you'll also be able to install with one click in **Plugins > Marketplace** or via `agy plugin install opencode-workers@antigravity-plugins-partners`.)*

### From a local checkout (for development)

```bash
git clone https://github.com/sdairs/agy-opencode-workers.git ~/agy-opencode-workers
ln -s ~/agy-opencode-workers ~/.gemini/config/plugins/opencode-workers
agy plugin validate --strict ~/.gemini/config/plugins/opencode-workers
```

Then ensure **OpenCode Workers** is enabled in Antigravity's **Plugins** panel.

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `OC_WORKER_MODEL` | `opencode-go/deepseek-v4.1-flash` | Default worker model (`provider/id[#variant]`) |
| `OPENCODE_SERVER_URL` | *(auto-managed)* | Connect to an existing OpenCode v2 server instead of spawning one |
| `OPENCODE_SERVER_PASSWORD` | *(auto-generated)* | Password for HTTP Basic Auth against `opencode serve` |
| `OPENCODE_SERVER_USERNAME` | `opencode` | Username for HTTP Basic Auth |
| `OC_WORKER_PORT` | `0` (ephemeral free port) | Fixed port when auto-starting `opencode serve` |
| `OC_WORKER_STALL_WARN_SEC` | `90` | Warn if a running worker emits no SSE events for this long |
| `OC_WORKER_LOOP_WARN_COUNT` | `4` | Warn after this many consecutive identical failed tool calls |
| `OC_WORKER_TURN_WARN` | `40` | Warn once a worker reaches this turn count |
| `OC_WORKER_TIMEOUT_SEC` | `900` | Default per-call timeout in seconds |
| `OPENCODE_WORKERS_UI_HTML` | *(unset)* | Optional path to override the MCP App HTML during UI development |

## Development & Tests

```bash
uv sync --extra dev
uv run pytest
agy plugin validate --strict .
```

## License

MIT
