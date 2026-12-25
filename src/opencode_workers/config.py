"""Configuration and helpers for opencode-workers."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_MODEL = "opencode-go/deepseek-v4.1-flash"
DEFAULT_STALL_WARN_SEC = 90
DEFAULT_LOOP_WARN_COUNT = 4
DEFAULT_TURN_WARN = 40
DEFAULT_TIMEOUT_SEC = 900


def parse_model_ref(model_str: str) -> dict[str, str]:
    """Parse 'provider/model' or 'provider/model#variant' into OpenCode Model.Ref."""
    raw = model_str.strip()
    if not raw:
        raw = DEFAULT_MODEL

    variant: str | None = None
    if "#" in raw:
        raw, variant = raw.split("#", 1)
        variant = variant.strip() or None

    if "/" in raw:
        provider_id, model_id = raw.split("/", 1)
    else:
        provider_id, model_id = "opencode-go", raw

    ref: dict[str, str] = {"providerID": provider_id.strip(), "id": model_id.strip()}
    if variant:
        ref["variant"] = variant
    return ref


def format_model_ref(model_ref: dict | str | None) -> str:
    """Format an OpenCode Model.Ref back into 'provider/id[#variant]'."""
    if not model_ref:
        return ""
    if isinstance(model_ref, str):
        return model_ref
    provider_id = model_ref.get("providerID") or ""
    model_id = model_ref.get("id") or ""
    variant = model_ref.get("variant")
    base = f"{provider_id}/{model_id}" if provider_id else model_id
    return f"{base}#{variant}" if variant else base


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


@dataclass(frozen=True)
class Config:
    data_dir: Path
    default_model: str
    server_url: str | None
    server_password: str | None
    server_username: str
    server_port: int
    stall_warn_sec: int
    loop_warn_count: int
    turn_warn: int
    default_timeout_sec: int
    ui_html_override: str | None

    @property
    def db_path(self) -> Path:
        return self.data_dir / "workers.db"

    @property
    def worktrees_dir(self) -> Path:
        return self.data_dir / "worktrees"

    @property
    def server_state_path(self) -> Path:
        return self.data_dir / "server.json"

    @property
    def server_log_path(self) -> Path:
        return self.data_dir / "opencode-serve.log"

    def ensure_dirs(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.worktrees_dir.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls, data_dir: str | Path | None = None) -> Config:
        if data_dir is not None:
            resolved_dir = Path(data_dir).expanduser().resolve()
        elif os.environ.get("OC_WORKERS_DATA_DIR"):
            resolved_dir = Path(os.environ["OC_WORKERS_DATA_DIR"]).expanduser().resolve()
        else:
            resolved_dir = (Path.home() / ".local" / "share" / "opencode-workers").resolve()

        url = os.environ.get("OPENCODE_SERVER_URL", "").strip() or None
        password = os.environ.get("OPENCODE_SERVER_PASSWORD", "").strip() or None
        username = os.environ.get("OPENCODE_SERVER_USERNAME", "opencode").strip() or "opencode"
        ui_override = os.environ.get("OPENCODE_WORKERS_UI_HTML", "").strip() or None

        return cls(
            data_dir=resolved_dir,
            default_model=os.environ.get("OC_WORKER_MODEL", DEFAULT_MODEL).strip() or DEFAULT_MODEL,
            server_url=url.rstrip("/") if url else None,
            server_password=password,
            server_username=username,
            server_port=_env_int("OC_WORKER_PORT", 0),
            stall_warn_sec=max(10, _env_int("OC_WORKER_STALL_WARN_SEC", DEFAULT_STALL_WARN_SEC)),
            loop_warn_count=max(2, _env_int("OC_WORKER_LOOP_WARN_COUNT", DEFAULT_LOOP_WARN_COUNT)),
            turn_warn=max(5, _env_int("OC_WORKER_TURN_WARN", DEFAULT_TURN_WARN)),
            default_timeout_sec=max(30, _env_int("OC_WORKER_TIMEOUT_SEC", DEFAULT_TIMEOUT_SEC)),
            ui_html_override=ui_override,
        )
