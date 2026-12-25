"""Builds the self-contained single-file MCP App HTML by inlining ext-apps SDK."""

from __future__ import annotations

import os
import re
from pathlib import Path

_EXPORT_TAIL_RE = re.compile(r"export\s*\{([^}]+)\}\s*;?\s*$")


def _find_repo_root() -> Path:
    return Path(__file__).resolve().parent.parent.parent


def _adapt_ext_apps_esm(js_source: str, wanted: tuple[str, ...]) -> str:
    """Convert trailing ES module `export{...}` into local const bindings for inline <script>."""
    m = _EXPORT_TAIL_RE.search(js_source)
    if not m:
        raise RuntimeError("vendored ext-apps.js missing trailing export{...} clause")

    mapping: dict[str, str] = {}
    for entry in m.group(1).split(","):
        part = entry.strip()
        if not part:
            continue
        if " as " in part:
            local, exported = part.split(" as ", 1)
            mapping[exported.strip()] = local.strip()
        else:
            mapping[part] = part

    missing = [name for name in wanted if name not in mapping]
    if missing:
        raise RuntimeError(f"ext-apps.js missing expected exports: {missing}")

    body = js_source[: m.start()]
    bindings = ", ".join(f"{name} = {mapping[name]}" for name in wanted)
    return f"{body}\nconst {bindings};\n"


def build_board_html(override_path: str | None = None) -> str:
    """Return the self-contained MCP App HTML document."""
    env_override = override_path or os.environ.get("OPENCODE_WORKERS_UI_HTML")
    if env_override and Path(env_override).is_file():
        return Path(env_override).read_text(encoding="utf-8")

    root = _find_repo_root()
    template_path = root / "ui" / "board.html"
    vendor_path = root / "ui" / "vendor" / "ext-apps.js"

    template = template_path.read_text(encoding="utf-8")
    vendor_js = vendor_path.read_text(encoding="utf-8")
    inlined_sdk = _adapt_ext_apps_esm(
        vendor_js,
        ("App", "applyDocumentTheme", "applyHostStyleVariables"),
    )
    if "/* __EXT_APPS_SDK__ */" not in template:
        raise RuntimeError("ui/board.html missing /* __EXT_APPS_SDK__ */ placeholder")
    return template.replace("/* __EXT_APPS_SDK__ */", inlined_sdk, 1)
