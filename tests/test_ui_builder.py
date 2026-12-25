from __future__ import annotations

import re

from opencode_workers.ui_builder import build_board_html


def test_build_board_html_inlines_sdk_cleanly() -> None:
    html = build_board_html()
    assert html.startswith("<!doctype html>")
    assert "/* __EXT_APPS_SDK__ */" not in html
    assert '<script type="module">' in html
    # No trailing ES module export clause should remain inside the inline script
    assert not re.search(r"export\s*\{[^}]+\}\s*;?\s*</script>", html)
    assert "const App = " in html
    assert "applyDocumentTheme = " in html
    assert "applyHostStyleVariables = " in html
    assert "com.google.antigravity/toggle-aux-pane" in html
    assert len(html) < 1_000_000
