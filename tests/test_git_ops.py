from __future__ import annotations

import subprocess
from pathlib import Path

from opencode_workers.git_ops import (
    check_merge_conflicts,
    clean_worktree,
    collect_git_summary,
    compute_file_overlaps,
    get_head,
    get_repo_root,
    list_worktrees,
    prepare_worktree,
)


def _git(cwd: Path, *args: str) -> str:
    r = subprocess.run(["git", *args], cwd=str(cwd), check=True, text=True, capture_output=True)
    return r.stdout.strip()


def _init_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-b", "main")
    _git(path, "config", "user.email", "test@example.com")
    _git(path, "config", "user.name", "Test")
    (path / "app.py").write_text("line1\nline2\nline3\n", encoding="utf-8")
    (path / "util.py").write_text("def ok(): return True\n", encoding="utf-8")
    _git(path, "add", ".")
    _git(path, "commit", "-m", "initial")
    return path.resolve()


def test_worktree_lifecycle_and_conflicts(tmp_path: Path) -> None:
    repo = _init_repo(tmp_path / "repo")
    wts_dir = tmp_path / "wts"
    assert get_repo_root(repo) == repo

    wt_a, br_a = prepare_worktree(repo, wts_dir, "feat-a")
    wt_b, br_b = prepare_worktree(repo, wts_dir, "feat-b")
    assert br_a == "oc/feat-a"
    assert br_b == "oc/feat-b"
    assert len(list_worktrees(repo)) == 3

    base_a = get_head(wt_a)
    (wt_a / "app.py").write_text("line1-a\nline2\nline3\n", encoding="utf-8")
    (wt_a / "new_a.py").write_text("x = 1\n", encoding="utf-8")
    _git(wt_a, "add", ".")
    _git(wt_a, "commit", "-m", "feat: a")

    summary_a = collect_git_summary(wt_a, base_a)
    assert len(summary_a["commits"]) == 1
    assert summary_a["commits"][0]["subject"] == "feat: a"
    paths_a = {f["path"] for f in summary_a["changed_files"]}
    assert paths_a == {"app.py", "new_a.py"}

    # Conflicting edit on same line in wt_b
    (wt_b / "app.py").write_text("line1-b\nline2\nline3\n", encoding="utf-8")
    _git(wt_b, "add", ".")
    _git(wt_b, "commit", "-m", "feat: b")

    check = check_merge_conflicts(repo, [br_a, br_b], base_ref="main")
    assert check["clean"] is False
    pair_checks = [c for c in check["checks"] if c["pair"] == [br_a, br_b]]
    assert pair_checks and not pair_checks[0]["ok"]
    assert "app.py" in pair_checks[0]["conflicts"]

    overlaps = compute_file_overlaps(
        [
            {"id": "w-a", "repo_root": str(repo), "archived": False, "changed_files": [{"path": "app.py"}]},
            {"id": "w-b", "repo_root": str(repo), "archived": False, "changed_files": [{"path": "app.py"}, {"path": "util.py"}]},
        ]
    )
    assert overlaps == {"w-a": ["app.py"], "w-b": ["app.py"]}

    cleaned = clean_worktree(repo, wts_dir, all_worktrees=True, delete_branch=True, force=True)
    assert len(cleaned["removed"]) == 2
    assert len(list_worktrees(repo)) == 1
