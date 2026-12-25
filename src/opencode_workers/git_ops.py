"""Git helpers for worktree isolation, summaries, diffs, and conflict detection."""

from __future__ import annotations

import hashlib
import re
import subprocess
from pathlib import Path
from typing import Any


def sanitize_slug(name: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9._-]+", "-", name.strip()).strip("-")
    return slug or "worker"


def run_git(cwd: Path, *args: str, timeout: int = 30) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def get_repo_root(path: Path) -> Path | None:
    if not path.exists():
        return None
    r = run_git(path, "rev-parse", "--show-toplevel")
    if r.returncode == 0 and r.stdout.strip():
        return Path(r.stdout.strip()).resolve()
    return None


def get_head(cwd: Path) -> str | None:
    r = run_git(cwd, "rev-parse", "HEAD")
    return r.stdout.strip() if r.returncode == 0 else None


def get_branch(cwd: Path) -> str | None:
    r = run_git(cwd, "rev-parse", "--abbrev-ref", "HEAD")
    return r.stdout.strip() if r.returncode == 0 else None


def repo_hash(repo_root: Path) -> str:
    return hashlib.sha256(str(repo_root.resolve()).encode("utf-8")).hexdigest()[:10]


def prepare_worktree(
    repo_root: Path,
    worktrees_dir: Path,
    name: str,
    branch: str | None = None,
    base_ref: str = "HEAD",
) -> tuple[Path, str]:
    slug = sanitize_slug(name)
    branch_name = branch or f"oc/{slug}"
    wt_path = worktrees_dir / repo_hash(repo_root) / slug
    wt_path.parent.mkdir(parents=True, exist_ok=True)

    if wt_path.exists():
        cur_branch = get_branch(wt_path) or branch_name
        return wt_path.resolve(), cur_branch

    ref_check = run_git(repo_root, "show-ref", "--verify", "--quiet", f"refs/heads/{branch_name}")
    if ref_check.returncode == 0:
        r = run_git(repo_root, "worktree", "add", str(wt_path), branch_name)
    else:
        r = run_git(repo_root, "worktree", "add", "-b", branch_name, str(wt_path), base_ref)

    if r.returncode != 0:
        raise RuntimeError(f"failed to create git worktree '{wt_path}' on '{branch_name}': {r.stderr.strip()}")
    return wt_path.resolve(), branch_name


def list_worktrees(repo_root: Path) -> list[dict[str, str]]:
    r = run_git(repo_root, "worktree", "list", "--porcelain")
    if r.returncode != 0:
        return []
    items: list[dict[str, str]] = []
    cur: dict[str, str] = {}
    for line in r.stdout.splitlines():
        if not line.strip():
            if cur:
                items.append(cur)
                cur = {}
            continue
        parts = line.split(" ", 1)
        k = parts[0]
        v = parts[1] if len(parts) > 1 else ""
        if k == "worktree":
            cur["path"] = v
        elif k == "HEAD":
            cur["head"] = v[:10]
        elif k == "branch":
            cur["branch"] = v.removeprefix("refs/heads/")
        elif k == "detached":
            cur["branch"] = "HEAD (detached)"
    if cur:
        items.append(cur)
    return items


def clean_worktree(
    repo_root: Path,
    worktrees_dir: Path,
    name: str | None = None,
    all_worktrees: bool = False,
    delete_branch: bool = False,
    force: bool = False,
) -> dict[str, Any]:
    repo_wt_dir = worktrees_dir / repo_hash(repo_root)
    targets: list[Path] = []
    if all_worktrees:
        if repo_wt_dir.is_dir():
            targets = sorted(p for p in repo_wt_dir.iterdir() if p.is_dir())
    elif name:
        targets = [repo_wt_dir / sanitize_slug(name)]
    else:
        raise ValueError("specify a worktree name or all_worktrees=True")

    removed: list[dict[str, Any]] = []
    errors: list[str] = []

    for wt_path in targets:
        if not wt_path.exists():
            errors.append(f"worktree not found: {wt_path}")
            continue
        branch = get_branch(wt_path)
        rm_args = ["worktree", "remove"]
        if force:
            rm_args.append("--force")
        rm_args.append(str(wt_path))
        r = run_git(repo_root, *rm_args)
        if r.returncode != 0:
            errors.append(f"failed removing {wt_path.name}: {r.stderr.strip()}")
            continue

        entry: dict[str, Any] = {"name": wt_path.name, "path": str(wt_path), "branch": branch}
        if delete_branch and branch and branch != "HEAD":
            dr = run_git(repo_root, "branch", "-D" if force else "-d", branch)
            entry["branch_deleted"] = dr.returncode == 0
            if dr.returncode != 0:
                errors.append(f"could not delete branch {branch}: {dr.stderr.strip()}")
        removed.append(entry)

    run_git(repo_root, "worktree", "prune")
    return {"removed": removed, "errors": errors}


def _parse_numstat(output: str) -> dict[str, tuple[int, int]]:
    stats: dict[str, tuple[int, int]] = {}
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        add_s, del_s, path = parts[0], parts[1], parts[-1]
        adds = int(add_s) if add_s.isdigit() else 0
        dels = int(del_s) if del_s.isdigit() else 0
        stats[path] = (adds, dels)
    return stats


def _parse_name_status(output: str) -> dict[str, str]:
    statuses: dict[str, str] = {}
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        code = parts[0][:1]
        path = parts[-1]
        statuses[path] = {"A": "added", "D": "deleted", "M": "modified", "R": "renamed"}.get(code, "modified")
    return statuses


def collect_git_summary(workdir: Path, base_sha: str | None) -> dict[str, Any]:
    if not workdir.is_dir() or get_repo_root(workdir) is None:
        return {"commits": [], "uncommitted": [], "changed_files": [], "head": None, "branch": None}

    branch = get_branch(workdir)
    head = get_head(workdir)
    commits: list[dict[str, str]] = []
    if base_sha and head and base_sha != head:
        r = run_git(workdir, "log", "--format=%h\t%s", f"{base_sha}..{head}")
        if r.returncode == 0:
            for line in r.stdout.splitlines():
                if "\t" in line:
                    sha, subject = line.split("\t", 1)
                    commits.append({"sha": sha, "subject": subject})

    uncommitted: list[str] = []
    st = run_git(workdir, "status", "--porcelain")
    if st.returncode == 0:
        uncommitted = [line.rstrip() for line in st.stdout.splitlines() if line.strip()]

    # Combine committed changes (base_sha..HEAD) with working tree changes relative to base_sha (or HEAD).
    compare_ref = base_sha if (base_sha and head) else "HEAD"
    numstat_map: dict[str, tuple[int, int]] = {}
    status_map: dict[str, str] = {}

    if compare_ref:
        ns = run_git(workdir, "diff", "--numstat", compare_ref)
        if ns.returncode == 0:
            numstat_map.update(_parse_numstat(ns.stdout))
        nst = run_git(workdir, "diff", "--name-status", compare_ref)
        if nst.returncode == 0:
            status_map.update(_parse_name_status(nst.stdout))

    # Also include untracked files
    for line in uncommitted:
        if line.startswith("?? "):
            rel = line[3:].strip()
            if rel and rel not in status_map:
                status_map[rel] = "added"
                numstat_map.setdefault(rel, (0, 0))

    changed_files: list[dict[str, Any]] = []
    for rel_path in sorted(status_map.keys()):
        adds, dels = numstat_map.get(rel_path, (0, 0))
        changed_files.append(
            {
                "path": rel_path,
                "abs_path": str((workdir / rel_path).resolve()),
                "additions": adds,
                "deletions": dels,
                "status": status_map[rel_path],
            }
        )

    return {
        "commits": commits,
        "uncommitted": uncommitted,
        "changed_files": changed_files,
        "head": head,
        "branch": branch,
    }


def get_diff(workdir: Path, base_sha: str | None, max_chars: int = 24000) -> str:
    if not workdir.is_dir() or get_repo_root(workdir) is None:
        return ""
    compare_ref = base_sha or "HEAD"
    r = run_git(workdir, "diff", "--no-color", compare_ref)
    text = r.stdout if r.returncode == 0 else ""
    if len(text) > max_chars:
        return text[:max_chars] + f"\n... (truncated, {len(text) - max_chars} more chars)"
    return text


def _merge_tree_conflicts(repo_root: Path, ref_a: str, ref_b: str) -> list[str]:
    """Return conflicting file paths between ref_a and ref_b using git merge-tree --write-tree."""
    r = run_git(repo_root, "merge-tree", "--write-tree", "--name-only", ref_a, ref_b)
    if r.returncode == 0:
        return []
    lines = [ln.strip() for ln in r.stdout.splitlines() if ln.strip()]
    if not lines:
        return ["<unknown conflict>"]
    # Line 0 is the tree OID; subsequent lines up to blank or CONFLICT header are filenames.
    files: list[str] = []
    for ln in lines[1:]:
        if ln.startswith("Auto-merging "):
            continue
        if ln.startswith("CONFLICT "):
            m = re.search(r"in (.+)$", ln)
            if m:
                files.append(m.group(1).strip())
        else:
            files.append(ln)
    return sorted(set(files)) or ["<conflict>"]


def check_merge_conflicts(
    repo_root: Path,
    branches: list[str],
    base_ref: str = "HEAD",
) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    for br in branches:
        conflicts = _merge_tree_conflicts(repo_root, base_ref, br)
        results.append({"pair": [base_ref, br], "ok": len(conflicts) == 0, "conflicts": conflicts})

    for i in range(len(branches)):
        for j in range(i + 1, len(branches)):
            b1, b2 = branches[i], branches[j]
            conflicts = _merge_tree_conflicts(repo_root, b1, b2)
            results.append({"pair": [b1, b2], "ok": len(conflicts) == 0, "conflicts": conflicts})

    return {
        "base_ref": base_ref,
        "branches": branches,
        "clean": all(r["ok"] for r in results),
        "checks": results,
    }


def merge_branch(repo_root: Path, branch: str, no_ff: bool = True) -> dict[str, Any]:
    args = ["merge"]
    if no_ff:
        args.append("--no-ff")
    args.extend(["--no-edit", branch])
    r = run_git(repo_root, *args)
    return {
        "ok": r.returncode == 0,
        "branch": branch,
        "stdout": r.stdout.strip()[:2000],
        "stderr": r.stderr.strip()[:2000],
    }


def compute_file_overlaps(workers: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Compute files edited by 2+ non-archived workers in the same repo."""
    by_repo_file: dict[tuple[str, str], list[str]] = {}
    for w in workers:
        if w.get("archived"):
            continue
        repo = w.get("repo_root") or ""
        wid = w["id"]
        for f in w.get("changed_files") or []:
            path = f.get("path") if isinstance(f, dict) else str(f)
            if not path:
                continue
            by_repo_file.setdefault((repo, path), []).append(wid)

    overlaps: dict[str, set[str]] = {}
    for (_repo, path), wids in by_repo_file.items():
        uniq = set(wids)
        if len(uniq) > 1:
            for wid in uniq:
                overlaps.setdefault(wid, set()).add(path)
    return {wid: sorted(paths) for wid, paths in overlaps.items()}
