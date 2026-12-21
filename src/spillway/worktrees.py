"""One local checkout per frozen specification; never reset an existing checkout."""

import subprocess
from pathlib import Path


def git(root: Path, *args: str) -> str:
    try:
        return subprocess.run(
            ["git", "-C", str(root), *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=60,
        ).stdout.strip()
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise ValueError("Cannot prepare or verify the pinned Git worktree") from exc


def checkout(run: dict, *, create: bool) -> Path:
    branch = f"exp-{run['experiment_id']}/{run['specification_id']}"
    root = Path(".spillway/worktrees") / branch
    if root.resolve() != Path.cwd() / root:
        raise ValueError("Unexpected worktree symlink")
    revision = run["source_revision"]
    if create and not root.exists():
        root.parent.mkdir(parents=True, exist_ok=True)
        git(Path.cwd(), "worktree", "add", "-b", branch, str(root), revision)
    if (
        not root.is_dir()
        or Path(git(root, "rev-parse", "--show-toplevel")).resolve() != root.resolve()
        or git(root, "branch", "--show-current") != branch
        or git(root, "rev-parse", "HEAD") != revision
        or git(root, "status", "--porcelain", "--ignored", "--untracked-files=all")
    ):
        raise ValueError("Approved worktree is missing or has changed")
    return root
