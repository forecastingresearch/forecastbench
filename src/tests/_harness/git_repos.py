"""Local git repositories that stand in for the datasets repository: no SSH, no network."""

import subprocess
from pathlib import Path


def bare_origin(root: Path) -> Path:
    """Return a bare repository under the folder whose `main` holds one commit."""
    origin, work = root / "origin.git", root / "seed"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(origin)], check=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
    (work / "README.md").write_text("seed\n")
    for command in (
        ["add", "README.md"],
        ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "seed"],
        ["push", "-q", str(origin), "main"],
    ):
        subprocess.run(["git", "-C", str(work), *command], check=True)
    return origin


def head_files(origin: Path) -> list[str]:
    """Return the path of every file in the repository's `main`."""
    listed = subprocess.run(
        ["git", "-C", str(origin), "ls-tree", "-r", "--name-only", "main"],
        check=True,
        capture_output=True,
        text=True,
    )
    return listed.stdout.split()
