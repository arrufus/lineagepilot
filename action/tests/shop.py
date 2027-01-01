"""The acceptance scenario as a pull request, checked out as actions/checkout leaves it.

impact-shop is on main in a bare repository that stands in for GitHub's. A branch renames
orders.order_total, changes a macro and adds a model: the changes of the golden review,
packages/core/tests/fixtures/review/rename-order-total.md. main then moves on by a commit, and
refs/pull/1/merge merges the branch into it, as GitHub's merge ref does. The checkout fetches that
ref alone, one commit deep, and holds the manifest dbt compile wrote for it.

CI runs it as a program, to make the repository the action reviews:

    python shop.py FOLDER

It prints the checkout's path.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "packages" / "core" / "tests"))

from support import IMPACT_SHOP, apply_rename, copy_impact_shop  # noqa: E402

GOLDEN = HERE.parents[1] / "packages" / "core" / "tests" / "fixtures" / "review"
GOLDEN = GOLDEN / "rename-order-total.md"
MERGE_REF = "refs/pull/1/merge"
IDENTITY = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.com",
}


def git(cwd: Path, *args: str) -> str:
    command = ["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args]
    env = {**os.environ, **IDENTITY}
    done = subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)}: {done.stderr}")
    return done.stdout.strip()


def commit(cwd: Path, message: str) -> str:
    git(cwd, "add", "-A")
    git(cwd, "commit", "--quiet", "--allow-empty", "-m", message)
    return git(cwd, "rev-parse", "HEAD")


def origin(folder: Path, branch_commits: int = 0, base_commits: int = 1) -> tuple[Path, str]:
    """The bare repository, with main, the branch and refs/pull/1/merge; and the commit the
    branch started from."""
    work = copy_impact_shop(folder / "work", dagster=True, bi=True, databricks=True, github=True)
    git(work, "init", "--quiet", "-b", "main")
    start = commit(work, "base")
    git(work, "switch", "--quiet", "-c", "rename")
    apply_rename(work, recompile=False)
    (work / "macros" / "cents_to_dollars.sql").write_text("{# changed #}\n")
    (work / "models" / "marts" / "brand_new.sql").write_text("select 1 as a\n")
    commit(work, "rename orders.order_total")
    for n in range(branch_commits):
        commit(work, f"more on the branch {n}")
    git(work, "switch", "--quiet", "main")
    for n in range(base_commits):
        (work / "notes").mkdir(exist_ok=True)
        (work / "notes" / f"{n}.txt").write_text(f"{n}\n")
        commit(work, f"main moves on {n}")
    git(work, "switch", "--quiet", "--detach", "main")
    git(work, "merge", "--quiet", "--no-ff", "-m", "Merge rename into main", "rename")
    git(work, "update-ref", MERGE_REF, "HEAD")
    bare = folder / "origin.git"
    git(folder, "init", "--quiet", "--bare", str(bare))
    git(work, "push", "--quiet", str(bare), "main", "rename", f"{MERGE_REF}:{MERGE_REF}")
    return bare, start


def checkout(
    bare: Path, folder: Path, ref: str = MERGE_REF, depth: int | None = 1, catalog: bool = True
) -> Path:
    """What actions/checkout makes of `ref`: that commit, `depth` deep, detached, with nothing
    else fetched. Then the manifest dbt compile wrote and, with `catalog`, the catalog.json of
    the last dbt docs generate, as the golden review's working copy has them."""
    git(folder.parent, "init", "--quiet", str(folder))
    git(folder, "remote", "add", "origin", bare.resolve().as_uri())
    local = f"refs/remotes/{ref.removeprefix('refs/heads/').removeprefix('refs/')}"
    deep = [f"--depth={depth}"] if depth else []
    git(folder, "fetch", "--quiet", "--no-tags", *deep, "origin", f"+{ref}:{local}")
    git(folder, "checkout", "--quiet", "--detach", local)
    if catalog:
        (folder / "target").mkdir()
        shutil.copy(IMPACT_SHOP / "target" / "catalog.json", folder / "target")
    apply_rename(folder)
    return folder


def golden_prefix(base_commit: str, base: str = "origin/main") -> str:
    """The golden review, with this base, up to its list of files: the review of the scenario,
    whose changes the list adds a README and two files outside the project to."""
    text = GOLDEN.read_text(encoding="utf-8")
    text = text.replace("`origin/main` (`0123456789ab`)", f"`{base}` (`{base_commit[:12]}`)")
    return text[: text.index("<details>")]


def main() -> None:
    folder = Path(sys.argv[1]).resolve()
    folder.mkdir(parents=True)
    bare, _ = origin(folder)
    print(checkout(bare, folder / "checkout"))


if __name__ == "__main__":
    main()
