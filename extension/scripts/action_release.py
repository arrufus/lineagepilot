"""The GitHub Action's release (task 12.1, D-19): the folder each release gives the action's own
repository, arrufus/lineagepilot-action, and the push that gives it.

Usage:
    python scripts/action_release.py assemble --dists DIR --version VERSION --out DIR
    python scripts/action_release.py check DIR --version VERSION
    python scripts/action_release.py push DIR --version VERSION --remote URL

assemble copies what the action runs from action/ (action.yml, lineagepilot_action.py,
requirements.txt and README.md) and the licence. It then writes core.txt, which pins
lineagepilot-core to this version's wheel and sdist by their SHA-256, from DIR, the release's
Python packages. The action's tests stay in this repository, which has their fixtures.

check says whether a folder is such a release: those files and no other, and a core.txt for the
version.

push clones URL, replaces its files with the folder's (keeping .git and .github), commits,
tags vVERSION and moves the major version's tag (v0, v1) to that commit, then pushes both tags
and main. A run again for the same version, its tag already there with the same files, moves the
major's tag only, and never back from a later version's. The release workflow gives it the action's repository over SSH, with a deploy
key (docs/release.md).
"""

from __future__ import annotations

import argparse
import hashlib
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ACTION = ROOT / "action"
SHIPPED = ("action.yml", "lineagepilot_action.py", "requirements.txt", "README.md")
LICENCE = "LICENSE"
CORE = "core.txt"
FILES = (*SHIPPED, LICENCE, CORE)
KEPT = (".git", ".github")
VERSION = re.compile(r"\d+\.\d+\.\d+")
BOT = ("github-actions[bot]", "41898282+github-actions[bot]@users.noreply.github.com")


class ReleaseError(Exception):
    pass


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def core_dists(dists: Path, version: str) -> tuple[Path, Path]:
    wheel = dists / f"lineagepilot_core-{version}-py3-none-any.whl"
    sdist = dists / f"lineagepilot_core-{version}.tar.gz"
    for path in (wheel, sdist):
        if not path.is_file():
            raise ReleaseError(f"{dists} has no {path.name}")
    return wheel, sdist


def core_requirement(version: str, wheel_sha256: str, sdist_sha256: str) -> str:
    """The requirement the action installs core by: this version, by its wheel's or its sdist's
    SHA-256. The action installs wheels only, so the sdist's is there for completeness."""
    return (
        f"lineagepilot-core=={version} \\\n"
        f"    --hash=sha256:{wheel_sha256} \\\n"
        f"    --hash=sha256:{sdist_sha256}\n"
    )


def core_txt(dists: Path, version: str) -> str:
    wheel, sdist = core_dists(dists, version)
    return core_requirement(version, sha256(wheel), sha256(sdist))


def major_tag(version: str) -> str:
    return f"v{version.split('.')[0]}"


def assemble(dists: Path, version: str, out: Path) -> None:
    if not VERSION.fullmatch(version):
        raise ReleaseError(f"{version!r} is not a version such as 1.2.3")
    if out.exists():
        raise ReleaseError(f"{out} exists already")
    text = core_txt(dists, version)
    out.mkdir(parents=True)
    for name in SHIPPED:
        shutil.copyfile(ACTION / name, out / name)
    shutil.copyfile(ROOT / LICENCE, out / LICENCE)
    (out / CORE).write_text(text, encoding="utf-8")
    if problems := check(out, version):
        raise ReleaseError("; ".join(problems))


def check(folder: Path, version: str) -> list[str]:
    """Why `folder` is not this version's release of the action, if it is not."""
    problems = []
    found = sorted(p.name for p in folder.iterdir() if p.name not in KEPT)
    if found != sorted(FILES):
        problems.append(f"it holds {', '.join(found)}, not {', '.join(sorted(FILES))}")
    core = folder / CORE
    if core.is_file():
        lines = core.read_text(encoding="utf-8").splitlines()
        if not lines or lines[0] != f"lineagepilot-core=={version} \\":
            problems.append(f"core.txt does not pin lineagepilot-core=={version}")
        if len([line for line in lines if re.fullmatch(r"    --hash=sha256:[0-9a-f]{64}( \\)?", line)]) != 2:
            problems.append("core.txt does not give the wheel's and the sdist's SHA-256")
    for name in SHIPPED:
        if (folder / name).is_file() and (ACTION / name).read_bytes() != (folder / name).read_bytes():
            problems.append(f"{name} is not action/{name}")
    return problems


def git(cwd: Path, *args: str) -> str:
    command = ["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false",
               "-c", "tag.gpgsign=false", *args]
    done = subprocess.run(command, cwd=cwd, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        raise ReleaseError(f"git {' '.join(args[:2])} failed: {done.stderr.strip()}")
    return done.stdout.strip()


def push(folder: Path, version: str, remote: str) -> str:
    """Commit the folder to `remote`'s main, tag it, and move the major's tag. The commit."""
    if problems := check(folder, version):
        raise ReleaseError("; ".join(problems))
    tag, major = f"v{version}", major_tag(version)
    identity = ("-c", f"user.name={BOT[0]}", "-c", f"user.email={BOT[1]}")
    with tempfile.TemporaryDirectory() as temp:
        clone = Path(temp) / "action"
        git(Path(temp), "clone", "--quiet", remote, str(clone))
        if git(clone, "ls-remote", "--tags", "origin", f"refs/tags/{tag}"):
            git(clone, "fetch", "--quiet", "origin", f"refs/tags/{tag}:refs/tags/{tag}")
            commit = git(clone, "rev-parse", f"{tag}^{{commit}}")
            git(clone, "checkout", "--quiet", "--detach", commit)
            problems = check(clone, version) + [
                f"its {name} differs" for name in FILES
                if (clone / name).is_file() and (clone / name).read_bytes() != (folder / name).read_bytes()
            ]
            if problems:
                raise ReleaseError(f"{tag} is there already, and is not this release: " + "; ".join(problems))
        else:
            if git(clone, "ls-remote", "--heads", "origin", "refs/heads/main"):
                git(clone, "checkout", "--quiet", "-B", "main", "origin/main")
            else:
                git(clone, "symbolic-ref", "HEAD", "refs/heads/main")
            for path in clone.iterdir():
                if path.name not in KEPT:
                    shutil.rmtree(path) if path.is_dir() else path.unlink()
            for path in folder.iterdir():
                if path.name not in KEPT:
                    shutil.copyfile(path, clone / path.name)
            git(clone, "add", "--all")
            git(clone, *identity, "commit", "--quiet", "--allow-empty", "-m", f"LineagePilot {version}")
            commit = git(clone, "rev-parse", "HEAD")
            git(clone, *identity, "tag", "--annotate", "-m", f"LineagePilot {version}", tag)
            git(clone, "push", "--quiet", "origin", "main", f"refs/tags/{tag}")
        later = pinned(clone, major)
        if later and parse(later) > parse(version):
            print(f"{major} stays at {later}, which is later than {version}")
            return commit
        git(clone, *identity, "tag", "--force", "--annotate", "-m", f"LineagePilot {version}", major, commit)
        git(clone, "push", "--quiet", "--force", "origin", f"refs/tags/{major}")
    return commit


def parse(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


def pinned(clone: Path, tag: str) -> str | None:
    """The version of lineagepilot-core the action's `tag` installs, if the tag is there."""
    if not git(clone, "ls-remote", "--tags", "origin", f"refs/tags/{tag}"):
        return None
    git(clone, "fetch", "--quiet", "--force", "origin", f"refs/tags/{tag}:refs/tags/{tag}")
    first = git(clone, "show", f"{tag}:{CORE}").splitlines()[0]
    match = re.fullmatch(r"lineagepilot-core==(\d+\.\d+\.\d+) \\", first)
    return match.group(1) if match else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("assemble")
    build.add_argument("--dists", type=Path, required=True)
    build.add_argument("--version", required=True)
    build.add_argument("--out", type=Path, required=True)
    checking = commands.add_parser("check")
    checking.add_argument("folder", type=Path)
    checking.add_argument("--version", required=True)
    pushing = commands.add_parser("push")
    pushing.add_argument("folder", type=Path)
    pushing.add_argument("--version", required=True)
    pushing.add_argument("--remote", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "assemble":
            assemble(args.dists, args.version, args.out)
            print(f"{args.out}: the action for {args.version}")
        elif args.command == "check":
            if problems := check(args.folder, args.version):
                print("\n".join(problems))
                return 1
            print(f"{args.folder} is the action for {args.version}")
        else:
            commit = push(args.folder, args.version, args.remote)
            print(f"v{args.version} and {major_tag(args.version)} are at {commit}")
    except ReleaseError as error:
        print(f"action_release.py: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
