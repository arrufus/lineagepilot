"""Build what PyPI gets, lineagepilot-core and lineagepilot, and check it (design.md section 15,
D-15; task 12.1, LP-257.1.1).

Usage:
    python scripts/python_dists.py build --out DIR [--version X.Y.Z]
    python scripts/python_dists.py check DIR [--version X.Y.Z]

`build` makes each package's sdist and wheel with the hatchling of the hash-pinned
build-requirements.lock, in a throwaway venv and without build isolation, as bundle_libs.py builds
the VSIX's copy. Nothing unpinned takes part. Every timestamp is SOURCE_DATE_EPOCH, by default the
time of the last commit, so a build of a tagged commit gives the same bytes anywhere. Then it
checks what it built, as `check` does.

`check` fails unless DIR holds the four files of the version and nothing else:

- each is named for the version, and its metadata says the version, the MIT licence with its text,
  and metadata version 2.4;
- lineagepilot requires lineagepilot-core at exactly the version and holds no code;
- lineagepilot-core's wheel has the `lineagepilot` command, and neither sdist holds tests.

The version defaults to package.json's: release_check.py holds the packages to it.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import venv
import zipfile
from email.parser import HeaderParser
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO = ROOT.parent
# Built in this order and published in it: lineagepilot requires lineagepilot-core
PACKAGES = {"lineagepilot_core": REPO / "packages" / "core", "lineagepilot": REPO / "packages" / "lineagepilot"}
METADATA_VERSION = "2.4"
CORE_REQUIREMENT = "lineagepilot-core=={version}"
# What each sdist may hold, below its top folder
SDIST_TOP = {
    "lineagepilot_core": {".gitignore", "LICENSE", "PKG-INFO", "PYPI.md", "pyproject.toml", "src"},
    "lineagepilot": {".gitignore", "LICENSE", "PKG-INFO", "README.md", "pyproject.toml"},
}


def expected_files(version: str) -> list[str]:
    """The four files of `version`, in the order they are built and published."""
    return [name for dist in PACKAGES for name in (f"{dist}-{version}.tar.gz", f"{dist}-{version}-py3-none-any.whl")]


def package_version() -> str:
    return str(json.loads((ROOT / "package.json").read_text(encoding="utf-8"))["version"])


def commit_time() -> str:
    """The last commit's time, as the release job takes it for the VSIX."""
    done = subprocess.run(["git", "log", "-1", "--pretty=%ct"], cwd=REPO, check=True,
                          capture_output=True, text=True)
    return done.stdout.strip()


def build(out: Path, epoch: str | None = None) -> None:
    """Build both packages' sdists and wheels into `out`, which must not exist."""
    if out.exists():
        sys.exit(f"{out} exists: build into a new folder, so nothing old is published with the new")
    out.mkdir(parents=True)
    env = {**os.environ, "SOURCE_DATE_EPOCH": epoch or os.environ.get("SOURCE_DATE_EPOCH") or commit_time()}
    with tempfile.TemporaryDirectory(prefix="lp-dists-") as tmp:
        # Symlinks on POSIX, as bundle_libs.py makes it: a copied uv-managed Python aborts on macOS
        venv.EnvBuilder(with_pip=True, clear=True, symlinks=os.name != "nt").create(Path(tmp) / "venv")
        python = str(Path(tmp) / "venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python"))
        subprocess.run([python, "-m", "pip", "--disable-pip-version-check", "--no-input", "install",
                        "--require-hashes", "--no-deps", "-r", str(ROOT / "build-requirements.lock")],
                       check=True, env=env)
        for source in PACKAGES.values():
            print(f"+ hatchling build {source.relative_to(REPO)}", flush=True)
            subprocess.run([python, "-m", "hatchling", "build", "-t", "sdist", "-t", "wheel",
                            "-d", str(out.resolve())], cwd=source, check=True, env=env)


def _metadata(text: str):
    return HeaderParser().parsestr(text)


def check_wheel(path: Path, dist: str, version: str) -> list[str]:
    problems: list[str] = []
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        info = f"{dist}-{version}.dist-info"
        if f"{info}/METADATA" not in names:
            return [f"{path.name} has no {info}/METADATA"]
        meta = _metadata(wheel.read(f"{info}/METADATA").decode("utf-8"))
        if f"{info}/licenses/LICENSE" not in names:
            problems.append(f"{path.name} does not carry the licence's text")
        entry_points = wheel.read(f"{info}/entry_points.txt").decode() if f"{info}/entry_points.txt" in names else ""
        code = [n for n in names if not n.startswith(f"{info}/")]
    problems += check_metadata(path.name, meta, dist, version)
    if dist == "lineagepilot":
        if code:
            problems.append(f"{path.name} holds files of its own: {', '.join(code[:5])}")
    else:
        if "lineagepilot = lineagepilot_core.cli:main" not in entry_points:
            problems.append(f"{path.name} does not install the lineagepilot command")
        if any(n.startswith("tests/") or "/tests/" in n for n in code):
            problems.append(f"{path.name} holds tests")
    return problems


def check_sdist(path: Path, dist: str, version: str) -> list[str]:
    problems: list[str] = []
    top = f"{dist}-{version}"
    with tarfile.open(path) as sdist:
        members = sdist.getnames()
        outside = sorted({m.split("/")[1] if m.startswith(f"{top}/") else m for m in members if m != top}
                         - SDIST_TOP[dist])
        if outside:
            problems.append(f"{path.name} holds what it should not: {', '.join(outside[:5])}")
        try:
            handle = sdist.extractfile(f"{top}/PKG-INFO")
        except KeyError:
            handle = None
        if handle is None:
            return [*problems, f"{path.name} has no PKG-INFO"]
        meta = _metadata(handle.read().decode("utf-8"))
    return problems + check_metadata(path.name, meta, dist, version)


def check_metadata(name: str, meta, dist: str, version: str) -> list[str]:
    problems: list[str] = []
    project = dist.replace("_", "-")
    for field, wanted in (("Name", project), ("Version", version), ("Metadata-Version", METADATA_VERSION),
                          ("License-Expression", "MIT"), ("License-File", "LICENSE"),
                          ("Description-Content-Type", "text/markdown")):
        if meta.get(field) != wanted:
            problems.append(f"{name} says {field} {meta.get(field)!r}, not {wanted!r}")
    requires = meta.get_all("Requires-Dist") or []
    if dist == "lineagepilot" and requires != [CORE_REQUIREMENT.format(version=version)]:
        problems.append(f"{name} requires {requires}, not exactly lineagepilot-core=={version}")
    return problems


def check(directory: Path, version: str) -> list[str]:
    """What is wrong with the files in `directory` as the release of `version`."""
    expected = expected_files(version)
    present = sorted(p.name for p in directory.iterdir())
    problems = [f"{name} is missing" for name in expected if name not in present]
    problems += [f"{name} is not one of the release's files" for name in present if name not in expected]
    for dist in PACKAGES:
        sdist, wheel = directory / f"{dist}-{version}.tar.gz", directory / f"{dist}-{version}-py3-none-any.whl"
        if sdist.is_file():
            problems += check_sdist(sdist, dist, version)
        if wheel.is_file():
            problems += check_wheel(wheel, dist, version)
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    commands = parser.add_subparsers(dest="command", required=True)
    built = commands.add_parser("build", help="build both packages, then check them")
    built.add_argument("--out", type=Path, required=True)
    built.add_argument("--version", default=None)
    checked = commands.add_parser("check", help="check built files")
    checked.add_argument("directory", type=Path)
    checked.add_argument("--version", default=None)
    args = parser.parse_args(argv)
    version = args.version or package_version()
    directory = args.out if args.command == "build" else args.directory
    if args.command == "build":
        build(directory)
    problems = check(directory, version)
    if problems:
        print("the Python packages are not ready for PyPI:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 1
    print(f"the Python packages of {version} are ready for PyPI: {', '.join(expected_files(version))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
