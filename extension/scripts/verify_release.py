"""Check that a GitHub release of LineagePilot is complete, and say who can download it (task 6.2).

Usage, from a clone of the repository, with the GitHub CLI signed in to an account that can read it:

    python extension/scripts/verify_release.py [v0.1.1] [--repo arrufus/lineagepilot]

With no tag, it checks the release of the version in extension/package.json: the one just cut.
It downloads the release into a temporary directory, so an earlier download gets in nobody's way,
and checks that:
- the release is published, not a draft or a pre-release, and is the repository's latest release;
- the release workflow made it, rather than someone uploading a file;
- it holds lineagepilot-<version>.vsix and SHA256SUMS, fully uploaded;
- the VSIX downloaded whole: its SHA-256 is the one in SHA256SUMS and the one GitHub recorded on
  upload, and its package.json is the version the tag names;
- the release workflow's run for the tag succeeded on the tagged commit, every job in it passed
  or was not due, and its release job logged the same SHA-256 as it named the file;
- each file has a build provenance attestation, once the repository is public;
- after 0.7.0, the release also holds the sdist and wheel of lineagepilot-core and of lineagepilot,
  each as SHA256SUMS gives it, and PyPI has both at the version, with the same files and SHA-256
  (D-15). The GitHub Action's repository, arrufus/lineagepilot-action, has the version's tag, whose
  core.txt pins that lineagepilot-core by the release's SHA-256, and for the latest release the
  major version's tag is at it too (D-19). Only the public repository publishes to PyPI and to the
  action's repository, so a private release is noted, not failed.

It ends by saying who can download the release. It exits 1 if a check failed, and 2 if it could not
ask GitHub or PyPI.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path

from action_release import core_requirement, major_tag
from python_dists import expected_files as python_files
from release_check import TAG

ROOT = Path(__file__).resolve().parents[1]
REPO = "arrufus/lineagepilot"
WORKFLOW = "lineagepilot-release.yml"
BOT = "github-actions[bot]"
SUMS = "SHA256SUMS"
# Jobs that must be in the release run: the tests of every part, the secret scan and the release
REQUIRED_JOBS = ("verify", "core", "lsp", "extension", "secret-scan", "github-release")
# Jobs that run only when LP_PUBLISH_REGISTRIES is 'true', so may be skipped
REGISTRY_JOBS = ("marketplace", "open-vsx", "pypi", "action-repository")
# Jobs that run only when the workflow is started by hand from main, so a release run, which a tag
# starts, always skips them (LP-dai)
MANUAL_JOBS = ("marketplace-sign-in",)
DOCS = "docs/release.md"
PYPI = "https://pypi.org/pypi"
PYPI_PROJECTS = ("lineagepilot-core", "lineagepilot")
ACTION_REPO = "arrufus/lineagepilot-action"
# Releases after this one hold the Python packages PyPI gets, and PyPI has them (D-15)
LAST_WITHOUT_PYTHON = (0, 7, 0)


def has_python_files(version: str) -> bool:
    return tuple(int(part) for part in version.split(".")) > LAST_WITHOUT_PYTHON


class GhError(Exception):
    """The GitHub CLI failed. `missing` is true when GitHub answered 404 or 410."""

    def __init__(self, args: tuple[str, ...], stderr: str):
        super().__init__(f"gh {' '.join(args)}: {stderr.strip()}")
        self.missing = "HTTP 404" in stderr or "HTTP 410" in stderr


class PyPIError(Exception):
    """PyPI could not be asked."""


class PyPI:
    """What the check reads from PyPI's JSON API, which needs no sign-in."""

    def release(self, project: str, version: str) -> dict[str, str] | None:
        """The files PyPI has for `project` at `version`, by name, with their SHA-256; None if it
        has no such version."""
        url = f"{PYPI}/{project}/{version}/json"
        try:
            with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 (a fixed https URL)
                data = json.load(response)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise PyPIError(f"{url}: HTTP {error.code}") from None
        except (OSError, ValueError) as error:
            raise PyPIError(f"{url}: {error}") from None
        return {file["filename"]: file["digests"]["sha256"] for file in data.get("urls", [])}


class GitHub:
    """What the check reads from GitHub, through the gh CLI and its sign-in."""

    def __init__(self, repo: str):
        self.repo = repo

    def gh(self, *args: str) -> str:
        try:
            done = subprocess.run(["gh", *args], capture_output=True, text=True, encoding="utf-8",
                                  errors="replace", check=False)
        except FileNotFoundError:
            raise GhError(args, "the GitHub CLI is not installed: https://cli.github.com") from None
        if done.returncode != 0:
            raise GhError(args, done.stderr)
        return done.stdout

    def api(self, path: str) -> dict:
        return json.loads(self.gh("api", path))

    def api_or_none(self, path: str) -> dict | None:
        try:
            return self.api(path)
        except GhError as error:
            if error.missing:
                return None
            raise

    def repository(self) -> dict:
        return self.api(f"repos/{self.repo}")

    def release(self, tag: str) -> dict | None:
        return self.api_or_none(f"repos/{self.repo}/releases/tags/{tag}")

    def latest(self) -> dict | None:
        return self.api_or_none(f"repos/{self.repo}/releases/latest")

    def commit(self, tag: str) -> str:
        return self.api(f"repos/{self.repo}/commits/{tag}")["sha"]

    def runs(self, tag: str) -> list[dict]:
        """The release workflow's runs for `tag`, newest first."""
        return self.api(f"repos/{self.repo}/actions/workflows/{WORKFLOW}/runs?branch={tag}&event=push")["workflow_runs"]

    def jobs(self, run_id: int) -> list[dict]:
        return self.api(f"repos/{self.repo}/actions/runs/{run_id}/jobs?per_page=100")["jobs"]

    def job_log(self, job_id: int) -> str | None:
        """The job's log, or None once GitHub has deleted it."""
        path = f"repos/{self.repo}/actions/jobs/{job_id}/logs"
        try:
            try:
                return self.gh("api", path)
            except GhError as error:
                # Newer gh refuses to output a response holding terminal escape sequences, which
                # a job log's colours are, unless allowed. The log is only searched here, never
                # printed. Older gh does not know the flag, so it is passed only after a refusal.
                if "--allow-escape-sequences" not in str(error):
                    raise
                return self.gh("api", "--allow-escape-sequences", path)
        except GhError as error:
            if error.missing:
                return None
            raise

    def download(self, tag: str, directory: Path) -> None:
        self.gh("release", "download", tag, "--repo", self.repo, "--dir", str(directory))

    def attestation(self, path: Path, tag: str) -> str | None:
        """None if `path` has a build provenance attestation from the release workflow, run for
        `tag`; otherwise what gh said."""
        try:
            self.gh("attestation", "verify", str(path), "--repo", self.repo,
                    "--signer-workflow", f"{self.repo}/.github/workflows/{WORKFLOW}",
                    "--source-ref", f"refs/tags/{tag}", "--deny-self-hosted-runners")
        except GhError as error:
            return str(error)
        return None


@dataclass
class Check:
    ok: bool | None  # None: noted, or could not be checked
    text: str


@dataclass
class Report:
    title: str
    checks: list[Check] = field(default_factory=list)
    audience: str = ""

    def add(self, ok: bool | None, text: str) -> None:
        self.checks.append(Check(ok, text))

    @property
    def failed(self) -> list[Check]:
        return [c for c in self.checks if c.ok is False]

    def render(self) -> str:
        marks = {True: "ok  ", False: "FAIL", None: "--  "}
        lines = [self.title, *(f"  {marks[c.ok]}  {c.text}" for c in self.checks)]
        if self.audience:
            lines += ["", self.audience]
        failed = len(self.failed)
        lines += ["", "The release is complete." if not failed else
                  f"The release is NOT complete: {failed} check{'s' if failed > 1 else ''} failed. See '{DOCS}'."]
        return "\n".join(lines)


def listed_hash(sums: str, name: str) -> str | None:
    """The SHA-256 that a sha256sum file gives `name`, or None if it gives none or several."""
    found = {m.group(1) for line in sums.splitlines()
             if (m := re.fullmatch(r"([0-9a-f]{64}) [ *](.+?)\s*", line)) and m.group(2) == name}
    return found.pop() if len(found) == 1 else None


def packaged_version(path: Path) -> str | None:
    """The version in the VSIX's package.json, or None if it is not a LineagePilot VSIX."""
    try:
        with zipfile.ZipFile(path) as vsix:
            package = json.loads(vsix.read("extension/package.json"))
    except (OSError, zipfile.BadZipFile, KeyError, ValueError):
        return None
    return package.get("version") if package.get("name") == "lineagepilot" else None


def logged_hashes(log: str, name: str) -> set[str]:
    """The SHA-256 values a job's log printed for `name`, as sha256sum prints them."""
    return set(re.findall(rf"\b([0-9a-f]{{64}})  {re.escape(name)}\s*$", log, re.MULTILINE))


def job_problems(jobs: list[dict]) -> list[str]:
    """Why the release run's jobs do not show a tested release, if they do not."""
    names = [job["name"] for job in jobs]
    problems = [f"no {required} job" for required in REQUIRED_JOBS
                if not any(n == required or n.startswith(required + " / ") for n in names)]
    for job in jobs:
        not_due = job["name"] in REGISTRY_JOBS + MANUAL_JOBS and job["conclusion"] == "skipped"
        if job["conclusion"] == "success" or not_due:
            continue
        problems.append(f"{job['name']}: {job['conclusion'] or job['status']}")
    return problems


def audience(repository: dict, url: str) -> str:
    if repository.get("private"):
        return (f"Who can download it: only people with access to the private repository {repository['full_name']}. "
                "Releases are public only from a public repository (docs/release.md, 'Publishing the source').")
    return f"Who can download it: anyone, from {url}"


def assess(
    github: GitHub, tag: str, workdir: Path, pypi: PyPI | None = None, action: GitHub | None = None
) -> Report:
    """Check the release of `tag`, downloading its files into `workdir`."""
    report = Report(f"LineagePilot {tag}, in {github.repo}")
    match = TAG.match(tag)
    if not match:
        report.add(False, f"{tag!r} is not a release tag: v<major>.<minor>.<patch>")
        return report
    vsix = f"lineagepilot-{match.group(1)}.vsix"
    repository = github.repository()
    release = github.release(tag)
    if release is None:
        report.add(False, f"there is no published release for {tag}: see 'If a release fails' in {DOCS}")
        report.audience = audience(repository, f"https://github.com/{github.repo}/releases")
        return report
    report.title += f": {release['html_url']}"
    report.audience = audience(repository, release["html_url"])
    check_release(report, github, tag, release)
    version = match.group(1)
    sha256 = check_files(report, github, tag, release, version, workdir)
    python = check_python_files(report, release, version, workdir) if sha256 else {}
    check_run(report, github, tag, vsix, sha256)
    if repository.get("private"):
        report.add(None, "no attestation to check: GitHub makes them only in public repositories on this plan")
    elif sha256:
        for name in (vsix, SUMS, *python):
            problem = github.attestation(workdir / name, tag)
            if problem is None:
                report.add(True, f"{name} has a build provenance attestation from the release workflow for {tag}")
            else:
                report.add(False, f"{name} has no valid attestation (a release made while the repository was "
                                  f"private has none): {problem}")
    if has_python_files(version):
        private = bool(repository.get("private"))
        check_pypi(report, pypi or PyPI(), version, python, private=private)
        latest = github.latest()
        is_latest = bool(latest) and latest.get("tag_name") == tag
        check_action(report, action or GitHub(ACTION_REPO), version, python, private, is_latest)
    return report


def check_release(report: Report, github: GitHub, tag: str, release: dict) -> None:
    """The release is published, is the latest, and the release workflow made it."""
    if release.get("draft"):
        report.add(False, "it is still a draft")
    elif release.get("prerelease"):
        report.add(False, "it is marked as a pre-release, which GitHub never makes the latest release. "
                          f"Fix: gh release edit {tag} --repo {github.repo} --prerelease=false --latest")
    else:
        report.add(True, f"published on {release.get('published_at')}, not as a draft or a pre-release")
    latest = github.latest()
    if latest is None:
        report.add(False, f"the repository has no latest release, so https://github.com/{github.repo}/releases/latest "
                          "is not found, and `gh release download` without a tag fails")
    elif latest["tag_name"] == tag:
        report.add(True, f"it is the latest release: https://github.com/{github.repo}/releases/latest")
    else:
        report.add(None, f"it is not the latest release: {latest['tag_name']} is")
    author = (release.get("author") or {}).get("login")
    if author == BOT:
        report.add(True, f"the release workflow made it: its author is {BOT}")
    else:
        report.add(False, f"its author is {author}, not the release workflow ({BOT}): do not hand it out")


def check_files(report: Report, github: GitHub, tag: str, release: dict, version: str, workdir: Path) -> str | None:
    """The release holds the VSIX and SHA256SUMS, and they download whole. The VSIX's SHA-256, if
    it could be downloaded."""
    vsix = f"lineagepilot-{version}.vsix"
    wanted = {vsix, SUMS, *(python_files(version) if has_python_files(version) else ())}
    assets = {asset["name"]: asset for asset in release.get("assets", [])}
    problems = []
    if missing := sorted(wanted - set(assets)):
        problems.append(f"missing {', '.join(missing)}")
    if extra := sorted(set(assets) - wanted):
        problems.append(f"unexpected {', '.join(extra)}")
    if partial := sorted(n for n in wanted & set(assets) if assets[n].get("state") != "uploaded"):
        problems.append(f"not fully uploaded: {', '.join(partial)}")
    held = f"{vsix}, {SUMS} and the Python packages" if len(wanted) > 2 else f"{vsix} and {SUMS}"
    if problems:
        report.add(False, "its files are wrong: " + "; ".join(problems))
    else:
        report.add(True, f"it holds {held}, fully uploaded")
    if {vsix, SUMS} - set(assets):
        return None

    github.download(tag, workdir)
    sha256 = hashlib.sha256((workdir / vsix).read_bytes()).hexdigest()
    listed = listed_hash((workdir / SUMS).read_text(encoding="utf-8", errors="replace"), vsix)
    recorded = (assets[vsix].get("digest") or "").removeprefix("sha256:")
    problems = []
    if listed != sha256:
        problems.append(f"{SUMS} gives {listed or 'no single SHA-256'}")
    if recorded and recorded != sha256:
        problems.append(f"GitHub recorded {recorded} on upload")
    if problems:
        report.add(False, f"{vsix} has SHA-256 {sha256}, but " + "; ".join(problems))
    else:
        report.add(True, f"{vsix} downloaded whole: SHA-256 {sha256}, as in {SUMS}"
                         + (" and as GitHub recorded on upload" if recorded else ""))
    packaged = packaged_version(workdir / vsix)
    if packaged == version:
        report.add(True, f"the VSIX is LineagePilot {version}")
    else:
        report.add(False, f"the VSIX is not LineagePilot {version}: its package.json says {packaged or 'nothing readable'}")
    return sha256


def check_python_files(report: Report, release: dict, version: str, workdir: Path) -> dict[str, str]:
    """Each Python package the release holds downloaded whole, as SHA256SUMS gives it. Their SHA-256
    by name, for those that did."""
    if not has_python_files(version):
        return {}
    sums = (workdir / SUMS).read_text(encoding="utf-8", errors="replace")
    recorded = {asset["name"]: (asset.get("digest") or "").removeprefix("sha256:") for asset in release.get("assets", [])}
    good: dict[str, str] = {}
    problems = []
    for name in python_files(version):
        if not (workdir / name).is_file():
            continue  # check_files said it is missing
        sha256 = hashlib.sha256((workdir / name).read_bytes()).hexdigest()
        listed = listed_hash(sums, name)
        if listed != sha256:
            problems.append(f"{name} has SHA-256 {sha256}, but {SUMS} gives {listed or 'no single SHA-256'}")
        elif recorded.get(name) and recorded[name] != sha256:
            problems.append(f"{name} has SHA-256 {sha256}, but GitHub recorded {recorded[name]} on upload")
        else:
            good[name] = sha256
    for problem in problems:
        report.add(False, problem)
    if good and not problems:
        report.add(True, f"the {len(good)} Python packages downloaded whole, as {SUMS} gives them")
    return good


def check_pypi(report: Report, pypi: PyPI, version: str, released: dict[str, str], private: bool) -> None:
    """PyPI has lineagepilot-core and lineagepilot at `version`, with the release's files alone."""
    if private:
        report.add(None, "not checked on PyPI: only the public repository's release run publishes to it")
        return
    for project in PYPI_PROJECTS:
        dist = project.replace("-", "_")
        names = [n for n in python_files(version) if n.startswith(f"{dist}-")]
        files = pypi.release(project, version)
        if files is None:
            report.add(False, f"PyPI has no {project} {version}: re-run the release run's pypi job, "
                              f"which publishes the files already released ({DOCS}, 'If a release fails')")
            continue
        problems = [f"it lacks {name}" for name in names if name not in files]
        problems += [f"its {name} has SHA-256 {files[name]}, not the release's {released[name]}"
                     for name in names if name in files and name in released and files[name] != released[name]]
        problems += [f"it has {name}, which the release does not" for name in sorted(set(files) - set(names))]
        if problems:
            report.add(False, f"PyPI's {project} {version} is not the release's: " + "; ".join(problems))
        else:
            report.add(True, f"PyPI has {project} {version}, with the release's files: https://pypi.org/project/{project}/{version}/")


def check_action(
    report: Report, action: GitHub, version: str, released: dict[str, str], private: bool, is_latest: bool
) -> None:
    """The action's repository has v<version>, whose core.txt pins lineagepilot-core <version> by the
    SHA-256 of the release's wheel and sdist, and, for the latest release, its major's tag there too."""
    if private:
        report.add(None, f"not checked in {ACTION_REPO}: only the public repository's release run pushes to it")
        return
    tag, major = f"v{version}", major_tag(version)
    commit = action.api_or_none(f"repos/{action.repo}/commits/{tag}")
    if commit is None:
        report.add(False, f"{action.repo} has no {tag}: re-run the release run's action-repository job, which "
                          f"pushes the files already released ({DOCS}, 'If a release fails')")
        return
    wheel, sdist = (f"lineagepilot_core-{version}{end}" for end in ("-py3-none-any.whl", ".tar.gz"))
    core = action.api_or_none(f"repos/{action.repo}/contents/core.txt?ref={tag}")
    text = base64.b64decode(core["content"]).decode("utf-8", errors="replace") if core else None
    if wheel not in released or sdist not in released:
        report.add(None, f"{action.repo}'s core.txt is not checked: the release's lineagepilot-core is not whole")
    elif text != core_requirement(version, released[wheel], released[sdist]):
        report.add(False, f"{action.repo} {tag}'s core.txt does not pin lineagepilot-core {version} by the "
                          "release's SHA-256")
    else:
        report.add(True, f"{action.repo} has {tag}, which installs the release's lineagepilot-core: "
                         f"https://github.com/{action.repo}/tree/{tag}")
    if not is_latest:
        return
    moved = action.api_or_none(f"repos/{action.repo}/commits/{major}")
    if moved is None or moved["sha"] != commit["sha"]:
        report.add(False, f"{action.repo}'s {major} is not at {tag}, so @{major} does not use this release")
    else:
        report.add(True, f"{action.repo}'s {major} is at {tag}")


def check_run(report: Report, github: GitHub, tag: str, vsix: str, sha256: str | None) -> None:
    """The release workflow's run for the tagged commit passed, and logged the VSIX's SHA-256."""
    commit = github.commit(tag)
    runs = [run for run in github.runs(tag) if run.get("head_sha") == commit]
    if not runs:
        report.add(False, f"there is no release run for {tag} at {commit[:7]}")
        return
    run = runs[0]
    if run["status"] != "completed":
        report.add(False, f"the release run is still {run['status'].replace('_', ' ')}: "
                          f"gh run watch {run['id']} --repo {github.repo} --exit-status")
    elif run["conclusion"] != "success":
        report.add(False, f"the release run ended in {run['conclusion']}: {run['html_url']}")
    else:
        report.add(True, f"the release run for {tag} at {commit[:7]} succeeded: {run['html_url']}")
    jobs = github.jobs(run["id"])
    if problems := job_problems(jobs):
        report.add(False, "the release run's jobs did not all pass: " + "; ".join(problems))
    else:
        report.add(True, f"all {len(jobs)} of its jobs passed or were not due: the core, server and extension "
                         "tests on every platform, the secret scan and the release")
    if skipped := [job["name"] for job in jobs if job["name"] in REGISTRY_JOBS and job["conclusion"] == "skipped"]:
        listed = skipped[0] if len(skipped) == 1 else f"{', '.join(skipped[:-1])} and {skipped[-1]}"
        report.add(None, f"not published to the registries: {listed} run only when "
                         "the repository variable LP_PUBLISH_REGISTRIES is true")
    release_job = next((job for job in jobs if job["name"] == "github-release"), None)
    if release_job is None or sha256 is None:
        return
    log = github.job_log(release_job["id"])
    if log is None:
        report.add(None, "the release job's log has been deleted, so the SHA-256 it logged cannot be compared")
    elif (logged := logged_hashes(log, vsix)) == {sha256}:
        report.add(True, "the release job logged the same SHA-256 when it named the file")
    else:
        report.add(False, f"the release job logged {', '.join(sorted(logged)) or 'no SHA-256'} for {vsix}, not {sha256}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("tag", nargs="?",
                        help="the release's tag, for example v0.1.1 (default: v<the version in extension/package.json>)")
    parser.add_argument("--repo", default=REPO, help=f"OWNER/REPO (default {REPO})")
    args = parser.parse_args(argv)
    tag = args.tag or "v" + json.loads((ROOT / "package.json").read_text(encoding="utf-8"))["version"]
    with tempfile.TemporaryDirectory(prefix="lineagepilot-release-") as directory:
        try:
            report = assess(GitHub(args.repo), tag, Path(directory))
        except GhError as error:
            print(f"verify_release: could not ask GitHub: {error}", file=sys.stderr)
            return 2
        except PyPIError as error:
            print(f"verify_release: could not ask PyPI: {error}", file=sys.stderr)
            return 2
    print(report.render())
    return 1 if report.failed else 0


if __name__ == "__main__":
    sys.exit(main())
