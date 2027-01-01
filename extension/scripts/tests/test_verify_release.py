"""verify_release.py, the one-command check that a GitHub release is complete (task 6.2, LP-fzx).
GitHub is replaced by a fake that answers as the real API does. Run with the other script tests:

    uv run --project ../packages/lsp --locked pytest --no-cov -p no:cacheprovider scripts/tests
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import release_check  # noqa: E402
import verify_release as vr  # noqa: E402

TAG, REPO, COMMIT, RUN = "v0.1.1", "arrufus/lineagepilot", "95546ecdca17d902feaa851e172e4759cc91f34e", 42700988466
VSIX = "lineagepilot-0.1.1.vsix"


def vsix_bytes(package: dict | None = None) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as vsix:
        vsix.writestr("extension/package.json", json.dumps(package or {"name": "lineagepilot", "version": "0.1.1"}))
    return buffer.getvalue()


def log_line(sha256: str, name: str = VSIX) -> str:
    return f"2026-11-09T21:27:31.5236609Z {sha256}  {name}\r\n"


class FakeGitHub(vr.GitHub):
    """A complete release of v0.1.1 from a private repository, as GitHub reports it. Tests break
    one part at a time."""

    def __init__(self, vsix: bytes | None = None):
        super().__init__(REPO)
        self.files = {VSIX: vsix if vsix is not None else vsix_bytes()}
        sha256 = hashlib.sha256(self.files[VSIX]).hexdigest()
        self.files["SHA256SUMS"] = f"{sha256}  {VSIX}\n".encode()
        self.sha256 = sha256
        self.repo_info = {"full_name": REPO, "private": True}
        self.release_info: dict | None = {
            "tag_name": TAG, "draft": False, "prerelease": False, "published_at": "2026-11-09T21:27:35Z",
            "html_url": f"https://github.com/{REPO}/releases/tag/{TAG}",
            "author": {"login": "github-actions[bot]"},
            "assets": [{"name": VSIX, "state": "uploaded", "digest": f"sha256:{sha256}"},
                       {"name": "SHA256SUMS", "state": "uploaded", "digest": "sha256:" + "0" * 64}],
        }
        self.latest_info: dict | None = {"tag_name": TAG}
        self.run_list = [{"id": RUN, "head_sha": COMMIT, "status": "completed", "conclusion": "success",
                          "html_url": f"https://github.com/{REPO}/actions/runs/{RUN}"}]
        names = ["verify", "core / test (ubuntu-latest, 3.10)", "lsp / test (macos-latest, 3.13)",
                 "extension / build", "extension / test (windows-latest, 3.10)", "secret-scan / gitleaks",
                 "github-release"]
        self.job_list = [{"id": i, "name": n, "status": "completed", "conclusion": "success"} for i, n in enumerate(names)]
        # A tag's run skips the Marketplace sign-in check, which runs only by hand from main, and here
        # the registries, which are off
        self.job_list += [{"id": 89, "name": "marketplace-sign-in", "status": "completed", "conclusion": "skipped"},
                          {"id": 90, "name": "marketplace", "status": "completed", "conclusion": "skipped"},
                          {"id": 91, "name": "open-vsx", "status": "completed", "conclusion": "skipped"}]
        self.log: str | None = "##[group]Run mkdir -p release\r\n" + log_line(sha256)
        self.attested: list[str] = []
        self.attest_problem: str | None = None
        self.downloads = 0

    def repository(self):
        return self.repo_info

    def release(self, tag):
        return self.release_info

    def latest(self):
        return self.latest_info

    def commit(self, tag):
        return COMMIT

    def runs(self, tag):
        return self.run_list

    def jobs(self, run_id):
        assert run_id == RUN
        return self.job_list

    def job_log(self, job_id):
        assert job_id == next(j["id"] for j in self.job_list if j["name"] == "github-release")
        return self.log

    def download(self, tag, directory):
        self.downloads += 1
        for name, data in self.files.items():
            (directory / name).write_bytes(data)

    def attestation(self, path, tag):
        self.attested.append(path.name)
        return self.attest_problem


def run(github: FakeGitHub, tmp_path: Path) -> vr.Report:
    return vr.assess(github, TAG, tmp_path)


def failures(report: vr.Report) -> list[str]:
    return [c.text for c in report.failed]


def notes(report: vr.Report) -> list[str]:
    return [c.text for c in report.checks if c.ok is None]


# A complete release


def test_a_complete_release_from_the_private_repository_passes(tmp_path):
    github = FakeGitHub()
    report = run(github, tmp_path)
    assert failures(report) == []
    passed = " | ".join(c.text for c in report.checks if c.ok)
    for expected in ("not as a draft or a pre-release", "it is the latest release", "its author is github-actions[bot]",
                     f"it holds {VSIX} and SHA256SUMS", "as in SHA256SUMS and as GitHub recorded on upload",
                     "the VSIX is LineagePilot 0.1.1", f"at {COMMIT[:7]} succeeded", "all 10 of its jobs passed",
                     "logged the same SHA-256"):
        assert expected in passed, expected
    assert notes(report) == [
        "not published to the registries: marketplace and open-vsx run only when the repository "
        "variable LP_PUBLISH_REGISTRIES is true",
        "no attestation to check: GitHub makes them only in public repositories on this plan",
    ]
    assert github.attested == []
    text = report.render()
    assert text.startswith(f"LineagePilot {TAG}, in {REPO}: https://github.com/{REPO}/releases/tag/{TAG}\n  ok    ")
    assert "only people with access to the private repository arrufus/lineagepilot" in text
    assert text.endswith("The release is complete.")


def test_a_public_release_is_checked_against_its_attestations(tmp_path):
    github = FakeGitHub()
    github.repo_info["private"] = False
    report = run(github, tmp_path)
    assert failures(report) == [] and github.attested == [VSIX, "SHA256SUMS"]
    assert f"Who can download it: anyone, from https://github.com/{REPO}/releases/tag/{TAG}" in report.render()
    github = FakeGitHub()
    github.repo_info["private"] = False
    github.attest_problem = "gh attestation verify: HTTP 404"
    assert failures(run(github, tmp_path)) == [
        f"{name} has no valid attestation (a release made while the repository was private has none): "
        "gh attestation verify: HTTP 404" for name in (VSIX, "SHA256SUMS")]


def test_the_registries_published_it_when_they_were_turned_on(tmp_path):
    github = FakeGitHub()
    for job in github.job_list[-2:]:
        job["conclusion"] = "success"
    report = run(github, tmp_path)
    assert failures(report) == [] and not any("Marketplace" in n for n in notes(report))


# What LP-fzx found: a pre-release is never the latest release


def test_a_pre_release_fails_with_its_fix_and_so_does_having_no_latest_release(tmp_path):
    github = FakeGitHub()
    github.release_info["prerelease"] = True
    github.latest_info = None
    assert failures(run(github, tmp_path)) == [
        ("it is marked as a pre-release, which GitHub never makes the latest release. "
         f"Fix: gh release edit {TAG} --repo {REPO} --prerelease=false --latest"),
        (f"the repository has no latest release, so https://github.com/{REPO}/releases/latest is not found, "
         "and `gh release download` without a tag fails"),
    ]


def test_an_older_release_is_noted_as_not_the_latest_without_failing(tmp_path):
    github = FakeGitHub()
    github.latest_info = {"tag_name": "v0.2.0"}
    report = run(github, tmp_path)
    assert failures(report) == [] and "it is not the latest release: v0.2.0 is" in notes(report)


def test_a_draft_fails(tmp_path):
    github = FakeGitHub()
    github.release_info["draft"] = True
    assert failures(run(github, tmp_path)) == ["it is still a draft"]


def test_a_release_someone_made_by_hand_fails(tmp_path):
    github = FakeGitHub()
    github.release_info["author"] = {"login": "rademola"}
    assert failures(run(github, tmp_path)) == [
        "its author is rademola, not the release workflow (github-actions[bot]): do not hand it out"]


def test_no_release_for_the_tag_fails_and_still_says_who_could_see_one(tmp_path):
    github = FakeGitHub()
    github.release_info = None
    report = run(github, tmp_path)
    assert failures(report) == [f"there is no published release for {TAG}: see 'If a release fails' in docs/release.md"]
    assert "private repository" in report.render() and github.downloads == 0


def test_a_tag_that_is_not_a_version_fails_before_asking_github(tmp_path, monkeypatch):
    monkeypatch.setattr(vr.subprocess, "run", lambda *a, **k: pytest.fail("asked GitHub"))
    report = vr.assess(vr.GitHub(REPO), "v0.1.1-beta.1", tmp_path)
    assert failures(report) == ["'v0.1.1-beta.1' is not a release tag: v<major>.<minor>.<patch>"]
    assert report.render().endswith("The release is NOT complete: 1 check failed. See 'docs/release.md'.")


# Its files


def test_missing_extra_and_half_uploaded_files_fail(tmp_path):
    github = FakeGitHub()
    github.release_info["assets"] = [{"name": "SHA256SUMS", "state": "starter"},
                                     {"name": "notes.txt", "state": "uploaded"}]
    report = run(github, tmp_path)
    assert failures(report) == [
        f"its files are wrong: missing {VSIX}; unexpected notes.txt; not fully uploaded: SHA256SUMS"]
    assert github.downloads == 0
    # Without the VSIX there is no SHA-256 to compare with the release job's log
    assert not any("logged" in c.text for c in report.checks)


def test_a_vsix_that_does_not_match_either_hash_fails(tmp_path):
    github = FakeGitHub()
    github.files["SHA256SUMS"] = f"{'a' * 64}  {VSIX}\n".encode()
    github.release_info["assets"][0]["digest"] = "sha256:" + "b" * 64
    assert failures(run(github, tmp_path)) == [
        f"{VSIX} has SHA-256 {github.sha256}, but SHA256SUMS gives {'a' * 64}; GitHub recorded {'b' * 64} on upload"]


def test_a_release_from_before_github_recorded_digests_is_checked_against_sha256sums_alone(tmp_path):
    github = FakeGitHub()
    github.release_info["assets"][0]["digest"] = None
    report = run(github, tmp_path)
    assert failures(report) == []
    assert any(c.text.endswith("as in SHA256SUMS") for c in report.checks)


@pytest.mark.parametrize("vsix, says", [
    (vsix_bytes({"name": "lineagepilot", "version": "0.1.0"}), "0.1.0"),
    (vsix_bytes({"name": "other", "version": "0.1.1"}), "nothing readable"),
    (b"not a zip", "nothing readable"),
])
def test_a_vsix_that_is_not_this_version_fails(tmp_path, vsix, says):
    github = FakeGitHub(vsix)
    assert failures(run(github, tmp_path)) == [f"the VSIX is not LineagePilot 0.1.1: its package.json says {says}"]


# The run that made it


def test_no_run_for_the_tagged_commit_fails(tmp_path):
    github = FakeGitHub()
    github.run_list[0]["head_sha"] = "0" * 40  # the run of a tag that was moved since
    report = run(github, tmp_path)
    assert failures(report) == [f"there is no release run for {TAG} at {COMMIT[:7]}"]


@pytest.mark.parametrize("status, conclusion, expected", [
    ("in_progress", None, f"the release run is still in progress: gh run watch {RUN} --repo {REPO} --exit-status"),
    ("completed", "failure", f"the release run ended in failure: https://github.com/{REPO}/actions/runs/{RUN}"),
])
def test_a_run_that_has_not_succeeded_fails(tmp_path, status, conclusion, expected):
    github = FakeGitHub()
    github.run_list[0].update(status=status, conclusion=conclusion)
    assert failures(run(github, tmp_path)) == [expected]


def test_the_newest_run_for_the_tagged_commit_is_the_one_checked(tmp_path):
    github = FakeGitHub()
    github.run_list.append({**github.run_list[0], "id": 1, "conclusion": "failure"})
    assert failures(run(github, tmp_path)) == []


def test_failed_and_missing_jobs_fail(tmp_path):
    github = FakeGitHub()
    github.job_list = [j for j in github.job_list if not j["name"].startswith("secret-scan")]
    github.job_list[1]["conclusion"] = "failure"
    github.job_list[-1]["conclusion"] = "failure"  # open-vsx was turned on, and failed
    assert failures(run(github, tmp_path)) == [
        ("the release run's jobs did not all pass: no secret-scan job; "
         "core / test (ubuntu-latest, 3.10): failure; open-vsx: failure")]


def test_a_test_job_that_was_skipped_is_not_a_pass():
    jobs = [{"name": n, "status": "completed", "conclusion": "success"} for n in vr.REQUIRED_JOBS]
    assert vr.job_problems(jobs) == []
    # The registries' jobs, when they are off, and the sign-in check, which runs only by hand, are not due
    not_due = [{"name": n, "status": "completed", "conclusion": "skipped"}
               for n in ("marketplace", "open-vsx", "marketplace-sign-in")]
    assert vr.job_problems(jobs + not_due) == []
    jobs[2]["conclusion"] = "skipped"
    jobs.append({"name": "extension / test (macos-latest, 3.13)", "status": "queued", "conclusion": None})
    assert vr.job_problems(jobs) == ["lsp: skipped", "extension / test (macos-latest, 3.13): queued"]
    # A required name is a job, or a prefix before " / ": a longer name is another job
    assert "no core job" in vr.job_problems([{"name": "corex", "status": "completed", "conclusion": "success"}])


def test_the_jobs_a_release_run_may_skip_are_the_ones_the_workflow_runs_only_sometimes():
    # LP-dai: marketplace-sign-in came with Trusted Publishing and runs only by hand from main, so
    # every release run skips it. It was not listed, and the check failed 0.3.0's complete release.
    # A job given a condition must be listed here, or run whenever a tag is pushed
    workflow_path = ROOT.parent / ".github" / "workflows" / "lineagepilot-release.yml"
    jobs = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))["jobs"]
    conditions = {name: job.get("if") for name, job in jobs.items()}
    assert {n for n, c in conditions.items() if c and "LP_PUBLISH_REGISTRIES" in c} == set(vr.REGISTRY_JOBS)
    assert {n for n, c in conditions.items() if c and "workflow_dispatch" in c} == set(vr.MANUAL_JOBS)
    others = {n: c for n, c in conditions.items() if n not in vr.REGISTRY_JOBS + vr.MANUAL_JOBS}
    assert set(others.values()) <= {None, "github.event_name == 'push'"}, others


def test_a_logged_hash_that_differs_fails_and_a_deleted_log_is_noted(tmp_path):
    github = FakeGitHub()
    github.log = log_line("c" * 64)
    assert failures(run(github, tmp_path)) == [f"the release job logged {'c' * 64} for {VSIX}, not {github.sha256}"]
    github.log = "nothing here\n"
    assert failures(run(github, tmp_path)) == [f"the release job logged no SHA-256 for {VSIX}, not {github.sha256}"]
    github.log = None
    report = run(github, tmp_path)
    assert failures(report) == []
    assert "the release job's log has been deleted, so the SHA-256 it logged cannot be compared" in notes(report)


# The helpers


def test_sha256sums_lines_in_text_and_binary_mode():
    sha = "d" * 64
    assert vr.listed_hash(f"{sha}  {VSIX}\n", VSIX) == sha
    assert vr.listed_hash(f"{sha} *{VSIX}\r\n", VSIX) == sha
    assert vr.listed_hash(f"{sha}  other.vsix\n", VSIX) is None
    assert vr.listed_hash(f"{sha}  {VSIX}\n{'e' * 64}  {VSIX}\n", VSIX) is None  # two answers are none
    assert vr.listed_hash(f"{sha}  {VSIX}\n{sha}  {VSIX}\n", VSIX) == sha
    assert vr.listed_hash("xyz  " + VSIX, VSIX) is None


def test_logged_hashes_ignore_the_script_and_other_names():
    sha = "f" * 64
    log = ('Run cd release && sha256sum "lineagepilot-$VERSION.vsix" > SHA256SUMS\r\n'
           + log_line(sha) + log_line("1" * 64, "lineagepilot-0.1.10.vsix"))
    assert vr.logged_hashes(log, VSIX) == {sha}


# The gh wrapper


def test_gh_errors_say_what_failed_and_404_means_missing(monkeypatch):
    calls = []

    def fake_run(args, **kwargs):
        calls.append(args)
        if args[-1].endswith("/releases/latest"):
            return subprocess.CompletedProcess(args, 1, "", "gh: Not Found (HTTP 404)\n")
        if args[-1].endswith("/logs"):
            return subprocess.CompletedProcess(args, 1, "", "gh: Gone (HTTP 410)\n")
        if args[-1] == f"repos/{REPO}":
            return subprocess.CompletedProcess(args, 0, '{"private": true}', "")
        return subprocess.CompletedProcess(args, 1, "", "HTTP 401: Bad credentials\n")

    monkeypatch.setattr(vr.subprocess, "run", fake_run)
    github = vr.GitHub(REPO)
    assert github.repository() == {"private": True}
    assert github.latest() is None
    assert github.job_log(7) is None
    with pytest.raises(vr.GhError, match="Bad credentials") as error:
        github.release(TAG)
    assert not error.value.missing
    assert github.attestation(Path("x.vsix"), TAG) == f"gh attestation verify x.vsix --repo {REPO} " \
        f"--signer-workflow {REPO}/.github/workflows/lineagepilot-release.yml --source-ref refs/tags/{TAG} " \
        "--deny-self-hosted-runners: HTTP 401: Bad credentials"
    assert calls[0] == ["gh", "api", f"repos/{REPO}"]


def test_gh_wrapper_commands(monkeypatch, tmp_path):
    answers = {
        f"repos/{REPO}/commits/{TAG}": {"sha": COMMIT},
        f"repos/{REPO}/actions/workflows/lineagepilot-release.yml/runs?branch={TAG}&event=push": {"workflow_runs": [1]},
        f"repos/{REPO}/actions/runs/{RUN}/jobs?per_page=100": {"jobs": [2]},
        f"repos/{REPO}/releases/tags/{TAG}": {"tag_name": TAG},
    }
    calls = []

    def fake_run(args, **kwargs):
        calls.append(args)
        if args[1] == "api":
            body = answers.get(args[2])
            return subprocess.CompletedProcess(args, 0, "log text" if body is None else json.dumps(body), "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(vr.subprocess, "run", fake_run)
    github = vr.GitHub(REPO)
    assert github.commit(TAG) == COMMIT
    assert github.runs(TAG) == [1] and github.jobs(RUN) == [2] and github.release(TAG) == {"tag_name": TAG}
    assert github.job_log(5) == "log text"
    github.download(TAG, tmp_path)
    assert calls[-1] == ["gh", "release", "download", TAG, "--repo", REPO, "--dir", str(tmp_path)]
    assert github.attestation(tmp_path / VSIX, TAG) is None


def test_job_log_allows_escape_sequences_only_when_gh_refuses_them(monkeypatch):
    # gh 2.103 refuses a log with the runner's colours in it unless --allow-escape-sequences is
    # given; older gh does not know the flag, so the first call never passes it
    path = f"repos/{REPO}/actions/jobs/5/logs"
    refusal = (f"gh api {path}: the response contains terminal escape sequences; "
               "pass --allow-escape-sequences to output it anyway\n")
    calls = []

    def fake_run(args, **kwargs):
        calls.append(args)
        if "--allow-escape-sequences" in args:
            return subprocess.CompletedProcess(args, 0, "\x1b[36mlog text\x1b[0m", "")
        return subprocess.CompletedProcess(args, 1, "", refusal)

    monkeypatch.setattr(vr.subprocess, "run", fake_run)
    assert vr.GitHub(REPO).job_log(5) == "\x1b[36mlog text\x1b[0m"
    assert calls == [["gh", "api", path], ["gh", "api", "--allow-escape-sequences", path]]


def test_no_gh_installed_is_an_error_not_a_crash(monkeypatch):
    def missing(args, **kwargs):
        raise FileNotFoundError("gh")

    monkeypatch.setattr(vr.subprocess, "run", missing)
    with pytest.raises(vr.GhError, match="GitHub CLI is not installed"):
        vr.GitHub(REPO).repository()


# The command


def test_main_prints_the_report_and_exits_by_its_result(monkeypatch, capsys):
    made = []

    def fake(repo):
        made.append(repo)
        return github

    monkeypatch.setattr(vr, "GitHub", fake)
    github = FakeGitHub()
    assert vr.main([TAG]) == 0 and made == [REPO]
    assert capsys.readouterr().out.rstrip().endswith("The release is complete.")
    github = FakeGitHub()
    github.release_info["prerelease"] = True
    assert vr.main([TAG, "--repo", "someone/fork"]) == 1 and made[-1] == "someone/fork"
    assert "The release is NOT complete: 1 check failed." in capsys.readouterr().out


def test_main_with_no_tag_checks_the_version_in_package_json(monkeypatch, capsys):
    checked = []

    def fake_assess(github, tag, workdir):
        checked.append(tag)
        return vr.Report(f"LineagePilot {tag}")

    monkeypatch.setattr(vr, "assess", fake_assess)
    version = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))["version"]
    assert vr.main([]) == 0 and checked == [f"v{version}"]
    assert vr.main(["v0.0.9"]) == 0 and checked[-1] == "v0.0.9"


def test_main_exits_2_when_it_cannot_ask_github(monkeypatch, capsys):
    class Broken(FakeGitHub):
        def repository(self):
            raise vr.GhError(("api", f"repos/{REPO}"), "To get started with GitHub CLI, please run:  gh auth login")

    monkeypatch.setattr(vr, "GitHub", lambda repo: Broken())
    assert vr.main([TAG]) == 2
    assert "could not ask GitHub: gh api repos/arrufus/lineagepilot: To get started" in capsys.readouterr().err


# The release workflow no longer marks a release as a pre-release (LP-fzx)


def test_no_release_is_a_pre_release():
    _, facts = release_check.check("v0.1.0", {"version": "0.1.0"}, "## 0.1.0\n\nFirst.\n")
    assert "prerelease" not in facts
    workflow = (ROOT.parent / ".github" / "workflows" / "lineagepilot-release.yml").read_text(encoding="utf-8")
    assert "prerelease" not in workflow


def test_the_marketplace_job_uses_trusted_publishing():
    # Azure DevOps' global personal access tokens are being retired, so the Marketplace job signs
    # in with its GitHub OIDC token. vsce 4.0.0 had --oidc, but its token exchange did not yet
    # match the Marketplace's: 4.1.0 is the first release that does
    workflow_path = ROOT.parent / ".github" / "workflows" / "lineagepilot-release.yml"
    workflow = workflow_path.read_text(encoding="utf-8")
    job = workflow.split("\n  marketplace:\n", 1)[1].split("\n  open-vsx:\n", 1)[0]
    assert "environment: registries" in job and "id-token: write" in job
    assert 'npx vsce publish --oidc --packagePath "release/lineagepilot-$VERSION.vsix"' in job
    assert "VSCE_PAT" not in workflow
    lock = json.loads((ROOT / "package-lock.json").read_text(encoding="utf-8"))
    vsce = lock["packages"]["node_modules/@vscode/vsce"]["version"]
    assert tuple(int(part) for part in vsce.split(".")) >= (4, 1, 0)


# After 0.7.0 a release holds the Python packages PyPI gets, and PyPI has them (D-15, LP-257.1.1)

TAG_1 = "v1.0.0"
VSIX_1 = "lineagepilot-1.0.0.vsix"
PYTHON_1 = vr.python_files("1.0.0")


class FakeGitHub1(FakeGitHub):
    """A complete release of v1.0.0, from the public repository, with its Python packages."""

    def __init__(self):
        super().__init__(vsix_bytes({"name": "lineagepilot", "version": "1.0.0"}))
        vsix = self.files.pop(VSIX)
        self.files = {VSIX_1: vsix, **{name: f"the bytes of {name}".encode() for name in PYTHON_1}}
        self.hashes = {name: hashlib.sha256(data).hexdigest() for name, data in self.files.items()}
        self.files["SHA256SUMS"] = "".join(f"{sha}  {name}\n" for name, sha in self.hashes.items()).encode()
        self.repo_info["private"] = False
        self.release_info.update(tag_name=TAG_1, html_url=f"https://github.com/{REPO}/releases/tag/{TAG_1}")
        self.release_info["assets"] = [
            {"name": name, "state": "uploaded", "digest": f"sha256:{sha}"} for name, sha in self.hashes.items()
        ] + [{"name": "SHA256SUMS", "state": "uploaded", "digest": "sha256:" + "0" * 64}]
        self.latest_info = {"tag_name": TAG_1}
        for job in self.job_list:
            if job["name"] in vr.REGISTRY_JOBS:
                job["conclusion"] = "success"
        self.job_list.append({"id": 92, "name": "pypi", "status": "completed", "conclusion": "success"})
        self.job_list.append({"id": 93, "name": "action-repository", "status": "completed", "conclusion": "success"})
        self.log = "##[group]Run mkdir -p release\r\n" + log_line(self.hashes[VSIX_1], VSIX_1)


class FakePyPI(vr.PyPI):
    def __init__(self, github: FakeGitHub1):
        self.projects: dict[str, dict[str, str] | None] = {
            project: {name: github.hashes[name] for name in PYTHON_1 if name.startswith(project.replace("-", "_") + "-")}
            for project in vr.PYPI_PROJECTS
        }
        self.asked: list[tuple[str, str]] = []

    def release(self, project, version):
        self.asked.append((project, version))
        return self.projects[project]


class FakeAction(vr.GitHub):
    """The action's repository, arrufus/lineagepilot-action, after the release of v1.0.0 (D-19)."""

    def __init__(self, github: FakeGitHub1):
        super().__init__(vr.ACTION_REPO)
        core = vr.core_requirement("1.0.0", github.hashes[PYTHON_1[1]], github.hashes[PYTHON_1[0]])
        self.answers: dict[str, dict] = {
            f"repos/{vr.ACTION_REPO}/commits/v1.0.0": {"sha": "c" * 40},
            f"repos/{vr.ACTION_REPO}/commits/v1": {"sha": "c" * 40},
            f"repos/{vr.ACTION_REPO}/contents/core.txt?ref=v1.0.0": {
                "content": base64.b64encode(core.encode()).decode()},
        }
        self.asked: list[str] = []

    def api_or_none(self, path):
        self.asked.append(path)
        return self.answers.get(path)


def run_1(github: FakeGitHub1, pypi: FakePyPI, tmp_path: Path, action: FakeAction | None = None) -> vr.Report:
    return vr.assess(github, TAG_1, tmp_path, pypi, action or FakeAction(github))


def test_a_release_after_0_7_0_holds_the_python_packages_and_pypi_has_them(tmp_path):
    github = FakeGitHub1()
    pypi = FakePyPI(github)
    report = run_1(github, pypi, tmp_path)
    assert failures(report) == []
    passed = " | ".join(c.text for c in report.checks if c.ok)
    for expected in (f"it holds {VSIX_1}, SHA256SUMS and the Python packages, fully uploaded",
                     "the 4 Python packages downloaded whole, as SHA256SUMS gives them",
                     "PyPI has lineagepilot-core 1.0.0, with the release's files: "
                     "https://pypi.org/project/lineagepilot-core/1.0.0/",
                     "PyPI has lineagepilot 1.0.0, with the release's files",
                     "arrufus/lineagepilot-action has v1.0.0, which installs the release's lineagepilot-core: "
                     "https://github.com/arrufus/lineagepilot-action/tree/v1.0.0",
                     "arrufus/lineagepilot-action's v1 is at v1.0.0"):
        assert expected in passed, expected
    assert github.attested == [VSIX_1, "SHA256SUMS", *PYTHON_1]
    assert pypi.asked == [("lineagepilot-core", "1.0.0"), ("lineagepilot", "1.0.0")]


def test_pypi_without_the_version_or_with_other_files_fails(tmp_path):
    github = FakeGitHub1()
    pypi = FakePyPI(github)
    pypi.projects["lineagepilot-core"] = None
    wheel = "lineagepilot-1.0.0-py3-none-any.whl"
    pypi.projects["lineagepilot"] = {wheel: "f" * 64, "lineagepilot-1.0.0-py2-none-any.whl": "e" * 64}
    assert failures(run_1(github, pypi, tmp_path)) == [
        "PyPI has no lineagepilot-core 1.0.0: re-run the release run's pypi job, which publishes the files "
        "already released (docs/release.md, 'If a release fails')",
        "PyPI's lineagepilot 1.0.0 is not the release's: it lacks lineagepilot-1.0.0.tar.gz; its "
        f"{wheel} has SHA-256 {'f' * 64}, not the release's {github.hashes[wheel]}; it has "
        "lineagepilot-1.0.0-py2-none-any.whl, which the release does not",
    ]


def test_a_python_package_missing_or_not_as_sha256sums_gives_it_fails(tmp_path):
    github = FakeGitHub1()
    core_wheel, core_sdist = PYTHON_1[1], PYTHON_1[0]
    github.release_info["assets"] = [a for a in github.release_info["assets"] if a["name"] != core_sdist]
    del github.files[core_sdist]
    github.files[core_wheel] = b"other bytes"
    report = run_1(github, FakePyPI(github), tmp_path)
    other = hashlib.sha256(b"other bytes").hexdigest()
    assert failures(report)[:2] == [
        f"its files are wrong: missing {core_sdist}",
        f"{core_wheel} has SHA-256 {other}, but SHA256SUMS gives {github.hashes[core_wheel]}",
    ]


def test_a_private_release_after_0_7_0_is_not_checked_on_pypi(tmp_path):
    github = FakeGitHub1()
    github.repo_info["private"] = True
    pypi = FakePyPI(github)
    report = run_1(github, pypi, tmp_path)
    assert failures(report) == [] and pypi.asked == []
    assert "not checked on PyPI: only the public repository's release run publishes to it" in notes(report)


def test_the_action_s_repository_without_the_tag_fails(tmp_path):
    github = FakeGitHub1()
    action = FakeAction(github)
    action.answers.clear()
    assert failures(run_1(github, FakePyPI(github), tmp_path, action)) == [
        "arrufus/lineagepilot-action has no v1.0.0: re-run the release run's action-repository job, which "
        "pushes the files already released (docs/release.md, 'If a release fails')"]


def test_the_action_s_core_txt_must_pin_the_release_s_files(tmp_path):
    github = FakeGitHub1()
    action = FakeAction(github)
    other = vr.core_requirement("1.0.0", "a" * 64, "b" * 64)
    action.answers[f"repos/{vr.ACTION_REPO}/contents/core.txt?ref=v1.0.0"] = {
        "content": base64.b64encode(other.encode()).decode()}
    assert failures(run_1(github, FakePyPI(github), tmp_path, action)) == [
        "arrufus/lineagepilot-action v1.0.0's core.txt does not pin lineagepilot-core 1.0.0 by the release's SHA-256"]


def test_the_major_s_tag_must_be_at_the_latest_release_only(tmp_path):
    github = FakeGitHub1()
    action = FakeAction(github)
    action.answers[f"repos/{vr.ACTION_REPO}/commits/v1"] = {"sha": "d" * 40}
    assert failures(run_1(github, FakePyPI(github), tmp_path, action)) == [
        "arrufus/lineagepilot-action's v1 is not at v1.0.0, so @v1 does not use this release"]
    # After a later release, v1 has moved on
    github.latest_info = {"tag_name": "v1.1.0"}
    action = FakeAction(github)
    action.answers[f"repos/{vr.ACTION_REPO}/commits/v1"] = {"sha": "d" * 40}
    (tmp_path / "later").mkdir()
    report = run_1(github, FakePyPI(github), tmp_path / "later", action)
    assert not [f for f in failures(report) if "lineagepilot-action" in f]
    assert f"repos/{vr.ACTION_REPO}/commits/v1" not in action.asked


def test_a_private_release_is_not_checked_in_the_action_s_repository(tmp_path):
    github = FakeGitHub1()
    github.repo_info["private"] = True
    action = FakeAction(github)
    report = run_1(github, FakePyPI(github), tmp_path, action)
    assert action.asked == []
    assert ("not checked in arrufus/lineagepilot-action: only the public repository's release run pushes to it"
            in notes(report))


def test_releases_up_to_0_7_0_hold_no_python_packages():
    assert not vr.has_python_files("0.7.0") and not vr.has_python_files("0.1.1")
    assert vr.has_python_files("0.7.1") and vr.has_python_files("1.0.0")


def test_pypi_answers_are_read_and_a_missing_version_is_none(monkeypatch):
    answers = {
        "https://pypi.org/pypi/lineagepilot/1.0.0/json": json.dumps(
            {"urls": [{"filename": "lineagepilot-1.0.0.tar.gz", "digests": {"sha256": "a" * 64}}]}),
    }

    def urlopen(url, timeout):
        assert timeout == 30
        if url in answers:
            return io.BytesIO(answers[url].encode())
        code = 500 if "broken" in url else 404
        raise vr.urllib.error.HTTPError(url, code, "x", {}, None)

    monkeypatch.setattr(vr.urllib.request, "urlopen", urlopen)
    assert vr.PyPI().release("lineagepilot", "1.0.0") == {"lineagepilot-1.0.0.tar.gz": "a" * 64}
    assert vr.PyPI().release("lineagepilot", "9.9.9") is None
    with pytest.raises(vr.PyPIError, match="HTTP 500"):
        vr.PyPI().release("broken", "1.0.0")


def test_main_exits_2_when_it_cannot_ask_pypi(monkeypatch, capsys):
    def fake_assess(github, tag, workdir):
        raise vr.PyPIError("https://pypi.org/pypi/lineagepilot-core/1.0.0/json: timed out")

    monkeypatch.setattr(vr, "assess", fake_assess)
    assert vr.main([TAG_1]) == 2
    assert "could not ask PyPI: https://pypi.org/pypi/lineagepilot-core/1.0.0/json: timed out" in capsys.readouterr().err


def test_the_pypi_job_publishes_the_released_files_with_trusted_publishing():
    workflow = (ROOT.parent / ".github" / "workflows" / "lineagepilot-release.yml").read_text(encoding="utf-8")
    job = workflow.split("\n  pypi:\n", 1)[1].split("\n  action-repository:\n", 1)[0]
    assert "environment: registries" in job and "id-token: write" in job
    assert "name: release-vsix" in job  # the files the GitHub release holds, not a new build
    assert "uv publish --trusted-publishing always --check-url https://pypi.org/simple/" in job
    assert job.index("lineagepilot_core lineagepilot") > 0
    assert "PYPI_TOKEN" not in workflow and "password" not in job
