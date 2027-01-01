"""action_release.py, which makes the folder each release gives arrufus/lineagepilot-action and
pushes it (task 12.1, D-19, LP-257.1.3). The action's repository is a bare one here; the
lineagepilot-action workflow runs the assembled folder as a workflow would. Run with the other
script tests:

    uv run --project ../packages/lsp --locked pytest --no-cov -p no:cacheprovider scripts/tests
"""

from __future__ import annotations

import hashlib
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import action_release as ar  # noqa: E402

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="needs git")

VERSION = "1.2.3"


@pytest.fixture
def dists(tmp_path):
    folder = tmp_path / "dists"
    folder.mkdir()
    (folder / f"lineagepilot_core-{VERSION}-py3-none-any.whl").write_bytes(b"the wheel")
    (folder / f"lineagepilot_core-{VERSION}.tar.gz").write_bytes(b"the sdist")
    (folder / f"lineagepilot-{VERSION}-py3-none-any.whl").write_bytes(b"the other wheel")
    return folder


@pytest.fixture
def folder(tmp_path, dists):
    out = tmp_path / "action"
    ar.assemble(dists, VERSION, out)
    return out


@pytest.fixture
def remote(tmp_path):
    bare = tmp_path / "lineagepilot-action.git"
    subprocess.run(["git", "init", "--quiet", "--bare", str(bare)], check=True)
    return bare.as_uri()


def git(cwd: Path, *args: str) -> str:
    return ar.git(cwd, *args)


def clone(remote: str, where: Path, ref: str = "main") -> Path:
    git(where.parent, "clone", "--quiet", "--branch", ref, remote, str(where))
    return where


def tag_commit(remote: str, tmp_path: Path, tag: str) -> str:
    listed = git(tmp_path, "ls-remote", remote, f"refs/tags/{tag}^{{}}")
    return listed.split()[0] if listed else ""


class TestAssemble:
    def test_it_holds_what_the_action_runs_the_licence_and_core_txt(self, folder):
        assert sorted(p.name for p in folder.iterdir()) == sorted(ar.FILES)
        for name in ar.SHIPPED:
            assert (folder / name).read_bytes() == (ar.ACTION / name).read_bytes()
        assert (folder / "LICENSE").read_bytes() == (ar.ROOT / "LICENSE").read_bytes()
        assert not (folder / "tests").exists()

    def test_core_txt_pins_this_version_by_the_wheel_s_and_the_sdist_s_hashes(self, folder):
        wheel, sdist = (hashlib.sha256(b).hexdigest() for b in (b"the wheel", b"the sdist"))
        assert (folder / "core.txt").read_text() == (
            f"lineagepilot-core=={VERSION} \\\n    --hash=sha256:{wheel} \\\n    --hash=sha256:{sdist}\n"
        )

    def test_the_format_is_the_one_pip_reads_with_require_hashes(self, folder):
        # The same shape as requirements.txt, which uv writes and the action installs
        requirements = (ar.ACTION / "requirements.txt").read_text().splitlines()
        assert requirements[0].endswith(" \\") and requirements[1].startswith("    --hash=sha256:")

    def test_a_missing_package_is_an_error(self, tmp_path, dists):
        (dists / f"lineagepilot_core-{VERSION}.tar.gz").unlink()
        with pytest.raises(ar.ReleaseError, match=r"has no lineagepilot_core-1\.2\.3\.tar\.gz"):
            ar.assemble(dists, VERSION, tmp_path / "out")
        assert not (tmp_path / "out").exists()

    @pytest.mark.parametrize("version", ["1.2", "v1.2.3", "1.2.3-rc1"])
    def test_only_a_release_s_version(self, tmp_path, dists, version):
        with pytest.raises(ar.ReleaseError, match="is not a version"):
            ar.assemble(dists, version, tmp_path / "out")

    def test_it_never_writes_over_a_folder(self, folder, dists):
        with pytest.raises(ar.ReleaseError, match="exists already"):
            ar.assemble(dists, VERSION, folder)

    def test_the_command_line(self, tmp_path, dists, capsys):
        out = tmp_path / "cli"
        assert ar.main(["assemble", "--dists", str(dists), "--version", VERSION, "--out", str(out)]) == 0
        assert ar.main(["check", str(out), "--version", VERSION]) == 0
        assert ar.main(["check", str(out), "--version", "9.9.9"]) == 1
        assert "core.txt does not pin lineagepilot-core==9.9.9" in capsys.readouterr().out


class TestCheck:
    def test_a_stray_file_or_a_changed_one_is_named(self, folder):
        (folder / "notes.txt").write_text("x")
        (folder / "action.yml").write_text("name: other\n")
        problems = ar.check(folder, VERSION)
        assert any("notes.txt" in p for p in problems)
        assert "action.yml is not action/action.yml" in problems

    def test_core_txt_needs_both_hashes(self, folder):
        lines = (folder / "core.txt").read_text().splitlines()
        (folder / "core.txt").write_text(lines[0] + "\n" + lines[1].rstrip(" \\") + "\n")
        assert ar.check(folder, VERSION) == ["core.txt does not give the wheel's and the sdist's SHA-256"]


class TestPush:
    def test_the_first_release_makes_main_its_tag_and_the_major_s(self, tmp_path, folder, remote):
        commit = ar.push(folder, VERSION, remote)
        assert tag_commit(remote, tmp_path, "v1.2.3") == commit == tag_commit(remote, tmp_path, "v1")
        checked_out = clone(remote, tmp_path / "check")
        assert git(checked_out, "rev-parse", "HEAD") == commit
        assert ar.check(checked_out, VERSION) == []
        assert git(checked_out, "log", "-1", "--format=%an %s") == "github-actions[bot] LineagePilot 1.2.3"

    def test_a_later_release_replaces_the_files_and_moves_the_major_s_tag(
        self, tmp_path, folder, remote, dists
    ):
        first = ar.push(folder, VERSION, remote)
        work = clone(remote, tmp_path / "work")
        (work / ".github").mkdir()
        (work / ".github" / "FUNDING.yml").write_text("github: [someone]\n")
        (work / "old.txt").write_text("from before\n")
        git(work, "add", "--all")
        git(work, "-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "-m", "x")
        git(work, "push", "--quiet", "origin", "main")
        for name in (f"lineagepilot_core-{VERSION}-py3-none-any.whl", f"lineagepilot_core-{VERSION}.tar.gz"):
            shutil.copy(dists / name, dists / name.replace(VERSION, "1.3.0"))
        later = tmp_path / "later"
        ar.assemble(dists, "1.3.0", later)
        second = ar.push(later, "1.3.0", remote)
        assert tag_commit(remote, tmp_path, "v1.2.3") == first
        assert tag_commit(remote, tmp_path, "v1.3.0") == second == tag_commit(remote, tmp_path, "v1")
        checked_out = clone(remote, tmp_path / "check")
        assert not (checked_out / "old.txt").exists()
        assert (checked_out / ".github" / "FUNDING.yml").is_file()
        assert ar.check(checked_out, "1.3.0") == []

    def test_a_run_again_for_the_same_release_moves_the_major_s_tag_only(
        self, tmp_path, folder, remote
    ):
        commit = ar.push(folder, VERSION, remote)
        assert ar.push(folder, VERSION, remote) == commit
        assert git(tmp_path, "ls-remote", remote, "refs/heads/main").split()[0] == commit

    def test_a_run_again_for_an_earlier_release_leaves_the_major_s_tag_at_the_later_one(
        self, tmp_path, folder, remote, dists
    ):
        first = ar.push(folder, VERSION, remote)
        for name in (f"lineagepilot_core-{VERSION}-py3-none-any.whl", f"lineagepilot_core-{VERSION}.tar.gz"):
            shutil.copy(dists / name, dists / name.replace(VERSION, "1.10.0"))
        later = tmp_path / "later"
        ar.assemble(dists, "1.10.0", later)
        second = ar.push(later, "1.10.0", remote)
        assert ar.push(folder, VERSION, remote) == first
        assert tag_commit(remote, tmp_path, "v1") == second

    def test_a_tag_there_already_with_other_files_is_an_error(self, tmp_path, folder, remote):
        ar.push(folder, VERSION, remote)
        other = f"lineagepilot-core=={VERSION} \\\n    --hash=sha256:{'0' * 64} \\\n    --hash=sha256:{'1' * 64}\n"
        (folder / "core.txt").write_text(other)
        with pytest.raises(ar.ReleaseError, match="v1.2.3 is there already, and is not this release"):
            ar.push(folder, VERSION, remote)

    def test_a_folder_that_is_not_the_release_is_never_pushed(self, tmp_path, folder, remote):
        (folder / "README.md").unlink()
        with pytest.raises(ar.ReleaseError, match="it holds"):
            ar.push(folder, VERSION, remote)
        assert git(tmp_path, "ls-remote", remote) == ""

    def test_the_major_tag(self):
        assert [ar.major_tag(v) for v in ("0.8.0", "1.0.0", "12.3.4")] == ["v0", "v1", "v12"]
