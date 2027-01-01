"""The action (task 12.1, LP-257.1.2): its comment is the review, edited on each push, and left
alone where it cannot or should not be left. GitHub is fake_github.py; the review runs with this
environment's lineagepilot-core, which CI's run of the action replaces with the built wheel."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
from pathlib import Path

import pytest
import yaml
from fake_github import FakeGitHub
from shop import IMPACT_SHOP, checkout, commit, git, golden_prefix, origin

import lineagepilot_action as action
from lineagepilot_action import MARKER, ActionError, Inputs

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="needs git")

ACTION = Path(action.__file__).parent
PYTHON = Path(sys.executable)


@pytest.fixture
def api():
    server = FakeGitHub()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture(scope="module")
def bare(tmp_path_factory):
    """The repository that stands in for GitHub's, made once: the checkouts are the tests' own."""
    return origin(tmp_path_factory.mktemp("origin"))[0]


@pytest.fixture
def pull(tmp_path, bare):
    """The pull request's merge commit, checked out one commit deep."""
    return checkout(bare, tmp_path / "checkout")


def event(tmp_path: Path, head: str = "o/r", number: int | None = 1) -> Path:
    data = {"repository": {"full_name": "o/r", "default_branch": "main"}}
    if number is not None:
        data["pull_request"] = {
            "number": number,
            "base": {"ref": "main", "repo": {"full_name": "o/r"}},
            "head": {"ref": "rename", "repo": {"full_name": head}},
        }
    path = tmp_path / "event.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def environment(tmp_path: Path, api: FakeGitHub, project: Path, **inputs: str) -> dict[str, str]:
    """A job's environment, as the runner and action.yml give it to the script."""
    temp = tmp_path / "runner-temp"
    temp.mkdir(exist_ok=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GITHUB_", "INPUT_"))}
    env.update(
        GITHUB_EVENT_NAME="pull_request",
        GITHUB_EVENT_PATH=str(event(tmp_path)),
        GITHUB_REPOSITORY="o/r",
        GITHUB_STEP_SUMMARY=str(temp / "summary.md"),
        GITHUB_OUTPUT=str(temp / "output"),
        RUNNER_TEMP=str(temp),
        INPUT_PROJECT_DIR=str(project),
        INPUT_GITHUB_TOKEN="the-token",
        INPUT_API_URL=api.url,
    )
    env.update({f"INPUT_{k.upper()}": v for k, v in inputs.items()})
    return env


def summary(env: dict[str, str]) -> str:
    return Path(env["GITHUB_STEP_SUMMARY"]).read_text(encoding="utf-8")


def outputs(env: dict[str, str]) -> dict[str, str]:
    lines = Path(env["GITHUB_OUTPUT"]).read_text(encoding="utf-8").splitlines()
    return dict(line.split("=", 1) for line in lines)


def cli_review(project: Path, base: str, *args: str) -> str:
    command = [str(PYTHON), "-I", "-m", "lineagepilot_core.cli", "review"]
    command += ["--project-dir", str(project), "--base", base, "--no-cache", *args]
    done = subprocess.run(command, capture_output=True, encoding="utf-8", check=True)
    return done.stdout


def methods(api: FakeGitHub) -> list[str]:
    return [call["method"] for call in api.calls]


class TestTheComment:
    def test_it_is_the_review_the_command_line_and_the_panel_give(self, tmp_path, api, pull):
        """The acceptance check: on a shallow checkout of the merge commit, the comment is the
        command line's review of the same branch, which test_review_cli.py and the panel's
        test_review_e2e.py hold to the panel's; and it is the golden review."""
        env = environment(tmp_path, api, pull)
        assert action.run(env, python=PYTHON) == 0
        assert methods(api) == ["GET", "POST"]
        assert api.calls[0]["auth"] == "Bearer the-token"
        body = api.calls[1]["body"]
        markdown = cli_review(pull, "origin/main")
        assert body == f"{MARKER}\n{markdown}"
        base = git(pull, "merge-base", "HEAD", "origin/main")
        assert markdown.rstrip("\n") == golden_prefix(base).rstrip("\n")
        assert summary(env) == markdown
        out = outputs(env)
        assert out["comment-url"] == api.comments[1][0]["html_url"]
        assert Path(out["markdown-file"]).read_text(encoding="utf-8") == markdown
        assert int(out["impacted"]) > 0

    def test_main_s_manifest_as_the_baseline_gives_the_columns_without_a_catalog(
        self, tmp_path, api, bare
    ):
        """What a workflow has: dbt compile's manifest, no catalog.json, and main's manifest,
        which a job on main saved."""
        pull = checkout(bare, tmp_path / "checkout", catalog=False)
        baseline = tmp_path / "main-manifest.json"
        shutil.copy(IMPACT_SHOP / "target" / "manifest.json", baseline)
        env = environment(tmp_path, api, pull, BASELINE_MANIFEST=str(baseline))
        assert action.run(env, python=PYTHON) == 0
        markdown = cli_review(pull, "origin/main", "--baseline-manifest", str(baseline))
        assert api.calls[1]["body"] == f"{MARKER}\n{markdown}"
        assert "  - Removed: `order_total`\n  - Added: `total_usd`\n" in markdown
        assert "Compared with the baseline manifest" in markdown

    def test_a_baseline_not_saved_yet_is_an_unknown_and_the_review_goes_on(
        self, tmp_path, api, pull
    ):
        missing = tmp_path / "lineagepilot-baseline" / "manifest.json"
        env = environment(tmp_path, api, pull, BASELINE_MANIFEST=str(missing))
        assert action.run(env, python=PYTHON) == 0
        # The review escapes the path's underscores
        assert "no file at " in summary(env) and "manifest.json" in summary(env)
        assert methods(api) == ["GET", "POST"]

    def test_a_later_push_edits_the_same_comment(self, tmp_path, api, pull):
        env = environment(tmp_path, api, pull)
        assert action.run(env, python=PYTHON) == 0
        (pull / "models" / "marts" / "another.sql").write_text("select 2 as b\n")
        assert action.run(env, python=PYTHON) == 0
        assert methods(api) == ["GET", "POST", "GET", "PATCH"]
        assert api.calls[3]["path"] == f"/repos/o/r/issues/comments/{api.comments[1][0]['id']}"
        [comment] = api.comments[1]
        assert "another.sql" in comment["body"] and comment["body"].startswith(MARKER)

    def test_it_leaves_everyone_else_s_comments_alone(self, tmp_path, api, pull):
        """Someone else's copy of the marker, and the bot's own comments without it."""
        theirs = api.add(1, f"{MARKER}\nnot the action's", "someone")
        other = api.add(1, "another bot comment", "github-actions[bot]")
        env = environment(tmp_path, api, pull)
        assert action.run(env, python=PYTHON) == 0
        assert methods(api) == ["GET", "POST"]
        assert [c["body"] for c in api.comments[1][:2]] == [theirs["body"], other["body"]]
        assert len(api.comments[1]) == 3

    def test_it_finds_its_comment_on_a_later_page(self, tmp_path, api, pull):
        api.page_size = 2
        for n in range(5):
            api.add(1, f"comment {n}", "someone")
        mine = api.add(1, f"{MARKER}\nthe last review", "github-actions[bot]")
        env = environment(tmp_path, api, pull)
        assert action.run(env, python=PYTHON) == 0
        assert methods(api) == ["GET", "GET", "GET", "PATCH"]
        assert [c["path"].rsplit("page=", 1)[-1] for c in api.calls[1:3]] == ["2", "3"]
        assert api.calls[3]["path"].endswith(f"/issues/comments/{mine['id']}")

    def test_another_author_is_named_for_a_token_of_its_own(self, tmp_path, api, pull):
        api.author = "review-app[bot]"
        env = environment(tmp_path, api, pull, COMMENT_AUTHOR="review-app[bot]")
        assert action.run(env, python=PYTHON) == 0
        assert action.run(env, python=PYTHON) == 0
        assert methods(api) == ["GET", "POST", "GET", "PATCH"]


class TestNoComment:
    def test_a_fork_s_pull_request_gets_the_summary_alone(self, tmp_path, api, pull):
        env = environment(tmp_path, api, pull)
        env["GITHUB_EVENT_PATH"] = str(event(tmp_path, head="someone/r"))
        assert action.run(env, python=PYTHON) == 0
        assert api.calls == []
        assert summary(env).endswith(
            "comes from a fork, whose token cannot comment, so the review is here only.\n"
        )
        assert outputs(env)["comment-url"] == ""

    def test_a_deleted_fork_is_a_fork(self):
        pull = {"number": 1, "head": {"repo": None}}
        assert action.from_fork({"pull_request": pull}, "o/r")
        assert not action.from_fork(
            {"pull_request": {"head": {"repo": {"full_name": "o/r"}}}}, "o/r"
        )
        assert not action.from_fork({}, "o/r")

    def test_pull_request_target_from_a_fork_is_refused_before_anything_runs(
        self, tmp_path, api, pull
    ):
        env = environment(tmp_path, api, pull, LINEAGEPILOT_WHEEL="never-installed.whl")
        env["GITHUB_EVENT_NAME"] = "pull_request_target"
        env["GITHUB_EVENT_PATH"] = str(event(tmp_path, head="someone/r"))
        with pytest.raises(ActionError, match="run it on pull_request"):
            action.run(env)
        assert not (tmp_path / "runner-temp" / "lineagepilot-venv").exists()
        assert api.calls == []

    def test_a_refused_comment_says_which_permission_is_missing(self, tmp_path, api, pull):
        api.refuse = 403
        env = environment(tmp_path, api, pull)
        assert action.run(env, python=PYTHON) == 0
        assert methods(api) == ["GET", "POST"]
        assert "give the job `pull-requests: write`" in summary(env)

    def test_an_api_that_cannot_be_reached_leaves_the_summary(self, tmp_path, api, pull):
        env = environment(tmp_path, api, pull, API_URL="http://127.0.0.1:9")
        assert action.run(env, python=PYTHON) == 0
        assert "The comment could not be left" in summary(env)

    def test_a_push_gets_the_summary_alone(self, tmp_path, api, pull):
        env = environment(tmp_path, api, pull)
        env["GITHUB_EVENT_NAME"] = "push"
        env["GITHUB_EVENT_PATH"] = str(event(tmp_path, number=None))
        assert action.run(env, python=PYTHON) == 0
        assert api.calls == []
        assert "not for a pull request" in summary(env)

    def test_comment_false_gets_the_summary_alone(self, tmp_path, api, pull):
        env = environment(tmp_path, api, pull, COMMENT="false")
        assert action.run(env, python=PYTHON) == 0
        assert api.calls == []


class TestFailOn:
    def test_never_is_the_default(self, tmp_path, api, pull):
        env = environment(tmp_path, api, pull)
        assert action.run(env, python=PYTHON) == 0
        assert int(outputs(env)["impacted"]) > 0

    def test_impact_fails_the_job_once_the_review_is_left(self, tmp_path, api, pull, capsys):
        env = environment(tmp_path, api, pull, FAIL_ON="impact")
        assert action.run(env, python=PYTHON) == 1
        assert methods(api) == ["GET", "POST"]
        assert "::error title=LineagePilot::the change affects" in capsys.readouterr().out

    @pytest.mark.parametrize(
        ("summary", "fail_on", "expected"),
        [
            ({"impacted": {"model": 2, "exposure": 1}, "unknowns": 0}, {"impact"}, 1),
            ({"impacted": {}, "unknowns": 0}, {"impact", "unknowns"}, 0),
            ({"impacted": {"model": 1}, "unknowns": 3}, {"unknowns"}, 1),
            ({"impacted": {"model": 1}, "unknowns": 3}, {"unknowns", "impact"}, 2),
            ({"impacted": {"model": 1}, "unknowns": 3}, set(), 0),
        ],
    )
    def test_each_names_what_failed(self, summary, fail_on, expected):
        assert len(action.failures(summary, frozenset(fail_on))) == expected


class TestInputs:
    def read(self, tmp_path, **inputs):
        env = {f"INPUT_{k.upper()}": v for k, v in inputs.items()}
        return Inputs.read(
            {"GITHUB_REPOSITORY": "o/r", **env}, json.loads(event(tmp_path).read_text())
        )

    def test_the_defaults(self, tmp_path):
        inputs = self.read(tmp_path)
        assert inputs.base == "main" and inputs.pull_request == 1 and inputs.comment
        assert inputs.project_dir == Path(".") and inputs.fail_on == frozenset()
        assert inputs.api_url == "https://api.github.com"
        assert inputs.comment_author == "github-actions[bot]"

    def test_a_push_compares_with_the_default_branch(self):
        inputs = Inputs.read({}, {"repository": {"default_branch": "trunk"}})
        assert inputs.base == "trunk" and inputs.pull_request is None

    def test_the_base_input_wins(self, tmp_path):
        assert self.read(tmp_path, BASE="develop").base == "develop"

    def test_fail_on_takes_a_list(self, tmp_path):
        assert self.read(tmp_path, FAIL_ON=" unknowns, impact ").fail_on == {"impact", "unknowns"}

    @pytest.mark.parametrize("value", ["always", "never, impact", "impact;unknowns"])
    def test_fail_on_refuses_anything_else(self, tmp_path, value):
        with pytest.raises(ActionError, match="fail-on is never, or a list of impact and unknowns"):
            self.read(tmp_path, FAIL_ON=value)

    def test_comment_is_true_or_false(self, tmp_path):
        assert not self.read(tmp_path, COMMENT="False").comment
        with pytest.raises(ActionError, match="comment is true or false"):
            self.read(tmp_path, COMMENT="no")

    def test_no_base_is_an_error(self):
        with pytest.raises(ActionError, match="no base branch"):
            Inputs.read({}, {})

    def test_the_token_never_reaches_what_the_action_runs(self):
        env = {"PATH": "/bin", "INPUT_GITHUB_TOKEN": "secret", "INPUT_BASE": "main"}
        assert action.without_inputs(env) == {"PATH": "/bin"}


class TestTheBase:
    """A checkout is one commit deep unless the workflow says otherwise, and has no base."""

    def test_the_merge_commit_needs_one_more_commit(self, tmp_path, bare):
        pull = checkout(bare, tmp_path / "checkout")
        assert action.fetch_base(pull, "main") == "origin/main"
        assert git(pull, "merge-base", "HEAD", "origin/main") == git(pull, "rev-parse", "HEAD^1")
        assert git(pull, "rev-parse", "--is-shallow-repository") == "true"
        # The merge commit and its two parents
        assert git(pull, "rev-list", "--count", "HEAD") == "3"

    def test_a_branch_far_from_its_base_is_deepened_until_they_meet(self, tmp_path):
        bare, start = origin(tmp_path / "far", branch_commits=30, base_commits=15)
        pull = checkout(bare, tmp_path / "checkout", ref="refs/heads/rename")
        assert action.fetch_base(pull, "main") == "origin/main"
        assert git(pull, "merge-base", "HEAD", "origin/main") == start

    def test_a_stale_base_from_an_earlier_job_is_fetched_again(self, tmp_path, bare):
        """A runner of one's own keeps the checkout, and its origin/main, between jobs."""
        pull = checkout(bare, tmp_path / "checkout", depth=None)
        git(pull, "fetch", "--quiet", "origin", "+refs/heads/main:refs/remotes/origin/main")
        tip = git(pull, "rev-parse", "origin/main")
        git(pull, "update-ref", "refs/remotes/origin/main", "origin/main~1")
        assert action.fetch_base(pull, "main") == "origin/main"
        assert git(pull, "rev-parse", "origin/main") == tip
        assert git(pull, "merge-base", "HEAD", "origin/main") == tip

    def test_a_base_with_no_history_in_common_is_an_error(self, tmp_path, bare):
        work = tmp_path / "orphan"
        work.mkdir()
        git(work, "init", "--quiet", "-b", "orphan")
        (work / "x").write_text("x\n")
        commit(work, "unrelated")
        git(work, "push", "--quiet", str(bare), "orphan")
        pull = checkout(bare, tmp_path / "checkout")
        with pytest.raises(ActionError, match="origin/orphan has no merge-base with HEAD"):
            action.fetch_base(pull, "orphan")

    def test_a_missing_base_is_an_error(self, tmp_path, bare):
        pull = checkout(bare, tmp_path / "checkout")
        with pytest.raises(ActionError, match="could not fetch no-such-branch: git fetch failed"):
            action.fetch_base(pull, "no-such-branch")


class TestInstall:
    def test_a_copy_without_core_txt_says_to_use_a_release(self, tmp_path):
        assert not (ACTION / "core.txt").exists()
        with pytest.raises(ActionError, match="use a release, arrufus/lineagepilot-action@v1"):
            action.install(tmp_path / "venv", {})
        assert not (tmp_path / "venv").exists()

    def test_every_requirement_is_pinned_with_its_hashes(self):
        text = (ACTION / "requirements.txt").read_text(encoding="utf-8")
        requirements = re.findall(
            r"^([A-Za-z0-9_.-]+)==\S+ \\\n((?:    --hash=sha256:\w+.*\n)+)", text, re.M
        )
        names = [line.split("==")[0] for line in text.splitlines() if "==" in line]
        assert names and len(requirements) == len(names)


def expression(text: str) -> str:
    return "${{ " + text + " }}"


@pytest.fixture(scope="module")
def spec():
    return yaml.safe_load((ACTION / "action.yml").read_text(encoding="utf-8"))


class TestActionYml:
    """action.yml passes each input to the script, and runs nothing it has not pinned."""

    def test_each_input_reaches_the_script_and_the_script_reads_no_other(self, spec):
        [step] = [s for s in spec["runs"]["steps"] if s.get("id") == "review"]
        given = {k for k in step["env"] if k.startswith("INPUT_")}
        declared = {f"INPUT_{name.upper().replace('-', '_')}" for name in spec["inputs"]} - {
            "INPUT_PYTHON"
        }
        source = Path(action.__file__).read_text(encoding="utf-8")
        names = re.findall(r'(?<![.\w])get\("([a-z-]+)"', source)
        read = {f"INPUT_{n.upper().replace('-', '_')}" for n in names}
        assert given == declared == read
        for name in given:
            assert step["env"][name] == expression("inputs." + name[6:].lower().replace("_", "-"))

    def test_every_action_it_uses_is_pinned_by_commit(self, spec):
        for step in spec["runs"]["steps"]:
            if "uses" in step:
                assert re.fullmatch(r"[\w-]+/[\w-]+@[0-9a-f]{40}", step["uses"]), step["uses"]

    def test_the_job_s_python_is_left_alone(self, spec):
        [setup] = [s for s in spec["runs"]["steps"] if "uses" in s]
        assert setup["with"]["update-environment"] is False
        assert setup["if"] == "inputs.python == ''"

    def test_its_outputs_are_the_ones_the_script_writes(self, spec):
        source = Path(action.__file__).read_text(encoding="utf-8")
        for name, output in spec["outputs"].items():
            assert output["value"] == expression("steps.review.outputs." + name)
            assert f"{name}=" in source
