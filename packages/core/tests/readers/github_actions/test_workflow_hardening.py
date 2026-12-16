"""Hostile workflows (task 10.8): a workspace chooses every file the reader reads, so none may make
it read outside the workspace, run anything, or take unbounded time or memory. Each case ends in an
unknown or a problem that says what was not read, never in an error."""

from __future__ import annotations

import json
import os
import time

import pytest
from github_support import ACTION, CALLED, WORKFLOW, build, composite, job, read, reasons, workflow

from lineagepilot_core.readers.common.safe_io import Budget
from lineagepilot_core.readers.github_actions import documents, environment, steps

needs_fifo = pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="no FIFOs here")
DBT = "- run: dbt run -s orders\n"


def unread(scan) -> list[tuple[str, str]]:
    return [(u["category"], u["reason"]) for u in scan["unknowns"]]


class TestFiles:
    def test_a_file_over_the_cap_is_not_read(self, repo, monkeypatch):
        monkeypatch.setattr(documents, "FILE_SIZE_CAP", 100)
        assert unread(read(repo, build(DBT) + "# x\n" * 50)) == [
            ("limit", "the file is over 0 MB, and was not read")
        ]

    def test_what_one_read_may_take(self, repo, monkeypatch):
        monkeypatch.setattr(documents, "MAX_TOTAL", 10)
        scan = read(repo, {WORKFLOW: build(DBT), ".github/workflows/z.yml": build(DBT)})
        assert len(scan["workflows"]) == 1
        [(category, reason)] = unread(scan)
        assert category == "limit" and "this file was not read" in reason
        assert Budget(10).allows()

    def test_aliases_that_expand_past_the_budget(self, repo):
        lines = ["a: &a [x, x, x, x, x, x, x, x, x, dbt]"]
        lines += [
            f"{c}: &{c} [*{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}, *{p}]"
            for p, c in zip("abcdefg", "bcdefgh", strict=True)
        ]
        [(category, reason)] = unread(read(repo, "\n".join(lines) + "\n"))
        assert category == "limit" and "aliases expand past" in reason

    @pytest.mark.parametrize(
        ("data", "category", "words"),
        [
            (b"dbt: " + b"[" * 5000 + b"]" * 5000, "limit", "nested too deeply"),
            (b"dbt: \xff\xfe", "syntax_error", "cannot be parsed"),
            (b"dbt: 1\n---\nb: 2\n", "syntax_error", "cannot be parsed"),
            (b"dbt: !Custom x\n", "syntax_error", "cannot be parsed"),
            (b"dbt: &a [*a]\n", "syntax_error", ""),
        ],
    )
    def test_a_file_that_cannot_be_parsed(self, repo, data, category, words):
        [(found, reason)] = unread(read(repo, {WORKFLOW: data}))
        assert (found in (category, "limit")) and words in reason

    def test_a_tag_builds_nothing(self, repo):
        text = "on: push\njobs: !!python/object/apply:os.system [echo dbt run]\n"
        scan = read(repo, text)
        assert (scan["unknowns"], scan["workflows"][0]["jobs"]) == ([], [])

    @pytest.mark.parametrize("data", [b"", b"# dbt\n", b"~ # dbt\n", b"\x00\x00"])
    def test_a_file_with_nothing_in_it(self, repo, data):
        scan = read(repo, {WORKFLOW: data})
        assert (scan["unknowns"], scan["workflows"][0]["jobs"]) == ([], [])

    @needs_fifo
    def test_a_pipe_is_not_opened(self, repo):
        folder = repo / ".github" / "workflows"
        folder.mkdir(parents=True)
        os.mkfifo(folder / "dbt.yml")
        assert read(repo)["files"]["workflows"] == []

    def test_an_action_that_links_out_is_not_read(self, repo, tmp_path):
        secret = tmp_path / "outside" / "action.yml"
        secret.parent.mkdir()
        secret.write_text(composite(DBT + "  shell: bash\n"), encoding="utf-8")
        (repo / ACTION).parent.mkdir(parents=True)
        try:
            (repo / ACTION).symlink_to(secret)
        except OSError:
            pytest.skip("links cannot be made here")
        scan = read(repo, build("- uses: ./.github/actions/dbt\n"))
        assert ACTION not in scan["hashes"] and job(scan)["runs"] == []
        assert [c for c, _, _ in reasons(job(scan))] == ["call_not_followed"]


class TestSteps:
    def test_a_script_too_long_to_read(self, repo, monkeypatch):
        monkeypatch.setattr(environment, "MAX_TEXT", 200)
        text = build("- run: |\n" + "    dbt run -s orders\n" * 20)
        [(category, reason, _)] = reasons(job(read(repo, text)))
        assert category == "limit" and "was not read" in reason
        # One that says nothing of dbt is passed over
        assert reasons(job(read(repo, build("- run: |\n" + "    ls ./x\n" * 40)))) == []

    def test_a_variable_that_grows_is_not_read(self, repo, monkeypatch):
        monkeypatch.setattr(environment, "MAX_TEXT", 200)
        text = build(
            "- run: dbt run -s ${{ env.A }}${{ env.A }}${{ env.A }}\n",
            f"env: {{A: {'x' * 100}}}\n",
        )
        [(category, _, _)] = reasons(job(read(repo, text)))
        assert category == "limit"
        text = build(
            "- run: dbt run\n  working-directory: ${{ env.A }}${{ env.A }}${{ env.A }}\n",
            f"env: {{A: {'x' * 100}}}\n",
        )
        assert read(repo, text)  # its folder is not known, and nothing is raised
        text = build(
            "- run: dbt run\n  env: {DBT_PROJECT_DIR: '${{ env.A }}${{ env.A }}${{ env.A }}'}\n",
            f"env: {{A: {'x' * 100}}}\n",
        )
        assert read(repo, text)

    def test_an_expression_that_never_ends(self, repo):
        [(category, reason, _)] = reasons(job(read(repo, build("- run: 'dbt run -s ${{ x'\n"))))
        assert category == "not_literal" and "never closed" in reason
        assert reasons(job(read(repo, build("- run: 'ls ${{ x'\n")))) == []

    def test_a_script_that_cannot_be_split_into_words(self, repo):
        [(category, reason, _)] = reasons(job(read(repo, build('- run: dbt run -s "orders\n'))))
        assert category == "not_literal" and "could not be tokenised" in reason

    def test_more_steps_than_are_read(self, repo, monkeypatch):
        monkeypatch.setattr(steps, "MAX_STEPS", 2)
        record = job(read(repo, build(DBT * 4)))
        assert len(record["runs"]) == 2
        [(category, reason, _)] = reasons(record)
        assert category == "limit" and "over 2 steps" in reason

    def test_calls_that_multiply_are_bounded(self, repo, monkeypatch):
        """Each of many jobs calls a workflow of many steps: a few KB that would be read as
        millions of steps."""
        monkeypatch.setattr(steps, "MAX_STEPS", 500)
        jobs = "".join(f"j{n}: {{uses: ./.github/workflows/build.yml}}\n" for n in range(200))
        files = {
            WORKFLOW: workflow(jobs),
            CALLED: build(DBT * 200, on="on: workflow_call\n"),
        }
        start = time.perf_counter()
        scan = read(repo, files)
        assert time.perf_counter() - start < 20
        [found] = scan["workflows"]
        assert sum(len(j["runs"]) for j in found["jobs"]) == 500
        assert len(json.dumps(scan)) < 2_000_000

    def test_many_steps_that_nest(self, repo):
        text = "- parallel: [" * 40 + "{run: dbt run -s orders}" + "]" * 40 + "\n"
        flow = text.replace("- parallel: [", "{parallel: [").replace("]" * 40, "]}" * 40)
        record = job(read(repo, build("- " + flow)))
        assert len(record["runs"]) == 1

    def test_where_the_workspace_is_is_no_part_of_a_scan(self, repo):
        scan = read(repo, build("- run: cd dbt && dbt run --project-dir $PWD/x\n- run: dbt run\n"))
        assert str(repo) not in json.dumps(scan)
