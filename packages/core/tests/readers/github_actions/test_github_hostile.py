"""Workflows written to make the reader fail or spend without bound (task 12.3, design §10).

Each test is one finding of the 12.3 review, LP-257.3.4: ``env:`` values that each name many
others were filled in again at each mention; a dbt-coves config was looked at through a link
out; and a workflow the reader failed on took all GitHub Actions lineage out. Each parser also
gets a property test: any workflow, expression or ``env:`` is read or said, never raised.
"""

from __future__ import annotations

import json
import os
import sys

import pytest
from github_support import WORKFLOW, build, job, read
from hypothesis import given, settings
from hypothesis import strategies as st

from lineagepilot_core.readers.github_actions import environment, workflows
from lineagepilot_core.readers.github_actions.environment import Environment, TooLong


def _layers(n: int) -> tuple[dict[str, str | None], ...]:
    first = {f"X{i}": "" for i in range(n)}
    second = {f"Y{i}": "".join(f"${{{{ env.X{k} }}}}" for k in range(n)) for i in range(n)}
    third = {f"Z{i}": "".join(f"${{{{ env.Y{k} }}}}" for k in range(n)) for i in range(n)}
    return first, second, third


class TestEnvironment:
    def test_each_variable_is_filled_in_once(self, monkeypatch):
        looked: list[tuple[str, int]] = []
        real = Environment._looked_up

        def counting(self, name, layers):
            looked.append((name, layers))
            return real(self, name, layers)

        monkeypatch.setattr(Environment, "_looked_up", counting)
        assert Environment(_layers(30)).literals()["Z0"] == ""
        assert len(looked) == len(set(looked)) <= 3 * 30 * 3

    def test_a_value_too_long_is_said_each_time(self, monkeypatch):
        monkeypatch.setattr(environment, "MAX_TEXT", 10)
        env = Environment(({"A": "x" * 20},))
        for _ in range(2):
            with pytest.raises(TooLong):
                env.get("A")

    @settings(max_examples=300, deadline=None)
    @given(
        st.lists(
            st.dictionaries(
                st.sampled_from(["A", "B", "C"]),
                st.none()
                | st.lists(
                    st.sampled_from(["${{ env.A }}", "${{ env.B }}", "$C", "x", "${{", "}}", "$"]),
                    max_size=8,
                ).map("".join),
                max_size=3,
            ),
            max_size=4,
        ),
        st.text(max_size=50),
    )
    def test_any_env_fills_in_or_says_it_is_too_long(self, layers, text):
        env = Environment(tuple(layers))
        try:
            env.literals()
            env.script(text + " $A ${{ env.B }}")
        except TooLong:
            pass


@pytest.mark.skipif(sys.platform == "win32", reason="needs symlinks")
class TestCovesConfig:
    def test_a_config_path_through_a_link_out_is_not_known(self, repo, tmp_path):
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "coves.yml").write_text("blue_green: {dbt_selector: -s orders}\n", "utf-8")
        os.symlink(outside, repo / "elsewhere", target_is_directory=True)
        steps = "- run: dbt-coves blue-green --config-path ../elsewhere/coves.yml\n"
        [link] = job(read(repo, {WORKFLOW: build(steps)}))["runs"]
        assert link["status"] == "unknown"
        assert any("could not be read" in why for why in link["unknown_reasons"])


class TestAWorkflowTheReaderFailsOn:
    def test_it_costs_only_itself(self, repo, monkeypatch):
        real = workflows._Reader._workflow

        def failing(self, workflow, root, triggers):
            if workflow.file.endswith("bad.yml"):
                raise KeyError("a bug")
            return real(self, workflow, root, triggers)

        monkeypatch.setattr(workflows._Reader, "_workflow", failing)
        steps = "- run: dbt build\n"
        scan = read(repo, {WORKFLOW: build(steps), ".github/workflows/bad.yml": build(steps)})
        assert [w["file"] for w in scan["workflows"]] == [WORKFLOW]
        assert (
            ".github/workflows/bad.yml: the reader failed on this file: KeyError"
            in scan["problems"]
        )


class TestWorkflows:
    @settings(max_examples=100, deadline=None)
    @given(
        st.recursive(
            st.none()
            | st.booleans()
            | st.integers()
            | st.text(max_size=10)
            | st.sampled_from(["dbt build", "${{ env.A }}", "${{ inputs.x }}", "dbt-coves dbt"]),
            lambda inner: (
                st.lists(inner, max_size=3)
                | st.dictionaries(
                    st.sampled_from(
                        ["jobs", "build", "steps", "run", "uses", "with", "env", "defaults"]
                        + ["working-directory", "runs-on", "on", "strategy", "matrix", "needs"]
                    ),
                    inner,
                    max_size=4,
                )
            ),
            max_leaves=14,
        )
    )
    def test_any_workflow_is_read_or_said(self, tmp_path_factory, value):
        from github_support import make_repo

        repo = make_repo(tmp_path_factory.mktemp("gh") / "repo")
        scan = read(repo, {WORKFLOW: json.dumps({"on": "push", "jobs": value})})
        assert not [p for p in scan["problems"] if "the reader failed" in p]
