"""What runs on pull requests only (task 10.8, design D-p): a GitHub Actions workflow that checks a
change is in the graph and in the Pipelines view, and impact and the review count it, without rows
and without listing its unknowns."""

from __future__ import annotations

import io
import json

import pytest
from github_support import S, build, linked, make_repo, workflow

from lineagepilot_core.analysis.impact import Checks, impact
from lineagepilot_core.analysis.review import BaseRef, ChangedFile, FileStatus, review_changes
from lineagepilot_core.cli import main
from lineagepilot_core.graph.model import PIPELINE_KINDS
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.views import pipelines_view, pull_request_pipeline

ORDERS = f"{S}.orders"
ON_PULL_REQUESTS = "on: {pull_request: {branches: [main]}}\n"
DBT = "- run: dbt run -s orders\n"
FOLDER = ".github/workflows"
CHECKS = f"{FOLDER}/checks.yml"
MAYBE = f"{FOLDER}/maybe.yml"
FILES = {
    f"{FOLDER}/nightly.yml": build(DBT),
    CHECKS: workflow(
        """
        build:
          runs-on: x
          defaults: {run: {working-directory: dbt}}
          steps: [{run: dbt build}]
        report:
          needs: build
          runs-on: x
          steps: [{run: ls}]
        """,
        on=ON_PULL_REQUESTS,
    ),
    MAYBE: build("- run: dbt run -s ${{ github.event.label.name }}\n", on=ON_PULL_REQUESTS),
}
NOW = "github_actions:nightly.yml.build"
COUNTED = (
    "1 workflow that runs on pull requests only also runs a changed or downstream node, and 1 more "
    "may: counted, not listed."
)


@pytest.fixture(scope="module")
def shop(tmp_path_factory):
    repo = make_repo(tmp_path_factory.mktemp("checks") / "repo")
    graph, _ = linked(repo, FILES)
    return repo, graph


def pipelines_in(found) -> set[str]:
    return {n.id for n in found.nodes.values() if n.kind in PIPELINE_KINDS}


class TestImpact:
    def test_it_is_counted_and_not_listed(self, shop):
        _, graph = shop
        found = impact(graph, [ORDERS])
        assert pipelines_in(found) == {NOW}
        assert (
            found.counts()["task"] == 1 and found.counts_by_tool()[("task", "github_actions")] == 1
        )
        assert found.checks == Checks({"github_actions:checks.yml"}, {"github_actions:maybe.yml"})
        assert found.checks.to_json() == {"runs": 1, "mayRun": 1}

    def test_without_unknowns_only_what_is_reached_is_counted(self, shop):
        """What one with an unknown may run is known only from the unknowns (LP-y3w)."""
        _, graph = shop
        found = impact(graph, [ORDERS], unknowns=False)
        assert pipelines_in(found) == {NOW} and not found.unknowns
        assert found.checks == Checks({"github_actions:checks.yml"})

    def test_nor_are_its_unknowns(self, shop):
        _, graph = shop
        assert [u.subject for u in graph.unresolved if "maybe" in u.subject]
        assert not [u for u in impact(graph, [ORDERS]).unknowns if "maybe" in u.subject]

    def test_its_own_unknowns_are_when_it_changed(self, shop):
        """It is what the review is of then, and what it runs is what it does not know."""
        _, graph = shop
        job = "github_actions:maybe.yml.build"
        found = impact(graph, [job])
        assert [u.subject for u in found.unknowns] == [job] and not found.checks

    def test_what_is_not_reached_is_not_counted(self, shop):
        """Only the one with an unknown, which may run anything."""
        _, graph = shop
        found = impact(graph, ["github_actions:nightly.yml"])
        assert (found.checks.runs, len(found.checks.may_run)) == (set(), 1)

    def test_a_depth_that_stops_before_it(self, shop):
        _, graph = shop
        found = impact(graph, [f"{S}.stg_orders"], max_depth=0)
        assert found.truncated and not found.checks.runs

    def test_whose_pipeline_it_is(self, shop):
        _, graph = shop
        for name, only in (("checks.yml", True), ("nightly.yml", False)):
            pipeline = f"github_actions:{name}"
            for node in (pipeline, f"{pipeline}.build"):
                assert pull_request_pipeline(graph, graph.nodes[node]) == (
                    pipeline if only else None
                )


def test_counts_put_together():
    one = Checks({"github_actions:a"}, {"github_actions:b", "other:c"})
    both = one | Checks({"github_actions:b"}, set())
    assert both == Checks({"github_actions:a", "github_actions:b"}, {"other:c"})
    assert both.of("other") == Checks(set(), {"other:c"}) and not Checks()


class TestReview:
    def review(self, repo, graph, *paths: str):
        files = [ChangedFile(path, FileStatus.MODIFIED) for path in paths]
        return review_changes(graph, files, read_project(repo / "dbt"), base=BaseRef("main", None))

    def test_its_part_counts_it(self, shop):
        review = self.review(*shop, "models/marts/orders.sql")
        assert [n["id"] for n in review["impacted"] if n["tool"] == "github_actions"] == [NOW]
        [summary] = [s for s in review["pipelines"] if s["tool"] == "github_actions"]
        assert summary["pullRequestOnly"] == {"runs": 1, "mayRun": 1}
        part = review["markdown"].split("#### GitHub Actions")[1].split("\n\n### ")[0]
        assert part.startswith(" (1 job in 1 workflow)") and COUNTED in part
        assert "checks" not in part and "maybe" not in review["markdown"]
        assert not [u for u in review["unknowns"] if "maybe" in u["subject"]]

    def test_a_change_that_reaches_none_of_it_says_nothing_of_it(self, shop):
        repo, graph = shop
        review = self.review(repo, graph, "README.md")
        [summary] = [s for s in review["pipelines"] if s["tool"] == "github_actions"]
        assert "pullRequestOnly" not in summary
        assert "pull requests only" not in review["markdown"]

    def test_a_changed_one_is_listed_as_changed(self, shop):
        review = self.review(*shop, f"../{CHECKS}")
        changed = {n["id"] for n in review["changedNodes"]}
        assert {"github_actions:checks.yml", "github_actions:checks.yml.build"} <= changed
        assert review["impacted"] == []


class TestViews:
    def test_the_pipelines_view_lists_it_and_marks_it(self, shop):
        _, graph = shop
        found = pipelines_view(graph, None, ["github_actions"])
        marked = {p["id"]: p.get("pullRequestOnly") for p in found["pipelines"]}
        assert marked == {
            "github_actions:checks.yml": True,
            "github_actions:maybe.yml": True,
            "github_actions:nightly.yml": None,
        }
        assert [u["subject"] for u in found["unknowns"]] == ["github_actions:maybe.yml.build"]


class TestCommandLine:
    def run(self, shop, *args: str) -> str:
        repo, _ = shop
        out = io.StringIO()
        where = ["--project-dir", str(repo / "dbt"), "--workspace", str(repo), "--no-cache"]
        assert main(["impact", "orders", *where, *args], out) == 0
        return out.getvalue()

    def test_impact_says_so(self, shop):
        text = self.run(shop)
        assert f"  {COUNTED}" in text.splitlines()
        assert NOW in text and "checks.yml" not in text and "maybe.yml" not in text

    def test_and_in_json(self, shop):
        assert json.loads(self.run(shop, "--json"))["pullRequestOnly"] == {"runs": 1, "mayRun": 1}
        repo, _ = shop
        assert "pullRequestOnly" not in json.loads(self.run(shop, "--json", "--no-github-actions"))
