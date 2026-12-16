"""GitHub Actions' unknowns (task 10.8): each at the line that causes it, with the lineage.yml
entry that answers it, and jobs declared with ``tool: github_actions``."""

from __future__ import annotations

import pytest
from github_patterns import UNKNOWN
from github_support import (
    JOB,
    PIPELINE,
    WORKFLOW,
    S,
    build,
    line_of,
    linked,
    out,
    unknowns,
)

from lineagepilot_core.graph.model import Confidence, EdgeKind, NodeKind, Origin


def patterned(repo, name: str, answer: bool = False):
    pattern = UNKNOWN[name]
    line = line_of(pattern.files[pattern.file], pattern.needle)
    annotations = pattern.lineage.format(line=line) if answer else None
    # A second dbt project, so that a command that names none is not taken to run this one
    files = {**pattern.files, "other/dbt_project.yml": "name: other\n"}
    graph, _ = linked(repo, files, annotations)
    return graph, line


class TestEachPattern:
    @pytest.mark.parametrize("name", list(UNKNOWN))
    def test_it_is_an_unknown_at_the_line_that_causes_it(self, repo, name):
        pattern = UNKNOWN[name]
        graph, line = patterned(repo, name)
        assert len(unknowns(graph)) == 1, [(u.reference, u.reason) for u in unknowns(graph)]
        [found] = unknowns(graph)
        assert found.reference == pattern.label, found.reason
        not_parsed = name == "YAML that cannot be parsed"
        assert found.subject == (f"github_actions:../{WORKFLOW}" if not_parsed else JOB)
        assert pattern.reason in found.reason, found.reason
        if not not_parsed:
            assert found.reason.startswith(f"../{pattern.file}:{line}: "), found.reason
        assert found.evidence.origin is Origin.GITHUB_WORKFLOW
        assert found.evidence.confidence is Confidence.HEURISTIC

    @pytest.mark.parametrize("name", list(UNKNOWN))
    def test_the_annotation_file_answers_it(self, repo, name):
        graph, _ = patterned(repo, name, answer=True)
        assert unknowns(graph) == []

    def test_an_answer_for_another_line_answers_nothing(self, repo):
        text = UNKNOWN["an expression in a selection"].files[WORKFLOW]
        line = line_of(text, "- run:")
        answer = f"acknowledged:\n  - {{file: {WORKFLOW}, line: {line + 1}}}\n"
        graph, _ = linked(repo, text, answer)
        assert [u.reference for u in unknowns(graph)] == ["Jinja"]


class TestDeclared:
    def test_a_declared_job_is_the_readers_own_node(self, repo):
        graph, _ = patterned(repo, "an action in another repository", answer=True)
        edge = out(graph, JOB)[(EdgeKind.ORCHESTRATES, f"{S}.orders")]
        [evidence] = edge.evidence
        assert evidence.origin is Origin.ANNOTATION and evidence.confidence is Confidence.DECLARED
        assert graph.nodes[JOB].subkind == "job"
        assert graph.nodes[JOB].file_path == f"../{WORKFLOW}"

    def test_a_declared_job_with_no_workflow_is_made(self, repo):
        declared = (
            "pipelines:\n  - pipeline_id: elsewhere.yml\n    tool: github_actions\n    tasks:\n"
            "      - {task_id: load, consumes: [model.impact_shop.orders]}\n"
        )
        graph, _ = linked(repo, {}, declared)
        assert graph.nodes["github_actions:elsewhere.yml"].kind is NodeKind.PIPELINE
        assert (EdgeKind.CONSUMES, f"{S}.orders") in out(graph, "github_actions:elsewhere.yml.load")
        summary = graph.readers["github_actions"]
        assert summary.analysed and summary.reason is None and summary.links == 1

    def test_one_workflow_is_declared_and_another_is_read(self, repo):
        declared = (
            "pipelines:\n  - pipeline_id: elsewhere.yml\n    tool: github_actions\n    tasks:\n"
            "      - {task_id: load, consumes: [model.impact_shop.orders]}\n"
        )
        graph, _ = linked(repo, build("- run: dbt run -s orders\n"), declared)
        pipelines = {n.id for n in graph.nodes.values() if n.kind is NodeKind.PIPELINE}
        assert {PIPELINE, "github_actions:elsewhere.yml"} <= pipelines
