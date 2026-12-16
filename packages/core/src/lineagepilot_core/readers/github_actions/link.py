"""What a read of the GitHub Actions workflows adds to a graph, and its summary (task 10.8).

A read is JSON from the reader's child process (``scan_github_actions``), so its shape is checked
here before anything from it is used. What the reader adds is composed on top of the indexed graph
and taken out again whole: nodes with the tool ``github_actions``, and unknowns from
``github_workflow``.

What becomes what is the mapping note's (design_next_phase section 7.1, D-n):

- **A workflow** is a pipeline, ``github_actions:<file name>``, subkind ``workflow``, with its
  triggers and its crons in its properties (L2). One that runs only on pull requests has
  ``pull_request_only``: impact and the review count it, without rows (D-p).
- **A job** is a task in its workflow, ``github_actions:<file name>.<job>``, subkind ``job``. It
  ``orchestrates`` each dbt node its steps run, and what it ``needs`` is ``task_depends_on``. The
  first file it calls that runs dbt is its file too, so a change there is a change to it.
- **A step** is no node: it is the evidence of its job's edges, with its file and line.
- **In the graph** is a workflow with a job that runs dbt, or may, with all its jobs. Any other is
  counted as unlinked. A job that runs a script or a container with nothing said of dbt is counted,
  not listed, whether or not its workflow is in the graph, unless the annotation file declares it.
- **The annotation file:** a job it declares for ``tool: github_actions`` is linked as declared,
  and answers its own unknowns; what it acknowledges answers the unknowns it names.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from lineagepilot_core.graph.ids import pipeline_node_id, pipeline_property, task_node_id
from lineagepilot_core.graph.model import (
    GITHUB_ACTIONS,
    EdgeKind,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
)
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.pipeline_linker import (
    LINKS,
    NOTES_KEPT,
    PipelineLinker,
    is_from,
    placed,
    unlink_in_steps,
)
from lineagepilot_core.readers.common.records import CATEGORIES, MAX_NAME
from lineagepilot_core.readers.common.scan_file import each, keys, objects, strings
from lineagepilot_core.readers.common.summary import clip
from lineagepilot_core.steps import Steps, finish

GITHUB_ORIGINS = frozenset({Origin.GITHUB_WORKFLOW})
NOT_READ = "the GitHub Actions workflows were not read"
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
# The triggers and crons kept on one workflow
_MAX_LISTED = 50


def unlink_github_actions(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(unlink_in_steps(graph, GITHUB_ACTIONS, GITHUB_ORIGINS))
    graph.readers.pop(GITHUB_ACTIONS, None)


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from GitHub Actions, so nobody reads that as "nothing runs
    it"."""
    unlink_github_actions(graph)
    graph.readers[GITHUB_ACTIONS] = ReaderSummary(
        tool=GITHUB_ACTIONS, analysed=False, reason=reason
    )


def link_github_actions(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's GitHub Actions part with this read's. See ``scan_github_actions``."""
    return finish(link_github_actions_in_steps(graph, scan))


def link_github_actions_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_github_actions``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(GITHUB_ACTIONS, None)
    if reading is not None:
        graph.readers[GITHUB_ACTIONS] = ReaderSummary(
            tool=GITHUB_ACTIONS, analysed=False, reason=reading
        )
    yield from unlink_in_steps(graph, GITHUB_ACTIONS, GITHUB_ORIGINS)
    linker = _Linker(graph, scan)
    yield from linker.run()
    yield
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    found = len(strings(files.get("workflows")))
    paths = tuple(strings(scan.get("paths")))
    analysed, reason = True, None
    if linker.declared:
        pass  # the annotation file declares jobs: they are linked, whatever was found
    elif not found and paths == (WORKSPACE,):
        reason = "no GitHub Actions workflows found in the workspace"
    elif not found:
        analysed = False
        reason = (
            f"no GitHub Actions workflows were found in {', '.join(paths) or 'the folders set'}; "
            "set lineagePilot.githubActions.paths if they are elsewhere"
        )
    ours = [n for n in graph.nodes.values() if n.tool == GITHUB_ACTIONS]
    summary = ReaderSummary(
        tool=GITHUB_ACTIONS,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=len(keys(scan.get("hashes"))),
        pipelines=sum(n.kind is NodeKind.PIPELINE for n in ours),
        tasks=sum(n.kind is NodeKind.TASK for n in ours),
        links=sum(len(graph.out_edges(n.id, LINKS)) for n in ours),
        unknowns=sum(1 for u in graph.unresolved if is_from(u, GITHUB_ACTIONS, GITHUB_ORIGINS)),
        opaque_tasks=linker.opaque,
        unlinked=linker.unlinked,
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
    )
    graph.readers[GITHUB_ACTIONS] = summary
    return summary


class _Linker(PipelineLinker):
    tool = GITHUB_ACTIONS
    origin = Origin.GITHUB_WORKFLOW
    how = "dbt, through GitHub Actions"

    def run(self) -> Steps[None]:
        for record in each(self.scan.get("workflows")):
            yield
            if not _well_formed(record):
                continue
            jobs = [j for j in objects(record.get("jobs")) if _named(j, "key") and placed(j)]
            if not any(job.get("dbt") is True for job in jobs):
                self.unlinked += 1
                # What its jobs run was not read either, so they are counted as well (LP-4dz6)
                workflow_id = pipeline_node_id(GITHUB_ACTIONS, record["id_name"])
                for job in jobs:
                    self._count_not_read(job, task_node_id(workflow_id, job["key"]))
                continue
            yield from self._workflow(record, jobs)
        for record in each(self.scan.get("unknowns")):
            yield
            if placed(record) and record.get("category") in CATEGORIES:
                self._unknown(record, f"{GITHUB_ACTIONS}:{self._path(record['file'])}")
        for annotation in self.annotations:
            yield
            self._annotation(annotation)

    def _workflow(self, record: dict[str, Any], jobs: list[dict[str, Any]]) -> Steps[None]:
        """A workflow in the graph, all its jobs and the order between them."""
        workflow = self._workflow_node(record)
        nodes: dict[str, Node] = {}
        for job in jobs:
            yield
            node = nodes[job["key"]] = self._job_node(workflow, job)
            context = {"task": job["key"]}
            self._count_not_read(job, node.id)
            for link in objects(job.get("runs")):
                if placed(link):
                    self._runs(node, {**link, **context})
            for unknown in objects(job.get("unknowns")):
                if placed(unknown) and unknown.get("category") in CATEGORIES:
                    self._unknown({**unknown, **context}, node.id, node)
        for job in jobs:
            yield
            for need in objects(job.get("needs")):
                if placed(need) and isinstance(need.get("key"), str):
                    self._needs(nodes, job["key"], need)

    def _count_not_read(self, job: dict[str, Any], node_id: str) -> None:
        """A job that runs a script or a container, and in which nothing names dbt."""
        if job.get("opaque") is True and job.get("dbt") is not True:
            self.opaque += node_id not in self.annotated

    def _needs(self, nodes: dict[str, Node], key: str, need: dict[str, Any]) -> None:
        upstream = nodes.get(need["key"])
        if upstream is None:
            reason = f"it needs {clip(need['key'])}, which is not a job of the workflow"
            self._unknown(
                {**need, "category": "dependency", "reason": reason, "task": key},
                nodes[key].id,
                nodes[key],
            )
            return
        self.graph.add_edge(
            EdgeKind.TASK_DEPENDS_ON,
            upstream.id,
            nodes[key].id,
            self._evidence(need, "declared"),
            transformation="needs",
        )

    def _workflow_node(self, record: dict[str, Any]) -> Node:
        node_id = pipeline_node_id(GITHUB_ACTIONS, record["id_name"])
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        notes = []
        only_pull_requests = record.get("pull_request_only") is True
        if only_pull_requests:
            notes.append("runs on pull requests only")
        if record.get("named_by_path") is True:
            notes.append("named by its path, as another workflow file has its name")
        crons = [clip(c) for c in strings(record.get("crons"))[:_MAX_LISTED]]
        timezones = strings(record.get("timezones"))
        properties: dict[str, Any] = {
            "pipeline": pipeline_property(node_id),
            "line": max(record["line"] - 1, 0),
            "col": 0,
            "triggers": [clip(t) for t in strings(record.get("triggers"))[:_MAX_LISTED]],
            "notes": notes[:NOTES_KEPT],
        }
        if crons:
            properties["cron"] = crons[0] if len(crons) == 1 else crons
        if len(timezones) == 1:
            properties["timezone"] = clip(timezones[0])
        if only_pull_requests:
            properties["pull_request_only"] = True
        name = record.get("name")
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.PIPELINE,
                name=name if isinstance(name, str) and name else record["id_name"],
                tool=GITHUB_ACTIONS,
                subkind="workflow",
                file_path=self._path(record["file"]),
                properties=properties,
            )
        )

    def _job_node(self, workflow: Node, job: dict[str, Any]) -> Node:
        node_id = task_node_id(workflow.id, job["key"])
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        code = job.get("code")
        node = self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.TASK,
                name=job["key"],
                tool=GITHUB_ACTIONS,
                subkind="job",
                file_path=self._path(job["file"]),
                patch_path=self._path(code) if isinstance(code, str) and code else None,
                properties={
                    "pipeline": workflow.properties["pipeline"],
                    "operator": None,
                    "line": max(job["line"] - 1, 0),
                    "col": 0,
                    "notes": [],
                },
            )
        )
        self._note(node, strings(job.get("notes")))
        return node


def _named(record: dict[str, Any], key: str) -> bool:
    """A name that can be shown."""
    return isinstance(record.get(key), str) and 0 < len(record[key]) <= MAX_NAME


def _well_formed(record: dict[str, Any]) -> bool:
    """A workflow from the child process that says what names it and where it is."""
    return _named(record, "id_name") and placed(record)
