"""The review's Markdown: golden file, determinism, and what workspace text cannot do to it."""

from __future__ import annotations

import copy
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from support import apply_rename, copy_impact_shop, link_readers

from lineagepilot_core.analysis.review import BaseRef, ChangedFile, FileStatus, review_changes
from lineagepilot_core.export.review_markdown import (
    MAX_CHARS,
    _first,
    _groups,
    _headings,
    _labelled,
    _listed,
    _row_order,
    _row_word,
    _what,
    render_markdown,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.tools import (
    BOUNDARIES,
    bundle_target,
    file_word,
    not_listed,
    pull_request_only,
    whole_word,
)

GOLDEN = Path(__file__).parents[1] / "fixtures" / "review" / "rename-order-total.md"
SOURCE_GOLDEN = GOLDEN.with_name("changed-source.md")
BASE = BaseRef("origin/main", "0123456789abcdef0123456789abcdef01234567")
FILES = [
    ChangedFile("models/marts/orders.sql", FileStatus.MODIFIED),
    ChangedFile("models/marts/orders.yml", FileStatus.MODIFIED),
    ChangedFile("macros/cents_to_dollars.sql", FileStatus.MODIFIED),
    ChangedFile("models/marts/brand_new.sql", FileStatus.UNTRACKED),
    ChangedFile("README.md", FileStatus.ADDED),
]


@pytest.fixture
def root(tmp_path):
    root = copy_impact_shop(
        tmp_path / "impact_shop", dagster=True, bi=True, databricks=True, github=True
    )
    apply_rename(root)
    # The untracked model FILES lists is there, as in the CLI's run of the same scenario: the
    # readers say the manifest may be stale (LP-gi7)
    (root / "models" / "marts" / "brand_new.sql").write_text("select 1 as a\n")
    return root


def render(root, files=FILES, **kwargs):
    graph = index_project(root).graph
    link_readers(graph, root)
    project = read_project(root)
    review = review_changes(graph, files, project, base=BASE, outside_workspace=2, **kwargs)
    return review["markdown"]


def test_the_review_matches_the_golden_file(root):
    assert render(root) == GOLDEN.read_text(encoding="utf-8"), (
        "the output changed: if that is intended, regenerate "
        "tests/fixtures/review/rename-order-total.md and read the diff"
    )


def test_the_order_of_the_input_does_not_matter(root):
    assert render(root, list(reversed(FILES))) == render(root)


def test_a_changed_source_s_review_matches_its_golden_file(tmp_path):
    """LP-d1q, 10.2's exit: a ``loads`` edge a reader wrote, in the review. impact-shop's ingest
    DAG fills the table the source raw_orders reads, so it is listed under Upstream."""
    root = copy_impact_shop(
        tmp_path / "impact_shop", dagster=True, bi=True, databricks=True, github=True
    )
    graph = index_project(root).graph
    link_readers(graph, root)
    files = [ChangedFile("models/staging/__sources.yml", FileStatus.MODIFIED)]
    review = review_changes(graph, files, read_project(root), base=BASE)
    assert review["markdown"] == SOURCE_GOLDEN.read_text(encoding="utf-8"), (
        "the output changed: if that is intended, regenerate "
        "tests/fixtures/review/changed-source.md and read the diff"
    )


_RENDER_SCRIPT = """
import sys
from pathlib import Path
from lineagepilot_core.readers.registry import READERS
from lineagepilot_core.analysis.review import BaseRef, ChangedFile, FileStatus, review_changes
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
root = Path(sys.argv[1])
files = [ChangedFile(p, FileStatus.MODIFIED) for p in sys.argv[2:]]
graph = index_project(root).graph
for reader in READERS.values():
    reader.link(graph, reader.read(root, root, list(reader.default_paths), None))
sys.stdout.buffer.write(review_changes(graph, files, read_project(root))["markdown"].encode())
"""


def test_separate_processes_agree_whatever_the_hash_seed(root):
    # Sets and dicts of strings iterate differently under another seed; nothing may show it
    outputs = {
        subprocess.run(
            [sys.executable, "-c", _RENDER_SCRIPT, str(root), *[f.path for f in FILES]],
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            check=True,
        ).stdout
        for seed in ("0", "1", "4242")
    }
    assert len(outputs) == 1


def test_no_machine_detail_is_in_the_text(root):
    text = render(root)
    assert str(root) not in text and str(Path.home()) not in text


def reader(tool="airflow", **fields):
    """What a reader read, as the review has it: analysed, one file, nothing linked."""
    return {
        "tool": tool,
        "analysed": True,
        "reason": None,
        "paths": ["dags"],
        "files": 1,
        "pipelines": 0,
        "tasks": 0,
        "consumers": 0,
        "links": 0,
        "unknowns": 0,
        "opaqueTasks": 0,
        "unlinked": 0,
        "problems": [],
        "export": None,
        **fields,
    }


def minimal(**overrides):
    """A review with one of everything, for changing a field at a time."""
    review = {
        "project": "shop",
        "base": {"ref": "main", "commit": "abc"},
        "artifacts": {"manifestGeneratedAt": None, "dbtVersion": None, "baselineManifest": None},
        "columnLineage": "done",
        "summary": {
            "changedNodes": 1,
            "changedColumns": 1,
            "impacted": {"model": 1},
            "unknowns": 1,
        },
        "changedNodes": [
            {
                "id": "model.s.a",
                "kind": "model",
                "name": "a",
                "owner": "o",
                "status": "modified",
                "files": [{"path": "a.sql", "status": "modified", "role": "definition"}],
                "columns": {
                    "state": "known",
                    "baseline": "catalog",
                    "added": [],
                    "removed": ["x"],
                    "typeChanged": [],
                    "reason": None,
                    "stale": False,
                },
            }
        ],
        "impacted": [
            {
                "id": "model.s.b",
                "kind": "model",
                "name": "b",
                "owner": "o",
                "file": "b.sql",
                "depth": 1,
                "reach": "column",
                "confidence": "inferred",
                "origins": ["compiled_sql"],
                "columns": ["y"],
                "reason": None,
                "via": [
                    {
                        "source": "model.s.a#x",
                        "target": "model.s.b#y",
                        "confidence": "inferred",
                        "origins": ["compiled_sql"],
                    }
                ],
                "viaMore": 0,
            }
        ],
        "owners": [{"owner": "o", "nodes": ["model.s.b"]}],
        "pipelines": [reader()],
        "consumers": [],
        "upstream": [],
        "unknowns": [{"subject": "model.s.b", "reference": "r", "reason": "why"}],
        "otherFiles": [{"path": "README.md", "status": "modified"}],
        "outsideWorkspace": 0,
        "notes": [],
    }
    review.update(overrides)
    return review


def spans_removed(line: str) -> str:
    """The line with its code spans taken out: what GitHub renders as Markdown."""
    return re.sub(r"(?<!`)(`+)(?!`).*?(?<!`)\1(?!`)", "", line)


def split_cells(row: str) -> list[str]:
    return re.split(r"(?<!\\)\|", row.strip())[1:-1]


HOSTILE = [
    "pipe|name",
    "back`tick",
    "``double``",
    "`edge`",
    "@org/team",
    "<img src=x onerror=alert(1)>",
    "</details>",
    "line\nbreak\r\n### Heading",
    "[link](https://example.com)",
    "**bold** _em_ ~~gone~~",
    "esc\x1b[31m\x07aped",
    "‮right-to-left",
    "#123",
    "| a | b |",
]


@pytest.mark.parametrize("text", HOSTILE)
def test_hostile_names_cannot_escape_their_code_span_or_cell(text):
    review = minimal()
    node = review["impacted"][0]
    node["name"], node["owner"], node["columns"] = text, text, [text]
    review["changedNodes"][0].update(name=text, owner=text)
    review["changedNodes"][0]["columns"]["removed"] = [text]
    review["owners"] = [{"owner": text, "nodes": [f"model.s.{text}"]}]
    review["project"] = text
    review["unknowns"] = [{"subject": text, "reference": text, "reason": text}]
    review["otherFiles"] = [{"path": text, "status": "modified"}]
    review["artifacts"]["baselineManifest"] = {
        "name": text,
        "generatedAt": text,
        "dbtVersion": None,
        "sha256": None,
    }
    markdown = render_markdown(review)
    assert_safe(markdown)


def assert_safe(markdown: str) -> None:
    assert "\x1b" not in markdown and "\x07" not in markdown and "‮" not in markdown
    # Inside a code span these are text; only our own pair may be real HTML
    rendered = [spans_removed(line) for line in markdown.splitlines()]
    assert sum("<details>" in line.replace("\\<", "") for line in rendered) <= 1
    assert sum("</details>" in line.replace("\\<", "") for line in rendered) <= 1
    headings = re.findall(r"^#+ .*$", markdown, flags=re.M)
    allowed = (
        "## Change impact review",
        "### Changed",
        "### Downstream impact",
        "### Pipelines",
        "### Consumers",
        "### Owners",
        "### Unknowns",
        "#### ",
    )
    assert all(h.startswith(allowed) for h in headings), headings
    for line in markdown.splitlines():
        outside = spans_removed(line)
        if line.strip() in ("</details>",) or line.startswith("<details>"):
            continue
        assert "<" not in outside.replace("\\<", ""), line
        assert not re.search(r"(?<![\w`​\\])@\w", outside), line
        assert "](" not in outside.replace("\\]", ""), line
        if line.startswith("|"):
            header = line.startswith("|---")
            # Owners, impact, and pipeline tables
            assert header or len(split_cells(line)) in (2, 5, 6), line


@given(st.text(min_size=1, max_size=40))
@settings(max_examples=120, suppress_health_check=[HealthCheck.too_slow], deadline=None)
def test_any_name_keeps_the_table_and_the_structure_intact(text):
    review = minimal()
    review["impacted"][0].update(name=text, owner=text, columns=[text], reach="column")
    review["unknowns"] = [{"subject": "s", "reference": "r", "reason": text}]
    markdown = render_markdown(review)
    rows = [line for line in markdown.splitlines() if line.startswith("| ")]
    # The impact table's header and row, and the owners table's header and row
    assert [len(split_cells(r)) for r in rows] == [5, 5, 2, 2], rows


def test_reasons_are_escaped_and_cannot_mention_anyone():
    review = minimal(unknowns=[{"subject": "s", "reference": "r", "reason": "ask @team *now* <b>"}])
    markdown = render_markdown(review)
    assert "@​team" in markdown and "\\*now\\*" in markdown and "\\<b\\>" in markdown


def test_a_huge_review_is_cut_to_fit_a_github_comment_and_says_so():
    review = minimal()
    row = review["impacted"][0]
    review["impacted"] = [
        {**copy.deepcopy(row), "id": f"model.s.m{i}", "name": f"m{i}" * 40, "reason": "r" * 500}
        for i in range(3000)
    ]
    review["unknowns"] = [
        {"subject": f"s{i}" * 20, "reference": "r" * 100, "reason": "why " * 100}
        for i in range(3000)
    ]
    review["summary"]["impacted"] = {"model": 3000}
    markdown = render_markdown(review)
    assert len(markdown) <= MAX_CHARS
    assert "more models." in markdown and "more unknowns." in markdown
    assert "#### Models (3000)" in markdown and "### Unknowns (3000)" in markdown


def test_long_notes_are_cut_like_any_list():
    review = minimal(notes=["n" * 500] * 400)
    markdown = render_markdown(review)
    assert len(markdown) <= MAX_CHARS
    assert re.search(r"\.\.\.and \d+ more notes\.", markdown)
    # Everything after the notes is still there
    assert "### Unknowns (1)" in markdown and "</details>" in markdown


def test_an_impossibly_long_review_is_still_cut_to_the_limit():
    # Thousands of tools are thousands of parts, each a heading at least. Between lines, so no
    # code span is cut open (LP-SEC-02), and it says so
    review = minimal()
    row = review["impacted"][0]
    review["impacted"] = [
        {**row, "id": f"t{i}:c", "kind": "consumer", "tool": f"t{i}", "subkind": None}
        for i in range(5000)
    ]
    markdown = render_markdown(review)
    assert MAX_CHARS - 600 < len(markdown) <= MAX_CHARS
    assert markdown.endswith(
        "\n\n...and the rest of the review, which is too long for a GitHub comment.\n"
    )


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"base": None}, "with no base commit"),
        ({"base": {"ref": None, "commit": "abc"}}, "Compared with `abc`."),
        ({"impacted": [], "owners": [], "summary": {
            "changedNodes": 0, "changedColumns": 0, "impacted": {}, "unknowns": 0,
        }}, "nothing downstream"),
        ({"changedNodes": []}, "No changed file maps to a node."),
        ({"unknowns": []}, "### Unknowns (0)\n\nNone."),
        ({"otherFiles": [], "outsideWorkspace": 1}, "1 file outside the workspace"),
        ({"pipelines": [reader(analysed=False, reason="no")]}, "Airflow\n\nNot analysed: no."),
        ({"pipelines": [reader(files=3)]}, "No task in the 3 DAG files read runs a changed"),
        ({"project": None}, "`dbt project`"),
    ],
)  # fmt: skip
def test_each_section_says_something_when_empty_or_missing(change, expected):
    assert expected in render_markdown(minimal(**change))


def test_every_origin_has_words():
    """The core's, and those protocol 3 has for the readers to come (LP-jsw), so a reader that
    adds one need not remember its words here."""
    from lineagepilot_core.export import review_markdown
    from lineagepilot_core.graph.model import Origin

    core = {o.value for o in Origin}
    assert core <= set(review_markdown._ORIGINS)
    assert set(review_markdown._ORIGINS) - core == {
        "dlt_static",
        "meltano",
        "openlineage",
        "export",
    }


def test_a_reader_that_found_none_of_its_files_says_nothing():
    """A review of a project with no Dagster is as it was before task 8.2: a reader with nothing
    to report has no part, while one that was not analysed still says why."""
    nothing = reader("dagster", analysed=True, files=0)
    assert "Dagster" not in render_markdown(minimal(pipelines=[reader(files=3), nothing]))
    some = render_markdown(minimal(pipelines=[reader("dagster", files=2)]))
    assert "#### Dagster\n\nNo task in the 2 pipeline files read" in some
    not_read = render_markdown(minimal(pipelines=[reader("dagster", analysed=False, reason="x")]))
    assert "Dagster\n\nNot analysed: x." in not_read


def test_a_column_change_is_spelled_out():
    review = minimal()
    columns = review["changedNodes"][0]["columns"]
    columns.update(
        added=["n"],
        typeChanged=[{"name": "t", "before": "int", "after": "text"}],
        reason="An extra word.",
        baseline="baseline_manifest",
    )
    markdown = render_markdown(review)
    assert "Removed: `x`" in markdown and "Added: `n`" in markdown
    assert "Type of `t`: `int` to `text`" in markdown
    assert "Compared with the baseline manifest. An extra word." in markdown


def test_no_column_change_and_unknown_columns_are_said():
    review = minimal()
    columns = review["changedNodes"][0]["columns"]
    columns["removed"] = []
    assert "No column added, removed or retyped, compared with `catalog.json`." in render_markdown(
        review
    )
    columns.update(state="unknown", reason="run dbt compile")
    assert "Columns unknown: run dbt compile" in render_markdown(review)


def test_many_columns_and_sources_are_counted_not_listed():
    review = minimal()
    node = review["impacted"][0]
    node["columns"] = [f"c{i}" for i in range(8)]
    node["via"] = [{**node["via"][0], "source": f"model.s.m#c{i}"} for i in range(3)]
    node["viaMore"] = 4
    review["owners"][0]["nodes"] = [f"model.s.m{i}" for i in range(12)]
    markdown = render_markdown(review)
    assert "Columns `c0`" in markdown and "and 3 more" in markdown
    assert "from `m.c0`, `m.c1` and 5 more" in markdown
    assert "and 2 more |" in markdown


def test_a_model_level_hit_with_columns_shows_both():
    review = minimal()
    review["impacted"][0].update(reach="model", reason="why")
    assert "Model level: why. Column `y`" in render_markdown(review)
    review["impacted"][0].update(via=[], reason=None, columns=[])
    assert "| Model level | inferred | compiled SQL |" in render_markdown(review)


def test_the_text_is_stable_json_serialisable_input():
    # The server sends the review over JSON; the text it renders must not depend on that
    review = minimal()
    assert render_markdown(json.loads(json.dumps(review))) == render_markdown(review)


# Sections by tool (task 7.7, design_next_phase section 7.5)

EVERY_SECTION = Path(__file__).parents[1] / "fixtures" / "review" / "every-section.md"


def hit(node_id, kind, name, tool=None, subkind=None, **fields):
    """An impacted row, of any kind and tool."""
    return {
        "id": node_id,
        "kind": kind,
        "name": name,
        "owner": None,
        "file": None,
        "depth": 2,
        "reach": "model",
        "confidence": "declared",
        "origins": ["annotation"],
        "columns": [],
        "reason": None,
        "via": [],
        "viaMore": 0,
        "tool": tool,
        "subkind": subkind,
        "pipeline": None,
        **fields,
    }


def task(node_id, name, tool, pipeline, **fields):
    detail = {
        "tool": tool,
        "pipeline": pipeline,
        "operator": None,
        "how": ["dbt run"],
        "runs": ["b"],
        "runsMore": 0,
        "tasks": [],
        "tasksMore": 0,
        "after": [],
        "notes": [],
        "loads": [],
        "loadsMore": 0,
    }
    return hit(
        node_id, "task", name, tool, "task", confidence="heuristic", pipeline=detail, **fields
    )


def loader(node_id, name, tool, pipeline, loads, **fields):
    """A task that loads a changed source: an upstream row (LP-b1i)."""
    row = task(node_id, name, tool, pipeline, depth=1, **fields)
    row["pipeline"].update({"how": [], "runs": [], "loads": loads})
    return {**row, "confidence": "declared"}


def every_section():
    """A review with something in each section, from several tools."""
    review = minimal()
    review["impacted"] += [
        hit("exposure.s.dash", "exposure", "dash", owner="bi"),
        hit("metric.shop.revenue", "consumer", "revenue", "dbt_semantic", "metric"),
        task("airflow:daily.run_b", "run_b", "airflow", "daily", owner="etl"),
        task("dagster:nightly.load_b", "load_b", "dagster", "nightly"),
        hit(
            "looker:view.b",
            "consumer",
            "b",
            "looker",
            "view",
            reach="column",
            columns=["total", "id"],
            confidence="inferred",
            owner="bi",
        ),
        hit("tableau:finance/gl", "consumer", "gl", "tableau"),
    ]
    # A Dagster task that reads b and writes a source: what it loads is downstream too
    load_b = next(n for n in review["impacted"] if n["id"] == "dagster:nightly.load_b")
    load_b["pipeline"]["loads"] = ["raw_b"]
    review["upstream"] = [
        loader(
            "airflow:ingest.load_orders",
            "load_orders",
            "airflow",
            "ingest",
            ["raw_orders"],
            owner="platform",
            file="dags/ingest.py",
        )
    ]
    review["pipelines"] = [reader(), reader("dagster", paths=["defs.yaml"], files=2)]
    review["consumers"] = [
        reader("dbt_semantic"),
        reader("looker", paths=["**/*.lkml"], files=3),
        reader("powerbi", analysed=False, reason="no .SemanticModel folder was found"),
    ]
    review["owners"] += [
        {"owner": "bi", "nodes": ["exposure.s.dash", "looker:view.b"]},
        {"owner": "etl", "nodes": ["airflow:daily.run_b"]},
    ]
    review["unknowns"] += [
        {"subject": "airflow:backfill", "reference": "loop or factory", "reason": "a loop"},
        {"subject": "looker:view.b", "reference": "sql_table_name", "reason": "a Liquid template"},
        {"subject": "macros/m.sql", "reference": "changed file", "reason": "a macro"},
    ]
    review["summary"]["unknowns"] = len(review["unknowns"])
    return review


def test_every_section_in_the_design_s_order():
    markdown = render_markdown(every_section())
    assert markdown == EVERY_SECTION.read_text(encoding="utf-8"), (
        "the output changed: if that is intended, regenerate "
        "tests/fixtures/review/every-section.md and read the diff"
    )
    headings = re.findall(r"^#{2,4} .*$", markdown, flags=re.M)
    assert headings == [
        "## Change impact review: `shop`",
        "### Changed",
        "### Downstream impact",
        "#### Models (1)",
        "#### Exposures (1)",
        "#### Semantic layer (1)",
        "### Pipelines",
        "#### Airflow (1 task in 1 DAG)",
        "#### Dagster (1 task in 1 code location)",
        "### Consumers",
        "#### Looker (1)",
        "#### Power BI",
        "#### Tableau (1)",
        "### Upstream",
        "#### Airflow (1 task in 1 DAG)",
        "### Owners",
        "### Unknowns (4)",
        "#### dbt (2)",
        "#### Airflow (1)",
        "#### Looker (1)",
    ]
    # The semantic layer is counted as dbt's own nodes are, by what each is
    assert (
        "7 impacted (1 model, 1 exposure, 1 metric, 2 tasks (Airflow 1, Dagster 1), 2 consumers"
        in (markdown)
    )


@pytest.mark.parametrize(
    ("unlinked", "said"),
    [
        (1, "1 consumer reads only tables outside this dbt project, so it is not listed."),
        (3, "3 consumers read only tables outside this dbt project, so they are not listed."),
    ],
)
def test_consumers_of_other_tables_are_counted(unlinked, said):
    """A reader's consumers that read nothing of this dbt project (task 9.3), whether or not any of
    its consumers is impacted."""
    review = minimal(consumers=[reader("looker", files=4, unlinked=unlinked)])
    assert (
        "#### Looker\n\nNo consumer in the 4 files read uses a changed or downstream node.\n\n"
        f"{said}\n"
    ) in render_markdown(review)
    review = every_section()
    review["consumers"][1]["unlinked"] = unlinked
    boundary = BOUNDARIES["looker"]
    assert f"| `bi` |\n\n{boundary}\n\n{said}\n\n#### Power BI" in render_markdown(review)


def test_a_tools_boundary_is_said_whenever_it_has_rows():
    """Looker's (task 9.4): what lives only in the instance cannot be listed."""
    boundary = BOUNDARIES["looker"]
    assert boundary in render_markdown(every_section())
    review = minimal(consumers=[reader("looker", files=4)])
    assert boundary not in render_markdown(review)


def test_one_tool_s_long_list_is_cut_and_every_other_section_stays_whole():
    review = every_section()
    looker = next(n for n in review["impacted"] if n.get("tool") == "looker")
    review["impacted"] += [
        {**looker, "id": f"looker:view.v{i}", "name": f"view_{i}_" + "v" * 100} for i in range(3000)
    ]
    review["unknowns"] += [
        {"subject": f"looker:view.v{i}", "reference": "r" * 50, "reason": "why " * 50}
        for i in range(3000)
    ]
    whole = render_markdown(every_section())
    markdown = render_markdown(review)
    assert len(markdown) <= MAX_CHARS
    # Looker's rows and unknowns are cut, each with a count
    assert re.search(r"\n\.\.\.and \d+ more Looker consumers\.\n", markdown)
    assert re.search(r"\n\.\.\.and \d+ more unknowns\.\n", markdown)
    # Everything else is as it was without them, each section and each other tool's rows
    for section in ("#### Airflow (1 task in 1 DAG)", "#### Dagster", "#### Power BI"):
        start = whole.index(section)
        end = whole.index("\n\n#### ", start + 1)
        assert whole[start:end] in markdown, section
    for unknown in ("`airflow:backfill`", "`macros/m.sql`", "`model.s.b`"):
        assert unknown in markdown
    assert "### Owners" in markdown and "<details><summary>Other changed files" in markdown


def test_a_long_upstream_list_is_cut_on_its_own():
    """The Upstream section is cut like the others (design_next_phase section 7.5)."""
    review = every_section()
    row = review["upstream"][0]
    review["upstream"] = [
        {**row, "id": f"airflow:ingest.t{i}", "name": f"t{i}_" + "t" * 100} for i in range(3000)
    ]
    whole = render_markdown(every_section())
    markdown = render_markdown(review)
    assert len(markdown) <= MAX_CHARS
    assert re.search(r"\n\.\.\.and \d+ more Airflow tasks\.\n", markdown)
    start = whole.index("### Pipelines")
    assert whole[start : whole.index("### Upstream")] in markdown
    assert "3000 upstream" in markdown and "### Owners" in markdown


def test_an_upstream_row_s_tool_names_its_unknowns():
    """A tool no reader knows is still a tool when a row has it, upstream as downstream."""
    review = every_section()
    review["upstream"][0] = {**review["upstream"][0], "id": "stitch:tap.orders", "tool": "stitch"}
    review["unknowns"].append({"subject": "stitch:tap.orders", "reference": "r", "reason": "x"})
    review["summary"]["unknowns"] = len(review["unknowns"])
    markdown = render_markdown(review)
    assert "#### stitch (1 task in 1 pipeline)" in markdown
    assert "#### stitch (1)\n\n- `stitch:tap.orders`, `r`: x" in markdown


def test_upstream_rows_are_ordered_by_pipeline_whatever_order_they_come_in():
    """The review sorts its rows already; the Markdown keeps its own order, by pipeline, as the
    Pipelines section does, so the same loaders always read the same way."""
    review = every_section()
    review["upstream"] = [
        loader(f"airflow:{dag}.load", "load", "airflow", dag, [table])
        for dag, table in (("zeta", "raw_z"), ("alpha", "raw_a"))
    ]
    upstream = render_markdown(review).split("### Upstream", 1)[1]
    assert upstream.index("`alpha`") < upstream.index("`zeta`")


def test_each_row_of_a_table_is_written_once_however_many_numbers_are_tried():
    nodes = [{"name": str(n)} for n in range(10)]
    written = []
    rows = _first(nodes, lambda node: written.append(node["name"]) or node["name"])
    assert rows(5) == ["0", "1", "2", "3", "4"]
    assert rows(2) == ["0", "1"] and rows(0) == []
    assert rows(7) == ["0", "1", "2", "3", "4", "5", "6"]
    assert rows(100) == [node["name"] for node in nodes] == written


def test_the_longest_part_is_cut_first():
    review = minimal()
    row = review["impacted"][0]
    review["impacted"] = [
        {**row, "id": f"model.s.m{i}", "name": f"m{i}" + "m" * 100} for i in range(800)
    ] + [{**row, "id": f"exposure.s.e{i}", "kind": "exposure", "name": f"e{i}"} for i in range(80)]
    markdown = render_markdown(review)
    assert len(markdown) <= MAX_CHARS
    # The models are cut until the review fits; the shorter exposures table keeps every row
    assert re.search(r"\.\.\.and \d+ more models\.", markdown)
    assert "more exposures" not in markdown and "`e79`" in markdown


def dagster(subkind, name, kind="task", location="loc", **detail):
    """A Dagster row of the reader's: a definition, job, schedule or asset in a code location."""
    row = task(f"dagster:{location}.{name}", name, "dagster", location)
    row["pipeline"].update({"how": ["dbt, through Dagster"], **detail})
    fields = {"kind": kind, "subkind": subkind, "confidence": "inferred"}
    return {**row, **fields, "origins": ["dagster_defs"]}


def dagster_part(markdown: str) -> str:
    return markdown.split("#### Dagster")[1].split("\n\n### ")[0]


def cells(line: str) -> list[str]:
    return [cell.strip() for cell in split_cells(line)]


def test_dagster_s_rows_by_code_location_definitions_then_each_job_with_its_schedules():
    """Then the assets downstream, each row saying what it is (task 8.9)."""
    review = minimal()
    review["impacted"] += [
        dagster("asset", "features", how=["reads, as a Dagster asset"]),
        dagster("schedule", "early", "pipeline", job="b_job"),
        dagster("schedule", "daily", "pipeline", job="b_job", cron="0 6 * * *"),
        dagster("job", "b_job", "pipeline"),
        dagster("job", "a_job", "pipeline"),
        dagster("schedule", "a_job_schedule", "pipeline", job="a_job", cron="@hourly"),
        dagster("dbt_assets", "shop"),
        dagster("job", "other", "pipeline", location="another"),
    ]
    review["pipelines"] = [reader("dagster", paths=["."], files=2)]
    part = dagster_part(render_markdown(review))
    heading = " (1 dbt asset definition, 3 jobs, 3 schedules and 1 asset in 2 code locations)\n"
    assert part.startswith(heading)
    lines = part.splitlines()
    assert lines[2] == (
        "| Code location | Definition | What it has to do with this | Confidence | Evidence "
        "| Owner |"
    )
    rows = [cells(line)[:2] for line in lines[4:]]
    assert rows == [
        ["`another`", "job `other`"],
        ["`loc`", "dbt asset definition `shop`"],
        ["`loc`", "job `a_job`"],
        ["`loc`", "schedule `a_job_schedule`"],
        ["`loc`", "job `b_job`"],
        ["`loc`", "schedule `daily`"],
        ["`loc`", "schedule `early`"],
        ["`loc`", "asset `features`"],
    ]
    what = {cells(line)[1]: cells(line)[2] for line in lines[4:]}
    # A schedule names its job, and its cron when it has one
    assert what["schedule `daily`"] == "dbt, through Dagster: `b`; job `b_job`, `0 6 * * *`"
    assert what["schedule `early`"] == "dbt, through Dagster: `b`; job `b_job`"
    assert what["job `b_job`"] == "dbt, through Dagster: `b`"


@pytest.mark.parametrize("text", HOSTILE)
def test_a_schedule_s_job_and_cron_are_text_like_any_name(text):
    """They come from the workspace's definitions files, as names do (task 8.9)."""
    review = minimal()
    review["impacted"].append(
        dagster("schedule", text, "pipeline", location=text, job=text, cron=text)
    )
    review["pipelines"] = [reader("dagster", paths=["."], files=1)]
    markdown = render_markdown(review)
    assert_safe(markdown)
    rows = [line for line in dagster_part(markdown).splitlines()[4:] if line.strip()]
    assert len(rows) == 1 and len(split_cells(rows[0])) == 6, rows


def github(name, **detail):
    """A GitHub Actions workflow's job, as task 10.8's reader will give it, in ``dbt.yml``."""
    row = task(f"github_actions:dbt.yml.{name}", name, "github_actions", "dbt.yml")
    row["pipeline"].update(detail)
    return {**row, "subkind": "job", "origins": ["github_workflow"]}


def test_a_cron_is_shown_whatever_the_row_s_subkind():
    """A workflow's job runs on its workflow's cron, and has no job of its own to show it beside
    (LP-1wo, the final phases' L2). A Dagster schedule's stays beside its job."""
    review = minimal()
    review["impacted"] += [github("build", cron="0 6 * * *; 30 1 * * 1"), github("lint")]
    review["pipelines"] = [reader("github_actions", paths=[".github/workflows"])]
    part = render_markdown(review).split("#### GitHub Actions")[1].split("\n\n### ")[0]
    what = {cells(line)[1]: cells(line)[2] for line in part.splitlines()[4:] if line.strip()}
    assert what == {
        "`build`": "dbt run: `b`; cron `0 6 * * *; 30 1 * * 1`",
        "`lint`": "dbt run: `b`",
    }


@pytest.mark.parametrize("text", HOSTILE)
def test_a_cron_on_its_own_is_text_like_any_name(text):
    review = minimal()
    review["impacted"].append(github("build", cron=text))
    review["pipelines"] = [reader("github_actions", paths=[".github/workflows"])]
    markdown = render_markdown(review)
    assert_safe(markdown)
    part = markdown.split("#### GitHub Actions")[1].split("\n\n### ")[0]
    rows = [line for line in part.splitlines()[4:] if line.strip()]
    assert len(rows) == 1 and len(split_cells(rows[0])) == 6, rows


def test_dagster_rows_that_are_not_all_the_reader_s_are_tasks_as_before():
    """An annotation's task has no subkind of the reader's, so the part counts tasks."""
    review = minimal()
    review["impacted"] += [
        dagster("job", "a_job", "pipeline"),
        task("dagster:loc.load_b", "load_b", "dagster", "loc"),
    ]
    review["pipelines"] = [reader("dagster", paths=["."], files=2)]
    part = dagster_part(render_markdown(review))
    assert part.startswith(" (2 tasks in 1 code location)\n")
    lines = part.splitlines()
    assert lines[2].startswith("| Code location | Task |")
    # The reader's row still says what it is, after the annotation's in its code location
    assert [cells(line)[1] for line in lines[4:]] == ["`load_b`", "job `a_job`"]


def test_a_path_with_a_colon_is_dbt_s_unknown_and_an_unnamed_tool_is_its_own():
    review = minimal()
    review["impacted"].append(hit("acme_bi:report", "consumer", "report", "acme_bi"))
    review["unknowns"] = [
        {"subject": "odd:name.sql", "reference": "changed file", "reason": "a file"},
        {"subject": "acme_bi:report", "reference": "x", "reason": "a tool nobody named"},
        {"subject": "zzz:thing", "reference": "x", "reason": "no reader or row has zzz"},
    ]
    markdown = render_markdown(review)
    assert "#### dbt (2)" in markdown and "#### acme\\_bi (1)" in markdown
    # A tool this version does not name is shown as it is written, its consumers and unknowns too
    assert "### Consumers\n\n#### acme\\_bi (1)\n\n| Name |" in markdown


def test_an_exposure_and_the_dashboard_it_names_say_so():
    """Task 9.8: a row names its other self, an exposure on a dashboard's row, and a dashboard on
    an exposure's row when the change does not reach the dashboard."""
    exposure = {"id": "exposure.shop.sales", "name": "sales", "kind": "exposure", "tool": None}
    board = {
        "id": "lightdash:dashboard.sales",
        "name": "Sales",
        "kind": "consumer",
        "tool": "lightdash",
        "subkind": "dashboard",
    }
    review = minimal(
        impacted=[
            hit(
                "lightdash:dashboard.sales",
                "consumer",
                "Sales",
                "lightdash",
                "dashboard",
                sameAs=[{**exposure, "subkind": None}],
            ),
            hit("exposure.shop.old", "exposure", "old", sameAs=[board]),
        ],
        consumers=[reader("lightdash", files=2, consumers=1)],
    )
    markdown = render_markdown(review)
    assert "| `Sales` (dashboard; the dbt exposure `sales`) |" in markdown
    assert "| `old` (the Lightdash dashboard `Sales`) |" in markdown


def summary_with(tool: str, problems: list[str], analysed: bool = True) -> dict:
    return {
        "tool": tool,
        "analysed": analysed,
        "reason": None if analysed else "the files could not be read",
        "files": 1,
        "opaqueTasks": 0,
        "unlinked": 0,
        "problems": problems,
    }


def test_a_readers_problems_are_in_its_part():
    """LP-gi7: what a reader could not use, which no unknown says; the first five of them."""
    from lineagepilot_core.export.review_markdown import _consumers, _pipelines

    def text(parts) -> str:
        return "\n".join(line for part in parts for line in part.lines(100))

    problems = [f"problem {i}" for i in range(7)]
    airflow = text(_pipelines({"pipelines": [summary_with("airflow", problems)], "impacted": []}))
    assert "Problems:\n\n- problem 0\n" in airflow and "- problem 4\n- and 2 more" in airflow
    assert "problem 5" not in airflow
    looker = text(_consumers({"consumers": [summary_with("looker", ["a *b*"])], "impacted": []}))
    assert "Problems:\n\n- a \\*b\\*" in looker
    unread = {"pipelines": [summary_with("dagster", ["c"], analysed=False)], "impacted": []}
    assert "Not analysed: the files could not be read.\n\nProblems:\n\n- c" in text(
        _pipelines(unread)
    )
    assert "Problems" not in text(
        _pipelines({"pipelines": [summary_with("airflow", [])], "impacted": []})
    )


# The rows of a tool's pipelines, ordered and counted as the review page does (LP-m5a)

ROWS = json.loads((Path(__file__).parents[1] / "fixtures" / "review" / "rows.json").read_text())


@pytest.mark.parametrize("case", ROWS["cases"], ids=[c["name"] for c in ROWS["cases"]])
def test_a_tools_rows_are_ordered_and_counted_as_the_review_page_does(case):
    """The page checks the same cases (extension/webview/test/rows.test.ts)."""
    nodes = case["nodes"]
    assert [n["name"] for n in sorted(nodes, key=_row_order)] == case["order"]
    assert _what(nodes) == case["what"]
    assert _labelled(nodes) is case["labelled"]
    assert _groups(nodes) == case["in"]
    assert list(_headings(nodes)) == case["headings"]
    assert _listed(nodes) == case["listed"]


def test_a_tools_words_are_the_review_pages():
    """Task 10.9: what a row says it is, what it is the whole of, and what its files are called."""
    assert [_row_word(case) for case in ROWS["rowWords"]] == [c["text"] for c in ROWS["rowWords"]]
    for case in ROWS["whole"]:
        assert whole_word(case["tool"], case["subkind"]) == case["text"]
    for case in ROWS["files"]:
        assert file_word(case["tool"]) == case["text"]
    for case in ROWS["notListed"]:
        assert not_listed(case["tool"], case["count"]) == case["text"]


@pytest.mark.parametrize("case", ROWS["bundleTargets"], ids=lambda c: c["text"][:60])
def test_a_bundles_target_is_said_as_the_review_page_says_it(case):
    """Design D-o: the same cases as the page's."""
    assert bundle_target(case["name"], case["target"], case["reason"]) == case["text"]


def databricks(group, name, subkind, **detail):
    """A Databricks job's task, or a declarative pipeline's dataset."""
    row = task(f"databricks:{group}.{name}", name, "databricks", group)
    row["pipeline"].update(detail)
    return {**row, "subkind": subkind, "origins": ["databricks_bundle"]}


def databricks_part(review: dict) -> str:
    markdown = render_markdown(review)
    assert_safe(markdown)
    return markdown.split("#### Databricks")[1].split("\n\n### ")[0]


def bundle(name, target="dev", reason=None):
    return {"name": name, "target": target, "reason": reason}


def test_databricks_rows_are_by_bundle_and_job_and_name_the_target():
    """Task 10.9: a job's tasks, then a pipeline's datasets, each saying what it is (D-n), and
    the target the bundle was read with (D-o)."""
    review = minimal()
    review["impacted"] += [
        databricks("shop/pipeline/landing", "orders", "streaming_table"),
        databricks("shop/job/nightly", "build", "dbt_task"),
        databricks("shop/job/nightly", "report", "sql_task"),
    ]
    review["pipelines"] = [reader("databricks", files=4, bundles=[bundle("shop")])]
    part = databricks_part(review)
    assert part.startswith(" (2 tasks and 1 dataset in 1 job and 1 pipeline)\n")
    lines = part.splitlines()
    assert cells(lines[2])[:2] == ["Job or pipeline", "Task or dataset"]
    assert [cells(line)[:2] for line in lines[4:7]] == [
        ["`shop/job/nightly`", "`build`"],
        ["`shop/job/nightly`", "`report`"],
        ["`shop/pipeline/landing`", "streaming table `orders`"],
    ]
    assert lines[7:] == [
        "",
        "Bundle `shop` is read with its target `dev`, which the Databricks CLI picks when none is "
        "named.",
    ]


def test_with_no_rows_the_target_is_still_named():
    """Without it, "no task runs it" could be another target's answer, and nothing would say so."""
    review = minimal()
    why = "none of its targets (dev, prod) is marked default: true"
    review["pipelines"] = [reader("databricks", files=2, bundles=[bundle("shop", None, why)])]
    part = databricks_part(review)
    assert "No task in the 2 bundle files read runs a changed or downstream node." in part
    assert f"Bundle `shop` is read with no target: {why}." in part


def test_only_the_first_bundles_are_named():
    review = minimal()
    bundles = [bundle(f"b{i}") for i in range(7)]
    review["pipelines"] = [reader("databricks", files=9, bundles=bundles)]
    part = databricks_part(review)
    assert part.count("is read with") == 5 and part.endswith("...and 2 more bundles.")
    review["pipelines"] = [reader("databricks", files=9, bundles=bundles[:6])]
    assert databricks_part(review).endswith("...and 1 more bundle.")


@pytest.mark.parametrize("text", HOSTILE)
def test_a_bundle_s_name_and_target_are_text_like_any_name(text):
    review = minimal()
    bundles = [bundle(text, text), bundle("b", None, text)]
    review["pipelines"] = [reader("databricks", files=1, bundles=bundles)]
    assert "#### Databricks" in render_markdown(review)
    databricks_part(review)


def test_a_changed_dataset_says_the_pipeline_it_is_in_and_a_task_its_job():
    review = minimal()
    review["changedNodes"] = [
        changed_task(
            f"databricks:{group}.{name}", name, tool="databricks", subkind=subkind, pipeline=group
        )
        for group, name, subkind in (
            ("shop/job/nightly", "build", "dbt_task"),
            ("shop/pipeline/landing", "orders", "view"),
        )
    ]
    changed = render_markdown(review).split("### Changed")[1].split("\n### ")[0]
    assert "  - job `shop/job/nightly`; " in changed
    assert "  - pipeline `shop/pipeline/landing`; " in changed


def test_a_tools_unread_tasks_are_called_what_its_rows_are():
    review = minimal()
    review["pipelines"] = [reader("github_actions", files=3, opaqueTasks=1), reader(opaqueTasks=2)]
    markdown = render_markdown(review)
    assert "No job in the 3 workflow files read runs" in markdown
    assert (
        "\n\n1 job could not be read and does not mention dbt, so it is not listed.\n" in markdown
    )
    assert "2 tasks could not be read and do not mention dbt" in markdown


@pytest.mark.parametrize("case", ROWS["pullRequestOnly"], ids=lambda c: str(c["text"])[:60])
def test_what_runs_on_pull_requests_only_is_counted_as_the_review_page_does(case):
    """Design D-p: the same cases as the page's."""
    assert pull_request_only(case["tool"], case["runs"], case["mayRun"]) == case["text"]


@pytest.mark.parametrize(
    ("runs", "may_run", "rows", "nothing_runs_it"),
    [(2, 0, False, False), (0, 1, False, True), (1, 1, True, False), (0, 0, False, True)],
)
def test_a_tools_part_counts_what_runs_on_pull_requests_only(runs, may_run, rows, nothing_runs_it):
    """With no rows, "no task runs it" is said only where that is so."""
    review = minimal()
    review["impacted"] += [github("build")] if rows else []
    summary = reader("github_actions", paths=["."], files=3)
    if runs or may_run:
        summary["pullRequestOnly"] = {"runs": runs, "mayRun": may_run}
    review["pipelines"] = [summary]
    markdown = render_markdown(review)
    assert_safe(markdown)
    part = markdown.split("#### GitHub Actions")[1].split("\n\n### ")[0]
    counted = pull_request_only("github_actions", runs, may_run)
    assert (counted in part) if counted else ("pull requests" not in part)
    nothing = "No job in the 3 workflow files read runs a changed or downstream node."
    assert (nothing in part) is nothing_runs_it
    assert ("| Workflow | Job |" in part) is rows


def changed_task(node_id, name, kind="task", subkind="task", tool="airflow", **detail):
    """A changed node of a tool, a DAG file's task by default, with its own detail (U3)."""
    pipeline = {**task(node_id, name, tool, "daily")["pipeline"], **detail}
    return {
        "id": node_id,
        "kind": kind,
        "name": name,
        "owner": None,
        "status": "modified",
        "files": [{"path": "../dags/daily.py", "status": "modified", "role": "definition"}],
        "columns": {
            "state": "not_compared",
            "baseline": "none",
            "added": [],
            "removed": [],
            "typeChanged": [],
            "reason": "a change to Airflow's files is followed as a whole",
            "stale": False,
        },
        "tool": tool,
        "subkind": subkind,
        "pipeline": pipeline if kind in ("task", "pipeline") else None,
    }


def test_a_changed_task_says_what_it_is_and_what_it_runs_follows_and_loads():
    """LP-o59: a changed DAG file lists its tasks, each with what it touches."""
    review = minimal(impacted=[], owners=[], pipelines=[reader(files=2)])
    review["changedNodes"] = [
        changed_task(
            "airflow:daily.marts",
            "marts",
            subkind="task_group",
            how=["dbt, through Cosmos"],
            runs=["a", "b", "c", "d", "e", "f"],
            runsMore=2,
            tasks=["marts.a_run"],
        ),
        changed_task("airflow:daily.load", "load", how=[], runs=[], after=["marts"], loads=["raw"]),
        changed_task("airflow:daily", "daily", kind="pipeline", subkind="dag", how=[], runs=[]),
        changed_task("looker:view.v", "v", kind="consumer", subkind="view", tool="looker"),
        changed_task(
            "dagster:loc/job/nightly", "nightly", kind="pipeline", subkind="job", tool="dagster"
        ),
        changed_task("metric.s.m", "m", kind="consumer", subkind="metric", tool="dbt_semantic"),
    ]
    lines = render_markdown(review).splitlines()
    marts = lines.index("- `marts` (Airflow task group, modified): `../dags/daily.py`")
    assert lines[marts + 1] == (
        "  - DAG `daily`; dbt, through Cosmos: `a`, `b`, `c`, `d`, `e` and 3 more; "
        "Tasks Cosmos should render: `marts.a_run`"
    )
    load = lines.index("- `load` (Airflow task, modified): `../dags/daily.py`")
    assert lines[load + 1] == "  - DAG `daily`; runs after `marts`; loads `raw`"
    # A DAG is not said to be in itself, and has nothing more to say
    dag = lines.index("- `daily` (Airflow DAG, modified): `../dags/daily.py`")
    assert not lines[dag + 1].startswith("  - ")
    assert "- `v` (Looker view, modified): `../dags/daily.py`" in lines
    # Dagster's rows are grouped by code location, and a job is in one too
    job = lines.index("- `nightly` (Dagster job, modified): `../dags/daily.py`")
    assert lines[job + 1] == "  - code location `daily`; dbt run: `b`"
    # The semantic layer's nodes are dbt's own, named as before
    assert "- `m` (consumer, modified): `../dags/daily.py`" in lines
    # Its part does not say that no task touches the change, when its own did
    assert "No other task in the 2 DAG files read runs a changed or downstream node." in lines


def test_a_tool_with_nothing_changed_says_no_task_as_before():
    review = minimal(impacted=[], owners=[], pipelines=[reader(files=2)])
    assert "No task in the 2 DAG files read runs a changed or downstream node." in (
        render_markdown(review).splitlines()
    )


@pytest.mark.parametrize("text", HOSTILE)
def test_a_changed_tasks_names_cannot_escape_their_code_spans(text):
    review = minimal()
    review["changedNodes"].append(
        changed_task(
            "airflow:x",
            text,
            subkind=text,
            tool=text,
            how=[text],
            runs=[text],
            after=[text],
            loads=[text],
            tasks=[text],
            job=text,
            cron=text,
        )
    )
    review["changedNodes"][-1]["pipeline"]["pipeline"] = text
    assert_safe(render_markdown(review))
