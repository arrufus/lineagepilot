"""Measure the language server against the design's budgets, end to end over stdio, with every
reader turned on (design section 11; design_next_phase section 8.2, task 7.10; LP-rpj).

Usage, from packages/lsp, on macOS or Linux:

    uv run python scripts/server_budgets.py ARTIFACTS [--readers airflow,dagster,...] [--check]
        [--unknown-jobs]

ARTIFACTS is a folder with a manifest.json and a catalog.json. The 5,000-model synthetic project
comes from spike S2 (spikes/s2-parse-perf, scripts/gen_project.py and build_manifests.py).

A throwaway dbt project points at the artifacts, with every node's files. Each workload in READERS
then gives the project heavy work of its own. The server's readers are given their workload's
folder as their paths setting (FOLDERS); a reader not chosen is given none, so it reads nothing.

- airflow: 51 DAG files: a Cosmos DAG over every model, and 2,000 shell tasks, each with its own
  selector.
- dbt_semantic: a semantic layer in the manifest, in the shape dbt writes it: a semantic model on
  every mart, with an entity, dimensions and measures from its columns (one dimension an
  expression, for sqlglot to read); a metric for each measure, the first filtered on that
  dimension; a ratio for each pair of marts; and a saved query, with an export, for each ten.
  Measured apart too: how long reading and linking it take, in this process.
- dagster: 10 code locations, each a definitions file with a dbt asset definition over a tenth of
  the model folders, 200 jobs that each select a model and what is downstream of it, each on a
  schedule, and an asset that reads each of its marts. With --unknown-jobs, each definition
  selects its models by name, past the reader's limit on a selector's length, so the definitions,
  jobs and schedules are about 4,000 unknowns, which every impact lists (LP-y3w).
- databricks: a Databricks Asset Bundle of 200 jobs over 10 resource files, each a dbt task that
  builds a model and what is downstream of it, on a schedule; after each mart's, a SQL task that
  reads the mart's table by its full name; and a Spark Declarative Pipeline over those marts in
  each file, with two datasets on each, and one that loads every source.
- github_actions: 50 GitHub Actions workflows, each on a schedule, with 4 jobs that each build a
  model and what is downstream of it, and one after them that runs dbt through a composite action
  or a reusable workflow; and one that runs on pull requests only and builds every model.
- dlt: a dlt pipeline for each source of the manifest, whose dataset is the source's schema, with
  a resource for each of its tables, the first named with apply_hints; after its load, dlt's dbt
  runner runs what is downstream of the source.
- meltano: a Meltano project with an extractor for each source of the manifest, which selects its
  tables and loads into the source's schema, one loader for the manifest's adapter, and a job for
  each extractor, on a schedule, whose dbt utility then runs what is downstream of the source.
- openlineage: OpenLineage files as a team commits a run's events: a file for each source of the
  manifest, with each of its tables loaded by a job, a task of the source's pipeline, whose START
  and COMPLETE events name the table in Postgres' naming; and a job event of a job that reads
  every mart.
- looker: a view on every mart, by its full name, with a dimension on each column and measures on
  its numbers; an explore on each, joining the next mart; 100 LookML dashboards of 10 elements.
- lightdash: every mart a Lightdash table through the manifest's meta, with metrics on its
  numbers, a join and a metric of its own; 2,000 charts and 200 dashboards as code.
- powerbi: 10 Power BI Projects, each a semantic model in TMDL with a tenth of the marts as
  tables, read through SQL Server navigation with a column renamed, and a report in PBIR of 20
  pages of 10 visuals.

The server is started cold (empty cache) and then warm, and timed from process start to each
stage: lineage ready, and each reader linked on the full graph. A cold start links each reader
first on the model-level graph and then again, from the same scan, on the full graph, and says it
is scanning until it has: only the second counts (LP-xfyd). From "ready" until every reader has
finished,
CodeLens and impact are asked for one after the other, which is what a user waits for while the
readers' scans are taken in and linked. Once all is settled, CodeLens and impact are timed again;
then Change Impact Reviews of 1, 10 and 100 changed models (staging models first, which have the
most downstream), and one against a baseline manifest, the same manifest here, which costs a read
in a child process the first time. The server records its own peak resident memory (SERVER), on
macOS as on Linux.

The budgets checked (BUDGETS): warm start within 1 s; CodeLens within 100 ms at p95, and impact
and a review of 100 changed models within 300 ms, with every reader on, both while the readers
read and link and after; CodeLens on the semantic layer's YAML within 100 ms at p95 too, when
dbt_semantic is on; the server within 500 MB at its peak. With --check, the script exits 1
if one is missed, or if a reader linked nothing or left unknowns, so did not read its workload
whole. A phase that adds a reader adds its workload to READERS and FOLDERS.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import shutil
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from lineagepilot_core.readers import registry
from lsprotocol import types
from pygls.lsp.client import BaseLanguageClient
from pygls.protocol.json_rpc import JsonRPCResponseMessage

from lineagepilot_lsp.server import converter


def client_converter():
    c = converter()
    c.register_structure_hook(JsonRPCResponseMessage, lambda obj, cls: cls(**obj))
    return c


# The server, started so that it keeps its own peak resident memory in a file, in bytes: the
# server's alone, not its children's, and its peak on macOS as on Linux. ru_maxrss never falls, so
# the last value written is the peak; the file is written every 0.1 s and once more at exit.
SERVER = """
import atexit, resource, runpy, sys, threading, time
out = sys.argv.pop(1)
def keep():
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    with open(out, "w") as f:
        f.write(str(peak if sys.platform == "darwin" else peak * 1024))
def every():
    while True:
        keep()
        time.sleep(0.1)
threading.Thread(target=every, daemon=True).start()
atexit.register(keep)
runpy.run_module("lineagepilot_lsp", run_name="__main__", alter_sys=True)
"""


def p95_ms(times: list[float]) -> float | None:
    return round(sorted(times)[int(len(times) * 0.95)] * 1000, 2) if times else None


def probes_of(project: Path) -> tuple[list[str], list[str]]:
    """What to ask the server about while its readers read: model files, and sources."""
    manifest = json.loads((project / "target" / "manifest.json").read_bytes())
    models = sorted(
        n["original_file_path"]
        for n in manifest["nodes"].values()
        if n["resource_type"] == "model" and n.get("original_file_path")
    )
    return [(project / m).as_uri() for m in models[::50]], sorted(manifest["sources"])[:20]


def on_full_graph(update: dict[str, Any]) -> bool:
    """A status of the full graph: column lineage is done and nothing is being indexed."""
    return update["columnLineage"] == "done" and not update["indexing"]


def reader_done(update: dict[str, Any], tool: str) -> bool:
    return any(r["tool"] == tool and r["stage"] in ("done", "failed") for r in update["readers"])


def read_whole(updates: list[tuple[float, dict[str, Any]]]) -> bool:
    """Whether every reader has linked on the full graph, or failed. In a cold start each links
    first on the model-level graph, then again on the full graph from the same scan, and is said
    to be scanning until it has: a status from the first does not count (LP-xfyd)."""
    return any(
        on_full_graph(u) and u["readers"] and all(reader_done(u, r["tool"]) for r in u["readers"])
        for _, u in updates
    )


def linked_at(updates: list[tuple[float, dict[str, Any]]], tool: str) -> float:
    """When a reader had linked on the full graph, or failed (LP-xfyd)."""
    return next(t for t, u in updates if on_full_graph(u) and reader_done(u, tool))


async def while_reading(
    client: BaseLanguageClient, probes: tuple[list[str], list[str]], done: Callable[[], bool]
) -> tuple[list[float], list[float]]:
    """CodeLens and impact, one after the other, until every reader has finished: what a user
    waits for while the readers' scans are taken in and linked."""
    files, sources = probes
    lenses: list[float] = []
    impacts: list[float] = []
    i = 0
    while files and not done():
        t = time.perf_counter()
        await client.protocol.send_request_async(
            types.TEXT_DOCUMENT_CODE_LENS,
            types.CodeLensParams(
                text_document=types.TextDocumentIdentifier(uri=files[i % len(files)])
            ),
        )
        lenses.append(time.perf_counter() - t)
        if sources:
            t = time.perf_counter()
            await client.protocol.send_request_async(
                "lineage/impact", {"targets": [sources[i % len(sources)]]}
            )
            impacts.append(time.perf_counter() - t)
        i += 1
    return lenses, impacts


# The readers, each with a workload and what to measure


def prepare_airflow(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """DAG files, as a project with Airflow has: a Cosmos DAG over every model, and shell tasks.
    The Cosmos DAG names the project where it is, as a local Airflow does. (A container path,
    as Phase 5 wrote, matches no project here: the project is the workspace's root, which has no
    folder names to match. So until LP-rpj, that DAG linked nothing.)"""
    dags = project / "dags"
    dags.mkdir()
    (dags / "everything.py").write_text(
        "from cosmos import DbtDag, ProjectConfig\n"
        "# airflow dag\n"
        'DbtDag(dag_id="everything", '
        f"project_config=ProjectConfig({os.path.realpath(project)!r}))\n"
    )
    names = sorted(n["name"] for n in manifest["nodes"].values() if n["resource_type"] == "model")
    for number in range(50):
        (dags / f"shell_{number}.py").write_text(
            "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\n"
            f'with DAG("shell_{number}") as dag:\n'
            + "".join(
                f'    BashOperator(task_id="t{i}", bash_command="dbt run --select '
                f'{names[(number * 40 + i) % len(names)]}+")\n'
                for i in range(40)
            )
        )
    return {"dag_files": 51, "shell_tasks": 2000, "cosmos_dags": 1}


_NUMERIC = ("INT", "DOUBLE", "DECIMAL", "FLOAT", "NUMERIC", "REAL")
_TIME = ("DATE", "TIMESTAMP")


def prepare_semantic(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """A semantic layer on every mart, added to the manifest as dbt writes one."""
    catalog = json.loads((project / "target" / "catalog.json").read_text())["nodes"]
    package = manifest["metadata"].get("project_name") or "synthetic"
    semantic_models: dict[str, Any] = {}
    metrics: dict[str, Any] = {}
    queries: dict[str, Any] = {}
    marts = sorted(
        uid
        for uid, n in manifest["nodes"].items()
        if n["resource_type"] == "model" and "/marts/" in f"/{n.get('original_file_path', '')}"
    )
    measures_of: list[tuple[str, str]] = []  # (metric uid, semantic model uid), one per mart
    for uid in marts:
        node = manifest["nodes"][uid]
        types_of = {
            c.lower(): str(info.get("type") or "").upper()
            for c, info in catalog.get(uid, {}).get("columns", {}).items()
        }
        columns = [c for c in node.get("columns", {}) if c.lower() in types_of]
        keys = [c for c in columns if c.endswith(("_id", "_key"))]
        numbers = [c for c in columns if types_of[c.lower()].startswith(_NUMERIC) and c not in keys]
        times = [c for c in columns if types_of[c.lower()].startswith(_TIME)]
        texts = [c for c in columns if types_of[c.lower()].startswith("VARCHAR")]
        if not keys or not numbers:
            continue
        # MetricFlow's names have no double underscore: it joins an entity to a dimension. One
        # file for each folder of marts, as a project keeps its semantic YAML beside its models
        name = node["name"].replace("__", "_")
        path = f"{os.path.dirname(node['original_file_path'])}/_semantic.yml"
        entity = f"{name}_entity"
        dimensions = [
            {"name": t, "type": "time", "type_params": {"time_granularity": "day"}, "expr": None}
            for t in times[:1]
        ] + [
            {"name": t, "type": "categorical", "type_params": None, "expr": None} for t in texts[:2]
        ]
        # One dimension from an expression, as real projects bucket a number
        dimensions.append(
            {
                "name": f"{numbers[0]}_band",
                "type": "categorical",
                "type_params": None,
                "expr": f"case when {numbers[0]} >= 100 then 'high' else 'low' end",
            }
        )
        # A measure's name is unique in the project, so it names its column in expr. The
        # dimensions above read the columns of their own names.
        measures = [{"name": f"{name}_{c}", "agg": "sum", "expr": c} for c in numbers[:3]]
        sm_id = f"semantic_model.{package}.{name}"
        semantic_models[sm_id] = {
            "name": name,
            "resource_type": "semantic_model",
            "package_name": package,
            "original_file_path": path,
            "unique_id": sm_id,
            "model": f"ref('{node['name']}')",
            "description": f"{name}, for the semantic layer.",
            "entities": [{"name": entity, "type": "primary", "expr": keys[0]}],
            "dimensions": dimensions,
            "measures": measures,
            "depends_on": {"macros": [], "nodes": [uid]},
            "config": {"enabled": True, "group": None, "meta": {"owner": "semantic-team"}},
            "group": None,
        }
        for i, measure in enumerate(measures):
            metric_id = f"metric.{package}.{measure['name']}"
            where = None
            if i == 0:  # filtered on the expression dimension
                band = f"{entity}__{numbers[0]}_band"
                where = {
                    "where_filters": [
                        {"where_sql_template": f"{{{{ Dimension('{band}') }}}} = 'high'"}
                    ]
                }
            metrics[metric_id] = {
                "name": measure["name"],
                "resource_type": "metric",
                "package_name": package,
                "original_file_path": path,
                "unique_id": metric_id,
                "label": measure["name"],
                "type": "simple",
                "type_params": {"measure": {"name": measure["name"], "filter": None}},
                "filter": where,
                "depends_on": {"macros": [], "nodes": [sm_id]},
                "config": {"enabled": True, "group": None, "meta": {}},
                "meta": {},
                "tags": [],
            }
        measures_of.append((f"metric.{package}.{measures[0]['name']}", sm_id))
    for i in range(0, len(measures_of) - 1, 2):
        (first, _), (second, _) = measures_of[i], measures_of[i + 1]
        ratio = f"metric.{package}.ratio_{i}"
        metrics[ratio] = {
            "name": f"ratio_{i}",
            "resource_type": "metric",
            "package_name": package,
            "original_file_path": SHARED_METRICS,
            "unique_id": ratio,
            "label": f"ratio {i}",
            "type": "ratio",
            "type_params": {
                "numerator": {"name": metrics[first]["name"]},
                "denominator": {"name": metrics[second]["name"]},
            },
            "filter": None,
            "depends_on": {"macros": [], "nodes": [first, second]},
            "config": {"enabled": True, "group": None, "meta": {}},
            "meta": {},
            "tags": [],
        }
    for i in range(0, len(measures_of), 10):
        chosen = measures_of[i : i + 10]
        query = f"saved_query.{package}.query_{i}"
        entity = semantic_models[chosen[0][1]]["entities"][0]["name"]
        band = semantic_models[chosen[0][1]]["dimensions"][-1]["name"]
        queries[query] = {
            "name": f"query_{i}",
            "resource_type": "saved_query",
            "package_name": package,
            "original_file_path": SHARED_METRICS,
            "unique_id": query,
            "query_params": {
                "metrics": [metrics[m]["name"] for m, _ in chosen],
                "group_by": [
                    "TimeDimension('metric_time', 'week')",
                    f"Dimension('{entity}__{band}')",
                ],
                "where": None,
            },
            "exports": [
                {
                    "name": f"query_{i}",
                    "config": {
                        "export_as": "table",
                        "schema_name": "exports",
                        "alias": f"query_{i}",
                    },
                }
            ],
            "depends_on": {"macros": [], "nodes": [m for m, _ in chosen]},
            "config": {"enabled": True, "group": "operations", "meta": {}},
            "group": "operations",
        }
    manifest["semantic_models"] = semantic_models
    manifest["metrics"] = metrics
    manifest["saved_queries"] = queries
    files = write_semantic_yaml(project, [semantic_models, metrics, queries])
    return {
        "semantic_models": len(semantic_models),
        "metrics": len(metrics),
        "saved_queries": len(queries),
        "yaml_files": len(files),
        "yaml_mb": round(sum(files.values()) / 1e6, 2),
    }


# Where the ratios and saved queries are defined, apart from the marts
SHARED_METRICS = "models/marts/_metrics.yml"
# What a YAML entry holds, by section: the manifest's fields a person writes
_WRITTEN = {
    "semantic_models": ("name", "description", "model", "entities", "dimensions", "measures"),
    "metrics": ("name", "label", "type", "type_params", "filter"),
    "saved_queries": ("name", "query_params", "exports", "config"),
}


def write_semantic_yaml(project: Path, sections: list[dict[str, Any]]) -> dict[str, int]:
    """The YAML the semantic layer is written in, as a person would write it, so that finding
    where each node is costs what it would in a real project. The sizes of the files, by path."""
    import yaml

    by_file: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for section, entries in zip(_WRITTEN, sections, strict=True):
        for entry in entries.values():
            written = {k: entry[k] for k in _WRITTEN[section] if entry.get(k) is not None}
            by_file.setdefault(entry["original_file_path"], {}).setdefault(section, []).append(
                written
            )
    sizes = {}
    for path, body in sorted(by_file.items()):
        text = yaml.safe_dump({"version": 2, **body}, sort_keys=False)
        (project / path).parent.mkdir(parents=True, exist_ok=True)
        (project / path).write_text(text)
        sizes[path] = len(text)
    return sizes


def marts_of(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    """The manifest's marts, in a fixed order: what tools downstream of dbt read. Of a versioned
    model, its latest version only: a tool names the model once, and the readers refuse a view
    or an explore defined twice."""
    return [
        node
        for node in (manifest["nodes"][uid] for uid in sorted(manifest["nodes"]))
        if node["resource_type"] == "model"
        and "/marts/" in f"/{node.get('original_file_path', '')}"
        and (node.get("version") is None or str(node["version"]) == str(node.get("latest_version")))
    ]


def columns_of(project: Path) -> Callable[[dict[str, Any]], list[tuple[str, str]]]:
    """A node's columns as the catalog has them, with their types, in the catalog's order."""
    catalog = json.loads((project / "target" / "catalog.json").read_text())["nodes"]

    def of(node: dict[str, Any]) -> list[tuple[str, str]]:
        found = catalog.get(node["unique_id"], {}).get("columns", {}).values()
        ordered = sorted(found, key=lambda c: c.get("index") or 0)
        return [(c["name"], str(c.get("type") or "").upper()) for c in ordered]

    return of


def relation(node: dict[str, Any]) -> tuple[str, str, str]:
    return node["database"], node["schema"], node.get("alias") or node["name"]


def is_number(kind: str) -> bool:
    return kind.startswith(_NUMERIC)


# Dagster: code locations, each a definitions file
DAGSTER_LOCATIONS = 10
DAGSTER_JOBS = 200  # in each location, each with a selector of its own
# With --unknown-jobs, each dbt asset definition selects its models by name, past the reader's
# limit on a selector's length: every definition, job and schedule is an unknown (LP-y3w)
UNKNOWN_JOBS = False


def prepare_dagster(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Dagster code locations, as a project with Dagster has them. Each has a dbt asset definition
    over a tenth of the model folders, chosen by path (500 names would pass the reader's limit on
    a selector's length); jobs that each run a model and what is downstream of it, by a dbt
    selector, each on a schedule; and an asset that reads each of its marts."""
    folder = project / "dagster"
    folder.mkdir()
    in_folder: dict[str, set[str]] = {}
    nodes_named: dict[str, int] = {}
    for node in manifest["nodes"].values():
        if node["resource_type"] == "model" and node.get("original_file_path"):
            parent = os.path.dirname(node["original_file_path"])
            in_folder.setdefault(parent, set()).add(node["name"])
            nodes_named[node["name"]] = nodes_named.get(node["name"], 0) + 1
    folders = sorted(in_folder)
    # A versioned model's name is a node for each version, which the reader leaves unknown
    # (LP-zju): an asset reads only a mart that has one
    marts = {n["name"] for n in marts_of(manifest) if nodes_named[n["name"]] == 1}
    entries, jobs, downstream = [], 0, 0
    for k in range(DAGSTER_LOCATIONS):
        chosen = folders[k::DAGSTER_LOCATIONS]
        if not chosen:
            continue
        chunk = sorted({name for f in chosen for name in in_folder[f]})
        select = " ".join(chunk if UNKNOWN_JOBS else (f"path:{f}" for f in chosen))
        lines = [
            "from pathlib import Path\n",
            "from dagster import Definitions, ScheduleDefinition, asset, define_asset_job",
            "from dagster_dbt import (",
            "    DbtCliResource, DbtProject, build_dbt_asset_selection, dbt_assets,",
            "    get_asset_key_for_model,",
            ")\n",
            "project = DbtProject(project_dir=Path(__file__).parent.parent)\n",
            f'@dbt_assets(manifest=project.manifest_path, select="{select}")',
            "def dbt_models(context, dbt: DbtCliResource):",
            '    yield from dbt.cli(["build"], context=context).stream()\n',
        ]
        names = []
        for i, name in enumerate(chunk[:DAGSTER_JOBS]):
            lines += [
                f'job_{i} = define_asset_job("job_{k}_{i}", selection=build_dbt_asset_selection('
                f'[dbt_models], dbt_select="{name}+"))',
                f'schedule_{i} = ScheduleDefinition(job=job_{i}, cron_schedule="0 {i % 24} * * *")',
            ]
            names.append(i)
        exports = [name for name in chunk if name in marts]
        for j, name in enumerate(exports):
            lines += [
                f'\n@asset(deps=[get_asset_key_for_model([dbt_models], "{name}")])',
                f"def export_{j}() -> None:",
                f'    """Sends {name} to the team that reads it."""',
            ]
        lines.append(
            "\ndefs = Definitions(\n"
            f"    assets=[dbt_models, {', '.join(f'export_{j}' for j in range(len(exports)))}],\n"
            f"    jobs=[{', '.join(f'job_{i}' for i in names)}],\n"
            f"    schedules=[{', '.join(f'schedule_{i}' for i in names)}],\n"
            ")"
        )
        (folder / f"location_{k}.py").write_text("\n".join(lines) + "\n")
        entries.append(
            f"  - python_file:\n      relative_path: location_{k}.py\n"
            f"      location_name: location_{k}\n"
        )
        jobs += len(names)
        downstream += len(exports)
    (folder / "workspace.yaml").write_text("load_from:\n" + "".join(entries))
    return {
        "locations": len(entries),
        "jobs": jobs,
        "schedules": jobs,
        "downstream_assets": downstream,
        **({"all_unknown": True} if UNKNOWN_JOBS else {}),
    }


# Databricks: jobs over the models, in so many resource files
DATABRICKS_JOBS, DATABRICKS_FILES = 200, 10


def prepare_databricks(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """A Databricks Asset Bundle, as a project that runs dbt on Databricks has one: jobs that each
    build a model and what is downstream of it, with a dbt task on a schedule, the marts first;
    after each mart's, a SQL task that reads the mart's table by its full name. Spark Declarative
    Pipelines, one for each file of jobs, read the same marts, a dataset on each and another on
    that, every other pipeline in Python; and one more loads every source, in SQL."""
    folder = project / "databricks"
    (folder / "resources").mkdir(parents=True)
    (folder / "src").mkdir()
    (folder / "databricks.yml").write_text(
        "bundle:\n  name: workload\ninclude:\n  - resources/*.yml\n"
        "targets:\n  dev:\n    default: true\n"
    )
    marts = {node["name"]: node for node in marts_of(manifest)}
    models = {n["name"] for n in manifest["nodes"].values() if n["resource_type"] == "model"}
    chosen = [*sorted(marts), *sorted(models - set(marts))][:DATABRICKS_JOBS]
    files: list[list[str]] = [[] for _ in range(DATABRICKS_FILES)]
    sql: dict[str, list[str]] = {}
    python: dict[str, list[str]] = {}
    reports = 0
    for i, name in enumerate(chosen):
        lines = [
            f"    job_{i}:",
            f"      name: build {name}",
            "      schedule:",
            f'        quartz_cron_expression: "0 0 {i % 24} * * ?"',
            "        timezone_id: UTC",
            "      tasks:",
            "        - task_key: build",
            "          dbt_task:",
            "            project_directory: ../..",
            f'            commands: ["dbt build --select {name}+"]',
        ]
        if name in marts:
            database, schema, table = relation(marts[name])
            (folder / "src" / f"report_{i}.sql").write_text(
                f"SELECT * FROM {database}.{schema}.{table}\n"
            )
            lines += [
                "        - task_key: report",
                "          depends_on: [{task_key: build}]",
                "          sql_task:",
                "            warehouse_id: reports",
                f"            file: {{path: ../src/report_{i}.sql}}",
            ]
            reports += 1
            k = i % DATABRICKS_FILES
            if k % 2:
                python.setdefault(f"marts_{k}", []).extend(
                    (
                        f"@dp.materialized_view\ndef {name}_now():\n"
                        f'    return spark.read.table("{database}.{schema}.{table}")',
                        f"@dp.materialized_view\ndef {name}_top():\n"
                        f'    return spark.read.table("{name}_now").limit(100)',
                    )
                )
            else:
                sql.setdefault(f"marts_{k}", []).extend(
                    (
                        f"CREATE OR REFRESH MATERIALIZED VIEW {name}_now AS "
                        f"SELECT * FROM {database}.{schema}.{table}",
                        f"CREATE OR REFRESH MATERIALIZED VIEW {name}_top AS "
                        f"SELECT * FROM {name}_now LIMIT 100",
                    )
                )
        files[i % DATABRICKS_FILES] += lines
    for node in manifest["sources"].values():
        table = ".".join((node["database"], node["schema"], node["identifier"]))
        sql.setdefault("sources", []).append(
            f"CREATE OR REFRESH STREAMING TABLE {table} AS "
            f"SELECT * FROM STREAM read_files('/Volumes/landing/{node['name']}')"
        )
    for key, statements in sql.items():
        (folder / "src" / f"{key}.sql").write_text(";\n".join(statements) + ";\n")
    for key, functions in python.items():
        (folder / "src" / f"{key}.py").write_text(
            "\n\n\n".join(["from pyspark import pipelines as dp", *functions]) + "\n"
        )
    if sql or python:
        (folder / "resources" / "pipelines.yml").write_text(
            "resources:\n  pipelines:\n"
            + "".join(
                f"    {key}:\n      catalog: lake\n      schema: reporting\n"
                f"      libraries: [{{file: {{path: ../src/{key}.{language}}}}}]\n"
                for language, sources in (("sql", sql), ("py", python))
                for key in sources
            )
        )
    for k, lines in enumerate(files):
        if lines:
            (folder / "resources" / f"jobs_{k}.yml").write_text(
                "resources:\n  jobs:\n" + "\n".join(lines) + "\n"
            )
    return {
        "jobs": len(chosen),
        "dbt_tasks": len(chosen),
        "sql_tasks": reports,
        "schedules": len(chosen),
        "declarative_pipelines": len(sql) + len(python),
        "datasets": sum(map(len, [*sql.values(), *python.values()])),
    }


# GitHub Actions: workflows, and the models each one's jobs build
GITHUB_WORKFLOWS, GITHUB_MODELS = 50, 200


def prepare_github_actions(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Workflows, as a project that runs dbt on GitHub Actions has them: on a schedule, with jobs
    that each build a model and what is downstream of it, the marts first, and one after them that
    runs dbt through a composite action, with the model in ``env:``, or a reusable workflow; and a
    check on pull requests, which builds every model."""
    folder = project / "github" / ".github"
    (folder / "workflows").mkdir(parents=True)
    (folder / "actions" / "dbt").mkdir(parents=True)
    marts = [node["name"] for node in marts_of(manifest)]
    models = {n["name"] for n in manifest["nodes"].values() if n["resource_type"] == "model"}
    chosen = [*sorted(marts), *sorted(models - set(marts))][:GITHUB_MODELS]
    (folder / "actions" / "dbt" / "action.yml").write_text(
        "name: dbt\ndescription: Builds a model\nruns:\n  using: composite\n  steps:\n"
        '    - run: dbt build --project-dir .. --select "$MODEL"\n      shell: bash\n'
    )
    (folder / "workflows" / "reusable.yml").write_text(
        "on:\n  workflow_call:\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n"
        f"      - run: dbt build --project-dir .. --select {chosen[0]}\n"
    )
    (folder / "workflows" / "checks.yml").write_text(
        "on: pull_request\njobs:\n  ci:\n    runs-on: ubuntu-latest\n    steps:\n"
        "      - run: dbt build --project-dir ..\n"
    )
    groups = [chosen[k::GITHUB_WORKFLOWS] for k in range(min(GITHUB_WORKFLOWS, len(chosen)))]
    for k, names in enumerate(groups):
        lines = [
            f"name: Build {k}",
            "on:",
            "  schedule:",
            f'    - cron: "0 {k % 24} * * *"',
            "jobs:",
        ]
        for i, name in enumerate(names):
            lines += [
                f"  build_{i}:",
                "    runs-on: ubuntu-latest",
                "    defaults: {run: {working-directory: ..}}",
                "    steps:",
                "      - uses: actions/checkout@v5",
                "      - run: pip install dbt-snowflake && dbt deps",
                f"      - run: dbt build --select {name}+",
            ]
        lines += ["  check:", f"    needs: [{', '.join(f'build_{i}' for i in range(len(names)))}]"]
        if k % 2:
            lines += ["    uses: ./.github/workflows/reusable.yml"]
        else:
            lines += [
                "    runs-on: ubuntu-latest",
                "    steps:",
                f"      - {{uses: ./.github/actions/dbt, env: {{MODEL: {names[0]}}}}}",
            ]
        (folder / "workflows" / f"build_{k}.yml").write_text("\n".join(lines) + "\n")
    return {
        "workflows": len(groups),
        "jobs": len(chosen) + len(groups),
        "actions": 1,
        "reusable_workflows": 1,
        "pull_request_workflows": 1,
    }


# dlt: destinations as dlt names them, by the manifest's adapter, and DuckDB for any other
DLT_DESTINATIONS = ("athena", "bigquery", "databricks", "duckdb", "postgres", "redshift")
DLT_DESTINATIONS += ("snowflake", "mssql", "synapse", "clickhouse", "motherduck", "fabric")


def prepare_dlt(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """dlt pipelines, as a project that loads its sources with dlt has them: one for each of the
    manifest's sources, its dataset the source's schema, with a resource for each table, the
    first of them named with ``apply_hints``; after the load, dlt's dbt runner runs what is
    downstream of the source. A table whose schema and name another database has too is left
    out: dlt does not say which database it loads (D-aa)."""
    folder = project / "loads"
    folder.mkdir()
    adapter = manifest["metadata"].get("adapter_type")
    destination = adapter if adapter in DLT_DESTINATIONS else "duckdb"
    nodes = sorted(manifest["sources"].values(), key=lambda n: n["unique_id"])
    names: dict[tuple[str, str], int] = {}
    for node in nodes:
        key = (node["schema"].lower(), node["identifier"].lower())
        names[key] = names.get(key, 0) + 1
    groups: dict[tuple[str, str], list[str]] = {}
    for node in nodes:
        if names[(node["schema"].lower(), node["identifier"].lower())] == 1:
            groups.setdefault((node["source_name"], node["schema"]), []).append(node["identifier"])
    resources = 0
    for k, ((source, schema), tables) in enumerate(sorted(groups.items())):
        lines = ["import dlt", ""]
        for i, table in enumerate(tables):
            lines += ["", f"@dlt.resource(name={table!r})", f"def table_{i}():", "    yield []", ""]
        lines += [
            "",
            "@dlt.source",
            f"def source_{k}():",
            f"    first = table_0().apply_hints(table_name={tables[0]!r})",
            f"    return [first, {', '.join(f'table_{i}' for i in range(1, len(tables)))}]",
            "",
            "",
            f"pipeline = dlt.pipeline(pipeline_name='load_{k}', destination={destination!r},",
            f"                        dataset_name={schema!r})",
            "",
            'if __name__ == "__main__":',
            f"    pipeline.run(source_{k}())",
            f"    dlt.dbt.package(pipeline, '..').run(cmd_params=['--select', 'source:{source}+'])",
        ]
        (folder / f"load_{k}.py").write_text("\n".join(lines) + "\n")
        resources += len(tables)
    return {"pipelines": len(groups), "resources": resources, "dbt_runs": len(groups)}


# Meltano: a loader whose naming rule the reader has, by the manifest's adapter, and DuckDB's for
# any other; and the Hub's dbt utility for it
MELTANO_LOADERS = {
    "snowflake": ("target-snowflake", "meltanolabs", "default_target_schema"),
    "bigquery": ("target-bigquery", "z3z1ma", "dataset"),
}
MELTANO_DUCKDB = ("target-duckdb", "meltanolabs", "default_target_schema")
MELTANO_UTILITIES = ("athena", "bigquery", "duckdb", "postgres", "redshift", "snowflake")


def prepare_meltano(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """A Meltano project, as a project that loads its sources with Meltano has one: an extractor
    for each of the manifest's sources, selecting its tables, with the source's schema as its
    ``load_schema``; one loader for the adapter, into ``$MELTANO_EXTRACT__LOAD_SCHEMA``; and a job
    for each extractor, on a schedule, whose dbt utility then runs what is downstream of the
    source. A table whose schema and name another database has too is left out, as for dlt, and
    so is one whose name a loader would change."""
    folder = project / "meltano"
    folder.mkdir()
    adapter = manifest["metadata"].get("adapter_type")
    loader, variant, setting = MELTANO_LOADERS.get(adapter, MELTANO_DUCKDB)
    utility = f"dbt-{adapter if adapter in MELTANO_UTILITIES else 'duckdb'}"
    nodes = sorted(manifest["sources"].values(), key=lambda n: n["unique_id"])
    names: dict[tuple[str, str], int] = {}
    for node in nodes:
        key = (node["schema"].lower(), node["identifier"].lower())
        names[key] = names.get(key, 0) + 1
    groups: dict[tuple[str, str], list[str]] = {}
    for node in nodes:
        table = node["identifier"]
        plain = table.isidentifier() and table == table.lower()
        if plain and names[(node["schema"].lower(), table.lower())] == 1:
            groups.setdefault((node["source_name"], node["schema"]), []).append(table)
    extractors, jobs, schedules, commands = [], [], [], []
    for k, ((source, schema), tables) in enumerate(sorted(groups.items())):
        extractors += [
            f"    - name: tap-source-{k}",
            f"      namespace: tap_source_{k}",
            f"      load_schema: {json.dumps(schema)}",
            "      select:",
            *(f"        - {json.dumps(table + '.*')}" for table in tables),
        ]
        commands += [f"        build-{k}:", f"          args: build --select source:{source}+"]
        jobs += [
            f"  - name: load-{k}",
            "    tasks:",
            f"      - tap-source-{k} {loader}",
            f"      - {utility}:build-{k}",
        ]
        schedules += [f"  - name: daily-{k}", f"    job: load-{k}", "    interval: '@daily'"]
    lines = [
        "version: 1",
        "default_environment: dev",
        "environments:",
        "  - name: dev",
        "plugins:",
        "  extractors:",
        *extractors,
        "  loaders:",
        f"    - name: {loader}",
        f"      variant: {variant}",
        "      config:",
        f"        {setting}: $MELTANO_EXTRACT__LOAD_SCHEMA",
        "  utilities:",
        f"    - name: {utility}",
        "      config:",
        "        project_dir: $MELTANO_PROJECT_ROOT/..",
        "      commands:",
        *commands,
        "jobs:",
        *jobs,
        "schedules:",
        *schedules,
    ]
    (folder / "meltano.yml").write_text("\n".join(lines) + "\n")
    streams = sum(len(tables) for tables in groups.values())
    return {"extractors": len(groups), "streams": streams, "jobs": len(groups)}


# OpenLineage: the producer of the events, and a namespace whose naming rule the reader has, which
# names the manifest's relations whatever its adapter: the host is never compared (D-w)
OPENLINEAGE_PRODUCER = "https://example.com/lineagepilot/server-budgets"
OPENLINEAGE_NAMESPACE = "postgres://warehouse:5432"
OPENLINEAGE_SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
OPENLINEAGE_PARENT = (
    "https://openlineage.io/spec/facets/1-2-0/ParentRunFacet.json#/$defs/ParentRunFacet"
)
# The marts the export job reads, at most: a job's datasets are capped (``scan.MAX_DATASETS``)
OPENLINEAGE_READS = 100


def prepare_openlineage(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """OpenLineage files, as a team that commits its runs' events has them, in ``openlineage/``:
    one for each of the manifest's sources, its pipeline, with a job for each table as its task,
    whose START and COMPLETE events name the table, by its database, schema and name; and a job
    event of a job that reads every mart. A source with no database, or a table whose name has a
    dot, is left out: the name would not be the relation's."""
    folder = project / "openlineage"
    folder.mkdir()
    nodes = sorted(manifest["sources"].values(), key=lambda n: n["unique_id"])
    groups: dict[str, list[dict[str, Any]]] = {}
    for node in nodes:
        parts = (node.get("database"), node["schema"], node["identifier"])
        if all(isinstance(p, str) and p and "." not in p and '"' not in p for p in parts):
            groups.setdefault(node["source_name"], []).append(node)
    jobs = events = 0
    for k, (source, tables) in enumerate(sorted(groups.items())):
        root = f"load_{k}"
        lines = []
        for i, node in enumerate(tables):
            name = ".".join((node["database"], node["schema"], node["identifier"]))
            for minute, event_type in ((0, "START"), (5, "COMPLETE")):
                lines.append(
                    json.dumps(
                        {
                            "eventType": event_type,
                            "eventTime": f"2026-12-20T06:{minute:02d}:{i % 60:02d}.000Z",
                            "producer": OPENLINEAGE_PRODUCER,
                            "schemaURL": f"{OPENLINEAGE_SPEC}#/$defs/RunEvent",
                            "run": {
                                "runId": f"00000000-0000-4000-8000-{k:06d}{i:06d}",
                                "facets": {
                                    "parent": {
                                        "_producer": OPENLINEAGE_PRODUCER,
                                        "_schemaURL": OPENLINEAGE_PARENT,
                                        "run": {"runId": f"00000000-0000-4000-8000-{k:012d}"},
                                        "job": {"namespace": "default", "name": root},
                                    }
                                },
                            },
                            "job": {"namespace": "default", "name": f"{root}.{source}_{i}"},
                            "inputs": [],
                            "outputs": [{"namespace": OPENLINEAGE_NAMESPACE, "name": name}],
                        }
                    )
                )
                events += 1
            jobs += 1
        (folder / f"{root}.jsonl").write_text("\n".join(lines) + "\n")
    marts = [
        n
        for n in sorted(manifest["nodes"].values(), key=lambda n: n["unique_id"])
        if n["resource_type"] == "model"
        and n["config"].get("materialized") in ("table", "view", "incremental")
        and all(
            isinstance(p, str) and p and "." not in p and '"' not in p
            for p in (n.get("database"), n["schema"], n.get("alias") or n["name"])
        )
    ]
    reads = [
        {
            "namespace": OPENLINEAGE_NAMESPACE,
            "name": ".".join((n["database"], n["schema"], n.get("alias") or n["name"])),
        }
        for n in marts
        if "marts" in n["fqn"]
    ][:OPENLINEAGE_READS]
    if reads:
        export = {
            "eventTime": "2026-12-20T07:00:00.000Z",
            "producer": OPENLINEAGE_PRODUCER,
            "schemaURL": f"{OPENLINEAGE_SPEC}#/$defs/JobEvent",
            "job": {"namespace": "exports", "name": "export_marts"},
            "inputs": reads,
            "outputs": [],
        }
        (folder / "export_marts.json").write_text(json.dumps(export) + "\n")
        jobs += 1
        events += 1
    return {"files": len(groups) + bool(reads), "jobs": jobs, "events": events}


# Looker: dashboards over the explores
LOOKER_DASHBOARDS, LOOKER_ELEMENTS = 100, 10


def prepare_looker(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """LookML, as a project with Looker has it: a view on every mart by its full name, with a
    dimension on each column and a measure on its numbers; an explore on each, joining the next
    mart; and LookML dashboards whose elements show fields of the explores."""
    folder = project / "looker"
    folder.mkdir()
    columns = columns_of(project)
    views: list[tuple[str, list[str]]] = []
    for node in marts_of(manifest):
        found = columns(node)
        if not found:
            continue
        name = node["name"]
        body = "".join(f"  dimension: {c} {{\n    sql: ${{TABLE}}.{c} ;;\n  }}\n" for c, _ in found)
        numbers = [c for c, kind in found if is_number(kind)][:3]
        body += "".join(
            f"  measure: total_{c} {{\n    type: sum\n    sql: ${{{c}}} ;;\n  }}\n" for c in numbers
        )
        table = ".".join(relation(node))
        (folder / f"{name}.view.lkml").write_text(
            f"view: {name} {{\n  sql_table_name: {table} ;;\n{body}"
            "  measure: count {\n    type: count\n  }\n}\n"
        )
        views.append((name, [c for c, _ in found]))
    explores = []
    for i, (name, fields) in enumerate(views):
        other, theirs = views[(i + 1) % len(views)]
        on = f"${{{name}.{fields[0]}}} = ${{{other}.{theirs[0]}}}"
        join = (
            f"  join: {other} {{\n    sql_on: {on} ;;\n    relationship: many_to_one\n  }}\n"
            if other != name
            else ""
        )
        explores.append(f"explore: {name} {{\n{join}}}\n")
    (folder / "shop.model.lkml").write_text(
        'connection: "warehouse"\n\ninclude: "*.view"\ninclude: "*.dashboard"\n\n'
        + "".join(explores)
    )
    for d in range(LOOKER_DASHBOARDS if views else 0):
        elements = ""
        for e in range(LOOKER_ELEMENTS):
            name, fields = views[(d * LOOKER_ELEMENTS + e) % len(views)]
            shown = ", ".join(f"{name}.{c}" for c in fields[:4])
            elements += (
                f"  - name: e{e}\n    model: shop\n    explore: {name}\n"
                f"    type: looker_column\n    fields: [{shown}, {name}.count]\n"
            )
        (folder / f"d{d}.dashboard.lookml").write_text(
            f"- dashboard: d{d}\n  title: Dashboard {d}\n  elements:\n{elements}"
        )
    return {
        "views": len(views),
        "dimensions": sum(len(f) for _, f in views),
        "explores": len(explores),
        "dashboards": LOOKER_DASHBOARDS if views else 0,
    }


# Lightdash: charts and dashboards as code
LIGHTDASH_CHARTS, LIGHTDASH_DASHBOARDS = 2_000, 200


def prepare_lightdash(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Lightdash, as a project with Lightdash has it: every mart a table, through the manifest's
    ``meta``, with metrics on its numbers, a join to the next mart and a metric of its own; and
    charts and dashboards as code, as ``lightdash download`` writes them."""
    columns = columns_of(project)
    tables: list[tuple[str, list[str], list[str]]] = []  # (table, dimensions, metrics)
    marts = [(n, columns(n)) for n in marts_of(manifest)]
    marts = [(n, found) for n, found in marts if found]
    for i, (node, found) in enumerate(marts):
        name = node["name"]
        numbers = [c for c, kind in found if is_number(kind)][:3]
        metrics = []
        for column in node.get("columns", {}).values():
            if column["name"] in numbers:
                column["meta"] = {
                    **column.get("meta", {}),
                    "metrics": {f"total_{column['name']}": {"type": "sum"}},
                }
                metrics.append(f"total_{column['name']}")
        other, theirs = marts[(i + 1) % len(marts)]
        meta: dict[str, Any] = {}
        if other["name"] != name:
            meta["joins"] = [
                {
                    "join": other["name"],
                    "sql_on": f"${{{name}.{found[0][0]}}} = ${{{other['name']}.{theirs[0][0]}}}",
                }
            ]
        if len(metrics) >= 2:
            meta["metrics"] = {
                "share": {
                    "type": "number",
                    "sql": f"${{{metrics[0]}}} / NULLIF(${{{metrics[1]}}}, 0)",
                }
            }
            metrics.append("share")
        if not meta and not metrics:
            continue
        for holder in (node, node.setdefault("config", {})):
            holder["meta"] = {**holder.get("meta", {}), **meta}
        tables.append((name, [c for c, _ in found], metrics))
    folder = project / "lightdash"
    (folder / "charts").mkdir(parents=True)
    (folder / "dashboards").mkdir()
    for c in range(LIGHTDASH_CHARTS if tables else 0):
        name, dimensions, metrics = tables[c % len(tables)]
        shown = ", ".join(f"{name}_{d}" for d in dimensions[1:4])
        measured = ", ".join(f"{name}_{m}" for m in metrics) or ""
        (folder / "charts" / f"chart-{c}.yml").write_text(
            f"version: 1\nname: Chart {c}\nslug: chart-{c}\nspaceSlug: shop\ntableName: {name}\n"
            f"dashboardSlug: dashboard-{c % LIGHTDASH_DASHBOARDS}\nmetricQuery:\n"
            f"  exploreName: {name}\n  dimensions: [{shown}]\n  metrics: [{measured}]\n"
            f"  sorts:\n    - {{fieldId: {name}_{dimensions[-1]}, descending: true}}\n"
            "  limit: 500\nchartConfig: {type: cartesian, config: {}}\n"
        )
    per = LIGHTDASH_CHARTS // LIGHTDASH_DASHBOARDS
    for d in range(LIGHTDASH_DASHBOARDS if tables else 0):
        tiles = "".join(
            "  - type: saved_chart\n"
            f"    properties: {{chartSlug: chart-{d + k * LIGHTDASH_DASHBOARDS}}}\n"
            for k in range(per)
        )
        (folder / "dashboards" / f"dashboard-{d}.yml").write_text(
            f"version: 1\nname: Dashboard {d}\nslug: dashboard-{d}\nspaceSlug: shop\ntabs: []\n"
            f"tiles:\n{tiles}"
        )
    return {
        "tables": len(tables),
        "metrics": sum(len(m) for _, _, m in tables),
        "charts": LIGHTDASH_CHARTS if tables else 0,
        "dashboards": LIGHTDASH_DASHBOARDS if tables else 0,
    }


# Power BI: Power BI Projects, each a semantic model and its report
POWERBI_MODELS, POWERBI_PAGES, POWERBI_VISUALS = 10, 20, 10


def prepare_powerbi(project: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Power BI Projects, as a team with Power BI has them: each semantic model a tenth of the
    marts, as TMDL tables that read the mart through SQL Server navigation and rename a column,
    with a measure on each number; and its report, in PBIR, whose visuals each show a column and
    a measure of a table."""
    folder = project / "powerbi"
    folder.mkdir()
    columns = columns_of(project)
    marts = [(n, columns(n)) for n in marts_of(manifest)]
    marts = [(n, found) for n, found in marts if found]
    schemas = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"
    tables = visuals = 0
    for m in range(POWERBI_MODELS):
        chunk = marts[m::POWERBI_MODELS]
        if not chunk:
            continue
        model = folder / f"Model{m}.SemanticModel"
        (model / "definition" / "tables").mkdir(parents=True)
        (model / "definition.pbism").write_text(json.dumps({"version": "4.0", "settings": {}}))
        (model / "definition" / "database.tmdl").write_text(
            "database\n\tcompatibilityLevel: 1567\n"
        )
        shown: list[tuple[str, str, str]] = []  # (table, column, measure) for the report
        refs = []
        for node, found in chunk:
            table = node["name"]
            database, schema, item = relation(node)
            first = found[0][0]
            title = first.replace("_", " ").title()  # the column the query renames
            named = {c: title if c == first else c for c, _ in found}

            lines = [f"table '{table}'", ""]
            measures = []
            for c, kind in found:
                if is_number(kind) and len(measures) < 3:
                    measure = f"Total {c}"
                    lines += [f"\tmeasure '{measure}' = SUM('{table}'[{named[c]}])", ""]
                    measures.append(measure)
            for c, _ in found:
                lines += [
                    f"\tcolumn '{named[c]}'",
                    "\t\tdataType: string",
                    f"\t\tsourceColumn: {named[c]}",
                    "",
                ]
            lines += [
                f"\tpartition '{table}' = m",
                "\t\tmode: import",
                "\t\tsource =",
                "\t\t\t\tlet",
                f'\t\t\t\t    Source = Sql.Database("warehouse", "{database}"),',
                f'\t\t\t\t    Data = Source{{[Schema="{schema}",Item="{item}"]}}[Data],',
                f'\t\t\t\t    #"Renamed Columns" = Table.RenameColumns(Data,{{{{"{first}", '
                f'"{title}"}}}})',
                "\t\t\t\tin",
                '\t\t\t\t    #"Renamed Columns"',
                "",
                "\tannotation PBI_ResultType = Table",
                "",
            ]
            (model / "definition" / "tables" / f"{table}.tmdl").write_text("\n".join(lines))
            refs.append(f"ref table '{table}'")
            for c, _ in found[1:3]:
                shown.append((table, c, measures[0] if measures else ""))
        (model / "definition" / "model.tmdl").write_text(
            "model Model\n\tculture: en-US\n\n" + "\n".join(refs) + "\n"
        )
        tables += len(chunk)
        report = folder / f"Model{m}.Report"
        (report / "definition" / "pages").mkdir(parents=True)
        (report / "definition.pbir").write_text(
            json.dumps(
                {
                    "version": "4.0",
                    "datasetReference": {"byPath": {"path": f"../Model{m}.SemanticModel"}},
                }
            )
        )
        (report / "definition" / "report.json").write_text(
            json.dumps({"$schema": f"{schemas}/report/3.3.0/schema.json"})
        )
        pages = [f"page{p:04d}" for p in range(POWERBI_PAGES)]
        (report / "definition" / "pages" / "pages.json").write_text(
            json.dumps({"pageOrder": pages})
        )
        for p, page in enumerate(pages):
            base = report / "definition" / "pages" / page
            (base / "visuals").mkdir(parents=True)
            (base / "page.json").write_text(json.dumps({"name": page, "displayName": f"Page {p}"}))
            for v in range(POWERBI_VISUALS):
                table, column, measure = shown[(p * POWERBI_VISUALS + v) % len(shown)]
                projections = [_pbir_field("Column", table, column)]
                if measure:
                    projections.append(_pbir_field("Measure", table, measure))
                visual = base / "visuals" / f"visual{v:04d}"
                visual.mkdir()
                (visual / "visual.json").write_text(
                    json.dumps(
                        {
                            "$schema": f"{schemas}/visualContainer/2.13.0/schema.json",
                            "name": f"visual{v:04d}",
                            "visual": {
                                "visualType": "clusteredBarChart",
                                "query": {"queryState": {"Category": {"projections": projections}}},
                            },
                        }
                    )
                )
                visuals += 1
        (folder / f"Model{m}.pbip").write_text(
            json.dumps({"version": "1.0", "artifacts": [{"report": {"path": f"Model{m}.Report"}}]})
        )
    return {
        "semantic_models": min(POWERBI_MODELS, len(marts)),
        "tables": tables,
        "visuals": visuals,
    }


def _pbir_field(kind: str, table: str, name: str) -> dict[str, Any]:
    return {
        "field": {kind: {"Expression": {"SourceRef": {"Entity": table}}, "Property": name}},
        "queryRef": f"{table}.{name}",
    }


# Each reader's workload: it adds to the project and its manifest, and says what it added. A
# reader with a scan of its own is in the server's Status.readers, and is timed there too.
READERS: dict[str, Callable[[Path, dict[str, Any]], dict[str, Any]]] = {
    "airflow": prepare_airflow,
    "dbt_semantic": prepare_semantic,
    "dagster": prepare_dagster,
    "databricks": prepare_databricks,
    "dlt": prepare_dlt,
    "github_actions": prepare_github_actions,
    "meltano": prepare_meltano,
    "openlineage": prepare_openlineage,
    "looker": prepare_looker,
    "lightdash": prepare_lightdash,
    "powerbi": prepare_powerbi,
}
# The workloads that add to the manifest, which is then written for the project
IN_MANIFEST = ("dbt_semantic", "lightdash")
# Where each reader of the server finds its workload: its paths setting. A reader that is not
# chosen is given no folders, so it reads nothing.
FOLDERS = {
    "airflow": ["dags"],
    "dagster": ["dagster"],
    "databricks": ["databricks"],
    "dlt": ["loads"],
    "github_actions": ["github"],
    "meltano": ["meltano"],
    "openlineage": ["openlineage"],
    "looker": ["looker"],
    "lightdash": ["lightdash"],
    "powerbi": ["powerbi"],
}


def reader_options(readers: list[str]) -> dict[str, list[str]]:
    """Each of the server's readers' paths option, for the readers chosen."""
    return {
        reader.option: FOLDERS[tool] if tool in readers else []
        for tool, reader in registry.READERS.items()
    }


def link_semantic(project: Path) -> dict[str, Any]:
    """How long the semantic layer takes to read from the manifest and to link, in this process:
    the part of the index it adds, measured apart from the rest."""
    from lineagepilot_core.graph.build import build_dbt_graph
    from lineagepilot_core.graph.model import EdgeKind
    from lineagepilot_core.graph.semantic import add_semantic_layer
    from lineagepilot_core.parsers import DbtParser
    from lineagepilot_core.parsers.base import ParseResult
    from lineagepilot_core.parsers.dbt_semantic import SEMANTIC_KEYS

    manifest = json.loads((project / "target" / "manifest.json").read_bytes())
    t = time.perf_counter()
    DbtParser()._process_semantic_layer(manifest, ParseResult())
    read_s = time.perf_counter() - t
    del manifest
    result = DbtParser().parse(
        {
            "manifest_path": str(project / "target" / "manifest.json"),
            "catalog_path": str(project / "target" / "catalog.json"),
        }
    )
    layer = (result.semantic_models, result.metrics, result.saved_queries)
    result.semantic_models, result.metrics, result.saved_queries = [], [], []
    graph = build_dbt_graph(result)  # its nodes, and what they depend on, without their reads
    edges = sum(1 for e in graph.edges if e.kind is EdgeKind.CONSUMES)
    columns = len(graph.columns)
    result.semantic_models, result.metrics, result.saved_queries = layer
    t = time.perf_counter()
    add_semantic_layer(graph, result)
    link_s = time.perf_counter() - t
    return {
        "read_ms": round(read_s * 1000, 1),
        "link_ms": round(link_s * 1000, 1),
        "fields": len(graph.columns) - columns,
        "column_reads": sum(1 for e in graph.edges if e.kind is EdgeKind.CONSUMES) - edges,
        "unresolved": sum(1 for u in graph.unresolved if u.subject.split(".")[0] in SEMANTIC_KEYS),
    }


# The server, end to end


async def run(
    project: Path, storage: Path, readers: list[str], probes: tuple[list[str], list[str]]
) -> dict:
    client = BaseLanguageClient("budgets", "0", converter_factory=client_converter)
    client.feature(types.WINDOW_LOG_MESSAGE)(lambda params: None)
    updates: list[tuple[float, dict]] = []
    started = time.perf_counter()

    @client.feature("lineage/indexUpdated")
    def on_update(params):
        updates.append((time.perf_counter() - started, params))

    @client.feature(types.CLIENT_REGISTER_CAPABILITY)
    def on_register(params):
        return None

    diagnostics = {"files": 0, "items": 0, "last": 0.0}

    @client.feature(types.TEXT_DOCUMENT_PUBLISH_DIAGNOSTICS)
    def on_diagnostics(params):
        diagnostics["files"] += 1
        diagnostics["items"] += len(params.diagnostics)
        diagnostics["last"] = time.perf_counter() - started

    fd, peak_file = tempfile.mkstemp(prefix="lp-peak-")
    os.close(fd)
    await client.start_io(sys.executable, "-I", "-c", SERVER, peak_file)
    await client.initialize_async(
        types.InitializeParams(
            capabilities=types.ClientCapabilities(),
            root_uri=project.as_uri(),
            initialization_options={
                "protocolVersions": [3],
                "projectRoot": str(project),
                "trusted": True,
                "storagePath": str(storage),
                **reader_options(readers),
            },
        )
    )
    client.initialized(types.InitializedParams())

    def check() -> None:
        if any(u["state"] in ("unknown", "failed") for _, u in updates):
            raise SystemExit(f"index failed: {updates[-1][1]['message']}")

    def read_all() -> bool:
        return read_whole(updates)

    # From "ready" the server answers, while its readers may still be reading and linking
    while not any(u["state"] == "ready" for _, u in updates):
        check()
        await asyncio.sleep(0.01)
    reading = asyncio.create_task(while_reading(client, probes, read_all))
    while not read_all():
        check()
        await asyncio.sleep(0.05)
    lens_reading, impact_reading = await reading
    model_stage = next((t for t, u in updates if u["state"] == "ready"), None)
    done = next(t for t, u in updates if on_full_graph(u))
    await asyncio.sleep(2)  # let the diagnostics drain

    last = updates[-1][1]
    result: dict[str, Any] = {
        "first_graph_s": round(model_stage, 2) if model_stage else None,
        "column_lineage_done_s": round(done, 2),
        "from_cache": last["fromCache"],
        "nodes": last["counts"]["nodes"],
        "node_kinds": last["counts"]["nodeKinds"],
        "diagnostics": diagnostics["items"],
        "diagnostic_files": diagnostics["files"],
        "diagnostics_done_s": round(diagnostics["last"], 2),
        "requests_while_reading": len(lens_reading),
        "codelens_p95_while_reading_ms": p95_ms(lens_reading),
        # The worst: the first request after "ready" waits for the rules
        "codelens_max_while_reading_ms": (
            round(max(lens_reading) * 1000, 1) if lens_reading else None
        ),
        "impact_max_while_reading_ms": (
            round(max(impact_reading) * 1000, 1) if impact_reading else None
        ),
        "readers": {},
    }
    for status in last["readers"]:
        if status["tool"] not in readers:
            continue
        summary = status["summary"] or {}
        result["readers"][status["tool"]] = {
            "linked_s": round(linked_at(updates, status["tool"]), 2),
            "stage": status["stage"],
            **{
                k: summary.get(k)
                for k in ("files", "pipelines", "tasks", "consumers", "links", "unknowns")
            },
        }
    linked = [r["linked_s"] for r in result["readers"].values()]
    result["readers_linked_s"] = max(linked) if linked else None
    graph = await client.protocol.send_request_async("lineage/export", {"format": "json"})
    nodes = json.loads(graph["content"])["nodes"]
    models = [n for n in nodes if n["kind"] == "model" and n.get("file_path")]
    sources = [n["id"] for n in nodes if n["kind"] == "source"]

    # Before the CodeLens loop below rewrites files, so the manifest still matches them
    async def review_ms(picked: list[dict], manifest: str | None = None) -> float:
        files = [
            {"uri": (project / n["file_path"]).as_uri(), "status": "modified", "previousUri": None}
            for n in picked
        ]
        t = time.perf_counter()
        await client.protocol.send_request_async(
            "lineage/reviewChanges",
            {
                "changedFiles": files,
                "baseline": {"ref": "main", "commit": "0" * 40, "manifestPath": manifest},
            },
        )
        return round((time.perf_counter() - t) * 1000, 1)

    # Staging models first: they have the most downstream
    ordered = sorted(models, key=lambda n: ("stg_" not in n["id"], n["id"]))
    result["review_1_model_ms"] = await review_ms(ordered[:1])
    result["review_10_models_ms"] = await review_ms(ordered[:10])
    result["review_100_models_ms"] = await review_ms(ordered[:100])
    # Marts: what the semantic layer reads directly
    marts = [n for n in models if "/marts/" in f"/{n['file_path']}"]
    result["review_100_marts_ms"] = await review_ms(marts[:100])
    state = str(project / "target" / "manifest.json")
    result["review_baseline_first_ms"] = await review_ms(ordered[:10], state)
    result["review_baseline_again_ms"] = await review_ms(ordered[:10], state)

    lens_times = []
    for node in models[::50]:
        path = project / node["file_path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("select 1\n")
        uri = path.as_uri()
        t = time.perf_counter()
        await client.protocol.send_request_async(
            types.TEXT_DOCUMENT_CODE_LENS,
            types.CodeLensParams(text_document=types.TextDocumentIdentifier(uri=uri)),
        )
        lens_times.append(time.perf_counter() - t)
    result["codelens_p95_ms"] = p95_ms(lens_times)

    # The semantic layer's YAML: a lens on every entry, each counting what is downstream of it
    yaml_files = sorted(project.glob("models/**/_semantic.yml"))
    if (project / SHARED_METRICS).is_file():
        yaml_files.append(project / SHARED_METRICS)
    yaml_times, yaml_lenses = [], 0
    for path in yaml_files:
        t = time.perf_counter()
        found = await client.protocol.send_request_async(
            types.TEXT_DOCUMENT_CODE_LENS,
            types.CodeLensParams(text_document=types.TextDocumentIdentifier(uri=path.as_uri())),
        )
        yaml_times.append(time.perf_counter() - t)
        yaml_lenses += len(found or [])
    if yaml_times:
        ordered_times = sorted(yaml_times)
        result["codelens_yaml_files"] = len(yaml_times)
        result["codelens_yaml_lenses"] = yaml_lenses
        result["codelens_yaml_p95_ms"] = round(
            ordered_times[int(len(ordered_times) * 0.95)] * 1000, 1
        )
        result["codelens_yaml_max_ms"] = round(ordered_times[-1] * 1000, 1)

    impact_times = []
    for source in sources[:20]:
        t = time.perf_counter()
        await client.protocol.send_request_async("lineage/impact", {"targets": [source]})
        impact_times.append(time.perf_counter() - t)
    result["impact_max_ms"] = round(max(impact_times) * 1000, 1)
    result["impact_median_ms"] = round(statistics.median(impact_times) * 1000, 1)

    await client.shutdown_async(None)
    client.exit(None)
    await client.stop()
    peak = Path(peak_file).read_text().strip()
    Path(peak_file).unlink()
    result["server_peak_mb"] = round(int(peak) / 2**20, 1) if peak else None
    return result


# The budgets: (run, measure, budget, unit, what it is). Design section 11 and design_next_phase
# section 8.2; "every reader" means those in READERS that were turned on.
_WHILE = "while the readers read and link"
_YAML = "CodeLens at p95 on the semantic layer's YAML files, a lens on each entry"
BUDGETS = [
    ("warm", "first_graph_s", 1.0, "s", "warm start: lineage ready from process start"),
    ("cold", "codelens_p95_ms", 100, "ms", "CodeLens at p95"),
    ("warm", "codelens_p95_ms", 100, "ms", "CodeLens at p95"),
    ("cold", "codelens_p95_while_reading_ms", 100, "ms", f"CodeLens at p95, {_WHILE}"),
    ("warm", "codelens_p95_while_reading_ms", 100, "ms", f"CodeLens at p95, {_WHILE}"),
    ("cold", "codelens_yaml_p95_ms", 100, "ms", _YAML),
    ("warm", "codelens_yaml_p95_ms", 100, "ms", _YAML),
    ("cold", "impact_max_ms", 300, "ms", "impact, worst of 20 sources"),
    ("warm", "impact_max_ms", 300, "ms", "impact, worst of 20 sources"),
    ("cold", "impact_max_while_reading_ms", 300, "ms", f"impact, worst {_WHILE}"),
    ("warm", "impact_max_while_reading_ms", 300, "ms", f"impact, worst {_WHILE}"),
    ("cold", "review_100_models_ms", 300, "ms", "a review of 100 changed models, every reader on"),
    ("warm", "review_100_models_ms", 300, "ms", "a review of 100 changed models, every reader on"),
    ("cold", "server_peak_mb", 500, "MB", "server memory at its peak"),
    ("warm", "server_peak_mb", 500, "MB", "server memory at its peak"),
]


# Measured only when this reader's workload is on
ONLY_WITH = {"codelens_yaml_p95_ms": "dbt_semantic"}


def checked(results: dict[str, Any]) -> list[dict[str, Any]]:
    """Each budget, with what was measured and whether it held. One measured only with a reader,
    such as the semantic layer's YAML (LP-y3w), is left out without it."""
    found = []
    for run_name, measure, budget, unit, what in BUDGETS:
        needs = ONLY_WITH.get(measure)
        if needs is not None and needs not in results["readers"]:
            continue
        value = results[run_name].get(measure)
        found.append(
            {
                "run": run_name,
                "measure": measure,
                "what": what,
                "value": value,
                "budget": budget,
                "unit": unit,
                "held": value is not None and value <= budget,
            }
        )
    return found


def not_read_whole(results: dict[str, Any]) -> list[str]:
    """Each reader that linked nothing, or left unknowns: its workload was not read whole, so what
    was measured is not the work it stands for. With --unknown-jobs, Dagster's is meant to be
    unknown."""
    return [
        f"{run_name} {tool}: {r.get('links')} links, {r.get('unknowns')} unknowns"
        for run_name in ("cold", "warm")
        for tool, r in results[run_name]["readers"].items()
        if (not r.get("links") or r.get("unknowns")) and not (tool == "dagster" and UNKNOWN_JOBS)
    ]


def make_project(artifacts: Path, project: Path, readers: list[str]) -> dict[str, Any]:
    """The throwaway project, with every node's files and each reader's workload."""
    (project / "target").mkdir(parents=True)
    os.symlink(artifacts / "catalog.json", project / "target" / "catalog.json")
    manifest = json.loads((artifacts / "manifest.json").read_text())
    # Named as the manifest's project is, so its nodes are this project's, not a package's
    name = manifest["metadata"].get("project_name") or "synthetic"
    (project / "dbt_project.yml").write_text(f"name: {name}\n")
    # Every node's files, so diagnostics are published as for a real project
    for node in [*manifest["nodes"].values(), *manifest["sources"].values()]:
        for relative in (
            node.get("original_file_path"),
            (node.get("patch_path") or "").split("://")[-1],
        ):
            if relative:
                path = project / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                if not path.exists():
                    # A model's own text, so a review finds the manifest has seen the file
                    path.write_text(node.get("raw_code") or "select 1\n")
    workloads = {name: READERS[name](project, manifest) for name in readers}
    if any(name in IN_MANIFEST for name in readers):
        (project / "target" / "manifest.json").write_text(json.dumps(manifest))
    else:
        os.symlink(artifacts / "manifest.json", project / "target" / "manifest.json")
    return workloads


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("artifacts", type=Path, help="a folder with manifest.json and catalog.json")
    parser.add_argument(
        "--readers",
        default=",".join(READERS),
        help=f"the readers to turn on, comma-separated, or 'none' (default: {','.join(READERS)})",
    )
    parser.add_argument("--check", action="store_true", help="exit 1 if a budget is missed")
    parser.add_argument(
        "--unknown-jobs",
        action="store_true",
        help="leave every Dagster definition, job and schedule unknown, about 4,000 unknowns",
    )
    args = parser.parse_args()
    global UNKNOWN_JOBS
    UNKNOWN_JOBS = args.unknown_jobs
    readers = [] if args.readers == "none" else [r for r in args.readers.split(",") if r]
    for name in readers:
        if name not in READERS:
            parser.error(f"no reader {name!r}; there are: {', '.join(READERS)}")
    artifacts = args.artifacts.resolve()
    with tempfile.TemporaryDirectory(prefix="lp-budgets-") as tmp:
        project = Path(tmp) / "project"
        results: dict[str, Any] = {
            "python": sys.version.split()[0],
            "platform": f"{platform.system()} {platform.machine()}",
            "readers": make_project(artifacts, project, readers),
        }
        if "dbt_semantic" in readers:
            results["readers"]["dbt_semantic"].update(link_semantic(project))
        storage = Path(tmp) / "storage"
        probes = probes_of(project)
        results["cold"] = asyncio.run(run(project, storage, readers, probes))
        results["warm"] = asyncio.run(run(project, storage, readers, probes))
        shutil.rmtree(storage, ignore_errors=True)
    results["budgets"] = checked(results)
    results["not_read_whole"] = not_read_whole(results)
    sys.stdout.write(json.dumps(results, indent=2) + "\n")
    missed = [b for b in results["budgets"] if not b["held"]]
    for budget in missed:
        sys.stderr.write(
            f"missed: {budget['run']} {budget['what']}: {budget['value']} {budget['unit']}, "
            f"budget {budget['budget']} {budget['unit']}\n"
        )
    for reader in results["not_read_whole"]:
        sys.stderr.write(f"not read whole: {reader}\n")
    if args.check and (missed or results["not_read_whole"]):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
