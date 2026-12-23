"""Regenerate this fixture's artifacts with real dbt, on DuckDB.

    python -m venv venv && venv/bin/pip install dbt-core==1.12.6 dbt-duckdb==1.11.1
    venv/bin/python fixtures/impact-shop/make_fixture.py

Writes two states of the same project:

- ``target/``: the project as it is, after ``dbt seed``, ``dbt run`` and ``dbt docs generate``.
  This is what is deployed: ``catalog.json`` describes the tables dbt built.
- ``changes/rename-order-total/target/``: after renaming ``orders.order_total`` to ``total_usd``
  (the other files in that folder) and running only ``dbt compile``, as a developer would.
  ``customer_revenue`` still reads the old name, which is the breakage the review must find, so
  building it would fail. So do the semantic layer's ``order_total`` measure and ``order_size``
  dimension, and the metrics and saved query built on them. The catalog stays as it was, and is
  not repeated there.

And one more manifest, of the project as it is but with its semantic layer written in the YAML
dbt 1.12 prefers (the files in ``variants/semantic-v2``), after ``dbt parse``:
``variants/semantic-v2/target/``. Both forms write the same manifest objects, differently filled.

dbt parses metrics only in a project with a time spine, so ``models/utilities`` has one.

``broken_report`` is deliberately not valid SQL, so ``dbt run`` leaves it out. The ``macros`` key
is emptied to keep the manifests small. The review reads it to follow a changed macro (LP-a04),
and its tests put back the macros they need.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path

HERE = Path(__file__).resolve().parent
CHANGE = HERE / "changes" / "rename-order-total"
VARIANT = HERE / "variants" / "semantic-v2"
IGNORE = shutil.ignore_patterns(
    "target", "changes", "variants", "dags", "dagster", "databricks.yml", "resources", "src",
    ".github", "load", "meltano", "openlineage", "exports", "make_fixture.py", "PROVENANCE.json"
)
PROFILE = """impact_shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "{path}"
      threads: 1
"""


def dbt(project: Path, *args: str) -> None:
    env = {
        **os.environ,
        "DBT_PROFILES_DIR": str(project),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    binary = Path(sys.executable).parent / "dbt"
    subprocess.run([str(binary), *args], cwd=project, env=env, check=True)


def keep(source: Path, destination: Path, project: Path) -> str:
    data = json.loads(source.read_bytes())
    if "macros" in data:
        data["macros"] = {}
    destination.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(data, indent=1, sort_keys=True) + "\n"
    # This machine's temporary folder is no part of the fixture
    text = text.replace(str(project.parent.resolve()), "/project").replace(str(project.parent), "/project")
    destination.write_text(text, encoding="utf-8", newline="\n")
    return hashlib.sha256(text.encode()).hexdigest()


def main() -> None:
    with tempfile.TemporaryDirectory() as work:
        project = Path(work) / "impact_shop"
        shutil.copytree(HERE, project, ignore=IGNORE)
        database = Path(work) / "impact_shop.duckdb"
        (project / "profiles.yml").write_text(PROFILE.format(path=database), encoding="utf-8")

        dbt(project, "seed")
        dbt(project, "run", "--exclude", "broken_report")
        dbt(project, "docs", "generate")
        hashes = {
            "target/manifest.json": keep(
                project / "target" / "manifest.json", HERE / "target" / "manifest.json", project
            ),
            "target/catalog.json": keep(
                project / "target" / "catalog.json", HERE / "target" / "catalog.json", project
            ),
        }

        for path in (CHANGE / "models").rglob("*"):
            if path.is_file():
                shutil.copy(path, project / path.relative_to(CHANGE))
        dbt(project, "compile")
        manifest = CHANGE / "target" / "manifest.json"
        hashes["changes/rename-order-total/target/manifest.json"] = keep(
            project / "target" / "manifest.json", manifest, project
        )

        # The same project as target/, with the semantic layer in the newer YAML
        variant = Path(work) / "impact_shop_v2" / "impact_shop"
        shutil.copytree(HERE, variant, ignore=IGNORE)
        (variant / "profiles.yml").write_text(PROFILE.format(path=database), encoding="utf-8")
        for path in (VARIANT / "models").rglob("*"):
            if path.is_file():
                shutil.copy(path, variant / path.relative_to(VARIANT))
        dbt(variant, "parse")
        hashes["variants/semantic-v2/target/manifest.json"] = keep(
            variant / "target" / "manifest.json",
            VARIANT / "target" / "manifest.json",
            variant,
        )

        provenance = {
            "about": "A small dbt project of our own for the Change Impact Review: a source, a "
            "staging model, a mart, its downstream models, an exposure, a semantic layer with "
            "metrics and a saved query, owners and a deliberately unparseable model (design "
            "section 14). Airflow DAG files in dags/, two Dagster code locations in dagster/, a "
            "Databricks Asset Bundle (databricks.yml, resources/ and src/) and GitHub Actions "
            "workflows in .github/ run it; a dlt pipeline in load/, a Meltano project in meltano/ "
            "and an Airflow 3 asset in dags/ingest.py load its sources, and OpenLineage event files "
            "in openlineage/ and exports/ record jobs that load and read it (task 11.7); they are "
            "read, never run, and dbt does not see them. "
            "BI files that read it were written by hand from each tool's documented formats (task "
            "9.9), not exported by the tools: LookML in looker/, a Lightdash chart in "
            "lightdash/charts/, and a Power BI project in powerbi/ (Shop.pbip, Shop.Report and "
            "Shop.SemanticModel). The Power BI files have not yet been opened and saved in Power "
            "BI Desktop, so it is not confirmed that Desktop reads them as written (LP-253.17). "
            "Regenerate it with make_fixture.py. Tests that change files work on a copy of this folder, never on it.",
            "licence": "Written for this repository; not derived from jaffle-shop.",
            "dbt": f"{version('dbt-core')} + dbt-duckdb {version('dbt-duckdb')}",
            "steps": {
                "target/": "seed, run --exclude broken_report, docs generate; macros emptied",
                "changes/rename-order-total/target/": "the rename applied, then compile; macros "
                "emptied. catalog.json stays the one in target/",
                "variants/semantic-v2/target/": "the project with variants/semantic-v2's files "
                "over it, then parse; macros emptied",
            },
            "sha256": hashes,
        }
        (HERE / "PROVENANCE.json").write_text(
            json.dumps(provenance, indent=1) + "\n", encoding="utf-8", newline="\n"
        )


if __name__ == "__main__":
    main()
