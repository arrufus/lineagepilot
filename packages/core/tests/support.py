"""Test helpers. The dbt artifacts are described in fixtures/dbt/PROVENANCE.json."""

from __future__ import annotations

import json
import shutil
from functools import cache
from pathlib import Path
from typing import Any

DBT_FIXTURES = Path(__file__).parent / "fixtures" / "dbt"
# A project with real artifacts from before and after a column rename; see its PROVENANCE.json
IMPACT_SHOP = Path(__file__).parents[3] / "fixtures" / "impact-shop"
RENAME = IMPACT_SHOP / "changes" / "rename-order-total"
# The same project's semantic layer in the YAML dbt 1.12 prefers, parsed by dbt (task 7.8)
SEMANTIC_V2 = IMPACT_SHOP / "variants" / "semantic-v2" / "target" / "manifest.json"

# Real artifacts written by dbt (spike S2), as opposed to legacy-v11, which is hand-written
REAL_PROJECTS = ("pilot-1.12", "pilot-fusion-2.0", "synth-24")


@cache
def raw_manifest(name: str) -> dict[str, Any]:
    """A fixture project's manifest. Shared: copy it before changing it."""
    return json.loads((DBT_FIXTURES / name / "manifest.json").read_bytes())


def project_config(name: str, catalog: bool = True) -> dict[str, str]:
    """A DbtParser config for a fixture project, with its catalog when it has one."""
    config = {"manifest_path": str(DBT_FIXTURES / name / "manifest.json")}
    catalog_path = DBT_FIXTURES / name / "catalog.json"
    if catalog and catalog_path.exists():
        config["catalog_path"] = str(catalog_path)
    return config


# What each reader reads in the project, at its root
BI_FOLDERS = ("looker", "lightdash", "powerbi")
DATABRICKS_FILES = ("databricks.yml", "resources", "src")
GITHUB_FOLDERS = (".github",)
# Its dlt pipeline, its Meltano project and its OpenLineage files (task 11.7)
DLT_FOLDERS = ("load",)
MELTANO_FOLDERS = ("meltano",)
OPENLINEAGE_FOLDERS = ("openlineage", "exports")
# And what is about the fixture itself
FIXTURE_ONLY = ("changes", "variants", "make_fixture.py", "PROVENANCE.json")


def copy_impact_shop(
    destination: Path,
    dagster: bool = False,
    bi: bool = False,
    databricks: bool = False,
    github: bool = False,
    dlt: bool = False,
    meltano: bool = False,
    openlineage: bool = False,
) -> Path:
    """A working copy of the project as deployed, with target/ ignored as in a real repository.

    Its Dagster code locations (task 8.9) only with ``dagster``, its LookML, Lightdash chart
    and Power BI Project (task 9.9) only with ``bi``, its Databricks bundle only with
    ``databricks``, its GitHub Actions workflows only with ``github`` (task 10.9), its dlt
    pipeline only with ``dlt``, its Meltano project only with ``meltano``, and its OpenLineage
    files only with ``openlineage`` (task 11.7): each reader's own tests write the files each one
    needs, and read the whole workspace."""
    left_out = {*FIXTURE_ONLY}
    left_out.update(() if dagster else ("dagster",), () if bi else BI_FOLDERS)
    left_out.update(() if databricks else DATABRICKS_FILES, () if github else GITHUB_FOLDERS)
    left_out.update(() if dlt else DLT_FOLDERS, () if meltano else MELTANO_FOLDERS)
    left_out.update(() if openlineage else OPENLINEAGE_FOLDERS)

    def ignore(folder: str, names: list[str]) -> set[str]:
        # At the root alone: a Dagster project has a folder src too
        return left_out.intersection(names) if Path(folder) == IMPACT_SHOP else set()

    shutil.copytree(IMPACT_SHOP, destination, ignore=ignore)
    (destination / ".gitignore").write_text("target/\n", encoding="utf-8")
    return destination


def apply_rename(root: Path, recompile: bool = True) -> None:
    """The developer renames orders.order_total and, unless told otherwise, runs dbt compile:
    the files and the manifest as real dbt wrote them. catalog.json stays as it was."""
    for path in RENAME.rglob("*"):
        if path.is_file() and (recompile or "target" not in path.parts):
            target = root / path.relative_to(RENAME)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(path, target)


def link_readers(graph: Any, root: Path) -> None:
    """Every reader's read of ``root``, linked into ``graph``, as the server and the CLI do: after
    the annotation file, read once for them all (LP-zng)."""
    from lineagepilot_core.readers.common.declared import annotate
    from lineagepilot_core.readers.registry import READERS

    annotate(graph, root, root)
    for reader in READERS.values():
        reader.link(graph, reader.read(root, root, list(reader.default_paths), None))
