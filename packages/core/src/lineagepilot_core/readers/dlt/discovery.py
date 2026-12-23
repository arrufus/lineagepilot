"""Where a workspace's dlt pipelines are, and which ``dlt`` a file imports (task 11.4, D-v).

The setting ``lineagePilot.dlt.paths`` names folders, relative to the workspace, as
``lineagePilot.dagster.paths`` does; by default the whole workspace. In them the reader finds the
Python files that import ``dlt``, checked as text before anything parses them.

``import dlt`` is one of two libraries: dlthub's data load tool, or Databricks' pipelines, whose
runtime routes the import to its own module. The mapping note's D-v decides which:

- **A pipeline's source is Databricks'.** A file that a Databricks bundle's pipeline names as a
  source is Databricks' code, as the runtime would load it, and this reader does not read it. The
  bundles are found as the Databricks reader finds them, in the whole workspace, and only when a
  file imports ``dlt``.
- **Otherwise the names decide.** A file is dlthub's if it uses one of dlthub's names on the
  module and none of Databricks': ``dlt.pipeline``, ``@dlt.resource`` or
  ``from dlt.sources.rest_api import …`` against ``@dlt.table``, ``dlt.read`` or ``@dlt.expect``.
- **Dagster's dlt integration** is dlthub's: a file that imports ``dagster_dlt``, or the older
  ``dagster_embedded_elt.dlt``, may run a pipeline by ``@dlt_assets`` (LP-jd7k).
- **A file that uses both** is an unknown, which names one name of each.
- **A file that uses neither** is nobody's: nothing is read, and nothing is said.

Nothing outside the workspace is listed, links out of it are not followed, and the walk is bounded
by the shared folder rules and by a number of files.
"""

from __future__ import annotations

import ast
import os
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.folders import (
    MAX_CHECKED,
    WORKSPACE,
    clean_paths,
    files_under,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import (
    Budget,
    is_regular_file,
    read_capped,
    resolve_inside,
    to_posix,
)
from lineagepilot_core.readers.databricks.pipeline_python import DLT_NAMES as DATABRICKS_NAMES
from lineagepilot_core.readers.dlt.config import FILE as CONFIG_FILE
from lineagepilot_core.readers.dlt.config import FOLDER as CONFIG_FOLDER

DEFAULT_PATHS = (WORKSPACE,)
# A file over this is not read, as with DAG files
FILE_SIZE_CAP = 2 * 1024 * 1024
# Files that import dlt, in one workspace: enough for any real repository
MAX_FILES = 5_000
# A line that imports dlt, or a module of it, by its whole name: dlt_utils is not it; or Dagster's
# integration of dlt
_IMPORTS_DLT = re.compile(
    rb"^[ \t]*(?:from[ \t]+(?:dlt|dagster_dlt|dagster_embedded_elt\.dlt)\b"
    rb"|import[ \t][^\n#]*\b(?:dlt|dagster_dlt)\b)",
    re.M,
)
# Dagster's modules that run dlt: dagster-dlt, and dagster-embedded-elt's before it
DAGSTER_MODULES = ("dagster_dlt", "dagster_embedded_elt.dlt")

# dlthub's names on its module: ``dlt/__init__.py``'s ``__all__`` at 1.33.0, with its subpackages
DLTHUB_NAMES = frozenset(
    {"pipeline", "run", "attach", "source", "resource", "transformer", "defer", "destination"}
    | {"sources", "destinations", "dbt", "dataset", "config", "secrets", "state", "current"}
    | {"mark", "hub", "progress", "Schema", "Pipeline", "Relation", "Dataset", "TSecretValue"}
    | {"TSecretStrValue", "TCredentials", "common", "extract", "helpers", "normalize", "load"}
    | {"reflection", "version", "_workspace"}
)


@dataclass
class Found:
    """What discovery found, each file relative to the workspace."""

    paths: list[str]  # the setting, cleaned: where it looked
    python: list[str] = field(default_factory=list)  # the files that import dlt
    databricks: list[str] = field(default_factory=list)  # those a bundle's pipeline runs
    over_cap: list[str] = field(default_factory=list)  # too large to tell whether they are
    problems: list[str] = field(default_factory=list)

    def over_cap_unknowns(self) -> list[dict[str, Any]]:
        """Each file too large to check, as a limit unknown: it may define a pipeline."""
        why = f"the file is over {FILE_SIZE_CAP // 2**20} MB, so it was not checked for dlt"
        return [file_unknown(UnknownCategory.LIMIT, f"{why} pipelines", f) for f in self.over_cap]


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The Python files under ``paths`` in ``workspace`` that import ``dlt``, with those that a
    Databricks bundle's pipeline names as its sources set apart."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    checking = Budget(MAX_CHECKED)
    for full in _python_files(space, found.paths):
        if full in seen:
            continue
        seen.add(full)
        if len(found.python) >= MAX_FILES:
            found.problems.append(f"more than {MAX_FILES} files import dlt; the rest were not read")
            break
        kind = _kind_of(full, space, checking)
        if kind is not None:
            getattr(found, kind).append(to_posix(os.path.relpath(full, space)))
    if checking.left_out:
        found.problems.append(
            f"{checking.left_out} file{'s were' if checking.left_out > 1 else ' was'} not checked "
            f"for dlt pipelines: over {checking.megabytes} MB was read first"
        )
    if found.python:
        databricks = set(_bundle_sources(space, found))
        found.databricks = [f for f in found.python if f in databricks]
        found.python = [f for f in found.python if f not in databricks]
    return found


def _python_files(space: str, paths: list[str]) -> Iterator[str]:
    for folder in resolve_folders(space, paths):
        for full in files_under(folder, space):
            if full.endswith(".py"):
                yield full


def _bundle_sources(space: str, found: Found) -> list[str]:
    """The files the workspace's Databricks bundles name as their pipelines' sources."""
    from lineagepilot_core.readers.databricks.pipelines import source_files
    from lineagepilot_core.readers.databricks.scan import read_bundles

    bundles = read_bundles(space)
    if not any(bundle.config is not None for bundle in bundles.bundles):
        return []
    return source_files(space, bundles.bundles)


def _kind_of(full: str, space: str, checking: Budget) -> str | None:
    """``python`` for a file that imports dlt, ``over_cap`` for one too large to check, or None.
    A file that is not a regular file inside the workspace, such as a link out of it, is neither."""
    real = resolve_inside(full, space)
    if real is None or not is_regular_file(real):
        return None
    if os.path.getsize(real) > FILE_SIZE_CAP:
        return "over_cap"
    if not checking.allows():
        return None
    text = read_capped(real, FILE_SIZE_CAP, space)
    if text is None:
        return None
    checking.spend(len(text))
    return "python" if _IMPORTS_DLT.search(text) else None


def file_unknown(
    category: UnknownCategory, reason: str, file: str, line: int = 1
) -> dict[str, Any]:
    """An unknown about a file: it is listed in every review, and ``lineage.yml`` answers it by its
    file."""
    return {"category": category.value, "reason": reason, "file": file, "line": max(line, 1)}


@dataclass
class Names:
    """The names a file uses on ``dlt``: dlthub's and Databricks', each with its first line."""

    dlthub: dict[str, int] = field(default_factory=dict)
    databricks: dict[str, int] = field(default_factory=dict)
    dagster: int | None = None  # the first line that imports Dagster's integration of dlt

    @property
    def whose(self) -> str | None:
        """``dlthub``, ``databricks``, ``both`` or None. Dagster's integration is dlthub's."""
        if self.dlthub and self.databricks:
            return "both"
        if self.dlthub or (self.dagster is not None and not self.databricks):
            return "dlthub"
        return "databricks" if self.databricks else None

    def both_unknown(self, file: str) -> dict[str, Any]:
        """The unknown for a file that uses both libraries' names, naming the first of each."""
        mine, theirs = (
            min(names.items(), key=lambda i: i[1]) for names in (self.dlthub, self.databricks)
        )
        reason = (
            f"the file uses dlthub's dlt.{mine[0]} (line {mine[1]}) and Databricks' "
            f"dlt.{theirs[0]} (line {theirs[1]}), so which dlt it imports is not known; "
            "one of the two imports fails wherever it runs"
        )
        return file_unknown(UnknownCategory.NOT_LITERAL, reason, file, min(mine[1], theirs[1]))


def names_of(tree: ast.Module) -> Names:
    """The names a module uses on ``dlt``: ``dlt.<name>`` after ``import dlt``, under any alias,
    ``from dlt import <name>``, and the subpackage of ``import dlt.<name>.…`` or
    ``from dlt.<name>.… import …``."""
    found = Names()
    aliases: set[str] = set()

    def use(name: str, line: int) -> None:
        """Each name at its first line: the walk is breadth first, not in the file's order."""
        for names, known in ((found.dlthub, DLTHUB_NAMES), (found.databricks, DATABRICKS_NAMES)):
            if name in known:
                names[name] = min(line, names.get(name, line))

    def dagster(module: str, line: int) -> None:
        if any(module == m or module.startswith(f"{m}.") for m in DAGSTER_MODULES):
            found.dagster = min(line, found.dagster or line)

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                dagster(alias.name, node.lineno)
                top, _, rest = alias.name.partition(".")
                if top != "dlt":
                    continue
                if rest:
                    use(rest.split(".")[0], node.lineno)
                if alias.asname is None or not rest:
                    aliases.add(alias.asname or "dlt")
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            dagster(node.module, node.lineno)
            if node.module == "dagster_embedded_elt" and any(a.name == "dlt" for a in node.names):
                dagster("dagster_embedded_elt.dlt", node.lineno)
            top, _, rest = node.module.partition(".")
            if top != "dlt":
                continue
            if rest:
                use(rest.split(".")[0], node.lineno)
            else:
                for alias in node.names:
                    use(alias.name, node.lineno)
    if aliases:
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id in aliases
            ):
                use(node.attr, node.lineno)
    return found


def is_dlt_file(relative: str) -> bool:
    """Whether a file, by its name alone, could be one the reader reads: a Python file, or a
    ``.dlt/config.toml``."""
    name = relative.rsplit("/", 1)[-1]
    return name.endswith(".py") or is_config(relative)


def is_config(relative: str) -> bool:
    return relative == f"{CONFIG_FOLDER}/{CONFIG_FILE}" or relative.endswith(
        f"/{CONFIG_FOLDER}/{CONFIG_FILE}"
    )
