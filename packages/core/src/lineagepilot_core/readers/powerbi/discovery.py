"""Where a workspace's Power BI semantic models and reports are (tasks 9.6 and 9.7).

A Power BI Project saves each semantic model in a folder named ``<model>.SemanticModel``
(``<model>.Dataset`` in projects saved before Microsoft renamed datasets, late in 2023). The model
is in one of two formats there:

- **TMDL**: ``definition/``, with ``database.tmdl``, ``model.tmdl``, ``expressions.tmdl`` and one
  file per table in ``tables/``. It replaces ``model.bim`` when a project is saved as TMDL;
- **TMSL**: ``model.bim``, one JSON file (D-j).

``definition.pbism`` does not say which, so the folder's files do: a folder with both reads
``definition/``. What else the folder holds is not the model: ``TMDLScripts/`` holds scripts of
Desktop's TMDL view, ``DAXQueries/`` holds queries, and ``.pbi/`` holds local settings, a cache and
Power Query edits not yet applied. ``roles/``, ``perspectives/`` and ``cultures/`` in
``definition/`` say nothing of lineage.

**A report** is saved in a folder named ``<report>.Report``, with ``definition.pbir``, which says
which semantic model it reads, and its pages and visuals in one of two formats:

- **PBIR**: ``definition/``, with ``report.json``, ``version.json``, ``reportExtensions.json``,
  ``pages/pages.json``, and for each page ``pages/<page>/page.json`` and its visuals'
  ``pages/<page>/visuals/<visual>/visual.json``. Bookmarks and ``StaticResources/`` say nothing of
  lineage;
- **the legacy format**: ``report.json``, one JSON file.

**A ``.pbix`` file** is binary. It is found, so the review can say to save it as a Power BI Project,
and it is never read.

The setting ``lineagePilot.powerbi.paths`` names folders, relative to the workspace, as the other
readers' do, and by default it is the whole workspace. Nothing outside the workspace is listed,
links out of it are not followed, and the walk is bounded by the shared folder rules and by a
number of files.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.folders import (
    SKIP_SCAN_DIRS,
    WORKSPACE,
    clean_folder,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import regular_file_inside, to_posix, walk_inside

DEFAULT_PATHS = (WORKSPACE,)
MODEL_SUFFIXES = (".SemanticModel", ".Dataset")
REPORT_SUFFIX = ".Report"
DEFINITION, TABLES, BIM = "definition", "tables", "model.bim"
POINTER, LEGACY, PBIR = "definition.pbir", "report.json", "pbir"
_PBIR_FILES = ("report.json", "version.json", "reportExtensions.json")
# A TMDL file over this is not read; a table's file holds its columns, measures and partitions
TMDL_SIZE_CAP = 4 * 1024 * 1024
# model.bim holds the whole model in one file, and a legacy report.json the whole report
BIM_SIZE_CAP = 32 * 1024 * 1024
# A PBIR file: one page, one visual, or the report's settings and filters
PBIR_SIZE_CAP = 4 * 1024 * 1024
# Model and report files in one workspace: PBIR writes a file for each visual, so a report of 40
# pages of 25 visuals is a thousand files. What they hold is capped at 64 MB in all (``scan``)
MAX_FILES = 20_000
# Folders in the setting, as the extension's manifest bounds it too
MAX_PATHS = 50


@dataclass
class Model:
    """One semantic model's folder and the files of its model."""

    folder: str  # relative to the workspace
    name: str
    tmdl: list[str] = field(default_factory=list)
    bim: str | None = None
    over_cap: list[str] = field(default_factory=list)

    @property
    def format(self) -> str:
        return "tmdl" if self.tmdl else "tmsl"


@dataclass
class Report:
    """One report's folder and its files."""

    folder: str  # relative to the workspace
    name: str
    pointer: str | None = None  # definition.pbir
    legacy: str | None = None  # report.json, the legacy format
    pbir: list[str] = field(default_factory=list)
    over_cap: list[str] = field(default_factory=list)

    @property
    def files(self) -> int:
        return (self.pointer is not None) + (self.legacy is not None) + len(self.pbir)


@dataclass
class Found:
    """What discovery found, each file relative to the workspace."""

    paths: list[str]  # the setting, cleaned: where it looked
    models: list[Model] = field(default_factory=list)
    reports: list[Report] = field(default_factory=list)
    pbix: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)

    @property
    def files(self) -> int:
        models = sum(len(m.tmdl) + (m.bim is not None) + len(m.over_cap) for m in self.models)
        reports = sum(r.files + len(r.over_cap) for r in self.reports)
        return models + reports + len(self.pbix)

    def to_json(self) -> dict[str, Any]:
        return {
            "tmdl": sorted(f for m in self.models for f in m.tmdl),
            "bim": sorted(m.bim for m in self.models if m.bim is not None),
            "reports": sorted(
                f
                for r in self.reports
                for f in [*r.pbir, *(x for x in (r.pointer, r.legacy) if x is not None)]
            ),
            "pbix": sorted(self.pbix),
            "over_cap": sorted(
                [f for m in self.models for f in m.over_cap]
                + [f for r in self.reports for f in r.over_cap]
            ),
        }


def clean_paths(paths: Iterable[Any]) -> list[str]:
    """The setting's folders that are safe to use, each once, in order, and no more than
    ``MAX_PATHS``."""
    return list(dict.fromkeys(f for f in (clean_folder(p) for p in paths) if f))[:MAX_PATHS]


def model_file(relative: str) -> tuple[str, str] | None:
    """For a file of a semantic model's model, by its path alone: the model's folder and the
    file's format, ``tmdl`` or ``tmsl``. None for any other file."""
    parts = relative.split("/")
    for index in range(len(parts) - 2, -1, -1):
        if parts[index].endswith(MODEL_SUFFIXES) and _model_name(parts[index]):
            rest = parts[index + 1 :]
            folder = "/".join(parts[: index + 1])
            if rest == [BIM]:
                return folder, "tmsl"
            if (
                rest[0] == DEFINITION
                and rest[-1].endswith(".tmdl")
                and rest[1:-1] in ([], [TABLES])
            ):
                return folder, "tmdl"
            return None
    return None


def report_file(relative: str) -> tuple[str, str] | None:
    """For a file of a report, by its path alone: the report's folder and what the file is,
    ``definition.pbir``, ``report.json`` (the legacy format) or ``pbir``. None for any other
    file."""
    parts = relative.split("/")
    for index in range(len(parts) - 2, -1, -1):
        if parts[index].endswith(REPORT_SUFFIX) and len(parts[index]) > len(REPORT_SUFFIX):
            rest = parts[index + 1 :]
            folder = "/".join(parts[: index + 1])
            if rest in ([POINTER], [LEGACY]):
                return folder, rest[0]
            if rest[0] != DEFINITION:
                return None
            inner = rest[1:]
            if (
                (len(inner) == 1 and inner[0] in _PBIR_FILES)
                or inner == ["pages", "pages.json"]
                or (len(inner) == 3 and inner[0] == "pages" and inner[2] == "page.json")
                or (
                    len(inner) == 5
                    and inner[0] == "pages"
                    and inner[2] == "visuals"
                    and inner[4] == "visual.json"
                )
            ):
                return folder, PBIR
            return None
    return None


def is_pbix(relative: str) -> bool:
    return relative.lower().endswith(".pbix")


def is_powerbi_file(relative: str) -> bool:
    return (
        model_file(relative) is not None or report_file(relative) is not None or is_pbix(relative)
    )


def _model_name(folder: str) -> str:
    for suffix in MODEL_SUFFIXES:
        if folder.endswith(suffix):
            return folder[: -len(suffix)]
    return ""  # pragma: no cover - only called on a folder with a suffix


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The semantic models and reports under ``paths`` in ``workspace``, with their files, and the
    ``.pbix`` files."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    models: dict[str, Model] = {}
    reports: dict[str, Report] = {}
    seen: set[str] = set()
    count = 0
    for folder in resolve_folders(space, found.paths):
        for full in _files_under(folder, space):
            relative = to_posix(os.path.relpath(full, space))
            located = model_file(relative)
            in_report = report_file(relative) if located is None else None
            pbix = located is None and in_report is None and is_pbix(relative)
            if full in seen or (located is None and in_report is None and not pbix):
                continue
            seen.add(full)
            if count >= MAX_FILES:
                found.problems.append(
                    f"more than {MAX_FILES} Power BI model and report files; the rest were not read"
                )
                return _sorted(found, models, reports)
            real = regular_file_inside(full, space)
            if real is None:  # a link out of the workspace, or not a regular file
                continue
            count += 1
            if pbix:
                found.pbix.append(relative)
                continue
            if in_report is not None:
                _report_file(reports, in_report, relative, os.path.getsize(real))
                continue
            assert located is not None
            model_folder, kind = located
            model = models.get(model_folder)
            if model is None:
                name = _model_name(model_folder.rsplit("/", 1)[-1])
                model = models[model_folder] = Model(model_folder, name)
            cap = TMDL_SIZE_CAP if kind == "tmdl" else BIM_SIZE_CAP
            if os.path.getsize(real) > cap:
                model.over_cap.append(relative)
            elif kind == "tmdl":
                model.tmdl.append(relative)
            else:
                model.bim = relative
    return _sorted(found, models, reports)


def _report_file(
    reports: dict[str, Report], located: tuple[str, str], relative: str, size: int
) -> None:
    folder, kind = located
    report = reports.get(folder)
    if report is None:
        name = folder.rsplit("/", 1)[-1][: -len(REPORT_SUFFIX)]
        report = reports[folder] = Report(folder, name)
    if size > (BIM_SIZE_CAP if kind == LEGACY else PBIR_SIZE_CAP):
        report.over_cap.append(relative)
    elif kind == POINTER:
        report.pointer = relative
    elif kind == LEGACY:
        report.legacy = relative
    else:
        report.pbir.append(relative)


def _files_under(folder: str, space: str) -> Iterable[str]:
    """Every file below ``folder`` (or ``folder`` itself, if it is a file), in a stable order,
    leaving out tools' own state, environments and hidden folders, such as ``.pbi/``."""
    if not os.path.isdir(folder):
        yield folder
        return
    for dirpath, dirnames, filenames in walk_inside(folder, space):
        dirnames[:] = sorted(
            d for d in dirnames if d not in SKIP_SCAN_DIRS and not d.startswith(".")
        )
        for name in sorted(filenames):
            yield os.path.join(dirpath, name)


def _sorted(found: Found, models: dict[str, Model], reports: dict[str, Report]) -> Found:
    for folder in sorted(models):
        model = models[folder]
        model.tmdl.sort()
        model.over_cap.sort()
        if model.tmdl and model.bim is not None:
            found.problems.append(
                f"{model.bim} was not read: its folder has a definition folder, which replaces it"
            )
            model.bim = None
        found.models.append(model)
    for folder in sorted(reports):
        report = reports[folder]
        report.pbir.sort()
        report.over_cap.sort()
        if report.pbir and report.legacy is not None:
            found.problems.append(
                f"{report.legacy} was not read: its folder has a definition folder, which "
                "replaces it"
            )
            report.legacy = None
        found.reports.append(report)
    found.pbix.sort()
    return found
