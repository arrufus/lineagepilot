"""A bundle's Spark Declarative Pipelines, as JSON for the linker (tasks 10.6 and 10.7).

- **Where a pipeline's source is:** its ``libraries``, each a ``file``, a ``notebook`` or a
  ``glob``. A path is relative to the file that wrote it. The CLI 1.28.0 expands a ``file``'s and a
  ``notebook``'s as Go's ``filepath.Glob`` does (``resourcemutator/expand_pipeline_glob_paths.go``).
  It leaves a ``glob``'s to Databricks, which takes a file, a notebook, or a folder that ends
  ``/**``, whose files it reads however deep. Its SQL and its Python are read: files, notebooks
  in Databricks' source format, and Jupyter notebooks, as ``jupyter`` reads them. One in another
  language is an unknown.
- **A module its Python imports** is its source too when importing it defines a dataset, as Python
  runs the module then. Whether it does or not, it is one of the ``files`` of each dataset that
  the importing file defines or fills, with those it imports in turn (LP-7po5).
- **Where its datasets are:** in its ``catalog`` and ``schema``, or its older ``target``, which is
  the legacy publishing mode. A setting that cannot be read is an unknown, and a dataset's name is
  then known only in part.
- **What its source means** is ``pipeline_sql``'s and ``pipeline_python``'s. A file's ``USE`` and
  ``SET`` are its own, and a notebook's are for all its cells.

A name a query reads is one of the pipeline's own datasets when it is the same table, a private
dataset's name written alone, or any dataset's name written with ``LIVE.``. In the legacy mode a
name written alone is the workspace's own, in a catalog and schema the bundle does not say. What is
not the pipeline's is a table outside it, for the linker to match to dbt's (D-q).

A dataset is named as the pipeline writes it (D-n). Two that share a name in two schemas are told
apart by the full name of the later one. One defined twice is one dataset that reads what both do.
"""

from __future__ import annotations

import os
import posixpath
from collections import deque
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.folders import files_under
from lineagepilot_core.readers.common.globs import BadPattern, TooMuchWork, Work, go_glob
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import Budget, resolve_inside, to_posix
from lineagepilot_core.readers.databricks.bundle import MAX_TOTAL, REFUSED, Bundle
from lineagepilot_core.readers.databricks.jupyter import NotNotebook, Numbered, read_notebook
from lineagepilot_core.readers.databricks.pipeline_python import PipelineLoader, PipelineSource
from lineagepilot_core.readers.databricks.pipeline_sql import (
    MAX_VALUE,
    Dataset,
    Flow,
    SqlSource,
    Table,
    TableRead,
    Unread,
)
from lineagepilot_core.readers.databricks.resources import (
    NOTEBOOK_HEADER,
    ResourceReader,
    has_sql,
    is_remote,
    not_python,
    notebook_cells,
    other_languages,
)
from lineagepilot_core.readers.databricks.values import Value

# Source files of one pipeline: far more than any real pipeline has
MAX_SOURCES = 1_000
# What a pipeline's source may be, by its extension; a folder's other files are not source
_SQL = ".sql"
_PYTHON = ".py"
_JUPYTER = ".ipynb"
_NOT_READ = (".scala", ".r")
# The category of a source's unknown that names none
_IN_SQL = (UnknownCategory.SQL,)
# The wildcards of Go's filepath.Glob
_WILDCARDS = frozenset("*?[")


@dataclass
class PipelinesRead:
    """The pipelines of the workspace's bundles, as records, with the source files they read."""

    pipelines: list[dict[str, Any]] = field(default_factory=list)
    hashes: dict[str, str] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)


def read_pipelines(space: str, bundles: list[Bundle], index: ProjectIndex) -> PipelinesRead:
    """Every pipeline of ``bundles``, read from the workspace ``space``, a real path, whose index
    is ``index``."""
    out = PipelinesRead()
    budget = Budget(MAX_TOTAL)
    matching, filling = Work(), Work()
    for bundle in bundles:
        if bundle.config is None:
            continue
        reader = _Pipelines(space, bundle, budget, out.hashes, matching, filling, index)
        pipelines = bundle.config.get("resources", "pipelines")
        for key, pipeline in sorted(pipelines.mapping.items()) if pipelines is not None else ():
            if isinstance(pipeline.value, dict):
                out.pipelines.append(reader.pipeline(key, pipeline))
    if budget.left_out:
        out.problems.append(
            f"{budget.left_out} pipeline source file{'s were' if budget.left_out > 1 else ' was'} "
            f"not read: over {budget.megabytes} MB was read first"
        )
    return out


def source_files(space: str, bundles: list[Bundle]) -> list[str]:
    """The files the pipelines of ``bundles`` name as their sources, relative to the workspace
    ``space``, a real path, found as ``read_pipelines`` finds them, and none of them read. The dlt
    reader leaves these to this reader, whatever they import (D-v)."""
    budget = Budget(MAX_TOTAL)
    matching, filling = Work(), Work()
    found: dict[str, None] = {}
    for bundle in bundles:
        if bundle.config is None:
            continue
        reader = _Pipelines(space, bundle, budget, {}, matching, filling, None)
        pipelines = bundle.config.get("resources", "pipelines")
        for _key, pipeline in sorted(pipelines.mapping.items()) if pipelines is not None else ():
            if isinstance(pipeline.value, dict):
                record: dict[str, Any] = {"unknowns": [], "notes": []}
                for relative, _at in reader._files(record, pipeline):
                    found[relative] = None
    return list(found)


@dataclass
class _Ingested:
    """What a managed ingestion pipeline defines, as a source file's statements would."""

    datasets: list[Dataset] = field(default_factory=list)
    unknowns: list[Unread] = field(default_factory=list)
    flows: list[Flow] = field(default_factory=list)


class _Pipelines(ResourceReader):
    """One bundle's pipelines."""

    files = "pipeline source files"

    def __init__(
        self,
        space: str,
        bundle: Bundle,
        budget: Budget,
        hashes: dict[str, str],
        matching: Work,
        filling: Work,
        index: ProjectIndex | None,  # None to list the pipelines' files alone
    ) -> None:
        super().__init__(space, bundle, budget, hashes)
        self.matching = matching
        self.filling = filling
        self.index = index

    def pipeline(self, key: str, pipeline: Value) -> dict[str, Any]:
        bundle = self.bundle
        record: dict[str, Any] = {
            "bundle": bundle.id_name,
            "folder": bundle.folder,
            "key": key,
            "name": self._literal(pipeline.get("name")),
            "file": pipeline.file,
            "line": pipeline.line,
            "target": bundle.target,
            "no_target": bundle.no_target,
            "named_by_folder": bundle.named_by_folder,
            "datasets": [],
            "unknowns": [],
            "notes": [],
        }
        catalog = self._setting(record, pipeline, "catalog")
        legacy = pipeline.get("schema") is None and pipeline.get("target") is not None
        schema = self._setting(record, pipeline, "target" if legacy else "schema")
        values, missing = self._configuration(pipeline)

        def settings() -> SqlSource:
            return SqlSource(catalog, schema, legacy, values, missing, self.filling.spend)

        sources = _Sources(self, record)
        loader = PipelineLoader(self.space, self.index, settings, self.budget)
        waiting = deque(self._files(record, pipeline))
        named = {relative for relative, _ in waiting}
        while waiting:
            relative, at = waiting.popleft()
            if relative.lower().endswith((_PYTHON, _JUPYTER)):
                if relative.lower().endswith(_PYTHON):
                    self._python(record, sources, loader, relative, at)
                else:
                    self._jupyter(record, sources, loader, settings, relative, at)
                for module in loader.modules():
                    # Importing it defines datasets, so it is one of the pipeline's sources
                    if module.defines and module.rel not in named:
                        named.add(module.rel)
                        waiting.append((module.rel, at))
                continue
            if not relative.lower().endswith(_SQL):
                sources.not_read.setdefault((at.file, at.line), (at, []))[1].append(relative)
                continue
            text = self._read(record, relative, at)
            if text is None:
                continue
            source = settings()
            try:
                self._source(record, source, text, relative)
            except TooMuchWork:
                self._too_much_filled(record, relative, at)
            sources.add(relative, source)
        for module in loader.modules():
            if module.sha256:
                self.hashes[module.rel] = module.sha256
        ingestion = pipeline.get("ingestion_definition")
        if ingestion is not None:
            sources.add(ingestion.file, self._ingestion(record, ingestion, catalog, schema))
        sources.finish()
        return record

    def _ingestion(
        self, record: dict[str, Any], ingestion: Value, catalog: str | None, schema: str | None
    ) -> _Ingested:
        """A managed ingestion pipeline's objects (Lakeflow Connect, LP-3hd): each table it copies
        is one of its datasets, a streaming table in its destination catalog and schema, named
        as its source table unless ``destination_table`` says. A whole schema, or a report, copies
        tables the bundle does not name: an unknown."""
        ingested = _Ingested()
        objects = ingestion.get("objects")
        for item in objects.items if objects is not None else ():
            table = item.get("table")
            if table is None:
                kind = next((k for k in ("schema", "report") if item.get(k) is not None), None)
                if kind is not None:
                    what = item.get(kind)
                    source = self._literal(what.get("source_schema") or what.get("source_url"))
                    why = (
                        f"it copies a whole {kind}"
                        + (f", {source[:120]}," if source else "")
                        + " whose tables are known only to the source it copies from"
                    )
                    self._unknown(record, UnknownCategory.SERVICE_OBJECT, why, what)
                continue
            parts = []
            for key, default in (
                ("destination_catalog", catalog),
                ("destination_schema", schema),
                ("destination_table", None),
            ):
                value = table.get(key)
                if value is None and key == "destination_table":
                    key, value = "source_table", table.get("source_table")
                if value is None:
                    parts.append(default)
                    continue
                parts.append(self._filled(record, value, f"its {key}") or None)
                if parts[-1] is None:
                    break
            if len(parts) < 3 or parts[2] is None:
                continue  # an unknown says why, unless it names no table at all
            ingested.datasets.append(
                Dataset("streaming_table", parts[2], parts if parts[1] else None, table.line)
            )
        return ingested

    def _python(
        self,
        record: dict[str, Any],
        sources: _Sources,
        loader: PipelineLoader,
        relative: str,
        at: Value,
    ) -> None:
        text = self._read(record, relative, at)
        if text is None:
            return
        other = not_python(text)
        if other:
            magics = ", ".join(f"%{m}" for m in other)
            self._unknown(
                record,
                UnknownCategory.SHELL_SCRIPT,
                f"the notebook has cells that are not Python ({magics}), not read",
                Value(None, relative, 1),
            )
        self._evaluate(record, sources, loader, relative, at, text)

    def _jupyter(
        self,
        record: dict[str, Any],
        sources: _Sources,
        loader: PipelineLoader,
        settings: Callable[[], SqlSource],
        relative: str,
        at: Value,
    ) -> None:
        """A Jupyter notebook: its Python as a Python file's, or each SQL cell as a SQL file is."""
        text = self._read(record, relative, at)
        if text is None:
            return
        try:
            notebook = read_notebook(text)
        except NotNotebook as error:
            self._unknown(record, UnknownCategory.SYNTAX_ERROR, f"{relative} {error.reason}", at)
            return
        if notebook.language not in ("python", "sql"):
            sources.not_read.setdefault((at.file, at.line), (at, []))[1].append(relative)
            return
        other = notebook.other()
        if other:
            magics = ", ".join(f"%{m}" for m, _ in other)
            what = "that are not Python" if notebook.language == "python" else "in another language"
            self._unknown(
                record,
                UnknownCategory.SHELL_SCRIPT,
                f"the notebook has cells {what} ({magics}), not read",
                Value(None, relative, min(line for _, line in other)),
            )
        if notebook.language == "python":
            python = notebook.python()
            self._evaluate(record, sources, loader, relative, at, python.text, python)
            return
        source = settings()
        cells, lines = notebook.sql()
        try:
            for cell_text, first in cells:
                if has_sql(cell_text):
                    source.read(cell_text, first)
        except TooMuchWork:
            self._too_much_filled(record, relative, at)
        sources.add(relative, source, lines)

    def _evaluate(
        self,
        record: dict[str, Any],
        sources: _Sources,
        loader: PipelineLoader,
        relative: str,
        at: Value,
        text: str,
        lines: Numbered | None = None,
    ) -> None:
        """A source's Python, read as a module of the pipeline's; ``lines``, the file's line of each
        of its lines, when they are not its own."""
        source = PipelineSource(os.path.join(self.space, *relative.split("/")), self.index, loader)
        try:
            source.evaluate(text.encode("utf-8"))
        except TooMuchWork:
            self._too_much_filled(record, relative, at)
        except Exception as error:  # a bug here must cost one file, and say so
            why = f"{relative}: the reader failed on this file: {type(error).__name__}"
            self._unknown(record, UnknownCategory.LIMIT, why, at)
        sources.add(relative, source, lines)

    def _too_much_filled(self, record: dict[str, Any], relative: str, at: Value) -> None:
        why = f"{relative}: filling in its values would take more than the reader's limit"
        self._unknown(record, UnknownCategory.LIMIT, why, at)

    def _source(self, record: dict[str, Any], source: SqlSource, text: str, relative: str) -> None:
        if not text.startswith(NOTEBOOK_HEADER):
            source.read(text)
            return
        cells = notebook_cells(text)
        other = other_languages(cells)
        if other:
            magics = ", ".join(f"%{m}" for m in other)
            self._unknown(
                record,
                UnknownCategory.SHELL_SCRIPT,
                f"the notebook has cells in another language ({magics}), not read",
                Value(None, relative, 1),
            )
        for cell, line in cells:
            if has_sql(cell):
                source.read(cell, line)

    # Settings

    def _setting(self, record: dict[str, Any], pipeline: Value, key: str) -> str | None:
        """A pipeline's ``catalog``, ``schema`` or ``target``; None, with an unknown, when it is
        given and cannot be read."""
        value = pipeline.get(key)
        if value is None or value.value in (None, ""):
            return None
        return self._filled(record, value, f"its {key}") or None

    def _configuration(self, pipeline: Value) -> tuple[dict[str, str], dict[str, str]]:
        """The pipeline's ``configuration``, which its SQL reads as ``${key}``: each value, and why
        each that cannot be read cannot."""
        values: dict[str, str] = {}
        missing: dict[str, str] = {}
        given = pipeline.get("configuration")
        for key, value in given.mapping.items() if given is not None else ():
            filled = self.references.fill(value.value)
            if filled.unfilled:
                first = filled.unfilled[0]
                missing[key] = (
                    f"which the pipeline's configuration gives from {first.reference}: that "
                    f"{self._why(first)}"
                )
            elif isinstance(filled.value, dict | list) or filled.value is None:
                missing[key] = "which the pipeline's configuration gives no text for"
            else:
                text = str(filled.value)
                if isinstance(filled.value, bool):
                    text = text.lower()
                if len(text) > MAX_VALUE:
                    missing[key] = (
                        "which the pipeline's configuration gives a value of over "
                        f"{MAX_VALUE:,} characters"
                    )
                else:
                    values[key] = " ".join(text.splitlines())
        return values, missing

    # Source files

    def _files(self, record: dict[str, Any], pipeline: Value) -> Iterator[tuple[str, Value]]:
        """Each source file the pipeline's libraries name, once, with the path that names it."""
        seen: set[str] = set()
        libraries = pipeline.get("libraries")
        for library in libraries.items if libraries is not None else ():
            for kind, name in (("file", "path"), ("notebook", "path"), ("glob", "include")):
                at = library.get(kind, name)
                if at is None:
                    continue
                what = f"the pipeline's {kind}"
                text = self._path(record, at, what, notebook=kind != "file")
                if text is None:
                    continue
                if kind != "glob" and _WILDCARDS.intersection(text) and self._own_file(at):
                    why = (
                        f"{what} {at.value[:120]}: the Databricks CLI expands a pattern only in a "
                        "path relative to the bundle's files"
                    )
                    self._unknown(record, UnknownCategory.NOT_LITERAL, why, at)
                    continue
                if is_remote(text):
                    self._unknown(
                        record,
                        UnknownCategory.SERVICE_OBJECT,
                        f"{what} {text} is in the Databricks workspace, not in the bundle's files",
                        at,
                    )
                    continue
                found = self._folder(record, text, at) if kind == "glob" else None
                if found is None:
                    found = self._matches(record, what, text, at)
                for relative in found:
                    if relative in seen:
                        continue
                    if len(seen) >= MAX_SOURCES:
                        why = f"the pipeline has over {MAX_SOURCES:,} source files; the rest were "
                        self._unknown(record, UnknownCategory.LIMIT, why + "not read", at)
                        return
                    seen.add(relative)
                    yield relative, at

    def _folder(self, record: dict[str, Any], text: str, at: Value) -> list[str] | None:
        """The source files in a ``glob``'s folder, when it is one (``src/**``), however deep."""
        folder = text.removesuffix("/**") if text != "**" else "."
        if folder == text:
            return None
        relative = self._relative(folder or ".", at)
        real = resolve_inside(os.path.join(self.space, *relative.split("/")), self.space)
        if real is None or not os.path.isdir(real):
            why = "is outside the workspace" if real is None else "is not a folder in the workspace"
            category = UnknownCategory.NOT_LITERAL
            self._unknown(record, category, f"the pipeline's glob {text}: {relative} {why}", at)
            return []
        found: list[str] = []
        try:
            for full in files_under(real, self.space):
                self.matching.spend(1)
                if full.lower().endswith((_SQL, _PYTHON, _JUPYTER, *_NOT_READ)):
                    found.append(to_posix(os.path.relpath(full, self.space)))
        except TooMuchWork:
            self._too_much(record, f"the pipeline's glob {text}", at)
        return found

    def _matches(self, record: dict[str, Any], what: str, text: str, at: Value) -> list[str]:
        """The files a path names: itself, or what it matches when the CLI takes it as a pattern."""
        relative = self._relative(text, at)
        if not _WILDCARDS.intersection(text):
            return [relative]
        if what.endswith("glob"):
            why = f"{what} {text} is neither a file nor a folder that ends /**"
            self._unknown(record, UnknownCategory.NOT_LITERAL, why, at)
            return []
        base = posixpath.dirname(at.file)
        try:
            matches = go_glob(
                os.path.join(self.space, *base.split("/")), text, self.space, self.matching.spend
            )
        except BadPattern as error:
            why = f"{REFUSED}: {what} {text} is not a pattern: {error}"
            self._unknown(record, UnknownCategory.SYNTAX_ERROR, why, at)
            return []
        except TooMuchWork:
            self._too_much(record, f"{what} {text}", at)
            return []
        if not matches:
            why = f"{what} {text} matches no file in the workspace"
            self._unknown(record, UnknownCategory.NOT_LITERAL, why, at)
        return [posixpath.normpath(posixpath.join(base, match)) for match in matches]

    def _too_much(self, record: dict[str, Any], what: str, at: Value) -> None:
        why = f"{what}: finding its files would take more work than the reader's limit"
        self._unknown(record, UnknownCategory.LIMIT, why, at)


class _Sources:
    """One pipeline's sources, and what they say together: which datasets there are, and which of
    them each one reads."""

    def __init__(self, reader: _Pipelines, record: dict[str, Any]) -> None:
        self.reader = reader
        self.record = record
        self.not_read: dict[tuple[str, int], tuple[Value, list[str]]] = {}
        self.sources: list[tuple[str, SqlSource | PipelineSource | _Ingested]] = []
        self.by_table: dict[tuple[str | None, ...], dict[str, Any]] = {}
        self.private: dict[str, dict[str, Any]] = {}
        self.by_name: dict[str, list[dict[str, Any]]] = {}
        self.keys: set[str] = set()
        self.noted: set[tuple[str, str, tuple[str | None, ...]]] = set()  # reads there are already
        self.said: set[tuple[int, str, int, str]] = set()  # each unknown, by its record
        # The file's line of each line of a source that is not its file's text: a Jupyter
        # notebook's, whose cells are read as one text (LP-7q3b)
        self.lines: dict[str, Numbered] = {}

    def add(
        self,
        file: str,
        source: SqlSource | PipelineSource | _Ingested,
        lines: Numbered | None = None,
    ) -> None:
        self.sources.append((file, source))
        if lines is not None:
            self.lines[file] = lines

    def _line(self, file: str, line: int) -> int:
        """The line of ``file`` that a source's line is on."""
        lines = self.lines.get(file)
        return line if lines is None else lines.line(line)

    def finish(self) -> None:
        """The record's datasets and unknowns, once every source is read: a dataset may be read
        before the file that defines it."""
        for at, files in self.not_read.values():
            first, more = files[0], len(files) - 1
            shown = first + (f" and {more} more" if more else "")
            self.reader._unknown(
                self.record,
                UnknownCategory.SHELL_SCRIPT,
                f"{shown} {'are' if more else 'is'} not read: only a pipeline's SQL and Python "
                "files are",
                at,
            )
        defined = []
        for file, source in self.sources:
            for unread in source.unknowns:
                self._unknown(self.record, unread, file)
            for dataset in source.datasets:
                record = self._dataset(file, dataset)
                self._draws_on(record, file, source)
                defined.append((file, dataset, record))
        for file, dataset, record in defined:
            for unread in dataset.unknowns:
                self._unknown(record, unread, file)
            for read in dataset.reads:
                self._read(record, file, read)
        for file, source in self.sources:
            for flow in source.flows:
                self._flow(file, flow, source)
        self._uncalled()

    def _flow(self, file: str, flow: Flow, source: SqlSource | PipelineSource | _Ingested) -> None:
        """What fills a dataset: what it reads, the dataset does. A flow's file that is not the
        dataset's is one of its ``files``, as a change to it changes what fills the dataset."""
        fills = self._own(flow.table, flow.name, by_name=True)
        if fills is not None and file != fills["file"]:
            fills["files"] = list(dict.fromkeys([*fills.get("files", []), file]))
        if flow.reason is not None:
            self._unknown(fills or self.record, (flow.reason, flow.line, flow.category), file)
            return
        if fills is None:
            name = ".".join(part for part in flow.table or [] if part)
            sinks = {
                sink for _, s in self.sources if isinstance(s, PipelineSource) for sink in s.sinks
            }
            if flow.name is not None and flow.name.lower() in sinks:
                why = (
                    f"{flow.what} fills the sink {flow.name}, and what goes into a sink is not read"
                )
            else:
                why = f"{flow.what} fills {name}, which none of the pipeline's sources defines"
            self._unknown(self.record, (why, flow.line, UnknownCategory.NOT_FOLLOWED), file)
            return
        for unread in flow.unknowns:
            self._unknown(fills, unread, file)
        for read in flow.reads:
            self._read(fills, file, read)
        self._draws_on(fills, file, source)

    def _draws_on(
        self, record: dict[str, Any], file: str, source: SqlSource | PipelineSource | _Ingested
    ) -> None:
        """The workspace modules that reading a dataset's Python file read, besides the file, as
        ``files``: its code runs theirs, so a change to one may change what it makes (LP-7po5)."""
        if not isinstance(source, PipelineSource):
            return
        modules = [module for module in source.modules_reached() if module != file]
        if modules:
            record["files"] = list(dict.fromkeys([*record.get("files", []), *modules]))

    def _uncalled(self) -> None:
        """What a function would define that its own file does not call: an unknown, unless another
        of the pipeline's sources calls it, which has then defined it."""
        sources = [(f, s) for f, s in self.sources if isinstance(s, PipelineSource)]
        followed = {function for _, source in sources for function in source.followed}
        notes = dict.fromkeys(note for _, source in sources for note in source.notes)
        self.record["notes"] += [n for n in notes if n not in self.record["notes"]]
        said: set[tuple[str, int]] = set()
        for file, source in sources:
            for function, unread in source.uncalled:
                if function not in followed and (file, unread[1]) not in said:
                    said.add((file, unread[1]))
                    self._unknown(self.record, unread, file)

    def _dataset(self, file: str, dataset: Dataset) -> dict[str, Any]:
        """The record of a dataset, which is the one there is when it is defined twice."""
        name = dataset.name.lower()
        there = self.private.get(name) if dataset.private else self._own(dataset.table, None)
        if there is not None:
            return there
        key = dataset.name
        if name in self.keys:
            # Two datasets of one name, in two schemas: the later is told apart by its full name
            full = ".".join(p for p in dataset.table or [] if p)
            taken = not full or full.lower() in self.keys
            key = f"{key}@{file}:{self._line(file, dataset.line)}" if taken else full
        self.keys.add(key.lower())
        record: dict[str, Any] = {
            "key": key,
            "type": dataset.kind,
            "file": file,
            "line": self._line(file, dataset.line),
            "table": dataset.table,
            "reads": [],
            "after": [],
            "unknowns": [],
        }
        if dataset.guessed:
            record["guessed"] = True
        if dataset.private:
            self.private[name] = record
        elif dataset.table is not None:
            self.by_table[_folded(dataset.table)] = record
        self.by_name.setdefault(name.split(".")[-1], []).append(record)
        self.record["datasets"].append(record)
        return record

    def _own(
        self, table: Table | None, name: str | None, by_name: bool = False
    ) -> dict[str, Any] | None:
        """The pipeline's dataset that is this table, or that has this name written alone."""
        if name is not None and name.lower() in self.private:
            return self.private[name.lower()]
        if table is not None and _folded(table) in self.by_table:
            return self.by_table[_folded(table)]
        if name is not None and by_name:
            found = self.by_name.get(name.lower(), ())
            return found[0] if len(found) == 1 else None
        return None

    def _read(self, record: dict[str, Any], file: str, read: TableRead) -> None:
        """A table a dataset reads: one of the pipeline's datasets, or one outside it."""
        own = self._own(read.table, read.name, by_name=read.own)
        if own is not None and own is not record:
            if self._first(record, "after", (own["key"],)):
                line = self._line(file, read.line)
                record["after"].append({"key": own["key"], "file": file, "line": line})
            return
        if record["table"] is not None and _folded(record["table"]) == _folded(read.table):
            return  # a dataset cannot read itself
        if self._first(record, "reads", tuple(read.table)):
            found = {"table": read.table, "file": file, "line": self._line(file, read.line)}
            record["reads"].append({**found, "guessed": True} if read.guessed else found)

    def _first(self, record: dict[str, Any], side: str, what: tuple[str | None, ...]) -> bool:
        """Whether this is the first time a dataset is said to read something."""
        read = (record["key"], side, what)
        new = read not in self.noted
        self.noted.add(read)
        return new

    def _unknown(self, record: dict[str, Any], unread: Unread, file: str) -> None:
        """Something not read, said once: a Python function may come to it at each call."""
        why, line, *given = unread
        [category] = given or _IN_SQL
        lines = self.lines.get(file)
        if lines is not None:
            why, line = lines.reason(why), lines.line(line)
        said = (id(record), file, line, why)
        if said not in self.said:
            self.said.add(said)
            record["unknowns"].append(
                {"category": category.value, "reason": why, "file": file, "line": line}
            )


def _folded(table: Table) -> tuple[str | None, ...]:
    """A table's name as Databricks compares it, whatever its case."""
    return tuple(part.lower() if part is not None else None for part in table)
