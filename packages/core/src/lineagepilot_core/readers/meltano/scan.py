"""One read of a workspace's Meltano projects, as JSON for the linker (task 11.5).

What becomes what is the mapping note's (design_next_phase section 7.1, Phase 11):

- **A job** is a pipeline, ``meltano:<project>/job/<job>``, and each block of its tasks a task in
  it, in the order Meltano runs them (``BlockParser``): an extractor, any mappers, and a loader
  are ``<extractor>-to-<loader>``, as Meltano names the block's state; a plugin's command is
  ``<plugin>:<command>``. A job named in another's tasks is its tasks, as Meltano expands it.
- **A schedule** with a ``job`` gives the job its ``cron``; one in Meltano's older form, with an
  ``extractor`` and a ``loader``, is a pipeline of its own, ``meltano:<project>/schedule/<name>``.
  A ``transform`` other than ``skip`` runs the legacy dbt transformer, which is an unknown.
- **An extractor that no job or schedule runs** is D-af's: paired with the project's one loader in
  ``meltano:<project>/plugins``, ``heuristic``; with several loaders, an unknown that names them.
- **A block's streams** are the extractor's selection (``streams``), with the stream maps of the
  extractor, the block's mappers and an SDK loader applied, and each is the table the loader's rule
  gives (``naming``). A wildcard with no catalog read is D-ab's, unless the tap's config names
  every stream it sends (``streams.CONFIG_STREAMS``).
- **A dbt utility's command** runs dbt with its ``args`` in its ``project_dir``, matched as any dbt
  command is (``dbt_commands``).

Nothing in a project is imported or run: its files are read as data.
"""

from __future__ import annotations

import os
import posixpath
import shlex
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import MELTANO
from lineagepilot_core.parsers import safe_json
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_commands import command_link
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import MISSING, to_posix
from lineagepilot_core.readers.common.shell import parse_dbt_argv
from lineagepilot_core.readers.common.values import weakest
from lineagepilot_core.readers.common.workspace import (
    annotated_tasks,
    project_and_workspace,
    scrubbed,
)
from lineagepilot_core.readers.common.yaml_values import Value
from lineagepilot_core.readers.meltano import hub, naming, streams
from lineagepilot_core.readers.meltano.discovery import DEFAULT_PATHS, discover
from lineagepilot_core.readers.meltano.project import (
    CATALOG_SIZE_CAP,
    DEFAULT,
    HUB,
    Files,
    Found,
    Plugin,
    Problem,
    Project,
    expand,
    plain,
)

# Meltano's intervals that run nothing on their own (``meltano/core/schedule.py``)
NO_CRON = frozenset({"@once", "@manual", "@none"})
# What runs dbt: the Hub's dbt utilities' executable, and dbt's own
DBT_EXECUTABLES = frozenset({"dbt", "dbt_invoker"})
DEFAULT_PROJECT_DIR = "$MELTANO_PROJECT_ROOT/transform"
# A block's tables named in one record, and blocks in one job: enough for any real project
MAX_STREAMS = 2_000
MAX_BLOCKS = 500
_TRANSFORM_SKIP = "skip"


def file_unknown(
    category: UnknownCategory, reason: str, file: str, line: int = 1
) -> dict[str, Any]:
    """An unknown about a file: it is listed in every review, and ``lineage.yml`` answers it by its
    file."""
    return {"category": category.value, "reason": reason, "file": file, "line": max(line, 1)}


def scan_meltano(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The Meltano projects of this project's workspace, with what each job, schedule and
    extractor loads and runs, as JSON: read them with ``link_meltano``. Nothing in them is ever
    imported or run, and neither ``.env`` nor ``.meltano/`` is read."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    files = Files(space)
    problems = list(found.problems)
    unknowns: list[dict[str, Any]] = []
    pipelines: list[dict[str, Any]] = []
    opaque = 0
    index: list[ProjectIndex] = []

    def dbt_index() -> ProjectIndex:
        if not index:
            index.append(
                ProjectIndex(
                    space, manifests={root: str(manifest)} if manifest else None, focus=root
                )
            )
        return index[0]

    read = 0
    for folder in found.projects:
        project = Project(folder, files)
        try:
            project.load()
            if project.loaded:
                reading = _Reading(project, dbt_index)
                reading.read()
                pipelines += reading.pipelines
                opaque += reading.opaque
                read += 1
        except Exception as exc:  # a bug here must cost one project, and say so
            problems.append(
                f"{project.file}: the reader failed on this project: {type(exc).__name__}"
            )
        for file, problem in project.unknowns:
            unknowns.append(file_unknown(problem.category, problem.reason, file, problem.line))
        problems += project.problems
    if index:
        problems += index[0].problems
    left_out = files.budget.left_out
    if left_out:
        problems.append(
            f"{left_out} Meltano file{'s were' if left_out > 1 else ' was'} not read: over "
            f"{files.budget.megabytes} MB was read first"
        )
    result = {
        "tool": MELTANO,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "files": {"projects": found.projects, "read": read},
        "hashes": dict(sorted(files.hashes.items())),
        "pipelines": pipelines,
        "opaque": opaque,
        "unknowns": unknowns,
        "annotations": annotated_tasks(MELTANO, root, space),
        "problems": problems,
    }
    return scrubbed(result, to_posix(space))


@dataclass
class _Setting:
    """A loader's setting, with Meltano's variables put in."""

    value: Any
    confidence: str
    notes: list[str] = field(default_factory=list)
    missing: str | None = None
    file: str | None = None
    line: int = 1


@dataclass
class _Stream:
    """A stream a block sends its loader, with where its name was given."""

    name: str
    confidence: str
    file: str
    line: int
    notes: list[str] = field(default_factory=list)


class _Reading:
    """One project's pipelines."""

    def __init__(self, project: Project, dbt_index: Any) -> None:
        self.project = project
        self.dbt_index = dbt_index
        self.pipelines: list[dict[str, Any]] = []
        self.opaque = 0
        self.run: set[str] = set()  # the extractors a job or a schedule runs
        self.home = os.path.join(project.files.space, *project.folder.split("/"))
        if project.folder == WORKSPACE:
            self.home = project.files.space

    @property
    def files_read(self) -> list[str]:
        return list(self.project.read)

    def read(self) -> None:
        crons: dict[str, list[str]] = {}
        older: list[Value] = []
        for schedule in self.project.schedules:
            entry = schedule.mapping
            job = entry.get("job")
            if job is not None and isinstance(job.value, str):
                cron = _cron(entry.get("interval"))
                if job.value not in self.project.jobs:
                    reason = (
                        f"the schedule runs the job {job.value}, which the project does not have"
                    )
                    self.project.unknowns.append(
                        (job.file, Problem(UnknownCategory.DEPENDENCY, reason, job.line))
                    )
                elif cron is not None:
                    crons.setdefault(job.value, []).append(cron)
            elif "extractor" in entry or "loader" in entry:
                older.append(schedule)
        for name, entry in self.project.jobs.items():
            self.pipelines.append(self._job(name, entry, crons.get(name, [])))
        for schedule in older:
            record = self._older(schedule)
            if record is not None:
                self.pipelines.append(record)
        self._not_run()
        # Each pipeline is the project's files: the lock files and catalogs are read as needed
        for record in self.pipelines:
            record["config_paths"] = self.files_read

    # Pipelines

    def _pipeline(self, names: list[str], name: str, subkind: str, at: Value) -> dict[str, Any]:
        notes = [self.project.environment_note] if self.project.environment_note else []
        return {
            "names": [self.project.folder, *names],
            "name": name,
            "subkind": subkind,
            "file": at.file,
            "line": at.line,
            "environment": self.project.environment,
            "crons": [],
            "notes": notes,
            "unknowns": [],
            "probes": [],
            "config_paths": self.files_read,
            "tasks": [],
            "order": [],
        }

    def _job(self, name: str, entry: Value, crons: list[str]) -> dict[str, Any]:
        record = self._pipeline(["job", name], name, "job", entry)
        record["crons"] = list(dict.fromkeys(crons))
        tokens = self._tokens(entry, record)
        tasks: dict[str, dict[str, Any]] = {}
        order: list[str] = []
        for task in self._blocks(tokens, record):
            key = task["key"]
            if key in tasks:  # one block twice is one task, as one state
                kept = tasks[key]
                for list_key in ("streams", "all_tables", "runs", "unknowns", "probes"):
                    kept[list_key] += task[list_key]
            else:
                tasks[key] = task
            order.append(key)
        record["tasks"] = list(tasks.values())
        for before, after in zip(order, order[1:], strict=False):
            if before != after:
                at = tasks[after]
                link = {"from": before, "to": after, "file": at["file"], "line": at["line"]}
                if link not in record["order"]:
                    record["order"].append(link)
        return record

    def _tokens(self, entry: Value, record: dict[str, Any]) -> list[Value]:
        """The job's tasks as Meltano flattens them, each a word, with a job's name in them
        replaced by its tasks, once."""
        tasks = entry.mapping.get("tasks")
        if tasks is None:
            return []
        words = _words(tasks)
        found: list[Value] = []
        for word in words:
            job = self.project.jobs.get(word.value)
            if job is not None and self.project.find(word.value) is None:
                inner = job.mapping.get("tasks")
                found += _words(inner) if inner is not None else []
            else:
                found.append(word)
        if len(found) > MAX_BLOCKS:
            record["unknowns"].append(
                _unknown(
                    UnknownCategory.LIMIT,
                    f"the job has more than {MAX_BLOCKS} plugins in its tasks; the rest were not "
                    "read",
                    entry,
                )
            )
        return found[:MAX_BLOCKS]

    def _blocks(self, tokens: list[Value], record: dict[str, Any]) -> list[dict[str, Any]]:
        """``BlockParser.find_blocks``: an extractor, any mappers and a loader are one block, and
        any other plugin's command is one of its own."""
        found: list[tuple[Plugin, str | None, Value]] = []
        for word in tokens:
            name, _, command = word.value.partition(":")
            if ":" in command:
                name, command = word.value, ""
            plugin = self.project.find(name)
            if plugin is None:
                reason = (
                    f"the job's tasks name {word.value}, which is not a plugin or a job of the "
                    "project, so Meltano refuses the job"
                )
                record["unknowns"].append(_unknown(UnknownCategory.DEPENDENCY, reason, word))
                continue
            mapping = name if plugin.type == "mappers" and name != plugin.name else None
            found.append((plugin, mapping if mapping else (command or None), word))
        blocks: list[dict[str, Any]] = []
        at = 0
        while at < len(found):
            plugin, command, word = found[at]
            if plugin.type == "extractors":
                mappers: list[tuple[Plugin, str | None, Value]] = []
                end = at + 1
                loader = None
                while end < len(found):
                    kind = found[end][0].type
                    if kind == "mappers":
                        mappers.append(found[end])
                        end += 1
                        continue
                    if kind == "loaders":
                        loader = found[end][0]
                    break
                if loader is None:
                    reason = (
                        f"the extractor {plugin.name} is not followed by a loader in the job's "
                        "tasks, so Meltano refuses the job"
                    )
                    record["unknowns"].append(_unknown(UnknownCategory.SYNTAX_ERROR, reason, word))
                    at = end
                    continue
                self.run.add(plugin.name)
                blocks.append(self._extract_load(plugin, mappers, loader, word))
                at = end + 1
                continue
            if plugin.type in ("loaders", "mappers"):
                reason = (
                    f"the {plugin.type[:-1]} {plugin.name} does not follow an extractor in the "
                    "job's tasks, so Meltano refuses the job"
                )
                record["unknowns"].append(_unknown(UnknownCategory.SYNTAX_ERROR, reason, word))
                at += 1
                continue
            blocks.append(self._command(plugin, command, word))
            at += 1
        return blocks

    def _older(self, schedule: Value) -> dict[str, Any] | None:
        """A schedule in Meltano's older form: its extractor and loader, and its transform."""
        entry = schedule.mapping
        name = entry.get("name")
        if name is None or not isinstance(name.value, str) or not name.value:
            return None
        record = self._pipeline(["schedule", name.value], name.value, "schedule", name)
        cron = _cron(entry.get("interval"))
        record["crons"] = [cron] if cron is not None else []
        extractor = self._plugin(entry.get("extractor"), "extractors", record)
        loader = self._plugin(entry.get("loader"), "loaders", record)
        transform = entry.get("transform")
        how = transform.text if transform is not None and transform.text else _TRANSFORM_SKIP
        if extractor is None or loader is None:
            return record
        self.run.add(extractor.name)
        task = self._extract_load(extractor, [], loader, name)
        if how != _TRANSFORM_SKIP:
            reason = (
                f"its transform is {how}, which runs Meltano's legacy dbt transformer; what it "
                "runs is not read"
            )
            task["unknowns"].append(_unknown(UnknownCategory.OTHER_OPERATOR, reason, transform))
            if how == "only":  # the transformer alone: nothing is extracted
                task["streams"], task["all_tables"], task["probes"] = [], [], []
        record["tasks"].append(task)
        return record

    def _plugin(self, value: Value | None, kind: str, record: dict[str, Any]) -> Plugin | None:
        if value is None or not isinstance(value.value, str):
            return None
        found = self.project.plugins.get(kind, {}).get(value.value)
        if found is None:
            reason = (
                f"the schedule names the {kind[:-1]} {value.value}, which the project does not have"
            )
            record["unknowns"].append(_unknown(UnknownCategory.DEPENDENCY, reason, value))
        return found

    def _not_run(self) -> None:
        """D-af: the extractors no job or schedule runs, each paired with the project's one
        loader; with several, each is an unknown that names them."""
        extractors = [
            e for e in self.project.plugins.get("extractors", {}).values() if e.name not in self.run
        ]
        if not extractors:
            return
        loaders = list(self.project.plugins.get("loaders", {}).values())
        if not loaders:
            self.opaque += len(extractors)
            return
        plugins = self.project.value.mapping.get("plugins") or self.project.value
        record = self._pipeline(["plugins"], "plugins", "project", plugins)
        record["file"], record["line"] = self.project.file, max(plugins.line, 1)
        if len(loaders) == 1:
            loader = loaders[0]
            for extractor in extractors:
                at = extractor.entry.mapping["name"]
                task = self._extract_load(extractor, [], loader, at, paired=True)
                record["tasks"].append(task)
        else:
            names = ", ".join(sorted(loader.name for loader in loaders))
            for extractor in extractors:
                at = extractor.entry.mapping["name"]
                reason = (
                    f"no job or schedule runs the extractor {extractor.name}, and the project has "
                    f"several loaders, {names}, so which of them loads its streams is not known"
                )
                record["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
                for loader in loaders:
                    task = self._extract_load(extractor, [], loader, at, paired=True)
                    record["probes"] += [s["parts"] for s in task["streams"]] + task["probes"]
        self.pipelines.append(record)

    # Blocks

    def _known(self, extractor: Plugin | None) -> tuple[dict[str, str], dict[str, Found]]:
        """Meltano's own variables, for a block with this extractor, and where each came from."""
        known = {
            "MELTANO_PROJECT_ROOT": self.home,
            "MELTANO_ENVIRONMENT": self.project.environment or "",
        }
        sources: dict[str, Found] = {}
        if extractor is None:
            return known, sources
        namespace = extractor.definition.namespace
        assert namespace is not None
        known["MELTANO_EXTRACTOR_NAMESPACE"] = namespace.value
        sources["MELTANO_EXTRACTOR_NAMESPACE"] = namespace
        schema = extractor.extra("load_schema")
        if schema is not None and isinstance(schema.value.value, str):
            expanded = expand(schema.value.value, known)
            if expanded.missing is None:
                known["MELTANO_EXTRACT__LOAD_SCHEMA"] = expanded.text
                weakest_source = (
                    namespace
                    if "MELTANO_EXTRACTOR_NAMESPACE" in expanded.used
                    and namespace.confidence == "heuristic"
                    else schema
                )
                sources["MELTANO_EXTRACT__LOAD_SCHEMA"] = weakest_source
        else:
            known["MELTANO_EXTRACT__LOAD_SCHEMA"] = namespace.value
            sources["MELTANO_EXTRACT__LOAD_SCHEMA"] = namespace
        return known, sources

    def _setting(
        self, plugin: Plugin, name: str, known: dict[str, str], sources: dict[str, Found]
    ) -> _Setting | None:
        found = plugin.config(name)
        if found is None:
            return None
        value = plain(found.value)
        notes = [found.note] if found.note else []
        confidence = found.confidence
        missing: list[str] = []

        def put(item: Any) -> Any:
            nonlocal confidence
            if isinstance(item, str):
                expanded = expand(item, known)
                if expanded.missing is not None:
                    missing.append(expanded.missing)
                for used in expanded.used:
                    source = sources.get(used)
                    if source is not None:
                        confidence = weakest(confidence, source.confidence)
                        if source.note and source.note not in notes:
                            notes.append(source.note)
                return expanded.text
            if isinstance(item, dict):
                return {k: put(v) for k, v in item.items()}
            if isinstance(item, list):
                return [put(v) for v in item]
            return item

        value = put(value)
        file = found.file
        return _Setting(
            value, confidence, notes, missing[0] if missing else None, file, found.line or 1
        )

    def _extract_load(
        self,
        extractor: Plugin,
        mappers: list[tuple[Plugin, str | None, Value]],
        loader: Plugin,
        at: Value,
        paired: bool = False,
    ) -> dict[str, Any]:
        task = _task(f"{extractor.name}-to-{loader.name}", "extract_load", at)
        if self.project.environment_note:
            task["notes"].append(self.project.environment_note)
        if paired:
            task["notes"].append(
                f"nothing in the project says that {extractor.name} runs: no job or schedule runs "
                f"it, so it is paired with the project's loader {loader.name}"
            )
        rule, variant_conf, variant_note = self._rule(loader)
        if rule is None:
            variant = loader.variant
            base = loader.definition.base
            named = f"{base}, variant {variant}" if variant else f"{base}, with no variant"
            reason = (
                f"the loader {loader.name} is {named}, whose naming of tables is not read; "
                "the loaders read are MeltanoLabs' target-snowflake and target-duckdb, "
                "z3z1ma's target-bigquery and transferwise's pipelinewise-target-snowflake"
            )
            task["unknowns"].append(_unknown(UnknownCategory.NOT_FOLLOWED, reason, at))
            return task
        if variant_note:
            task["notes"].append(variant_note)
        known, sources = self._known(extractor)
        names, open_at, excluded = self._selected(extractor, known, task, at)
        names = self._mapped(extractor, mappers, loader, rule, names, known, sources, task, at)
        settings: dict[str, Any] = {}
        used: dict[str, _Setting] = {}
        unknown_setting = None
        for key in naming.SETTINGS[rule]:
            setting = self._setting(loader, key, known, sources)
            if setting is None:
                continue
            if setting.missing is not None:
                if key == "database":
                    task["notes"].append(
                        f"the loader's database is ${setting.missing}, which is not read, so "
                        "tables are matched by their schema and name"
                    )
                    continue
                unknown_setting = (key, setting.missing)
                continue
            if key == "use_raw_stream_names" and isinstance(setting.value, str):
                setting.value = setting.value.strip().lower() in ("true", "1", "yes", "on")
            settings[key] = setting.value
            used[key] = setting
        if unknown_setting is not None:
            key, variable = unknown_setting
            reason = (
                f"the loader {loader.name}'s {key} is ${variable}, which comes from the shell or "
                ".env and is not read, so the schema its tables are in is not known"
            )
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            for stream in names:
                try:
                    task["probes"].append([None, naming.table_name(rule, stream.name)])
                except naming.NamingError:
                    continue
            return task
        cap = "heuristic" if paired else "inferred"
        for stream in names[:MAX_STREAMS]:
            try:
                table = naming.table_for(rule, stream.name, settings)
            except naming.NamingError as error:
                reason = f"the stream {stream.name}: {error}"
                task["unknowns"].append(
                    {
                        **_unknown(UnknownCategory.NOT_LITERAL, reason, at),
                        "file": stream.file,
                        "line": stream.line,
                    }
                )
                continue
            confidence = weakest(stream.confidence, variant_conf, cap)
            notes = list(stream.notes)
            for key in _schema_settings(rule, stream.name, table, settings):
                setting = used.get(key)
                if setting is not None:
                    confidence = weakest(confidence, setting.confidence)
                    notes += [n for n in setting.notes if n not in notes]
            task["streams"].append(
                {
                    "stream": stream.name,
                    "parts": table.parts,
                    "confidence": confidence,
                    "file": stream.file,
                    "line": stream.line,
                    "notes": notes,
                }
            )
        if open_at is not None:
            self._all_tables(task, rule, settings, used, open_at, excluded)
        return task

    def _rule(self, loader: Plugin) -> tuple[str | None, str, str | None]:
        """The loader's naming rule (D-ag), how sure its variant is, and a note when it is the
        Hub's default."""
        definition = loader.definition
        variant = definition.variant
        if variant is None:
            return None, "heuristic", None
        rule = naming.RULES.get((definition.base, variant.value))
        return rule, variant.confidence, variant.note

    def _selected(
        self, extractor: Plugin, known: dict[str, str], task: dict[str, Any], at: Value
    ) -> tuple[list[_Stream], tuple[str, str, int] | None, list[str]]:
        """The streams the extractor selects by name; when a wildcard may select others, why, and
        where it says so; and the names it excludes."""
        select_filter = self._strings(extractor, "select_filter", task, at)
        catalog = extractor.extra("catalog")
        if catalog is not None and isinstance(catalog.value.value, str) and catalog.value.value:
            read = self._catalog(extractor, catalog, known, select_filter or [], task)
            if read is not None:
                return read, None, []
            why = (
                f"the extractor {extractor.name}'s catalog is not read, and its streams are known "
                "only from it"
            )
            return [], (why, *_where(catalog, at)), []
        select = extractor.extra("select")
        if select is None:
            patterns: list[str] = list(streams.DEFAULT_SELECT)
            select = Found(Value(patterns, extractor.file, extractor.line), DEFAULT)
        values = select.value.value if isinstance(select.value, Value) else select.value
        if not isinstance(values, list):
            reason = f"the extractor {extractor.name}'s select is not a list of patterns"
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            return [], None, []
        file, line = _where(select, at)
        items = [v if isinstance(v, Value) else Value(v, file, line) for v in values]
        patterns = [i.value for i in items if isinstance(i.value, str)]
        metadata = extractor.extra("metadata")
        meta = plain(metadata.value) if metadata is not None else {}
        meta = meta if isinstance(meta, dict) else {}
        try:
            chosen = streams.selection(patterns, meta, select_filter or [])
        except streams.TooManyRules:
            reason = (
                f"the extractor {extractor.name}'s select names more streams and patterns than "
                "are read"
            )
            task["unknowns"].append(_unknown(UnknownCategory.LIMIT, reason, at))
            return [], None, []
        # Where each stream is first named: found once, not item by item for each stream
        first: dict[str, Value] = {}
        for item in items:
            if isinstance(item.value, str):
                first.setdefault(streams.parse(item.value).stream, item)
        found = []
        note = select.note
        for name in chosen.streams:
            named_at = (file, line)
            if name in first:
                named_at = (first[name].file, first[name].line)
            elif metadata is not None and name in metadata.value.mapping:
                named_at = (metadata.value.file, metadata.value.mapping[name].line)
            notes = [note] if note else []
            found.append(_Stream(name, select.confidence, *named_at, notes))
        if not chosen.open:
            return found, None, chosen.excluded
        shown = next(
            (
                p
                for p in patterns
                if not p.startswith("!") and streams.has_wildcard(streams.parse(p).stream)
            ),
            "*.*",
        )
        configured = self._configured(extractor, known)
        if configured is not None:
            # The tap sends only the streams its config names: the rules pick among them
            names = (s.name for s in configured)
            try:
                picked = streams.among(names, patterns, meta, select_filter or [])
            except streams.TooManyRules:
                reason = (
                    f"the extractor {extractor.name}'s config names more streams than are read "
                    "against its select"
                )
                task["unknowns"].append(_unknown(UnknownCategory.LIMIT, reason, at))
                picked = []
            have = {s.name for s in found}
            for stream in configured:
                if stream.name in picked and stream.name not in have:
                    stream.confidence = weakest(stream.confidence, select.confidence)
                    stream.notes.append(
                        f"{shown} selects it among the streams the extractor's config names"
                    )
                    found.append(stream)
            return found, None, chosen.excluded
        why = (
            f"the extractor {extractor.name} selects {shown}, so its streams are known only from "
            "the tap's catalog"
        )
        return found, (why, file, line), chosen.excluded

    def _configured(self, extractor: Plugin, known: dict[str, str]) -> list[_Stream] | None:
        """The streams a tap of ``CONFIG_STREAMS`` sends, as its config names them, each where its
        name is written: None when it is another tap, or when a name is not a literal string."""
        definition = extractor.definition
        variant = definition.variant
        if variant is None or not isinstance(variant.value, str):
            return None
        rule = streams.CONFIG_STREAMS.get((definition.base, variant.value))
        if rule is None:
            return None
        setting, key = rule
        found = extractor.config(setting)
        if found is None or not isinstance(found.value, Value):
            return None
        entries = found.value.value
        if not isinstance(entries, list):
            return None
        confidence = weakest(found.confidence, variant.confidence)
        configured: list[_Stream] = []
        for entry in entries:
            name = entry.mapping.get(key) if isinstance(entry, Value) else None
            if name is None or not isinstance(name.value, str) or not name.value:
                return None
            expanded = expand(name.value, known)
            if expanded.missing is not None:
                return None
            configured.append(_Stream(expanded.text, confidence, name.file, name.line, []))
        return configured

    def _strings(
        self, plugin: Plugin, name: str, task: dict[str, Any], at: Value
    ) -> list[str] | None:
        found = plugin.extra(name)
        if found is None:
            return None
        value = plain(found.value)
        if isinstance(value, list) and all(isinstance(v, str) for v in value):
            return value
        reason = f"the extractor {plugin.name}'s {name} is not a list of patterns"
        task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
        return None

    def _catalog(
        self,
        extractor: Plugin,
        catalog: Found,
        known: dict[str, str],
        select_filter: list[str],
        task: dict[str, Any],
    ) -> list[_Stream] | None:
        """The streams the ``catalog`` extra's file selects: None when it is not read, with a note
        that says why."""
        expanded = expand(catalog.value.value, known)
        if expanded.missing is not None:
            task["notes"].append(
                f"the catalog is ${expanded.missing}, which comes from the shell or .env"
            )
            return None
        path = expanded.text
        if os.path.isabs(path):
            real = os.path.realpath(self.project.files.space)
            inside = os.path.relpath(path, real) if path.startswith(real) else None
        else:
            inside = posixpath.normpath(
                posixpath.join(self.project.folder, path.replace("\\", "/"))
            )
        if inside is None or inside.startswith("..") or posixpath.isabs(inside):
            task["notes"].append(f"the catalog, {path[:200]}, is not in the workspace")
            return None
        inside = to_posix(inside)
        if any(part.startswith(".") for part in inside.split("/")):
            task["notes"].append(f"the catalog, {inside[:200]}, is in a hidden folder, not read")
            return None
        value, text, problem = self.project.files.json(inside, CATALOG_SIZE_CAP)
        if value is None:
            if text == MISSING:
                task["notes"].append(f"the catalog, {inside[:200]}, is not in the workspace")
            elif problem is not None:
                self.project.unknowns.append((inside, problem))
            return None
        if inside not in self.project.read:
            self.project.read.append(inside)
        try:
            names = streams.catalog_streams(value, select_filter)
        except streams.TooManyRules:
            task["notes"].append(
                f"the catalog, {inside[:200]}, has more streams than are read against the "
                "extractor's select_filter"
            )
            return None
        if names is None:
            task["notes"].append(f"the catalog, {inside[:200]}, is not a Singer catalog")
            return None
        lines = safe_json.ValueLines(text, ("tap_stream_id",))
        return [
            _Stream(
                n, "inferred", inside, lines.find(n), [f"selected in the catalog {inside[:200]}"]
            )
            for n in names
        ]

    def _mapped(
        self,
        extractor: Plugin,
        mappers: list[tuple[Plugin, str | None, Value]],
        loader: Plugin,
        rule: str,
        names: list[_Stream],
        known: dict[str, str],
        sources: dict[str, Found],
        task: dict[str, Any],
        at: Value,
    ) -> list[_Stream]:
        """The streams after the stream maps of the extractor, the block's mappers and an SDK
        loader, in that order."""
        chain: list[tuple[str, Any]] = []
        own = self._setting(extractor, "stream_maps", known, sources)
        if own is not None:
            chain.append((f"the extractor {extractor.name}", own.value))
        for mapper, mapping, word in mappers:
            maps = None
            if mapping is not None and mapping in self.project.mappings:
                entry = self.project.mappings[mapping][1]
                config = entry.mapping.get("config")
                found = config.mapping.get("stream_maps") if config is not None else None
                maps = plain(found) if found is not None else None
            if maps is None:
                setting = self._setting(mapper, "stream_maps", known, sources)
                maps = setting.value if setting is not None else None
            shown = f"the mapper {mapping or mapper.name}"
            if maps is None:
                reason = (
                    f"{shown} ({mapper.name}) is not read, so what it does to the streams is not "
                    "known; they are taken to keep their names"
                )
                task["unknowns"].append(_unknown(UnknownCategory.NOT_FOLLOWED, reason, word))
                for stream in names:
                    stream.confidence = "heuristic"
                continue
            chain.append((shown, maps))
        if rule in naming.SDK_LOADERS:
            setting = self._setting(loader, "stream_maps", known, sources)
            if setting is not None:
                chain.append((f"the loader {loader.name}", setting.value))
        for shown, maps in chain:
            if not streams.is_literal_maps(maps):
                reason = f"the stream maps of {shown} are not literal, so its streams are not known"
                task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
                return []
            out: list[_Stream] = []
            for stream in names:
                renamed, problems = streams.apply_maps([stream.name], maps)
                for problem in problems:
                    task["unknowns"].append(
                        _unknown(UnknownCategory.NOT_LITERAL, f"{shown}: {problem}", at)
                    )
                for name in renamed:
                    notes = list(stream.notes)
                    if name != stream.name:
                        notes.append(f"the stream {stream.name} is {name} after {shown}'s maps")
                    out.append(_Stream(name, stream.confidence, stream.file, stream.line, notes))
            names = out
        return names

    def _all_tables(
        self,
        task: dict[str, Any],
        rule: str,
        settings: dict[str, Any],
        used: dict[str, _Setting],
        open_at: tuple[str, str, int],
        excluded_streams: list[str],
    ) -> None:
        """D-ab: streams known only from the tap's catalog load every dbt source in the loader's
        schema that nothing else loads by name, ``heuristic``; with no schema known for all of
        them, an unknown."""
        why, file, line = open_at
        schema = naming.schema_for_every_stream(rule, settings)
        if schema is None:
            reason = (
                f"{why}, and the schema its loader writes them to depends on each stream's name"
            )
            task["unknowns"].append(
                {
                    "category": UnknownCategory.NOT_LITERAL.value,
                    "reason": reason,
                    "file": file,
                    "line": line,
                }
            )
            return
        excluded = []
        for name in excluded_streams:
            try:
                excluded.append(naming.table_name(rule, name))
            except naming.NamingError:
                continue
        notes = []
        for key in ("default_target_schema", "schema", "dataset"):
            setting = used.get(key)
            if setting is not None:
                notes += setting.notes
        task["all_tables"].append(
            {
                "schema": schema,
                "database": naming.database_for_every_stream(rule, settings),
                "except": excluded,
                "why": why,
                "file": file,
                "line": line,
                "notes": notes,
            }
        )

    def _command(self, plugin: Plugin, command: str | None, at: Value) -> dict[str, Any]:
        """A plugin's command: a dbt utility's runs dbt, and any other is not read."""
        key = f"{plugin.name}:{command}" if command else plugin.name
        task = _task(key, "command", at)
        if self.project.environment_note:
            task["notes"].append(self.project.environment_note)
        definition = plugin.definition
        executable = definition.executable
        program = _text(executable.value) if executable is not None else None
        is_dbt = definition.base in hub.DBT_UTILITIES or program in DBT_EXECUTABLES
        if plugin.type == "transformers" and "dbt" in plugin.name.lower():
            reason = (
                f"{plugin.name} is a transformer, Meltano's legacy way of running dbt; what it "
                "runs is not read"
            )
            task["unknowns"].append(_unknown(UnknownCategory.OTHER_OPERATOR, reason, at))
            return task
        if plugin.type != "utilities" or not is_dbt:
            task["opaque"] = True
            return task
        if command is None:
            task["notes"].append(f"runs {plugin.name} with no command, which runs no dbt node")
            return task
        found = definition.commands.get(command)
        if found is None:
            reason = f"{plugin.name} has no command {command}, so Meltano refuses it"
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            return task
        spec = plain(found.value)
        args = spec.get("args") if isinstance(spec, dict) else spec
        runs_with = _text(spec.get("executable")) if isinstance(spec, dict) else None
        if runs_with is not None and runs_with not in DBT_EXECUTABLES:
            task["notes"].append(f"its command {command} runs {runs_with}, not dbt")
            return task
        if not isinstance(args, str):
            reason = f"{plugin.name}'s command {command} has no args that can be read"
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            return task
        try:
            words = shlex.split(args)
        except ValueError as error:
            reason = f"{plugin.name}'s command {command} cannot be split into words: {error}"
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            return task
        known, _ = self._known(None)
        argv = []
        for word in words:
            expanded = expand(word, known)
            if expanded.missing is not None:
                reason = (
                    f"{plugin.name}'s command {command} has ${expanded.missing}, which comes from "
                    "the shell or .env and is not read"
                )
                task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
                return task
            argv.append(expanded.text)
        notes = [found.note] if found.note else []
        confidence = _declared_unless_guessed(found)
        folder = self._project_dir(plugin, known, task, at)
        if folder is None:
            return task
        place, conf, more = folder
        notes += more
        confidence = weakest(confidence, conf)
        # The shared dbt-command code reads paths the POSIX way, with C:/x for C:\x (LP-lsvo)
        invocation = parse_dbt_argv(argv, cwd=to_posix(self.home))
        if invocation.project_dir is None:
            invocation.project_dir = place
        link = command_link(
            invocation,
            self.dbt_index(),
            file=at.file,
            line=at.line,
            text=" ".join(["dbt", *argv]),
            label="project_dir",
        )
        if link.get("other_project"):
            reason = (
                f"the dbt project at {link.get('project_path')} is another one, which its own "
                "server reads"
            )
            task["unknowns"].append(_unknown(UnknownCategory.REMOTE_MANIFEST, reason, at))
            return task
        link["confidence"] = weakest(link.get("confidence") or "declared", confidence)
        link["notes"] = [*link.get("notes", []), *notes]
        task["runs"].append(link)
        return task

    def _project_dir(
        self, plugin: Plugin, known: dict[str, str], task: dict[str, Any], at: Value
    ) -> tuple[str, str, list[str]] | None:
        """The dbt utility's ``project_dir``, as a path, how sure it is, and its notes."""
        found = plugin.config("project_dir")
        if found is None:
            found = Found(
                DEFAULT_PROJECT_DIR,
                DEFAULT,
                note="its project_dir is not set, so it is the dbt utility's default, "
                "$MELTANO_PROJECT_ROOT/transform",
            )
        text = _text(plain(found.value))
        if text is None:
            reason = f"{plugin.name}'s project_dir is not a path"
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            return None
        expanded = expand(text, known)
        if expanded.missing is not None:
            reason = (
                f"{plugin.name}'s project_dir is ${expanded.missing}, which comes from the shell "
                "or .env and is not read"
            )
            task["unknowns"].append(_unknown(UnknownCategory.NOT_LITERAL, reason, at))
            return None
        path = expanded.text
        if not os.path.isabs(path):
            path = os.path.join(self.home, path)
        return (
            to_posix(os.path.normpath(path)),
            _declared_unless_guessed(found),
            [found.note] if found.note else [],
        )


def _task(key: str, subkind: str, at: Value) -> dict[str, Any]:
    return {
        "key": key,
        "subkind": subkind,
        "file": at.file,
        "line": max(at.line, 1),
        "notes": [],
        "unknowns": [],
        "streams": [],
        "all_tables": [],
        "probes": [],
        "runs": [],
        "opaque": False,
    }


def _unknown(category: UnknownCategory, reason: str, at: Value) -> dict[str, Any]:
    return {"category": category.value, "reason": reason, "file": at.file, "line": max(at.line, 1)}


def _text(value: Any) -> str | None:
    if isinstance(value, Value):
        value = value.value
    return value if isinstance(value, str) and value else None


def _cron(value: Value | None) -> str | None:
    text = _text(value)
    if text is None or text.strip() in NO_CRON:
        return None
    return text.strip()


def _words(value: Value) -> list[Value]:
    """``TaskSets._as_args``: strings split at spaces, lists flattened, each word with its
    line."""
    if isinstance(value.value, str):
        return [Value(w, value.file, value.line) for w in value.value.split(" ") if w]
    found = []
    for item in value.items:
        found += _words(item)
    return found


def _where(found: Found, at: Value) -> tuple[str, int]:
    """Where a value was given: its file and line, or the block's for one from the Hub."""
    return (found.file, found.line) if found.file else (at.file, at.line)


def _declared_unless_guessed(found: Found) -> str:
    """A dbt command the project's files give is ``declared``, as any written command is; one
    from the Hub or Meltano's defaults is ``heuristic``."""
    return "heuristic" if found.source in (HUB, DEFAULT) else "declared"


def _schema_settings(
    rule: str, stream: str, table: naming.Table, settings: dict[str, Any]
) -> list[str]:
    """The settings that gave a table its schema and database, whose confidence it takes."""
    if rule == naming.BIGQUERY:
        return ["dataset"]
    if rule == naming.PIPELINEWISE:
        mapped = settings.get("schema_mapping")
        _, schema, _ = naming.split_stream(stream)
        if isinstance(mapped, dict) and mapped and schema in mapped:
            return ["schema_mapping"]
        return ["default_target_schema"]
    found = []
    if settings.get("default_target_schema"):
        found.append("default_target_schema")
    elif len(stream.split("-")) not in (2, 3) and rule == naming.SNOWFLAKE:
        found.append("schema")
    if table.database:
        found.append("database")
    if rule == naming.SNOWFLAKE and settings.get("use_raw_stream_names") is True:
        found.append("use_raw_stream_names")
    return found
