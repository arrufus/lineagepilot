"""The metadata graph (design section 5, and design_next_phase section 7.1 for Phase 7).

Nodes are dbt nodes and physical relations; pipelines and tasks, such as Airflow DAGs and
their tasks; and consumers, which read dbt's models from outside it, such as a metric or a
dashboard. A pipeline, task or consumer has a ``tool`` (``airflow``, ``dbt_semantic``...) and
may have a ``subkind`` (DAG, job, metric, view...). Columns belong to nodes, a consumer's
columns too. Edges point the way data or control flows, from ``upstream`` to ``downstream``:

| Kind              | Upstream -> downstream                                    |
|-------------------|-----------------------------------------------------------|
| ``depends_on``    | the dbt node depended on -> the dbt node that depends on it |
| ``derives``       | source column -> derived column                           |
| ``materialises``  | dbt node -> the physical relation it builds or reads      |
| ``orchestrates``  | task -> the dbt node it runs                              |
| ``task_depends_on`` | upstream task -> downstream task                        |
| ``loads``         | task -> the relation or source it writes                  |
| ``consumes``      | consumer (or its column) -> the node (or column) it reads |
| ``part_of``       | a part -> what it is part of: a field to its view, a view |
|                   | to its explore, a table to its model                      |

Every edge carries evidence: where it came from, how sure it is, which artifact version
it was read from, and where to navigate to. An edge found by more than one source keeps
every piece of evidence. References that cannot be resolved are ``Unresolved`` records,
shown to the user and never dropped (review finding F07).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from types import MappingProxyType
from typing import Any


class NodeKind(str, Enum):
    MODEL = "model"
    SEED = "seed"
    SNAPSHOT = "snapshot"
    SOURCE = "source"
    EXPOSURE = "exposure"
    RELATION = "relation"
    PIPELINE = "pipeline"
    TASK = "task"
    CONSUMER = "consumer"


DBT_KINDS = frozenset(
    {NodeKind.MODEL, NodeKind.SEED, NodeKind.SNAPSHOT, NodeKind.SOURCE, NodeKind.EXPOSURE}
)
PIPELINE_KINDS = frozenset({NodeKind.PIPELINE, NodeKind.TASK})
# The kinds that carry a tool
TOOL_KINDS = PIPELINE_KINDS | {NodeKind.CONSUMER}

AIRFLOW = "airflow"
DAGSTER = "dagster"
DATABRICKS = "databricks"
GITHUB_ACTIONS = "github_actions"
DLT = "dlt"
MELTANO = "meltano"
OPENLINEAGE = "openlineage"
LOOKER = "looker"
LIGHTDASH = "lightdash"
POWERBI = "powerbi"


def kind_name(kind: NodeKind, tool: str | None = None) -> str:
    """The kind as protocol 2, the CLI and the exports write it: ``task``, with the tool beside
    it, whatever the tool. ``tool`` is taken so a caller need not know which kinds have one."""
    return kind.value


# Up to this many pieces of evidence on an edge, a list search is cheaper than a set
_EVIDENCE_LIST = 8


def _shared(*args: Any, **kwargs: Any) -> Any:
    raise TypeError("a shared empty list or mapping cannot be changed: give the record its own")


class _NoItems(list):  # type: ignore[type-arg]
    """The empty list every column without items shares: its tags, say. It cannot be changed."""

    __slots__ = ()
    append = extend = insert = remove = pop = clear = sort = reverse = _shared
    __setitem__ = __delitem__ = __iadd__ = __imul__ = _shared


class _NoEntries(dict):  # type: ignore[type-arg]
    """The empty mapping every column without entries shares: its meta, say. It cannot be
    changed."""

    __slots__ = ()
    __setitem__ = __delitem__ = update = setdefault = pop = popitem = clear = __ior__ = _shared


# A graph's columns without tags, meta, test types or stats share these: at 5,000 models with
# every reader on, 768,056 empty lists and mappings of their own took 56 MB (LP-8as)
NO_ITEMS: list[Any] = _NoItems()
NO_ENTRIES: dict[str, Any] = _NoEntries()


def _no_items() -> list[Any]:
    return NO_ITEMS


def _no_entries() -> dict[str, Any]:
    return NO_ENTRIES


class EdgeKind(str, Enum):
    DEPENDS_ON = "depends_on"
    DERIVES = "derives"
    MATERIALISES = "materialises"
    ORCHESTRATES = "orchestrates"
    TASK_DEPENDS_ON = "task_depends_on"
    LOADS = "loads"
    CONSUMES = "consumes"
    PART_OF = "part_of"


class Origin(str, Enum):
    """Where a fact was read from."""

    MANIFEST = "manifest"
    COMPILED_SQL = "compiled_sql"
    CATALOG = "catalog"
    DAG_STATIC = "dag_static"
    ANNOTATION = "annotation"
    DAGSTER_DEFS = "dagster_defs"
    LOOKML = "lookml"
    LIGHTDASH = "lightdash"
    POWERBI_PROJECT = "powerbi_project"
    DATABRICKS_BUNDLE = "databricks_bundle"
    GITHUB_WORKFLOW = "github_workflow"
    DLT_STATIC = "dlt_static"
    MELTANO = "meltano"
    OPENLINEAGE = "openlineage"


class Confidence(str, Enum):
    """How sure we are: the artifact states it, parsing derived it, a pattern guessed it, or a
    record of a run shows it, such as an OpenLineage run event (D-11)."""

    DECLARED = "declared"
    INFERRED = "inferred"
    HEURISTIC = "heuristic"
    OBSERVED = "observed"


# How sure each confidence is, the strongest first: the one order, for everything that compares
# them (LP-sn4). A fact from a record of a run is below what a definition declares, as no rule and
# no traversal may treat it as declared, and above what parsing derives (D-11; the owner's
# decision, 20 December 2026): a run shows that the data flowed, once
CONFIDENCE_ORDER: tuple[Confidence, ...] = (
    Confidence.DECLARED,
    Confidence.OBSERVED,
    Confidence.INFERRED,
    Confidence.HEURISTIC,
)
# Each one's place in it, the strongest 0. A confidence is a str, so its value finds it too
CONFIDENCE_RANK: Mapping[Confidence, int] = MappingProxyType(
    {level: n for n, level in enumerate(CONFIDENCE_ORDER)}
)


def strongest(*levels: Confidence) -> Confidence:
    """The strongest of these confidences."""
    return min(levels, key=CONFIDENCE_RANK.__getitem__)


def weakest(*levels: Confidence) -> Confidence:
    """The weakest of these confidences."""
    return max(levels, key=CONFIDENCE_RANK.__getitem__)


@dataclass(frozen=True, slots=True)
class ArtifactVersion:
    """The file a fact was read from, and which version of it."""

    path: str
    sha256: str | None = None
    generated_at: str | None = None  # dbt artifacts, and an OpenLineage file's newest event
    dbt_version: str | None = None  # dbt artifacts only


@dataclass(frozen=True, slots=True)
class Location:
    """A place to navigate to. Lines and characters are 0-based, as in LSP."""

    path: str
    start_line: int | None = None
    start_character: int | None = None
    end_line: int | None = None
    end_character: int | None = None


@dataclass(frozen=True, slots=True)
class Evidence:
    origin: Origin
    confidence: Confidence
    artifact: ArtifactVersion | None = None
    location: Location | None = None


@dataclass(slots=True)
class Node:
    """A node of the graph. Fields that do not apply to a kind stay empty."""

    id: str
    kind: NodeKind
    name: str
    package: str | None = None
    database: str | None = None
    schema: str | None = None
    relation_id: str | None = None  # the physical relation a dbt node materialises
    alias: str | None = None
    version: str | None = None
    layer: str | None = None
    layer_source: str | None = None  # meta, tag, pattern or default
    domain: str | None = None
    description: str | None = None
    materialization: str | None = None
    owner: str | None = None
    group: str | None = None
    # Unless given their own, nodes share an empty list or mapping that cannot be changed
    tags: list[str] = field(default_factory=_no_items)
    meta: dict[str, Any] = field(default_factory=_no_entries)
    test_count: int = 0
    test_types: list[str] = field(default_factory=_no_items)
    file_path: str | None = None  # the file that defines it, relative to the project
    # The YAML file that documents it. A Databricks task has its other file: the SQL or notebook a
    # job's task runs, or the YAML of a declarative pipeline's dataset
    patch_path: str | None = None
    # The files whose settings it takes, beside those that define it: a Databricks bundle's own
    # file, and each it includes that defines no job or pipeline (LP-255.10). A Databricks task has
    # the files its code reads in too: a module it imports, a notebook it %runs (LP-k2yn); and so
    # do a pipeline's dataset, an Airflow DAG and task, and a Dagster definition: the workspace
    # modules their file imports or reads in (LP-7po5). A change to one is a change to it, so
    # each maps to it as its own file does
    config_paths: list[str] = field(default_factory=_no_items)
    properties: dict[str, Any] = field(default_factory=dict)
    language: str | None = None  # sql or python, for models
    compiled_path: str | None = None  # where dbt writes the compiled SQL
    source_sha256: str | None = None  # of a model's source text, as the manifest saw it
    # Of the settings that change what it builds, its documentation's aside, and of its compiled
    # SQL as the manifest has it, line endings aside (LP-85e)
    settings_sha256: str | None = None
    compiled_sha256: str | None = None
    in_catalog: bool = False  # catalog.json has an entry for it
    primary_key: list[str] = field(default_factory=_no_items)  # contract primary-key columns
    tool: str | None = None  # for a pipeline, task or consumer: airflow, dbt_semantic...
    subkind: str | None = None  # what the tool calls it: dag, job, metric, view...

    @property
    def has_tests(self) -> bool:
        return self.test_count > 0

    @property
    def kind_name(self) -> str:
        """The kind as it is written out (see ``kind_name``)."""
        return kind_name(self.kind, self.tool)


@dataclass(slots=True)
class Column:
    id: str
    node_id: str
    name: str  # as written in the manifest or catalog
    data_type: str | None = None
    ordinal: int | None = None
    description: str | None = None
    semantic_type: str | None = None
    pii_type: str | None = None
    pii_detected_by: str | None = None
    # Unless given their own, columns share an empty list or mapping that cannot be changed
    tags: list[str] = field(default_factory=_no_items)
    meta: dict[str, Any] = field(default_factory=_no_entries)
    test_count: int = 0
    test_types: list[str] = field(default_factory=_no_items)
    stats: dict[str, Any] = field(default_factory=_no_entries)
    in_catalog: bool = False  # catalog.json lists it, so it exists in the warehouse

    @property
    def has_tests(self) -> bool:
        return self.test_count > 0


@dataclass(slots=True)
class Edge:
    kind: EdgeKind
    upstream: str
    downstream: str
    # A tuple, one object with the last edge's of its origin where both hold one equal piece;
    # a list once it has many pieces, which are then appended in place (add_edge)
    evidence: Sequence[Evidence] = ()
    transformation: str | None = None  # source, ref or dependency; for derives, the expression kind

    @property
    def confidence(self) -> Confidence:
        """The strongest confidence among the evidence."""
        evidence = self.evidence
        if len(evidence) == 1:  # as nearly every edge has: nothing to compare (LP-6ny)
            return evidence[0].confidence
        return strongest(*(e.confidence for e in evidence))


# Free text from the workspace is cut to this many characters (design section 9)
TEXT_LIMIT = 4000


def _cut(text: str) -> str:
    return text if len(text) <= TEXT_LIMIT else text[: TEXT_LIMIT - 1] + "…"


@dataclass(frozen=True, slots=True)
class Unresolved:
    """A reference that could not be resolved, at ``subject``. Each text is cut to ``TEXT_LIMIT``
    characters, as the views cut it: a reason may quote the workspace's text, and a snapshot keeps
    every one (12.3)."""

    subject: str  # the node or column where the reference appears
    reference: str  # what it points at
    reason: str
    evidence: Evidence

    def __post_init__(self) -> None:
        for name in ("subject", "reference", "reason"):
            text = getattr(self, name)
            if isinstance(text, str) and len(text) > TEXT_LIMIT:
                object.__setattr__(self, name, _cut(text))


class LineageState(str, Enum):
    RESOLVED = "resolved"  # every output column was traced
    PARTIAL = "partial"  # some references could not be resolved; see Unresolved records
    UNKNOWN = "unknown"  # not analysed, for the reason given; never "no lineage"


@dataclass(frozen=True, slots=True)
class ColumnLineageStatus:
    state: LineageState
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class Macro:
    """A dbt macro: its package, its file in that package, and the macros it calls (LP-a04)."""

    name: str
    package: str | None = None
    path: str | None = None
    calls: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AirflowSummary:
    """What a DAG scan looked at and found (task 5.3). Not part of a snapshot."""

    analysed: bool
    reason: str | None = None  # why not, or why nothing was found
    folders: tuple[str, ...] = ()
    dag_files: int = 0
    dags: int = 0  # those that touch this project
    tasks: int = 0
    links: int = 0
    unknowns: int = 0
    opaque_tasks: int = 0  # commands that cannot be read and do not mention dbt
    annotation_file: str | None = None
    problems: tuple[str, ...] = ()
    consumers: int = 0  # declared in the annotation file (task 7.4)


@dataclass(frozen=True, slots=True)
class DeclaredRead:
    """What the annotation file declares for no reader to link: its consumers of tools no reader
    reads, and the file's problems (task 7.4, LP-zng). Not part of a snapshot."""

    file: str | None = None  # relative to the project
    consumers: int = 0
    problems: tuple[str, ...] = ()


@dataclass(frozen=True)
class BundleRead:
    """A Databricks bundle with a job or pipeline in the graph, and the target it was read with,
    or why it was read with none (design D-o)."""

    name: str
    target: str | None = None
    reason: str | None = None
    # Its jobs and pipelines, as the ``pipeline`` property of their nodes and tasks names them
    pipelines: frozenset[str] = frozenset()


@dataclass
class ReaderSummary:
    """What a reader's last read looked at and found, in the protocol's ``ReaderSummary`` terms
    (task 8.2). The DAG scan keeps its own ``AirflowSummary``. Not part of a snapshot."""

    tool: str
    analysed: bool
    reason: str | None = None  # why not, or why nothing was found
    paths: tuple[str, ...] = ()  # where it looked: its cleaned setting
    files: int = 0
    pipelines: int = 0
    tasks: int = 0
    consumers: int = 0
    links: int = 0
    unknowns: int = 0
    opaque_tasks: int = 0
    problems: tuple[str, ...] = ()
    # Consumers whose tables are none of this dbt project's: counted, not listed (task 9.3)
    unlinked: int = 0
    # The Databricks reader's: the review names the target each was read with (task 10.9)
    bundles: tuple[BundleRead, ...] = ()


class GraphError(ValueError):
    """An operation that would make the graph inconsistent."""


class MetadataGraph:
    """An in-memory graph of nodes, columns, evidence-carrying edges and unresolved records."""

    def __init__(self, adapter_type: str | None = None) -> None:
        self.adapter_type = adapter_type
        # The manifest the dbt part of the graph was built from, for evidence records
        self.manifest: ArtifactVersion | None = None
        self.project_name: str | None = None
        self.schema_version: int | None = None  # the manifest's dbt_schema_version
        self.nodes: dict[str, Node] = {}
        self.columns: dict[str, Column] = {}
        self.unresolved: list[Unresolved] = []
        self._columns_by_node: defaultdict[str, list[str]] = defaultdict(list)
        self._edges: dict[tuple[EdgeKind, str, str], Edge] = {}
        # The evidence of an edge with many pieces, as a set, so adding one more stays cheap
        self._evidence: dict[tuple[EdgeKind, str, str], set[Evidence]] = {}
        self._out: defaultdict[str, list[Edge]] = defaultdict(list)
        self._in: defaultdict[str, list[Edge]] = defaultdict(list)
        self._files: defaultdict[str, set[str]] = defaultdict(set)
        # One string for each value columns share: a type, a name, a description (add_column).
        # Kept while the graph is: a reader linked again adds only what it has not seen
        self._texts: dict[str, str] = {}
        # Each origin's last evidence, alone in a tuple, which the next edge of its origin takes,
        # or whose equal parts it takes (add_edge)
        self._recent: dict[Origin, tuple[Evidence]] = {}
        # Column lineage state per model or snapshot; absent means not computed yet
        self.column_lineage: dict[str, ColumnLineageStatus] = {}
        # What each model's compiled SQL selects, in order, as written there. Not the same as
        # its columns in the graph, which also hold what the catalog and the docs list: the
        # Change Impact Review compares this with a baseline. Absent when it cannot be known.
        self.output_columns: dict[str, list[str]] = {}
        # How completely each consumer's reads are known, column by column: the semantic layer's
        # nodes (task 7.8). A consumer here that is not unknown is impacted through the consumes
        # edges of its columns only; any other is impacted when any column of what it reads is.
        self.consumer_lineage: dict[str, ColumnLineageStatus] = {}
        # The manifest's macros, by unique_id, and the macros each model, seed and snapshot
        # calls, as its depends_on.macros lists them: a changed macro's models (LP-a04)
        self.macros: dict[str, Macro] = {}
        self.node_macros: dict[str, tuple[str, ...]] = {}
        # What each reader's last scan found, by tool. Not part of a snapshot.
        self.readers: dict[str, AirflowSummary | ReaderSummary] = {}
        # Where impact lists an unknown that is not only about its subject: None for every
        # impact, as for an unknown that may hide a read of anything; or the nodes whose impact
        # lists it, as well as its subject's (task 9.3). Set by readers; not part of a snapshot.
        self.unknown_scope: dict[Unresolved, frozenset[str] | None] = {}
        # The semantic layer's unknowns, answered or not, and where in ``unresolved`` they begin:
        # what the annotation file acknowledges is taken out of it (``answer_semantic_unknowns``,
        # LP-xv6). None until that first runs; not part of a snapshot.
        self.semantic_unknowns: tuple[int, list[Unresolved]] | None = None
        # What the annotation file declares that no reader links, read once for the graph by the
        # server or the CLI (``readers.common.declared.declare``). None until that runs; not part
        # of a snapshot.
        self.declared: DeclaredRead | None = None
        # A reader's part that adds to another reader's nodes, by its tool: it is put back each time
        # the other's part is linked again (``readers.common.guests``, D-ai). Not part of a
        # snapshot.
        self.guests: dict[str, Any] = {}

    @property
    def airflow(self) -> AirflowSummary | None:
        """What the last DAG scan found; None until one has been applied."""
        summary = self.readers.get(AIRFLOW)
        return summary if isinstance(summary, AirflowSummary) else None

    @airflow.setter
    def airflow(self, summary: AirflowSummary | None) -> None:
        if summary is None:
            self.readers.pop(AIRFLOW, None)
        else:
            self.readers[AIRFLOW] = summary

    # Building

    def add_node(self, node: Node) -> Node:
        """Add a node. Adding an existing relation returns the one already there.

        What it has no items in is shared, as a column's is (``add_column``), but not its
        properties, which readers fill in as they link it.
        """
        existing = self.nodes.get(node.id)
        if existing is not None:
            if node.kind is NodeKind.RELATION and existing.kind is NodeKind.RELATION:
                return existing
            raise GraphError(f"duplicate node: {node.id}")
        if not node.tags:
            node.tags = NO_ITEMS
        if not node.meta:
            node.meta = NO_ENTRIES
        if not node.test_types:
            node.test_types = NO_ITEMS
        if not node.primary_key:
            node.primary_key = NO_ITEMS
        if not node.config_paths:
            node.config_paths = NO_ITEMS
        self.nodes[node.id] = node
        for path in (node.file_path, node.patch_path, *node.config_paths):
            if path:
                self._files[_normalise_path(path)].add(node.id)
        return node

    def add_column(self, column: Column) -> Column:
        """Add a column. Its node's ID is then the node's own string, what it has no items in is
        shared, and so is a name, a type or a description equal to another column's: at 5,000
        models with every reader on, a column's own copies took 92 MB (LP-8as)."""
        node = self.nodes.get(column.node_id)
        if node is None:
            raise GraphError(f"column {column.id} belongs to an unknown node")
        if column.id in self.columns:
            raise GraphError(f"duplicate column: {column.id}")
        column.node_id = node.id
        # Written out, not a loop over the names: at 5,000 models a warm start adds 127,000 columns
        share = self._texts.setdefault
        column.name = share(column.name, column.name)
        if text := column.data_type:
            column.data_type = share(text, text)
        if text := column.description:
            column.description = share(text, text)
        if text := column.semantic_type:
            column.semantic_type = share(text, text)
        if text := column.pii_type:
            column.pii_type = share(text, text)
        if text := column.pii_detected_by:
            column.pii_detected_by = share(text, text)
        # Most have the shared ones already, as their defaults
        if column.tags is not NO_ITEMS and not column.tags:
            column.tags = NO_ITEMS
        if column.meta is not NO_ENTRIES and not column.meta:
            column.meta = NO_ENTRIES
        if column.test_types is not NO_ITEMS and not column.test_types:
            column.test_types = NO_ITEMS
        if column.stats is not NO_ENTRIES and not column.stats:
            column.stats = NO_ENTRIES
        self.columns[column.id] = column
        self._columns_by_node[column.node_id].append(column.id)
        return column

    def add_edge(
        self,
        kind: EdgeKind,
        upstream: str,
        downstream: str,
        evidence: Evidence,
        transformation: str | None = None,
        *,
        shared: bool = False,
    ) -> Edge:
        """Add an edge, or add evidence to the same edge if it exists.

        Both ends must already be in the graph; a reference that cannot be resolved is an
        ``Unresolved`` record instead. The edge holds its ends' own ID strings, not those it was
        given: at 5,000 models with every reader on, copies of them took 38 MB (LP-8as). Its
        evidence is the one before it of its origin, or has that one's artifact or location, where
        they are equal; ``shared`` evidence, as a snapshot's is, is one object with its equals
        already, so only that it is the same object is checked (``_alone``).
        """
        nodes, columns = self.nodes, self.columns
        up = nodes.get(upstream) or columns.get(upstream)
        down = nodes.get(downstream) or columns.get(downstream)
        if up is None or down is None:
            end = upstream if up is None else downstream
            raise GraphError(f"edge {kind.value} {upstream} -> {downstream}: {end} is unknown")
        upstream, downstream = up.id, down.id
        alone = self._alone(evidence, shared)
        evidence = alone[0]
        key = (kind, upstream, downstream)
        edge = self._edges.get(key)
        if edge is None:
            edge = Edge(kind, upstream, downstream, alone, transformation)
            self._edges[key] = edge
            self._out[upstream].append(edge)
            self._in[downstream].append(edge)
        elif len(edge.evidence) < _EVIDENCE_LIST:
            if evidence not in edge.evidence:
                edge.evidence = (*edge.evidence, evidence)
        else:
            # A list search for each would make many pieces on one edge quadratic: a DAG scan
            # can link one task to one model many times (audit LP-SEC-05). So would a tuple
            # copied for each, so from here on the pieces are a list, appended to
            held = edge.evidence
            if not isinstance(held, list):
                held = edge.evidence = list(held)
            seen = self._evidence.get(key)
            if seen is None or len(seen) != len(held):  # appended to directly
                seen = self._evidence[key] = set(held)
            if evidence not in seen:
                seen.add(evidence)
                held.append(evidence)
        return edge

    def _alone(self, evidence: Evidence, shared: bool) -> tuple[Evidence]:
        """``evidence`` alone in a tuple: the last edge's of its origin, if its evidence is equal,
        or else a new one, with that evidence's artifact or location where they are equal.

        A linker makes an artifact record and a location for each edge, and the next edge's are
        mostly the same: one file's, one line's. At 5,000 models with every reader on, the copies
        took 19 MB, and a list for each edge's one piece 16 MB (LP-1uhu). Nearly every copy is
        equal to the last of its origin, so that one is all that is kept: a table of every value
        seen would cost half of what it saves.
        """
        origin = evidence.origin
        recent = self._recent.get(origin)
        if recent is not None:
            last = recent[0]
            if evidence is last or (not shared and evidence == last):
                return recent
            if not shared:
                artifact, location = evidence.artifact, evidence.location
                if artifact is not None and artifact is not last.artifact:
                    if artifact == last.artifact:
                        artifact = last.artifact
                if location is not None and location is not last.location:
                    if location == last.location:
                        location = last.location
                if artifact is not evidence.artifact or location is not evidence.location:
                    evidence = Evidence(origin, evidence.confidence, artifact, location)
        recent = self._recent[origin] = (evidence,)
        return recent

    def add_unresolved(self, record: Unresolved) -> None:
        self.unresolved.append(record)

    def remove_edge(self, edge: Edge) -> None:
        key = (edge.kind, edge.upstream, edge.downstream)
        self._evidence.pop(key, None)
        if self._edges.pop(key, None) is None:
            raise GraphError(
                f"no such edge: {edge.kind.value} {edge.upstream} -> {edge.downstream}"
            )
        self._out[edge.upstream].remove(edge)
        self._in[edge.downstream].remove(edge)

    def remove_evidence(
        self, kind: EdgeKind, upstream: str, downstream: str, origin: Origin
    ) -> None:
        """Take the evidence of one origin off an edge, which goes when nothing else holds it: what
        a reader added to another reader's edge (D-ai). Nothing for an edge that is not there."""
        key = (kind, upstream, downstream)
        edge = self._edges.get(key)
        if edge is None or all(e.origin is not origin for e in edge.evidence):
            return
        kept = [e for e in edge.evidence if e.origin is not origin]
        if not kept:
            self.remove_edge(edge)
            return
        self._evidence.pop(key, None)
        edge.evidence = kept if len(kept) >= _EVIDENCE_LIST else tuple(kept)

    def remove_node(self, node_id: str) -> None:
        """Remove a node, with its columns and every edge of either (a reader's consumer has
        columns: a Looker view's fields, task 9.4)."""
        node = self.nodes.pop(node_id)
        for column_id in self._columns_by_node.pop(node_id, ()):
            self.columns.pop(column_id, None)
            self._drop_edges(column_id)
        self._drop_edges(node_id)
        for path in (node.file_path, node.patch_path, *node.config_paths):
            if path:
                self._files[_normalise_path(path)].discard(node_id)

    def _drop_edges(self, ref: str) -> None:
        for edge in (*self._out.pop(ref, ()), *self._in.pop(ref, ())):
            key = (edge.kind, edge.upstream, edge.downstream)
            self._evidence.pop(key, None)
            if self._edges.pop(key, None) is not None:
                other = edge.downstream if edge.upstream == ref else edge.upstream
                for side in (self._in, self._out):
                    if other in side and edge in side[other]:
                        side[other].remove(edge)

    def remove_unresolved(self, subjects: Iterable[str], origin: Origin | None = None) -> None:
        """Drop the unresolved records of these subjects, optionally only from one origin."""
        wanted = set(subjects)
        self.unresolved = [
            u
            for u in self.unresolved
            if u.subject not in wanted or (origin is not None and u.evidence.origin is not origin)
        ]

    # Queries

    def node(self, node_id: str) -> Node:
        try:
            return self.nodes[node_id]
        except KeyError:
            raise KeyError(f"unknown node: {node_id}") from None

    def columns_of(self, node_id: str) -> list[Column]:
        return [self.columns[c] for c in self._columns_by_node.get(node_id, ())]

    @property
    def edges(self) -> Iterator[Edge]:
        return iter(self._edges.values())

    def edge(self, kind: EdgeKind, upstream: str, downstream: str) -> Edge | None:
        return self._edges.get((kind, upstream, downstream))

    def out_edges(self, ref: str, kinds: Iterable[EdgeKind] | None = None) -> list[Edge]:
        """Edges leaving a node or column, optionally of the given kinds."""
        return _of_kinds(self._out.get(ref, ()), kinds)

    def in_edges(self, ref: str, kinds: Iterable[EdgeKind] | None = None) -> list[Edge]:
        """Edges entering a node or column, optionally of the given kinds."""
        return _of_kinds(self._in.get(ref, ()), kinds)

    def nodes_for_file(self, path: str) -> list[Node]:
        """Nodes defined or documented by a file (a path relative to the project), or that take
        their settings from it (``Node.config_paths``)."""
        return [self.nodes[n] for n in sorted(self._files.get(_normalise_path(path), ()))]

    def logical_nodes_for(self, relation: str) -> list[Node]:
        """The dbt nodes that materialise a physical relation."""
        return [self.nodes[e.upstream] for e in self.in_edges(relation, (EdgeKind.MATERIALISES,))]

    def unresolved_for(self, subject: str) -> list[Unresolved]:
        return [u for u in self.unresolved if u.subject == subject]

    def stats(self, edge_kinds: bool = True) -> dict[str, Any]:
        """Counts, with node kinds as written out (``kind_name``). Without ``edge_kinds`` the edges
        are not counted by kind: at 5,000 models that takes 10 ms, and the server's status, sent
        after every change, does not use it (LP-qji)."""
        node_kinds: dict[str, int] = defaultdict(int)
        for node in self.nodes.values():
            node_kinds[node.kind_name] += 1
        found = {
            "nodes": len(self.nodes),
            "columns": len(self.columns),
            "edges": len(self._edges),
            "unresolved": len(self.unresolved),
            "node_kinds": dict(sorted(node_kinds.items())),
        }
        if edge_kinds:
            kinds: dict[str, int] = defaultdict(int)
            for edge in self._edges.values():
                kinds[edge.kind.value] += 1
            found["edge_kinds"] = dict(sorted(kinds.items()))
        return found


def _of_kinds(edges: Iterable[Edge], kinds: Iterable[EdgeKind] | None) -> list[Edge]:
    if kinds is None:
        return list(edges)
    wanted = frozenset(kinds)
    return [e for e in edges if e.kind in wanted]


def _normalise_path(path: str) -> str:
    path = path.replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    return path
