"""Every reader, by tool (task 7.3). A reader is added here in the phase that builds it.

The set is closed: a reader is never named by a workspace, a setting or a request, only looked up
here by the tool's name.

What depends on which readers there are is worked out from them here, never listed by hand
(LP-pd4): a list that missed Power BI, added after it was written, lost its unknowns (LP-otc).
"""

from __future__ import annotations

from lineagepilot_core.graph.model import PIPELINE_KINDS, NodeKind, Origin
from lineagepilot_core.readers.airflow.reader import AirflowReader
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.dagster.reader import DagsterReader
from lineagepilot_core.readers.databricks.reader import DatabricksReader
from lineagepilot_core.readers.dlt.reader import DltReader
from lineagepilot_core.readers.github_actions.reader import GitHubActionsReader
from lineagepilot_core.readers.lightdash.reader import LightdashReader
from lineagepilot_core.readers.looker.reader import LookerReader
from lineagepilot_core.readers.meltano.reader import MeltanoReader
from lineagepilot_core.readers.openlineage.reader import OpenLineageReader
from lineagepilot_core.readers.powerbi.reader import PowerBIReader

READERS: dict[str, Reader] = {
    reader.tool: reader
    for reader in (
        AirflowReader(),
        DagsterReader(),
        DatabricksReader(),
        DltReader(),
        GitHubActionsReader(),
        LookerReader(),
        MeltanoReader(),
        OpenLineageReader(),
        LightdashReader(),
        PowerBIReader(),
    )
}

# The readers of pipelines, which find pipelines and their tasks, as Airflow's and Dagster's do; and
# the readers of consumers, which find what reads dbt's nodes, as Looker's does. Each reader links
# what the annotation file declares for its tool, its tasks or its consumers (tasks 8.8 and 9.4).
# The consumers of a tool with no reader are linked before them all (``declared.annotate``, LP-zng).
PIPELINE_READERS = frozenset(t for t, r in READERS.items() if r.kinds & PIPELINE_KINDS)
CONSUMER_READERS = frozenset(t for t, r in READERS.items() if NodeKind.CONSUMER in r.kinds)
# What the readers of pipelines find: an unknown from any of them may hide a task that runs a
# change, so impact lists it whatever it is about
PIPELINE_ORIGINS: frozenset[Origin] = frozenset(
    origin for tool in PIPELINE_READERS for origin in READERS[tool].origins
)


def reader(tool: str) -> Reader:
    """The reader for a tool; ``KeyError`` for a tool with none."""
    return READERS[tool]
