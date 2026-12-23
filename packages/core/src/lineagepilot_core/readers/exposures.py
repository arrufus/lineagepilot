"""dbt exposures that name a dashboard a BI reader found (task 9.8).

A dbt exposure says, by hand, that something reads the project, often a dashboard, and gives its
``url``. When a BI reader has found that dashboard in the workspace's files, the two are one
thing, and the review lists them as one row (``analysis.review``). They are matched by the URL,
which must name what the files name; anything else is left as it is.

- **Looker:** a LookML dashboard's URL is ``/dashboards/<model>::<dashboard>`` (or
  ``/dashboards-next/``, ``/embed/dashboards/``). The name after ``::`` is the dashboard's, and
  its node is ``looker:dashboard.<dashboard>``. A dashboard saved in the instance has a number
  there instead, and no file.
- **Lightdash:** ``/projects/<project>/dashboards/<dashboard>`` and
  ``/projects/<project>/saved/<chart>``. Lightdash usually puts a UUID there, which the files of
  ``lightdash download`` do not carry. But it takes a slug in its place (``getByIdOrSlug`` in its
  dashboard and chart models, and ``useDashboardQuery({ uuidOrSlug })`` in its app, at
  3.240.3), and the files do carry slugs, so a URL with a slug matches.
- **Power BI:** ``/reports/<report>/<page>``, or ``pageName=<page>`` in an embedding URL. The
  report is the service's ID, which the files do not carry, but the page is the page's ``name``,
  which they do. A page name matches only when exactly one page the reader found has it, as old
  reports name pages ``ReportSection`` and ``ReportSection1``.
"""

from __future__ import annotations

import re
from collections.abc import Container, Mapping
from urllib.parse import parse_qs, unquote, urlsplit

from lineagepilot_core.graph.model import POWERBI, MetadataGraph, NodeKind
from lineagepilot_core.readers.lightdash.ids import chart_id
from lineagepilot_core.readers.lightdash.ids import dashboard_id as lightdash_dashboard
from lineagepilot_core.readers.looker.ids import dashboard_id as looker_dashboard

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)
_LOOKER_FOLDERS = ("dashboards", "dashboards-next")
MAX_URL = 2000
MAX_SAME_AS = 50  # the exposures one consumer's row names


def folded(pairs: Mapping[str, str], reached: Container[str]) -> set[str]:
    """The exposures that are one with a consumer the change reaches too, from ``pairs``, as
    ``match_exposures`` gives them. The review lists each as its consumer's row, and CodeLens
    counts it as that consumer (LP-4fe). A consumer names at most ``MAX_SAME_AS`` exposures, in
    the order of their IDs; any more keep rows of their own."""
    named: dict[str, int] = {}
    out: set[str] = set()
    for exposure, consumer in sorted(pairs.items()):
        if consumer not in reached or named.get(consumer, 0) >= MAX_SAME_AS:
            continue
        named[consumer] = named.get(consumer, 0) + 1
        if exposure in reached:
            out.add(exposure)
    return out


def match_exposures(graph: MetadataGraph) -> dict[str, str]:
    """Each exposure whose ``url`` names a dashboard, chart or page a BI reader found, to that
    node."""
    pages: dict[str, list[str]] = {}
    for node in graph.nodes.values():
        if node.tool == POWERBI and node.subkind == "page":
            name = node.properties.get("page")
            if isinstance(name, str):
                pages.setdefault(name, []).append(node.id)
    out: dict[str, str] = {}
    for node in graph.nodes.values():
        if node.kind is not NodeKind.EXPOSURE:
            continue
        url = node.properties.get("url")
        if not isinstance(url, str) or not url or len(url) > MAX_URL:
            continue
        found = _consumer(graph, url, pages)
        if found is not None:
            out[node.id] = found
    return out


def _consumer(graph: MetadataGraph, url: str, pages: dict[str, list[str]]) -> str | None:
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return None
    segments = [unquote(s) for s in parts.path.split("/") if s]
    for candidate in (
        _looker(segments),
        _lightdash(segments),
        _powerbi(segments, parts.query, pages),
    ):
        if candidate is not None and candidate in graph.nodes:
            return candidate
    return None


def _looker(segments: list[str]) -> str | None:
    for index, segment in enumerate(segments[:-1]):
        if segment in _LOOKER_FOLDERS:
            _, sep, name = segments[index + 1].partition("::")
            if sep and name:
                return looker_dashboard(name)
    return None


def _lightdash(segments: list[str]) -> str | None:
    if len(segments) < 4 or segments[0] != "projects":
        return None
    kind, slug = segments[2], segments[3]
    if _UUID.fullmatch(slug):
        return None  # the service's ID, which the files do not carry
    if kind == "dashboards":
        return lightdash_dashboard(slug)
    if kind == "saved":
        return chart_id(slug)
    return None


def _powerbi(segments: list[str], query: str, pages: dict[str, list[str]]) -> str | None:
    name = None
    for index, segment in enumerate(segments[:-2]):
        if segment.lower() == "reports":
            name = segments[index + 2]
            break
    if name is None:
        values = {k.lower(): v for k, v in parse_qs(query).items()}.get("pagename")
        name = values[0] if values else None
    found = pages.get(name or "", [])
    return found[0] if len(found) == 1 else None
