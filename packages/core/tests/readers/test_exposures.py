"""dbt exposures that name a dashboard a BI reader found (task 9.8)."""

from __future__ import annotations

import pytest

from lineagepilot_core.graph.model import MetadataGraph, Node, NodeKind
from lineagepilot_core.readers.exposures import match_exposures


def graph_with(*consumers: Node, url: str | None = None) -> MetadataGraph:
    graph = MetadataGraph()
    for node in consumers:
        graph.add_node(node)
    graph.add_node(Node("exposure.shop.sales", NodeKind.EXPOSURE, "sales", properties={"url": url}))
    return graph


def consumer(node_id: str, tool: str, subkind: str, **properties: str) -> Node:
    return Node(
        node_id, NodeKind.CONSUMER, node_id, tool=tool, subkind=subkind, properties=properties
    )


LOOKER = consumer("looker:dashboard.sales_overview", "looker", "dashboard")
CHART = consumer("lightdash:chart.revenue", "lightdash", "chart")
BOARD = consumer("lightdash:dashboard.sales", "lightdash", "dashboard")
PAGE = consumer("powerbi:page.Shop/6c1a3e9b", "powerbi", "page", page="6c1a3e9b")


@pytest.mark.parametrize(
    ("url", "found"),
    [
        ("https://shop.looker.com/dashboards/shop::sales_overview", LOOKER.id),
        ("https://shop.looker.com/dashboards-next/shop::sales_overview?Date=7+days", LOOKER.id),
        ("https://shop.looker.com/embed/dashboards/shop::sales_overview", LOOKER.id),
        ("https://shop.looker.com/dashboards/42", None),  # saved in the instance
        ("https://shop.looker.com/dashboards/shop::elsewhere", None),
        ("https://app.lightdash.cloud/projects/p-1/saved/revenue/view", CHART.id),
        ("https://lightdash.shop.com/projects/p-1/dashboards/sales/view", BOARD.id),
        (
            "https://app.lightdash.cloud/projects/p/dashboards/0b9c0a46-2f2c-4b7b-9c5e-1f1f1f1f1f1f",
            None,
        ),
        ("https://app.lightdash.cloud/projects/p/spaces/sales", None),
        ("https://app.powerbi.com/groups/me/reports/r-1/6c1a3e9b?experience=power-bi", PAGE.id),
        ("https://app.powerbi.com/reportEmbed?reportId=r-1&pageName=6c1a3e9b", PAGE.id),
        ("https://app.powerbi.com/groups/me/reports/r-1", None),
        ("https://app.powerbi.com/groups/me/reports/r-1/other", None),
        ("not a url at all", None),
        ("http://[::1", None),
        ("", None),
    ],
)
def test_an_exposures_url(url, found):
    graph = graph_with(LOOKER, CHART, BOARD, PAGE, url=url)
    assert match_exposures(graph).get("exposure.shop.sales") == found


def test_a_page_name_two_pages_have_matches_neither():
    other = consumer("powerbi:page.Other/6c1a3e9b", "powerbi", "page", page="6c1a3e9b")
    graph = graph_with(PAGE, other, url="https://app.powerbi.com/groups/me/reports/r/6c1a3e9b")
    assert match_exposures(graph) == {}


def test_an_exposure_with_no_url_or_a_long_one():
    assert match_exposures(graph_with(LOOKER)) == {}
    long = "https://shop.looker.com/dashboards/shop::sales_overview?" + "x" * 3000
    assert match_exposures(graph_with(LOOKER, url=long)) == {}


def test_the_review_makes_one_row_of_them():
    from lineagepilot_core.analysis.review import _one_row

    url = "https://shop.looker.com/dashboards/shop::sales_overview"
    graph = graph_with(LOOKER, url=url)
    graph.nodes["exposure.shop.sales"].owner = "Sales"
    row = {"owner": None, "sameAs": []}
    both = [{**row, "id": LOOKER.id}, {**row, "id": "exposure.shop.sales", "owner": "Sales"}]
    [merged] = _one_row(graph, both)
    assert merged["id"] == LOOKER.id and merged["owner"] == "Sales"
    assert merged["sameAs"][0]["kind"] == "exposure"
    # The change reaches the exposure and not the dashboard: the exposure's row says which it is
    [kept] = _one_row(graph, [{**row, "id": "exposure.shop.sales", "sameAs": []}])
    assert kept["sameAs"] == [
        {
            "id": LOOKER.id,
            "name": LOOKER.name,
            "kind": "consumer",
            "tool": "looker",
            "subkind": "dashboard",
        }
    ]
    assert _one_row(graph_with(LOOKER), both) == both


def test_an_exposure_folded_into_a_row_is_never_lost():
    """LP-t6n: its owner still owns what changed, and one the row has no room for keeps its own."""
    from lineagepilot_core.analysis.review import MAX_SAME_AS, _one_row, _owners

    url = "https://shop.looker.com/dashboards/shop::sales_overview"
    graph = graph_with(LOOKER, url=url)
    graph.nodes["exposure.shop.sales"].owner = "Sales"
    exposure = {"id": "exposure.shop.sales", "owner": "Sales", "sameAs": []}
    # The dashboard has an owner of its own: it keeps it, and Sales is listed with it too
    also: list[tuple[str, str]] = []
    rows = _one_row(graph, [{"id": LOOKER.id, "owner": "BI", "sameAs": []}, exposure], also)
    assert [(r["id"], r["owner"]) for r in rows] == [(LOOKER.id, "BI")]
    assert also == [("Sales", LOOKER.id)]
    assert _owners(rows, also) == [
        {"owner": "BI", "nodes": [LOOKER.id]},
        {"owner": "Sales", "nodes": [LOOKER.id]},
    ]
    # The dashboard's row names as many as it can: the next keeps its row, which names it
    full = [{"id": f"exposure.shop.e{i}"} for i in range(MAX_SAME_AS)]
    rows = _one_row(
        graph, [{"id": LOOKER.id, "owner": None, "sameAs": list(full)}, {**exposure, "sameAs": []}]
    )
    assert [r["id"] for r in rows] == [LOOKER.id, "exposure.shop.sales"]
    assert len(rows[0]["sameAs"]) == MAX_SAME_AS and rows[0]["owner"] is None
    assert [s["id"] for s in rows[1]["sameAs"]] == [LOOKER.id]


def test_what_is_folded_is_what_the_review_folds():
    """CodeLens counts a dbt exposure as the dashboard it names when both are reached, as the
    review lists them in one row (LP-4fe). The same rule decides both."""
    from lineagepilot_core.analysis.review import MAX_SAME_AS, _one_row
    from lineagepilot_core.readers.exposures import folded

    url = "https://shop.looker.com/dashboards/shop::sales_overview"
    graph = graph_with(LOOKER, url=url)
    for i in range(MAX_SAME_AS):  # 51 exposures name the dashboard
        graph.add_node(
            Node(f"exposure.shop.e{i:02}", NodeKind.EXPOSURE, f"e{i}", properties={"url": url})
        )
    pairs = match_exposures(graph)
    assert len(pairs) == MAX_SAME_AS + 1
    exposures = sorted(pairs)
    for reached in (
        {LOOKER.id, *exposures},  # all of them: the dashboard names 50, the last keeps its row
        {LOOKER.id, exposures[0], exposures[-1]},
        set(exposures),  # not the dashboard: none is folded
        {LOOKER.id},
    ):
        rows = [{"id": i, "owner": None, "sameAs": []} for i in sorted(reached)]
        kept = {row["id"] for row in _one_row(graph, rows)}
        assert folded(pairs, reached) == reached - kept
    assert len(folded(pairs, {LOOKER.id, *exposures})) == MAX_SAME_AS
    assert folded({}, {LOOKER.id}) == set()
