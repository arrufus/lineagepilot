"""A manifest's YAML selectors as Cosmos parses them when it is given one (LP-ao9g).

What each case expects is what ``YamlSelectors.parse`` in Cosmos 1.16.1's ``cosmos/dbt/selector.py``
gives, read from its source: the select and exclude lists it renders by, or that it fails.
"""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.common.cosmos_selectors import CosmosSelector, parse
from lineagepilot_core.readers.common.manifest import UNRENDERED

TAG = {"method": "tag", "value": "finance"}
ORDERS = {"method": "fqn", "value": "fct_orders"}


def one(definition, **others):
    """The last selector, after ``others``, which it may name."""
    selectors = {n: {"name": n, "definition": d} for n, d in {**others, "x": definition}.items()}
    got = parse(selectors)
    assert isinstance(got, dict)
    return got["x"]


def test_a_method_and_its_exclude():
    assert one({**TAG, "exclude": [ORDERS]}) == CosmosSelector(["tag:finance"], ["fqn:fct_orders"])


@pytest.mark.parametrize(
    "graph, statement",
    [
        ({"parents": True}, "+tag:finance"),
        ({"parents": True, "parents_depth": 2}, "2+tag:finance"),
        ({"children": True, "children_depth": 1}, "tag:finance+1"),
        ({"parents": True, "children": True}, "+tag:finance+"),
        ({"childrens_parents": True}, "@tag:finance"),
        ({"parents_depth": 2}, "tag:finance"),  # no parents without parents
    ],
)
def test_graph_operators(graph, statement):
    assert one({**TAG, **graph}).select == [statement]


def test_a_union_takes_the_exclude_of_a_part_alone_as_dbt_core_does():
    union = {"union": [{**TAG, "exclude": [ORDERS]}, {"method": "fqn", "value": "stg_orders"}]}
    assert one(union) == CosmosSelector(["fqn:stg_orders"], ["fqn:fct_orders"])


def test_a_named_selector_in_a_union_loses_its_exclude():
    named = {"less": {**TAG, "exclude": [ORDERS]}}
    union = {"union": [{"method": "selector", "value": "less"}, {"method": "fqn", "value": "z"}]}
    assert one(union, **named) == CosmosSelector(["tag:finance", "fqn:z"], [])
    # Alone, it is taken whole, and what is written beside its name is ignored
    alone = {"method": "selector", "value": "less", "children": True}
    assert one(alone, **named) == CosmosSelector(["tag:finance"], ["fqn:fct_orders"])


def test_a_union_in_an_intersection_is_intersected():
    inner = {"union": [TAG, ORDERS]}
    got = one({"intersection": [inner, {"method": "tag", "value": "core"}]})
    assert got == CosmosSelector(["tag:finance,fqn:fct_orders,tag:core"], [])


def test_an_intersection_in_a_union_stays_one():
    got = one({"union": [{"intersection": [TAG, ORDERS]}, {"method": "fqn", "value": "z"}]})
    assert got.select == ["tag:finance,fqn:fct_orders", "fqn:z"]


def test_what_an_exclusion_excludes_is_dropped():
    exclusion = {**ORDERS, "exclude": [{"method": "fqn", "value": "z"}]}
    assert one({**TAG, "exclude": [exclusion]}).exclude == ["fqn:fct_orders"]


def test_fqn_star_selects_nothing_in_a_list_and_everything_alone():
    assert one({"union": [{"method": "fqn", "value": "*"}, TAG]}).select == ["tag:finance"]
    assert one({"method": "fqn", "value": "*"}) == CosmosSelector([], [])


@pytest.mark.parametrize(
    "definition, error",
    [
        ({**TAG, "parents": True, "parents_depth": "2"}, "parents_depth is not a whole number"),
        ({"method": "file", "value": "orders.sql"}, "Cosmos takes no selector method 'file'"),
        ({"method": "test_type", "value": "unit"}, "no selector method 'test_type'"),
        ({"method": "config.enabled", "value": "true"}, "no selector method 'config.enabled'"),
        ({"method": "selector", "value": "later"}, "named before it is defined"),
        ({**TAG, "childrens_parents": True, "children_depth": 1}, "childrens_parents with a depth"),
        ({"union": [{"exclude": [TAG]}, {"exclude": [ORDERS]}]}, "two exclude parts"),
        ({"union": ["tag:finance"]}, "a part that is not a mapping"),
        ("tag:finance", "a definition that is not a mapping"),
        ({"union": [TAG], "description": "x"}, "beside other keys"),
        ({"tag": "finance"}, "no union, intersection or method"),
        ({"method": "tag"}, "method and value are needed"),
    ],
)
def test_what_cosmos_fails_on(definition, error):
    errors = one(definition).errors
    assert any(error in e for e in errors), errors


def test_config_keys_it_takes():
    assert one({"method": "config.materialized", "value": "table"}).errors == []
    assert one({"method": "config.meta.owner", "value": "x"}).errors == []
    assert one({"method": "group", "value": "finance"}).errors == []  # since Cosmos 1.16


def test_one_that_names_a_failed_one_takes_what_it_gave():
    """Cosmos keeps what each gave, errors and all, for those that name it."""
    failed = {"union": [TAG, {"method": "file", "value": "x.sql"}]}
    got = one({"method": "selector", "value": "bad"}, bad=failed)
    assert got == CosmosSelector(["tag:finance"], [])


def test_one_in_jinja_in_a_stand_in_is_not_known():
    selectors = {
        "jinja": {"name": "jinja", "definition": None, UNRENDERED: "in Jinja"},
        "x": {"name": "x", "definition": {"method": "selector", "value": "jinja"}},
    }
    got = parse(selectors)
    assert isinstance(got, dict)
    assert got["jinja"].errors == ["in Jinja"] and got["x"].errors == ["in Jinja"]


@pytest.mark.parametrize(
    "entry", ["fct_orders", {"name": "x"}, {"definition": TAG}, {"name": "x", "definition": {}}]
)
def test_one_entry_cosmos_refuses_fails_them_all(entry):
    got = parse({"x": entry, "y": {"name": "y", "definition": TAG}})
    assert isinstance(got, str) and "'x'" in got
