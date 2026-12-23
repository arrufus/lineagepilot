"""Which streams an extractor sends, as Meltano 4.4.1 selects them, and what singer-sdk 0.54.9's
stream maps make of them."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.meltano import streams
from lineagepilot_core.readers.meltano.streams import MapError, Pattern, Selection


class TestPatterns:
    @pytest.mark.parametrize(
        "text, pattern",
        [
            ("orders.*", Pattern("orders", "*", False)),
            ("!orders.secret", Pattern("orders", "secret", True)),
            ("orders", Pattern("orders", None, False)),
            # An escaped . is part of the stream's name
            ("public\\.orders.id", Pattern("public.orders", "id", False)),
            ("orders.address.city", Pattern("orders", "address.city", False)),
        ],
    )
    def test_parse(self, text, pattern):
        assert streams.parse(text) == pattern


class TestSelection:
    def select(self, select, metadata=None, select_filter=()):
        return streams.selection(select, metadata or {}, select_filter)

    def test_names(self):
        assert self.select(["orders.*", "customers.id"]) == Selection(["orders", "customers"])

    def test_the_default_is_open(self):
        assert self.select(["*.*"]) == Selection([], open=True)

    def test_a_wildcard_and_a_name(self):
        assert self.select(["orders.*", "c*.*"]) == Selection(["orders"], open=True)

    def test_an_exclusion_after_a_wildcard(self):
        found = self.select(["*.*", "!secrets.*", "!audit", "!orders.ssn"])
        # orders keeps its stream: only one of its properties is left out
        assert found == Selection([], open=True, excluded=["secrets", "audit"])

    def test_an_exclusion_comes_after_every_inclusion(self):
        assert self.select(["!orders.*", "orders.*"]) == Selection([], excluded=["orders"])

    def test_matching_is_case_sensitive(self):
        found = self.select(["Orders.*", "!orders.*"])
        assert found == Selection(["Orders"], excluded=["orders"])

    def test_metadata_selects_and_deselects(self):
        metadata = {"customers": {"selected": True}, "orders": {"selected": False}}
        assert self.select(["orders.*"], metadata) == Selection(["customers"], excluded=["orders"])
        # Flattened at ., as Meltano reads it
        assert self.select([], {"customers.selected": True}) == Selection(["customers"])

    def test_metadata_on_a_property_does_not_select_its_stream(self):
        assert self.select([], {"orders": {"id": {"selected": True}}}) == Selection([])

    def test_select_filter_names_close_the_selection(self):
        assert self.select(["*.*"], select_filter=["orders"]) == Selection(["orders"])
        assert self.select(["customers.*"], select_filter=["orders"]) == Selection([])

    def test_select_filter_wildcards_keep_it_open(self):
        found = self.select(["*.*"], select_filter=["ord*", "!orders_archive"])
        assert found == Selection([], open=True, excluded=["orders_archive"])


class TestAmong:
    """Of the streams a tap is known to send, those the rules select (LP-8c3m)."""

    NAMES = ("orders", "customers", "orders_archive", "orders")

    def among(self, select, metadata=None, select_filter=()):
        return streams.among(self.NAMES, select, metadata or {}, select_filter)

    def test_a_wildcard_selects_each_once(self):
        assert self.among(["*.*"]) == ["orders", "customers", "orders_archive"]

    def test_the_rules_apply_in_meltano_s_order(self):
        assert self.among(["*.*", "!orders_archive.*"]) == ["orders", "customers"]
        assert self.among(["ord*.*"], {"orders": {"selected": False}}) == ["orders_archive"]
        assert self.among(["*.*"], select_filter=["c*"]) == ["customers"]

    def test_a_name_it_does_not_send_is_not_added(self):
        assert self.among(["refunds.*"]) == []


class TestCatalog:
    def entry(self, name, **metadata):
        found = {"tap_stream_id": name, "stream": name.split("-")[-1]}
        if metadata:
            found["metadata"] = [{"breadcrumb": [], "metadata": metadata}]
        return found

    def test_its_metadata_selects(self):
        catalog = {
            "streams": [
                self.entry("public-plain"),
                self.entry("public-on", selected=True),
                self.entry("public-off", selected=False),
                self.entry("public-automatic", inclusion="automatic", selected=False),
                self.entry("public-unsupported", inclusion="unsupported", selected=True),
                self.entry("public-default", **{"selected-by-default": True}),
                self.entry("public-nothing", inclusion="available"),
            ]
        }
        assert streams.catalog_streams(catalog, []) == [
            "public-plain",
            "public-on",
            "public-automatic",
            "public-default",
        ]

    def test_select_filter_is_applied_after_it(self):
        catalog = {"streams": [self.entry("a"), self.entry("b"), self.entry("bc")]}
        assert streams.catalog_streams(catalog, ["b*", "!bc"]) == ["b"]

    def test_the_stream_s_name_when_it_has_no_id(self):
        assert streams.catalog_streams({"streams": [{"stream": "orders"}]}, []) == ["orders"]

    @pytest.mark.parametrize("catalog", [[], {"streams": {}}, {"stream": []}])
    def test_one_that_is_not_a_catalog(self, catalog):
        assert streams.catalog_streams(catalog, []) is None


class TestMaps:
    def apply(self, maps, names=("orders", "customers")):
        return streams.apply_maps(list(names), maps)

    def test_an_alias(self):
        assert self.apply({"orders": {"__alias__": "raw_orders"}}) == (
            ["raw_orders", "customers"],
            [],
        )

    @pytest.mark.parametrize(
        "alias, name",
        [
            ("'raw orders'", "raw orders"),
            ('"raw_orders"', "raw_orders"),
            ("public-orders", "public-orders"),
            ("shop.orders", "shop.orders"),
            ("__stream_name__", "orders"),
        ],
    )
    def test_an_alias_that_is_literal(self, alias, name):
        assert streams.alias_of(alias, "orders") == name

    @pytest.mark.parametrize("alias", ["str(1)", "config['x']", "__stream_name__ + '_v2'", "None"])
    def test_an_alias_that_is_evaluated(self, alias):
        with pytest.raises(MapError):
            streams.alias_of(alias, "orders")

    def test_a_stream_whose_alias_is_evaluated_is_not_named(self):
        names, problems = self.apply({"orders": {"__alias__": "str(1)"}})
        assert names == ["customers"]
        assert problems == [
            "the stream map orders's __alias__ is the expression 'str(1)', "
            "which is evaluated when it runs"
        ]

    def test_a_source(self):
        maps = {"orders_eu": {"__source__": "orders", "country": "'EU'"}}
        assert self.apply(maps) == (["orders", "orders_eu", "customers"], [])

    @pytest.mark.parametrize("dropped", [None, "__NULL__"])
    def test_a_stream_dropped(self, dropped):
        assert self.apply({"orders": dropped}) == (["customers"], [])

    def test_else_drops_the_others(self):
        maps = {"orders": {"__alias__": "raw_orders"}, "__else__": None}
        assert self.apply(maps) == (["raw_orders"], [])

    def test_else_that_is_not_null(self):
        assert self.apply({"__else__": {"x": "1"}}) == (
            [],
            ["the stream maps' __else__ is \"{'x': '1'}\""],
        )

    def test_a_pattern(self):
        assert self.apply({"public-*": None}, ["public-a", "other-b"]) == (["other-b"], [])

    def test_a_map_on_properties_keeps_the_name(self):
        assert self.apply({"orders": {"ssn": None}}) == (["orders", "customers"], [])

    @pytest.mark.parametrize(
        "maps, literal",
        [
            ({"orders": {"__alias__": "x"}}, True),
            ({"orders": None, "b": "__NULL__"}, True),
            ({"orders": "drop"}, False),
            ("$STREAM_MAPS", False),
            ([], False),
        ],
    )
    def test_literal(self, maps, literal):
        assert streams.is_literal_maps(maps) is literal
