"""What a crafted Meltano project cannot make the reader do (task 12.3, LP-257.3.1): expand a
variable without end, take exponential or quadratic time over its patterns and streams, recurse as
deep as its files nest, or hold more values than a budget for all its files."""

from __future__ import annotations

import fnmatch
import time

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from meltano_support import PROJECT, TAP, job, make_shop, project, read, reasons

from lineagepilot_core.readers.meltano import project as meltano_project
from lineagepilot_core.readers.meltano import streams as meltano_streams
from lineagepilot_core.readers.meltano.project import MAX_EXPANDED, expand, plain

DAILY = job("tap-csv target-duckdb")


def said(scan: dict) -> list[str]:
    """Every unknown's reason and every problem of the read."""
    return [why for _, why in reasons(scan)] + [str(p) for p in scan["problems"]]


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


class TestExpand:
    def test_what_is_put_in_has_a_cap(self):
        """A namespace's value put in 33,000 times would be 16 GB from a 1 MB file."""
        known = {"A": "x" * 500_000}
        expanded = expand("${A}" * 33_000, known)
        assert len(expanded.text) <= 33_000 * 4 + MAX_EXPANDED
        assert expanded.missing == "A"

    def test_up_to_the_cap_it_is_put_in(self):
        expanded = expand("${A}_${A}", {"A": "x" * (MAX_EXPANDED // 2)})
        assert expanded.text == "x" * (MAX_EXPANDED // 2) + "_" + "x" * (MAX_EXPANDED // 2)
        assert expanded.missing is None

    @settings(max_examples=200, deadline=None)
    @given(
        st.text(alphabet="$AB{}\\_ x", max_size=200),
        st.dictionaries(st.sampled_from(["A", "B", "AB"]), st.text(max_size=3000), max_size=3),
    )
    def test_any_text_expands_within_the_cap(self, text, known):
        expanded = expand(text, known)
        assert len(expanded.text) <= len(text) + MAX_EXPANDED
        assert expanded.missing is None or expanded.missing in expanded.text or "\\" in text


def _old_glob(path: tuple[str, ...], pattern: tuple[str, ...]) -> bool:
    """The match as it was before LP-257.3.1, split by split: the reference for small inputs."""
    if not pattern:
        return not path
    head, rest = pattern[0], pattern[1:]
    if head == "**":
        return any(_old_glob(path[i:], rest) for i in range(len(path) + 1))
    return bool(path) and fnmatch.fnmatchcase(path[0], head) and _old_glob(path[1:], rest)


_PARTS = st.sampled_from(["a", "b", "a.yml", "*", "?", "*.yml", "[ab]", "**"])


class TestIncludePatterns:
    @settings(max_examples=500, deadline=None)
    @given(
        st.lists(st.sampled_from(["a", "b", "a.yml", "b.yml"]), max_size=6).map(tuple),
        st.lists(_PARTS, max_size=6).map(tuple),
    )
    def test_it_matches_as_it_did(self, path, pattern):
        assert meltano_project._glob(path, pattern) == _old_glob(path, pattern)

    def test_many_doubled_stars_take_no_time_and_no_recursion(self):
        path = tuple("abcdefghij")
        start = time.perf_counter()
        assert not meltano_project._glob(path, ("**",) * 25 + ("nomatch.yml",))
        assert meltano_project._glob(path, ("**",) * 5_000)
        assert time.perf_counter() - start < 1

    def test_only_so_many_patterns_are_read(self, shop):
        patterns = [f"p{i}/*.yml" for i in range(meltano_project.MAX_PATTERNS + 50)]
        scan = read(shop, project(include_paths=patterns), valid=False)
        assert any(
            f"more than {meltano_project.MAX_PATTERNS} patterns" in why for why in said(scan)
        )


class TestStreams:
    def test_too_many_select_names_are_an_unknown_not_hours(self, shop):
        many = [f"s{i}" for i in range(2_000)]
        tap = {**TAP, "select": many}
        start = time.perf_counter()
        scan = read(shop, project(extractors=[tap], jobs=[DAILY]))
        assert time.perf_counter() - start < 30
        assert any(
            category == "limit" and "more streams and patterns than are read" in why
            for category, why in reasons(scan)
        )

    def test_a_selection_has_a_cap_on_its_work(self):
        names = [f"s{i}" for i in range(3_000)]
        with pytest.raises(meltano_streams.TooManyRules):
            meltano_streams.selection(names, {}, [])
        with pytest.raises(meltano_streams.TooManyRules):
            meltano_streams.among(names, names, {}, [])

    def test_metadata_nested_past_recursion_is_flattened(self):
        deep: dict = {"selected": True}
        for _ in range(5_000):
            deep = {"a": deep}
        [(key, value)] = meltano_streams._flatten(deep)
        assert key.count(".") == 5_000 and value is True


class TestDepthAndValues:
    def test_plain_takes_json_as_deep_as_safe_json_lets_it(self):
        deep: object = "x"
        for _ in range(3_000):
            deep = {"a": [deep]}
        made = plain(deep)
        # Compared a level at a time: == on 3,000 levels overflows Python 3.10's own stack
        for _ in range(3_000):
            assert isinstance(made, dict) and list(made) == ["a"]
            assert isinstance(made["a"], list) and len(made["a"]) == 1
            made = made["a"][0]
        assert made == "x"

    def test_plain_keeps_order_and_unwraps_values(self):
        from lineagepilot_core.readers.common.yaml_values import Value

        value = Value({"b": Value([Value(1, "f", 1), 2], "f", 1), "a": Value("x", "f", 2)}, "f", 1)
        assert list(plain(value).items()) == [("b", [1, 2]), ("a", "x")]

    def test_the_projects_yaml_has_a_budget_for_all_its_values(self, shop, monkeypatch):
        monkeypatch.setattr(meltano_project, "MAX_TOTAL_VALUES", 50)
        files = {PROJECT: project(include_paths=["more/*.yml"])}
        for i in range(5):
            files[f"meltano/more/m{i}.yml"] = "jobs:\n" + "".join(
                f"  - name: j{i}_{n}\n    tasks: [tap-csv target-duckdb]\n" for n in range(5)
            )
        scan = read(shop, files, valid=False)
        assert any("values, so this was not read" in why for why in said(scan))
