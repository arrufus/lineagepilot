"""What a crafted dlt project cannot make the reader do (task 12.3, LP-257.3.1): allocate memory
through a dataset's layout, look at a path outside the workspace, or fail in the TOML it reads in
any way but its own error."""

from __future__ import annotations

import os
import sys

import pytest
from dlt_support import RESOURCES, SCRIPT, SHOP, make_shop, pipelines, read, resources
from hypothesis import given, settings
from hypothesis import strategies as st

from lineagepilot_core.readers.dlt import config as dlt_config
from lineagepilot_core.readers.dlt.config import read_toml

needs_symlinks = pytest.mark.skipif(
    sys.platform == "win32", reason="creating symlinks needs Developer Mode on Windows"
)

DUCKDB = 'pipeline_name="shop", destination="duckdb"'


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def pipeline(args: str) -> str:
    return RESOURCES + f"\n\npipeline = dlt.pipeline({args})\npipeline.run([orders])\n"


@pytest.fixture
def looked_at(monkeypatch):
    """Every path ``realpath``, ``stat``, ``lstat`` and ``lexists`` are given in the test."""
    seen: list[str] = []
    for module, name in ((os.path, "realpath"), (os, "stat"), (os, "lstat"), (os.path, "lexists")):
        real = getattr(module, name)

        def traced(path, *args, _real=real, **kwargs):
            seen.append(os.fspath(path))
            return _real(path, *args, **kwargs)

        monkeypatch.setattr(module, name, traced)
    return seen


class TestTheLayout:
    """``dataset_name_layout`` is a %-format the project chooses: a width in it would allocate as
    much memory as it says, which the evaluator's own ``%`` never lets a file do."""

    def test_a_width_is_not_applied(self, shop):
        config = 'dataset_name_layout = "%3000000000s%%s"\n'
        code = pipeline(f'{DUCKDB}, dataset_name="raw"')
        found = resources(read(shop, {SCRIPT: code, "load/.dlt/config.toml": config}))
        assert found["raw_orders"]["dataset"] == "raw"

    def test_a_plain_layout_still_is(self, shop):
        config = 'dataset_name_layout = "dev_%s"\n'
        code = pipeline(f'{DUCKDB}, dataset_name="raw"')
        found = resources(read(shop, {SCRIPT: code, "load/.dlt/config.toml": config}))
        assert found["raw_orders"]["dataset"] == "dev_raw"


class TestPathsOutside:
    def test_a_package_location_outside_is_not_looked_at(self, shop, tmp_path, looked_at):
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        code = f"dlt.dbt.package(pipeline, {str(elsewhere)!r}).run_all()\n"
        [runner] = pipelines(read(shop, SHOP + code))["shop"]["runners"]
        assert runner["folder"] == "elsewhere"
        assert not [p for p in looked_at if p.startswith(str(elsewhere))]

    def test_nor_one_that_climbs_out(self, shop, tmp_path, looked_at):
        code = 'dlt.dbt.package(pipeline, "../../elsewhere").run_all()\n'
        read(shop, SHOP + code)
        assert not [
            p for p in looked_at if os.path.normpath(p).startswith(str(tmp_path / "elsewhere"))
        ]

    @needs_symlinks
    def test_a_dlt_folder_that_links_out_is_not_looked_in(self, shop, tmp_path, monkeypatch):
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / "config.toml").write_text('dataset_name_layout = "dev_%s"\n')
        (shop / "load").mkdir(parents=True, exist_ok=True)
        os.symlink(elsewhere, shop / "load" / ".dlt")
        checked: list[str] = []
        real = os.path.lexists
        monkeypatch.setattr(dlt_config.os.path, "lexists", lambda p: checked.append(p) or real(p))
        code = pipeline(f'{DUCKDB}, dataset_name="raw"')
        found = resources(read(shop, code))
        assert found["raw_orders"]["dataset"] == "raw"  # the linked configuration is not read
        linked = str(shop / "load" / ".dlt")
        assert not [p for p in checked if p.startswith(linked)]


# The TOML subset dlt's configuration is read with


_PIECES = list(" \t\n\r\0\ufeff\"'[]{}.=#,\\") + [
    "a",
    "a = 1",
    "a.b",
    '"""',
    "'''",
    "[a]",
    "[[a]]",
    "true",
    "-1",
    "1e9",
    "\\u00e9",
]


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from(_PIECES), max_size=120).map("".join) | st.text(max_size=200))
def test_any_text_is_tables_or_a_value_error(text):
    try:
        found = read_toml(text)
    except ValueError:
        return
    assert isinstance(found, dict)
