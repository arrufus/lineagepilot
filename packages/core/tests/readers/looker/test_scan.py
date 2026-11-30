"""One read of a workspace's LookML (task 9.2): the fixture project, and hostile input."""

from __future__ import annotations

import json
import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.readers.looker import discovery, includes, scan
from lineagepilot_core.readers.looker.scan import scan_looker

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "looker" / "structure"


def write(root: Path, relative: str, text: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def unknowns(found: dict[str, Any]) -> set[tuple[str, str, int, str | None]]:
    return {(u["category"], u["file"], u["line"], u["subject"]) for u in found["unknowns"]}


@pytest.fixture(scope="module")
def fixture() -> dict[str, Any]:
    return scan_looker(FIXTURE, FIXTURE)


class TestTheFixtureProject:
    """``fixtures/looker/structure``: a project with a model, refinements, extends, constants, a
    project it imports from the workspace, one it imports from git, and Liquid."""

    def test_its_files_and_projects(self, fixture):
        assert fixture["tool"] == "looker" and fixture["project"] == "."
        assert len(fixture["files"]["lookml"]) == 11
        assert fixture["files"]["dashboards"] == ["dashboards/shop.dashboard.lookml"]
        assert fixture["projects"] == [
            {"root": ".", "name": "shop", "manifest": "manifest.lkml"},
            {"root": "core", "name": "core", "manifest": "core/manifest.lkml"},
        ]
        assert [m["name"] for m in fixture["models"]] == ["marketing", "shop"]
        assert set(fixture["hashes"]) >= set(fixture["files"]["lookml"])
        assert fixture["problems"] == []

    def test_each_unknown_at_its_line(self, fixture):
        assert unknowns(fixture) == {
            ("remote_manifest", "models/shop.model.lkml", 7, None),
            ("not_literal", "models/shop.model.lkml", 8, None),
            ("syntax_error", "views/broken.view.lkml", 6, None),
            ("liquid", "views/customers.view.lkml", 12, "looker:view.customers#region"),
            ("liquid", "views/scoped.view.lkml", 2, "looker:view.scoped"),
            ("not_literal", "views/scoped.view.lkml", 9, "looker:view.scoped#kind"),
        }

    def test_a_view_refined_in_one_model_and_not_another(self, fixture):
        orders = {tuple(v["models"]): v for v in fixture["views"] if v["name"] == "orders"}
        assert orders[("shop",)]["sql_table_name"]["text"] == "analytics.orders"
        assert orders[("marketing",)]["sql_table_name"]["text"] == "analytics.raw_orders"
        shop = {f["name"]: f for f in orders[("shop",)]["fields"]}
        assert shop["revenue"]["sql"]["text"] == "${TABLE}.amount_usd"
        assert shop["created"]["timeframes"] == ["date", "week", "month"]

    def test_an_imported_project_s_constant_set_by_the_one_importing_it(self, fixture):
        [accounts] = [v for v in fixture["views"] if v["name"] == "accounts"]
        assert accounts["sql_table_name"]["text"] == "shop_core.accounts"
        assert accounts["models"] == ["shop"]

    def test_the_result_is_json(self, fixture):
        assert json.loads(json.dumps(fixture)) == fixture

    def test_paths_are_relative_to_the_workspace(self, tmp_path):
        shutil.copytree(FIXTURE, tmp_path / "repo" / "looker")
        write(tmp_path / "repo", "dbt/dbt_project.yml", "name: shop\n")
        found = scan_looker(tmp_path / "repo" / "dbt", tmp_path / "repo")
        assert found["project"] == "dbt"
        assert "looker/views/orders.view.lkml" in found["files"]["lookml"]
        assert {p["root"] for p in found["projects"]} == {"looker", "looker/core"}


class TestHostile:
    def test_a_file_over_the_cap_is_a_limit(self, tmp_path, monkeypatch):
        monkeypatch.setattr(discovery, "FILE_SIZE_CAP", 50)
        write(tmp_path, "big.view.lkml", "view: big {\n" + "  dimension: x {}\n" * 10 + "}\n")
        found = scan_looker(tmp_path, tmp_path)
        assert unknowns(found) == {("limit", "big.view.lkml", 1, None)}
        assert found["files"]["over_cap"] == ["big.view.lkml"]

    def test_nesting_too_deep_is_a_limit_at_its_line(self, tmp_path):
        write(tmp_path, "deep.view.lkml", "view: a {\n" + "b: {\n" * 60 + "}\n" * 61)
        [found] = scan_looker(tmp_path, tmp_path)["unknowns"]
        assert found["category"] == "limit" and found["line"] == 51

    def test_a_nul_is_a_syntax_error(self, tmp_path):
        write(tmp_path, "nul.view.lkml", "view: a {\n}\n\0\n")
        [found] = scan_looker(tmp_path, tmp_path)["unknowns"]
        assert found["category"] == "syntax_error" and found["line"] == 3

    def test_text_that_is_not_utf_8_is_read_as_far_as_it_can(self, tmp_path):
        (tmp_path / "latin.view.lkml").write_bytes(
            b'view: a { label: "caf\xe9" sql_table_name: t ;; }\n'
        )
        [view] = scan_looker(tmp_path, tmp_path)["views"]
        assert view["sql_table_name"]["text"] == "t"

    def test_the_workspace_s_lookml_is_capped_in_all(self, tmp_path, monkeypatch):
        monkeypatch.setattr(scan, "MAX_TOTAL", 30)
        for name in ("a", "b", "c"):
            write(tmp_path, f"{name}.view.lkml", f"view: {name} {{ sql_table_name: t ;; }}\n")
        found = scan_looker(tmp_path, tmp_path)
        assert [v["name"] for v in found["views"]] == ["a"]
        assert {(u["category"], u["file"]) for u in found["unknowns"]} == {
            ("limit", "b.view.lkml"),
            ("limit", "c.view.lkml"),
        }

    @pytest.mark.parametrize(
        "include",
        ["../../etc/passwd", "/../outside.view", "//../x.view", "/" + "../" * 50 + "x"],
    )
    def test_an_include_out_of_the_project_is_not_followed(self, tmp_path, include):
        write(tmp_path / "repo", "m.model.lkml", f'include: "{include}"\n')
        write(tmp_path, "outside.view.lkml", "view: outside {}\n")
        found = scan_looker(tmp_path / "repo", tmp_path / "repo")
        assert found["views"] == []
        [unknown] = found["unknowns"]
        assert unknown["category"] == "not_literal" and unknown["line"] == 1

    @pytest.mark.skipif(sys.platform == "win32", reason="symlinks need privileges on Windows")
    def test_an_include_of_a_link_out_of_the_workspace_reads_nothing(self, tmp_path):
        secret = write(tmp_path / "outside", "secret.view.lkml", "view: secret {}\n")
        write(tmp_path / "repo", "m.model.lkml", 'include: "/views/*.view"\n')
        (tmp_path / "repo" / "views").mkdir()
        os.symlink(secret, tmp_path / "repo" / "views" / "secret.view.lkml")
        found = scan_looker(tmp_path / "repo", tmp_path / "repo")
        assert found["views"] == [] and found["unknowns"] == []

    def test_many_files_that_each_include_every_file(self, tmp_path):
        for i in range(300):
            write(
                tmp_path,
                f"v{i}.view.lkml",
                f'include: "/**/*"\ninclude: "/*.view"\nview: v{i} {{ dimension: d {{}} }}\n',
            )
        start = time.perf_counter()
        found = scan_looker(tmp_path, tmp_path)
        assert time.perf_counter() - start < 30
        assert len(found["views"]) == 300

    def test_a_long_chain_of_extends_defined_backwards(self, tmp_path):
        text = "".join(f"view: v{i} {{ extends: [v{i + 1}] }}\n" for i in range(2_000))
        write(tmp_path, "chain.view.lkml", text + "view: v2000 { sql_table_name: t ;; }\n")
        found = scan_looker(tmp_path, tmp_path)
        assert len(found["views"]) == 2_001
        assert any(u["category"] == "limit" for u in found["unknowns"])

    def test_a_file_replaced_since_it_was_found_is_a_problem(self, tmp_path, monkeypatch):
        write(tmp_path, "a.view.lkml", "view: a {}\n")
        monkeypatch.setattr(scan, "read_capped", lambda *args: None)
        found = scan_looker(tmp_path, tmp_path)
        assert found["problems"] == ["a.view.lkml could not be read"] and found["views"] == []

    def test_includes_over_the_work_limit_stop(self, tmp_path, monkeypatch):
        monkeypatch.setattr(includes, "MAX_MATCH_WORK", 10)
        for i in range(20):
            write(tmp_path, f"v{i}.view.lkml", f'include: "/*.view"\nview: v{i} {{}}\n')
        found = scan_looker(tmp_path, tmp_path)
        assert any("the rest were not followed" in p for p in found["problems"])
        assert len(found["views"]) == 20


class TestImportedProjects:
    def test_one_imported_but_not_in_the_workspace(self, tmp_path):
        write(tmp_path, "manifest.lkml", 'local_dependency: { project: "elsewhere" }\n')
        write(tmp_path, "m.model.lkml", 'include: "//elsewhere/views/*.view"\n')
        [found] = scan_looker(tmp_path, tmp_path)["unknowns"]
        assert (
            found["category"] == "not_literal" and "is not in the folders read" in found["reason"]
        )

    def test_one_in_the_workspace_that_is_not_imported(self, tmp_path):
        write(tmp_path, "manifest.lkml", 'project_name: "shop"\n')
        write(tmp_path, "core/manifest.lkml", 'project_name: "core"\n')
        write(tmp_path, "core/a.view.lkml", "view: a {}\n")
        write(tmp_path, "m.model.lkml", 'include: "//core/a.view"\n')
        [found] = scan_looker(tmp_path, tmp_path)["unknowns"]
        assert "which manifest.lkml does not import" in found["reason"]
