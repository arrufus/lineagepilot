"""Where a workspace's Power BI semantic models are (task 9.6)."""

from __future__ import annotations

import os

import pytest
from powerbi_workspace import column, table, write_model

from lineagepilot_core.readers.powerbi import discovery
from lineagepilot_core.readers.powerbi.discovery import (
    discover,
    is_powerbi_file,
    model_file,
    report_file,
)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("pbi/Shop.SemanticModel/definition/model.tmdl", ("pbi/Shop.SemanticModel", "tmdl")),
        ("Shop.SemanticModel/definition/tables/Orders.tmdl", ("Shop.SemanticModel", "tmdl")),
        ("a/Old.Dataset/model.bim", ("a/Old.Dataset", "tmsl")),
        ("Shop.SemanticModel/model.bim", ("Shop.SemanticModel", "tmsl")),
        # Not the model: scripts, queries, roles and the like, and other files
        ("Shop.SemanticModel/TMDLScripts/x.tmdl", None),
        ("Shop.SemanticModel/definition/roles/r.tmdl", None),
        ("Shop.SemanticModel/definition/tables/x.json", None),
        ("Shop.SemanticModel/definition.pbism", None),
        ("Shop.SemanticModel/.pbi/cache.abf", None),
        (".SemanticModel/model.bim", None),
        ("tables/Orders.tmdl", None),
        ("model.bim", None),
    ],
)
def test_a_model_file_by_its_path(path, expected):
    assert model_file(path) == expected
    assert is_powerbi_file(path) is (expected is not None)


def test_the_models_and_their_files(tmp_path):
    write_model(tmp_path, {"Orders": table("Orders", column("A"))})
    old = tmp_path / "legacy" / "Old.Dataset"
    old.mkdir(parents=True)
    (old / "model.bim").write_text('{"model": {}}', encoding="utf-8")
    (old / ".pbi").mkdir()
    (old / ".pbi" / "unappliedChanges.json").write_text("{}", encoding="utf-8")
    scripts = tmp_path / "pbi" / "Shop.SemanticModel" / "TMDLScripts"
    scripts.mkdir()
    (scripts / "script.tmdl").write_text("createOrReplace\n", encoding="utf-8")
    found = discover(str(tmp_path), ["."])
    assert [(m.folder, m.name, m.format) for m in found.models] == [
        ("legacy/Old.Dataset", "Old", "tmsl"),
        ("pbi/Shop.SemanticModel", "Shop", "tmdl"),
    ]
    assert found.models[1].tmdl == [
        "pbi/Shop.SemanticModel/definition/database.tmdl",
        "pbi/Shop.SemanticModel/definition/model.tmdl",
        "pbi/Shop.SemanticModel/definition/tables/Orders.tmdl",
    ]
    assert found.files == 4 and not found.problems
    assert found.to_json()["bim"] == ["legacy/Old.Dataset/model.bim"]


def test_a_definition_folder_replaces_model_bim(tmp_path):
    model = write_model(tmp_path, {})
    (model / "model.bim").write_text("{}", encoding="utf-8")
    found = discover(str(tmp_path), ["."])
    assert found.models[0].bim is None
    assert found.problems == [
        "pbi/Shop.SemanticModel/model.bim was not read: its folder has a definition folder, which "
        "replaces it"
    ]


def test_only_the_folders_set_and_files_under_the_cap(tmp_path, monkeypatch):
    write_model(tmp_path, {"Orders": table("Orders", column("A"))})
    write_model(tmp_path, {}, name="Other", folder="elsewhere")
    monkeypatch.setattr(discovery, "TMDL_SIZE_CAP", 40)
    found = discover(str(tmp_path), ["pbi", "../outside", "/abs", "pbi"])
    assert found.paths == ["pbi"]
    [model] = found.models
    assert model.over_cap == ["pbi/Shop.SemanticModel/definition/tables/Orders.tmdl"]
    # A folder inside a model's folder finds that model's files
    found = discover(str(tmp_path), ["pbi/Shop.SemanticModel/definition/tables"])
    assert [m.folder for m in found.models] == ["pbi/Shop.SemanticModel"]


def test_the_number_of_files_is_bounded(tmp_path, monkeypatch):
    write_model(tmp_path, {f"T{i}": table(f"T{i}") for i in range(5)})
    monkeypatch.setattr(discovery, "MAX_FILES", 3)
    found = discover(str(tmp_path), ["."])
    assert found.files == 3
    assert found.problems == ["more than 3 Power BI model and report files; the rest were not read"]


@pytest.mark.skipif(os.name == "nt", reason="symlinks need privileges on Windows")
def test_a_link_out_of_the_workspace_is_not_followed(tmp_path):
    outside = tmp_path / "outside.tmdl"
    outside.write_text("table Secret\n", encoding="utf-8")
    space = tmp_path / "space"
    model = write_model(space, {})
    (model / "definition" / "tables" / "Secret.tmdl").symlink_to(outside)
    found = discover(str(space), ["."])
    assert all("Secret" not in f for f in found.models[0].tmdl)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("pbi/Shop.Report/definition.pbir", ("pbi/Shop.Report", "definition.pbir")),
        ("Shop.Report/report.json", ("Shop.Report", "report.json")),
        ("Shop.Report/definition/report.json", ("Shop.Report", "pbir")),
        ("Shop.Report/definition/version.json", ("Shop.Report", "pbir")),
        ("Shop.Report/definition/reportExtensions.json", ("Shop.Report", "pbir")),
        ("Shop.Report/definition/pages/pages.json", ("Shop.Report", "pbir")),
        ("Shop.Report/definition/pages/p1/page.json", ("Shop.Report", "pbir")),
        ("Shop.Report/definition/pages/p1/visuals/v1/visual.json", ("Shop.Report", "pbir")),
        # Bookmarks, mobile layouts, resources and other files say nothing of lineage
        ("Shop.Report/definition/bookmarks/b.bookmark.json", None),
        ("Shop.Report/definition/pages/p1/visuals/v1/mobile.json", None),
        ("Shop.Report/StaticResources/x.json", None),
        ("Shop.Report/definition/pages/p1/other.json", None),
        ("Shop.Report/semanticModelDiagramLayout.json", None),
        (".Report/report.json", None),
    ],
)
def test_a_report_file_by_its_path(path, expected):
    assert report_file(path) == expected
    assert is_powerbi_file(path) is (expected is not None)


def test_reports_and_pbix_files(tmp_path, monkeypatch):
    pbir = tmp_path / "pbi" / "Shop.Report"
    (pbir / "definition" / "pages" / "p1" / "visuals" / "v1").mkdir(parents=True)
    (pbir / "definition.pbir").write_text("{}", encoding="utf-8")
    (pbir / "definition" / "report.json").write_text("{}", encoding="utf-8")
    (pbir / "definition" / "pages" / "p1" / "page.json").write_text("{}", encoding="utf-8")
    (pbir / "definition" / "pages" / "p1" / "visuals" / "v1" / "visual.json").write_text(
        "{" + " " * 100 + "}", encoding="utf-8"
    )
    legacy = tmp_path / "old" / "Old.Report"
    legacy.mkdir(parents=True)
    (legacy / "report.json").write_text("{" + " " * 100 + "}", encoding="utf-8")
    (tmp_path / "Desktop.PBIX").write_bytes(b"PK")
    monkeypatch.setattr(discovery, "PBIR_SIZE_CAP", 50)
    found = discover(str(tmp_path), ["."])
    assert [(r.folder, r.name, r.pointer, r.legacy) for r in found.reports] == [
        ("old/Old.Report", "Old", None, "old/Old.Report/report.json"),
        ("pbi/Shop.Report", "Shop", "pbi/Shop.Report/definition.pbir", None),
    ]
    assert found.reports[1].pbir == [
        "pbi/Shop.Report/definition/pages/p1/page.json",
        "pbi/Shop.Report/definition/report.json",
    ]
    assert found.reports[1].over_cap == [
        "pbi/Shop.Report/definition/pages/p1/visuals/v1/visual.json"
    ]
    assert found.pbix == ["Desktop.PBIX"] and found.files == 6
    assert found.to_json()["pbix"] == ["Desktop.PBIX"]
    assert len(found.to_json()["reports"]) == 4
