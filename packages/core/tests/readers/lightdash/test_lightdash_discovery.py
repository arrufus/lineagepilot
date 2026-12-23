"""Where a workspace's Lightdash charts and dashboards are (task 9.5)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from lineagepilot_core.readers.lightdash import discovery
from lineagepilot_core.readers.lightdash.discovery import content_kind, discover
from lineagepilot_core.readers.lightdash.reader import LightdashReader

READER = LightdashReader()


def write(root: Path, relative: str, text: str = "version: 1\n") -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


class TestWhatIsAFile:
    """As ``lightdash upload`` tells them (fileDiscovery.ts at 3.240.3)."""

    @pytest.mark.parametrize(
        ("relative", "kind"),
        [
            ("lightdash/charts/revenue.yml", "charts"),
            ("lightdash/charts/revenue.sql.yml", "charts"),
            ("lightdash/dashboards/sales.yml", "dashboards"),
            ("lightdash/shop/main/charts/revenue.yml", "charts"),
            ("lightdash/virtual-views/v.yml", "virtual-views"),
            ("charts/revenue.yml", "charts"),
            ("lightdash/charts/revenue.yaml", None),
            ("lightdash/charts/main.space.yml", None),
            ("lightdash/charts/revenue.language.map.yml", None),
            ("lightdash/revenue.yml", None),
            ("revenue.yml", None),
            ("lightdash/charts/revenue.json", None),
            # Loose: below charts/ or dashboards/, a chart or a dashboard by its contentType
            ("content/charts/engineering/daily-events.yml", "loose"),
            ("content/dashboards/engineering/overview.yml", "loose"),
            ("content/charts/a/b/c.yml", "loose"),
            ("content/charts/engineering/main.space.yml", None),
            ("content/charts/engineering/daily-events.yaml", None),
            ("content/engineering/daily-events.yml", None),
            ("content/virtual-views/x/v.yml", None),
        ],
    )
    def test_by_its_folder_and_name(self, relative, kind):
        assert content_kind(relative) == kind
        assert READER.owns(relative, ["."]) is (kind is not None)


class TestDiscover:
    def test_the_whole_workspace_by_default(self, tmp_path):
        for relative in (
            "lightdash/charts/b.yml",
            "lightdash/charts/a.yml",
            "lightdash/dashboards/d.yml",
            "lightdash/virtual-views/v.yml",
            "lightdash/charts/x.yaml",
            "node_modules/pkg/charts/n.yml",
            ".hidden/charts/h.yml",
        ):
            write(tmp_path, relative)
        found = discover(str(tmp_path), READER.default_paths)
        assert found.charts == ["lightdash/charts/a.yml", "lightdash/charts/b.yml"]
        assert found.dashboards == ["lightdash/dashboards/d.yml"]
        assert found.virtual_views == ["lightdash/virtual-views/v.yml"]
        assert found.files == 4 and found.problems == []
        assert found.to_json()["over_cap"] == []

    def test_content_kept_by_space_is_loose(self, tmp_path):
        """As ``charts/<space>/<slug>.yml``: read by its contentType (LP-jx5)."""
        for relative in (
            "content/charts/trading/b.yml",
            "content/charts/engineering/a.yml",
            "content/dashboards/engineering/d.yml",
            "content/charts/top.yml",
        ):
            write(tmp_path, relative)
        found = discover(str(tmp_path), READER.default_paths)
        assert found.charts == ["content/charts/top.yml"] and found.dashboards == []
        assert found.loose == [
            "content/charts/engineering/a.yml",
            "content/charts/trading/b.yml",
            "content/dashboards/engineering/d.yml",
        ]
        assert found.files == 4 and "loose" not in found.to_json()

    def test_only_the_setting_s_folders(self, tmp_path):
        write(tmp_path, "bi/charts/a.yml")
        write(tmp_path, "other/charts/b.yml")
        found = discover(str(tmp_path), ["bi", "../escape", "/abs", 7])
        assert found.paths == ["bi"] and found.charts == ["bi/charts/a.yml"]

    def test_a_file_over_the_cap_is_listed_not_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(discovery, "FILE_SIZE_CAP", 4)
        write(tmp_path, "charts/big.yml", "version: 1\n")
        found = discover(str(tmp_path), ["."])
        assert found.over_cap == ["charts/big.yml"] and found.charts == []

    def test_a_link_out_of_the_workspace_is_not_followed(self, tmp_path):
        outside = write(tmp_path / "outside", "secret.yml")
        (tmp_path / "space" / "charts").mkdir(parents=True)
        os.symlink(outside, tmp_path / "space" / "charts" / "link.yml")
        assert discover(str(tmp_path / "space"), ["."]).charts == []

    def test_it_stops_at_its_number_of_files(self, tmp_path, monkeypatch):
        monkeypatch.setattr(discovery, "MAX_FILES", 2)
        for i in range(4):
            write(tmp_path, f"charts/c{i}.yml")
        found = discover(str(tmp_path), ["."])
        assert len(found.charts) == 2
        assert found.problems == [
            "more than 2 Lightdash chart and dashboard files; the rest were not read"
        ]

    def test_a_folder_that_is_a_file(self, tmp_path):
        write(tmp_path, "charts/a.yml")
        assert discover(str(tmp_path), ["charts/a.yml"]).charts == ["charts/a.yml"]


class TestTheReader:
    def test_its_setting_and_its_globs(self):
        assert READER.option == "lightdashPaths" and READER.default_paths == (".",)
        assert READER.watch_globs(["."]) == [
            "**/charts/*.yml",
            "**/dashboards/*.yml",
            "**/virtual-views/*.yml",
        ]
        assert READER.watch_globs(["bi", "../x"]) == [
            "bi/**/charts/*.yml",
            "bi/**/dashboards/*.yml",
            "bi/**/virtual-views/*.yml",
        ]
        assert READER.clean_paths(["bi", "bi", "/abs"]) == ["bi"]
        assert not READER.owns("other/charts/a.yml", ["bi"])
