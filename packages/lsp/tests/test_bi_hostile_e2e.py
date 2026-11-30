"""Hostile BI files, end to end (task 9.9; the plan's "How every reader phase runs", step 5).

The Looker, Lightdash and Power BI readers read text, so a hostile file cannot run: it can only be
large, deep or a link out of the workspace. Each reader's own tests hold it to its caps one file at
a time. Here the server reads them all at once, each reader in its own child process with its time
and memory limits, and every reader must finish, name what it could not read, and read nothing
outside the workspace.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

import pytest
from conftest import FIXTURE, age_sources, settled

from lineagepilot_lsp import protocol

LOOKER_CAP = 2 * 1024 * 1024  # readers.looker.discovery.FILE_SIZE_CAP


def plant(root: Path, outside: Path) -> None:
    looker = root / "looker"
    looker.mkdir()
    # Blocks nested past the parser's 50 levels
    (looker / "deep.view.lkml").write_text(
        "view: deep {\n" + "dimension: d {\n" * 200 + "}\n" * 201, encoding="utf-8"
    )
    # A file over the reader's cap
    (looker / "huge.view.lkml").write_text(
        "view: huge {\n" + "# padding\n" * (LOOKER_CAP // 10 + 1) + "}\n", encoding="utf-8"
    )
    # A link to a view outside the workspace, which would read one of the shop's models
    (outside / "secret.view.lkml").write_text(
        "view: secret {\n  sql_table_name: pilot.main.orders ;;\n}\n", encoding="utf-8"
    )
    if os.name != "nt":  # symlinks need privileges on Windows
        (looker / "secret.view.lkml").symlink_to(outside / "secret.view.lkml")
    # A YAML alias bomb as a Lightdash chart
    charts = root / "lightdash" / "charts"
    charts.mkdir(parents=True)
    bomb = ["version: 1", "a0: &a0 [x, x, x, x, x, x, x, x, x, x]"]
    bomb += [f"a{i}: &a{i} [{', '.join([f'*a{i - 1}'] * 10)}]" for i in range(1, 9)]
    (charts / "bomb.yml").write_text("\n".join(bomb) + "\nslug: bomb\n", encoding="utf-8")
    # M nested past the parser's depth, and a visual nested past the JSON loader's
    tables = root / "powerbi" / "Deep.SemanticModel" / "definition" / "tables"
    tables.mkdir(parents=True)
    deep_m = "(" * 5_000 + "1" + ")" * 5_000
    (tables / "Deep.tmdl").write_text(
        "table Deep\n\tcolumn A\n\t\tsourceColumn: a\n\tpartition Deep = m\n\t\tsource =\n"
        f"\t\t\t\t{deep_m}\n",
        encoding="utf-8",
    )
    visual = root / "powerbi" / "Deep.Report" / "definition" / "pages" / "p" / "visuals" / "v"
    visual.mkdir(parents=True)
    (visual.parents[3] / "definition.pbir").write_text(
        json.dumps({"datasetReference": {"byPath": {"path": "../Deep.SemanticModel"}}}),
        encoding="utf-8",
    )
    (visual / "visual.json").write_text("[" * 100_000 + "]" * 100_000, encoding="utf-8")


@pytest.fixture
def hostile(tmp_path) -> Path:
    root = tmp_path / "hostile"
    shutil.copytree(FIXTURE, root)
    outside = tmp_path / "outside"
    outside.mkdir()
    plant(root, outside)
    age_sources(root)
    return root


def readers(status: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {r["tool"]: r for r in status["readers"]}


async def test_every_bi_reader_finishes_names_what_it_cannot_read_and_stays_inside(start, hostile):
    client, _ = await start(root=hostile, options={"protocolVersions": [2]})
    status = await client.wait_for_update(settled, timeout=240)
    assert status["state"] == "ready", status
    protocol.validate("Status", status)
    found = readers(status)
    for tool in ("looker", "lightdash", "powerbi"):
        assert found[tool]["stage"] == "done", found[tool]
        assert found[tool]["summary"]["analysed"], found[tool]
    looker = found["looker"]["summary"]
    # The deep file and the huge one are unknowns; the link out of the workspace is not read
    assert looker["unknowns"] == 2 and looker["consumers"] == 0
    lightdash = found["lightdash"]["summary"]
    assert lightdash["unknowns"] == 1 and lightdash["consumers"] == 0
    powerbi = found["powerbi"]["summary"]
    # The M that nests too deeply, and the visual that is not JSON the loader can read
    # The table whose M is unknown is a node, as it may read the project, and so is its model
    assert powerbi["unknowns"] == 2 and powerbi["consumers"] == 2
    # Nothing outside the workspace reached the graph
    result = await client.request("lineage/consumers", {"nodes": ["model.pilot_shop.orders"]})
    assert all(not c["id"].startswith("looker:") for c in result["consumers"])
