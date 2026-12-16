"""Each reader's settings reach it from the extension (LP-m5a).

A reader declares the client's option for its paths (``option``) and any other it takes
(``settings``); the extension sends the options in its table, ``SERVER_SETTINGS`` in
``extension/src/settings.ts``. A reader whose option is missing there would never be given its
setting, and would read its defaults whatever the user set. The core's workflow runs this test when
settings.ts changes too.
"""

from __future__ import annotations

import re
from pathlib import Path

from lineagepilot_core.readers.registry import READERS

SETTINGS = Path(__file__).resolve().parents[4] / "extension" / "src" / "settings.ts"


def sent() -> dict[str, tuple[str, bool]]:
    """The extension's table: each option, with its setting and whether it is a reader's paths."""
    text = SETTINGS.read_text(encoding="utf-8")
    table = text[text.index("export const SERVER_SETTINGS") :]
    table = table[: table.index("];")]
    rows = re.findall(r"\{ option: '(\w+)', key: '([\w.]+)'(, paths: true)? \}", table)
    return {option: (key, bool(paths)) for option, key, paths in rows}


def section(tool: str) -> str:
    """A tool's section of the settings, in VS Code's camel case: ``githubActions``."""
    first, *rest = tool.split("_")
    return first + "".join(word.capitalize() for word in rest) + "."


def test_the_table_is_read():
    rows = sent()
    assert rows["columnLineage"] == ("index.columnLineage", False)
    assert rows["dagFolders"] == ("airflow.dagFolders", True)
    # Every row was understood, so none is missed by the tests below
    text = SETTINGS.read_text(encoding="utf-8")
    assert len(rows) == text.count("{ option: '")


def test_each_reader_is_sent_its_paths_from_its_own_setting():
    rows = sent()
    for tool, reader in READERS.items():
        assert reader.option in rows, f"{tool}'s option {reader.option} is not in settings.ts"
        key, paths = rows[reader.option]
        assert paths, f"{tool}'s {key} is not marked as a reader's paths"
        assert key.startswith(section(tool)), f"{tool}'s paths are read from {key}"


def test_each_other_setting_a_reader_takes_is_sent():
    rows = sent()
    for tool, reader in READERS.items():
        for option in getattr(reader, "settings", ()):
            assert option in rows, f"{tool}'s option {option} is not in settings.ts"
            key, paths = rows[option]
            assert not paths and key.startswith(section(tool)), option


def test_each_readers_paths_in_the_table_is_a_readers():
    """No row is marked as a reader's paths for a reader there is not."""
    options = {reader.option for reader in READERS.values()}
    assert {option for option, (_, paths) in sent().items() if paths} == options
