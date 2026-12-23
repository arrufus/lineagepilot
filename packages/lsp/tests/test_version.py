"""The version the server reports is the one users install (LP-16z)."""

from __future__ import annotations

import json
from importlib.metadata import version
from pathlib import Path

import lineagepilot_core

import lineagepilot_lsp
from lineagepilot_lsp.server import LineagePilotServer

REPO = Path(__file__).resolve().parents[3]


def test_the_server_reports_the_extensions_version():
    """The extension's version, which the release check holds the packages to."""
    expected = json.loads((REPO / "extension" / "package.json").read_text())["version"]
    assert lineagepilot_lsp.__version__ == lineagepilot_core.__version__ == expected
    assert version("lineagepilot-lsp") == expected
    server = LineagePilotServer()
    assert server.version == expected  # initialize's serverInfo
    assert server.experimental()["lineagePilot"]["serverVersion"] == expected
