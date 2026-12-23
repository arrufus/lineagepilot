"""A Jupyter notebook's code cells, with their lines in its file (LP-m3d)."""

from __future__ import annotations

import json

import pytest

from lineagepilot_core.readers.databricks.jupyter import NotNotebook, read_notebook, sql_text


def notebook(*sources: object, metadata: object = None, indent: int | None = 1) -> str:
    cells = [{"cell_type": "code", "source": source} for source in sources]
    return json.dumps({"cells": cells, "metadata": metadata or {}}, indent=indent)


def line_of(text: str, needle: str) -> int:
    return next(n for n, line in enumerate(text.splitlines(), 1) if needle in line)


@pytest.mark.parametrize(
    ("metadata", "language"),
    [
        ({"application/vnd.databricks.v1+notebook": {"language": "SQL"}}, "sql"),
        ({"language_info": {"name": "scala"}, "kernelspec": {"language": "r"}}, "scala"),
        ({"kernelspec": {"language": "r"}}, "r"),
        ({"application/vnd.databricks.v1+notebook": {"language": ""}}, "python"),
        ({"language_info": "python"}, "python"),
        ([], "python"),
        (None, "python"),
    ],
)
def test_its_language(metadata, language):
    """Databricks' own, else Jupyter's, else Python, as a Jupyter kernel's is."""
    text = json.dumps({"cells": [], "metadata": metadata})
    assert read_notebook(text).language == language


def test_each_line_is_where_its_string_is():
    text = notebook(["a = 1\n", "b = 2\n"], ["c = 3"])
    found = read_notebook(text)
    assert [cell.lines for cell in found.cells] == [
        [("a = 1", line_of(text, "a = 1")), ("b = 2", line_of(text, "b = 2"))],
        [("c = 3", line_of(text, "c = 3"))],
    ]
    # One module, with the file's line of each of its lines
    python = found.python()
    assert python.text == "a = 1\nb = 2\nc = 3\n"
    assert python.lines == [line_of(text, x) for x in ("a = 1", "b = 2", "c = 3")]


SQL_NOTEBOOK = {"application/vnd.databricks.v1+notebook": {"language": "SQL"}}


def test_lines_that_share_a_string_are_on_its_line():
    """A notebook's Python is counted on from line 1, and each of its lines is mapped to the
    file's (LP-7q3b), as two of them may be on one line of the file."""
    text = notebook("a = 1\nb = 2\n", ["c = 3\n", "d = 4"])
    python = read_notebook(text).python()
    assert python.text == "a = 1\nb = 2\nc = 3\nd = 4\n"
    at, c, d = (line_of(text, x) for x in ("a = 1", "c = 3", "d = 4"))
    assert python.lines == [at, at, c, d]
    # A line before the text is its own; one after it, the last
    assert [python.line(n) for n in (0, 1, 2, 3, 4, 9)] == [0, at, at, c, d, d]
    said = "'x' is assigned inside a for-loop (line 3), the loop variable of the for-loop at line 2"
    assert python.reason(said) == (
        f"'x' is assigned inside a for-loop (line {c}), the loop variable of the for-loop at line "
        f"{at}"
    )


def test_a_notebooks_sql_cell_by_cell():
    """Each SQL cell's text, from what follows its magic on its first line, and its first line,
    counted as if the cells were one text."""
    text = notebook(
        "%sql SELECT 1", "SELECT 2;\nSELECT 3", ["%sql\n", "SELECT 4"], metadata=SQL_NOTEBOOK
    )
    found = read_notebook(text)
    cells, lines = found.sql()
    assert cells == [("SELECT 1\n", 1), ("SELECT 2;\nSELECT 3\n", 2), ("SELECT 4\n", 4)]
    two = line_of(text, "SELECT 2")
    assert lines.lines == [line_of(text, "SELECT 1"), two, two, line_of(text, "SELECT 4")]
    assert sql_text(found.cells[0]) == "SELECT 1\n"


def test_a_source_in_one_string_and_one_split_between_strings():
    """A line that shares a string with the one before it is on that string's line too; one
    split between two strings is on the line of the first."""
    text = notebook("a = 1\r\nb = 2\n", ["c = (", "1)\n", "d = 4"])
    [first, second] = read_notebook(text).cells
    at = line_of(text, "a = 1")
    assert first.lines == [("a = 1", at), ("b = 2", at)]
    assert sql_text(first) == "a = 1\nb = 2\n"
    assert second.lines == [("c = (1)", line_of(text, "c = (")), ("d = 4", line_of(text, "d = 4"))]


@pytest.mark.parametrize(
    ("source", "language", "magics", "code"),
    [
        (["%sql\n", "SELECT 1"], "sql", [], ["SELECT 1"]),
        (["%%sql\n", "SELECT 1"], "sql", [], ["SELECT 1"]),
        (["%md-sandbox\n", "# x"], "md", [], ["# x"]),
        (["%python\n", "x = 1"], "python", [], ["x = 1"]),
        (["%run ./other"], "run", [], []),
        (["%load_ext autoreload\n", "  !ls\n", "x = 1"], "python", ["load_ext", "sh"], ["x = 1"]),
        (["x = 1\n", "%pip install a"], "python", ["pip"], ["x = 1"]),
    ],
)
def test_a_cells_magics(source, language, magics, code):
    [cell] = read_notebook(notebook(source)).cells
    assert (cell.language, cell.magics, [text for text, _ in cell.lines]) == (
        language,
        magics,
        code,
    )


def test_what_is_not_the_notebooks_language():
    text = notebook(["x = 1\n", "%pip install a"], ["%sql\n", "SELECT 1"], ["%md\n", "# x"])
    found = read_notebook(text)
    # Markdown and a library to install hold no code
    assert found.other() == [("sql", line_of(text, "%sql"))]
    assert [cell.language for cell in found.code()] == ["python"]


def test_what_is_no_code_cell():
    cells = [
        {"cell_type": "markdown", "source": ["x = 1"]},
        {"cell_type": "raw", "source": ["y = 2"]},
        {"cell_type": "code", "source": ["", ""]},
        {"cell_type": "code", "source": None},
        {"cell_type": "code", "source": [1, "z = 3"]},
        "a cell",
    ]
    found = read_notebook(json.dumps({"cells": cells}))
    assert [cell.lines for cell in found.cells] == [[("z = 3", 1)]]


def test_what_json_holds_besides_is_read_as_json():
    text = json.dumps(
        {
            "nbformat": 4,
            "cells": [{"outputs": [{"data": {"text/plain": ['"source": ["no"]']}}], "source": []}],
            "metadata": {"source": ["no"]},
            "worksheets": [],
        }
    )
    assert read_notebook(text).cells == []


@pytest.mark.parametrize(
    ("text", "why"),
    [
        ("", "is not JSON"),
        ("x", "is not JSON"),
        ("[]", "is not a Jupyter notebook: its JSON is no object"),
        ('"cells"', "is not a Jupyter notebook: its JSON is no object"),
        ("{}", "is not a Jupyter notebook in nbformat 4: it has no list of cells"),
        ('{"cells": {}}', "is not a Jupyter notebook in nbformat 4: it has no list of cells"),
        ('{"worksheets": []}', "is not a Jupyter notebook in nbformat 4: it has no list of cells"),
        ('{"cells": []} x', "is not JSON"),
        ('{"cells": [}', "is not JSON"),
        ('{"cells": [],}', "is not JSON"),
        ('{"cells" []}', "is not JSON"),
        ('{"cells": [] "metadata": {}}', "is not JSON"),
        ('{"cells": [1 2]}', "is not JSON"),
        ('{"cells": [{"source": ["a" "b"]}]}', "is not JSON"),
        ('{"cells": [{"source": ["a]}]}', "is not JSON"),
        # Short IDs: pytest puts each test's ID in PYTEST_CURRENT_TEST, which Windows keeps to
        # 32,767 characters (LP-lsvo)
        pytest.param("{" * 100_000, "is not JSON", id="100000-braces"),
        pytest.param('{"metadata": ' + "[" * 100_000, "is not JSON", id="100000-brackets"),
    ],
)
def test_one_that_is_not_read(text, why):
    with pytest.raises(NotNotebook) as raised:
        read_notebook(text)
    assert raised.value.reason == why
