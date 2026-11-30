"""The names a DAX expression reads (task 9.6)."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.powerbi import dax
from lineagepilot_core.readers.powerbi.dax import DaxError, names


def test_qualified_bare_and_table_names():
    found = names(
        "VAR Target = SUM('Sales Targets'[Target Amount])\n"
        "RETURN DIVIDE([Total Sales], Target) + COUNTROWS(Orders) + Orders [Amount]"
        " + CALCULATE([X], ALL('Odd ''Name'''))"
    )
    assert found.qualified == [
        ("Sales Targets", "Target Amount", True),
        ("Orders", "Amount", False),
    ]
    assert found.bare == ["Total Sales", "X"]
    assert found.tables == ["Odd 'Name'"]
    # VAR, RETURN and Target are words that may be tables; the caller knows the model's tables
    assert "Orders" in found.words and "Target" in found.words
    assert "DIVIDE" not in found.words and "SUM" not in found.words


def test_strings_and_comments_are_not_read():
    found = names(
        '"[Not] ""a"" \'ref\'" // \'Orders\'[STATUS]\n-- [Gone]\n/* Orders[Gone]\n */ [Kept]'
    )
    assert found.bare == ["Kept"] and not found.qualified and not found.tables


def test_escaped_brackets_and_numbers():
    found = names("[Sales ]] Q1] * 1.5e3 + .5")
    assert found.bare == ["Sales ] Q1"]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ('"open', "a string is not closed"),
        ("'Orders", "a table's quote is not closed"),
        ("[Amount", "a bracket is not closed"),
        ("1 /* x", "a comment is not closed"),
    ],
)
def test_what_is_not_closed(text, message):
    with pytest.raises(DaxError, match=message) as raised:
        names(text)
    assert not raised.value.limit


def test_the_cap(monkeypatch):
    monkeypatch.setattr(dax, "MAX_CHARS", 5)
    with pytest.raises(DaxError) as raised:
        names("[Amount]")
    assert raised.value.limit
