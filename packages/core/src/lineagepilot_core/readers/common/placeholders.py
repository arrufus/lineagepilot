"""The placeholder a BI reader puts in a reference's place before its SQL is parsed.

Looker and Lightdash both write a ``${…}`` reference as ``lp_ref_<n>``, its place in the text's list
of references, so sqlglot can parse what is left. The workspace's own SQL can hold the same name:
``lp_ref_7`` in a text with fewer references, or ``lp_ref_`` and more digits than ``int`` takes
(LP-257.3.2). Each is read as the name it is, not looked up.
"""

from __future__ import annotations

import re

REF = "lp_ref_{}"
# A placeholder's number is under a million: a text has far fewer references
REF_MARK = re.compile(r"lp_ref_(\d{1,6})", re.IGNORECASE)


def stands_for(name: str, references: list[str]) -> str | None:
    """The reference ``name`` stands for, when it is one of this text's placeholders."""
    marked = REF_MARK.fullmatch(name)
    if marked is None or int(marked.group(1)) >= len(references):
        return None
    return references[int(marked.group(1))]


def as_written(mark: re.Match[str], references: list[str]) -> str:
    """A placeholder ``REF_MARK`` found, as the reference was written."""
    found = stands_for(mark.group(0), references)
    return "${" + found + "}" if found is not None else mark.group(0)
