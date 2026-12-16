"""What ``env:`` sets in a workflow, its jobs and their steps (task 10.8).

``${{ }}`` is filled in by the runner, so what one gives is an unknown, as Jinja's is, but for
``${{ env.X }}`` where ``env:`` sets ``X`` in the same file. A script's own ``$X`` reads the same
variable, so it is filled in too. Either way the link is ``heuristic``: an earlier step can set the
variable again in a way that cannot be seen.

The innermost ``env:`` that sets a name wins: the step's, then the job's, then the workflow's. A
value may itself hold an expression. It is filled in as it is written, so a ``$SELECT`` set to
``${{ matrix.select }}`` is unknown because of its matrix.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable

from lineagepilot_core.readers.common.yaml_values import Value

# A script's text once filled in, and a value's: GitHub itself stops at 21,000 characters in an
# expression's text, and a value can name others
MAX_TEXT = 256 * 1024
_NAME = r"[A-Za-z_][A-Za-z0-9_]*"
_ENV = re.compile(rf"\$\{{\{{\s*env(?:\.({_NAME})|\[\s*'({_NAME})'\s*\])\s*\}}\}}")
# What decides which of a script's ``$X`` the shell fills in: not after a backslash, nor between
# single quotes, nor in an expression
_SHELL = re.compile(
    rf"\\[\s\S]|\$\{{\{{[\s\S]*?\}}\}}|['\"]|\$(?:\{{({_NAME})\}}|({_NAME}))", re.ASCII
)
# A name a script sets: ``X=``, ``X+=``, ``for X in``, ``read X``; ``X<<EOF`` to GITHUB_ENV
_SETS = re.compile(
    rf"(?<![\w$.{{/-])({_NAME})(?:\+?=|<<)|\bfor\s+({_NAME})\s+in\b|\bread\s+(?:-\w+\s+)*({_NAME})",
    re.ASCII,
)
_EXPRESSION = re.compile(r"\$\{\{[\s\S]*?\}\}")
# In a value the shell puts in place of ``$X``, these are text, not syntax. Where the value's own
# text has one, the filled script would not be read as the shell runs it
_SYNTAX = re.compile(r"[;&|()<>'\"\\`\n]")


class TooLong(ValueError):
    """A text that filled in is over ``MAX_TEXT``."""


def unclosed(text: str) -> bool:
    """Whether an expression is opened and never closed, which GitHub refuses."""
    return "${{" in text[text.rfind("}}") + 2 if "}}" in text else 0 :]


def names_set(script: str) -> set[str]:
    """The variables a script sets itself."""
    return {next(name for name in found.groups() if name) for found in _SETS.finditer(script)}


class Environment:
    """The variables ``env:`` sets where a step runs, from the outermost in."""

    def __init__(self, layers: tuple[dict[str, str | None], ...] = ()) -> None:
        self._layers = layers

    def within(self, env: Value | None) -> Environment:
        """With what an ``env:`` inside this one sets."""
        values: dict[str, str | None] = {}
        for name, value in (env.mapping if env is not None else {}).items():
            values[name] = _text(value)
        return Environment((*self._layers, values)) if values else self

    def without(self, names: Iterable[str]) -> Environment:
        """With these names no longer known: an earlier step wrote them to ``GITHUB_ENV``."""
        hidden: dict[str, str | None] = dict.fromkeys(names)
        return Environment((*self._layers, hidden)) if hidden else self

    def get(self, name: str) -> str | None:
        """A variable's value, with the ones it names filled in; None when ``env:`` does not say
        it. ``TooLong`` when that is over the bound."""
        return self._value(name, len(self._layers))

    def _value(self, name: str, layers: int) -> str | None:
        for at in range(layers - 1, -1, -1):
            if name in self._layers[at]:
                value = self._layers[at][name]
                # A value sees only what is set outside its own env:
                return None if value is None else self._expressions(value, at)
        return None

    def _expressions(self, text: str, layers: int) -> str:
        if "${{" not in text:
            return _bounded(text)

        def value(found: re.Match[str]) -> str | None:
            return self._value(found[1] or found[2], layers)

        return _filled(text, ((m, value(m)) for m in _ENV.finditer(text)))

    def expressions(self, text: str) -> str:
        """``text`` with each ``${{ env.X }}`` that ``env:`` sets filled in, as the runner does it
        before anything reads the text."""
        return self._expressions(text, len(self._layers))

    def script(self, text: str) -> str:
        """A step's script with what ``env:`` sets filled in: its expressions, then each ``$X``
        the script does not set itself."""
        text = self.expressions(text)
        if "$" not in text:
            return text
        own = names_set(text)
        return _filled(text, self._variables(text, own))

    def _variables(
        self, text: str, own: Collection[str]
    ) -> Iterable[tuple[re.Match[str], str | None]]:
        quote = None
        for found in _SHELL.finditer(text):
            what = found.group()
            if what in ("'", '"'):
                quote = what if quote is None else None if quote == what else quote
                continue
            name = found[1] or found[2]
            if name is None or quote == "'" or name in own:
                continue
            value = self.get(name)
            if value is not None and not _SYNTAX.search(_EXPRESSION.sub("", value)):
                yield found, value


def _text(value: Value) -> str | None:
    """A variable's value, as GitHub writes one that is not a string."""
    if isinstance(value.value, bool):
        return "true" if value.value else "false"
    if value.value is None:
        return ""
    if isinstance(value.value, str):
        return None if unclosed(value.value) else value.value
    return str(value.value) if isinstance(value.value, int | float) else None


def _filled(text: str, changes: Iterable[tuple[re.Match[str], str | None]]) -> str:
    out: list[str] = []
    at = size = 0
    for found, value in changes:
        if value is None:
            continue
        out += [text[at : found.start()], value]
        size += found.start() - at + len(value)
        at = found.end()
        if size > MAX_TEXT:
            raise TooLong
    if not out:
        return _bounded(text)
    out.append(text[at:])
    return _bounded("".join(out))


def _bounded(text: str) -> str:
    if len(text) > MAX_TEXT:
        raise TooLong
    return text
