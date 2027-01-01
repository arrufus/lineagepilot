"""What ``env:`` sets in a workflow, its jobs and their steps (task 10.8).

``${{ }}`` is filled in by the runner, so what one gives is an unknown, as Jinja's is, but for
``${{ env.X }}`` where ``env:`` sets ``X`` in the same file. A script's own ``$X`` reads the same
variable, so it is filled in too. Either way the link is ``heuristic``: an earlier step can set the
variable again in a way that cannot be seen.

The innermost ``env:`` that sets a name wins: the step's, then the job's, then the workflow's. A
value may itself hold an expression. It is filled in as it is written, so a ``$SELECT`` set to
``${{ matrix.select }}`` is unknown because of its matrix.

Where the repository is checked out is known too (LP-3ohh): ``${{ github.workspace }}``, a
script's ``$GITHUB_WORKSPACE``, and in a job that runs in a ``container:``,
``/__w/<repository>/<repository>``, where the runner mounts the workspace, with the repository's
name written as it is or as ``${{ github.event.repository.name }}``. Each is the folder that holds
``.github``, as ``actions/checkout`` puts the repository there.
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
# Where the repository is checked out (LP-3ohh): GitHub's expression for it, and in a container
# job the folder the runner mounts it at, /__w/<name>/<name>, the name twice
_WORKSPACE = re.compile(r"\$\{\{\s*github\.workspace\s*\}\}")
_REPOSITORY_NAME = r"\$\{\{\s*github\.event\.repository\.name\s*\}\}"
_CONTAINER_NAME = rf"({_REPOSITORY_NAME}|[A-Za-z0-9_.-]+)"
_IN_CONTAINER = re.compile(
    rf"(?<![\w./$-])/__w/{_CONTAINER_NAME}/{_CONTAINER_NAME}(?=$|[/\s'\";:])"
)
WORKSPACE_VARIABLE = "GITHUB_WORKSPACE"
# A folder that can stand in a script's words as it is: one with a space would split them
_PLAIN_PATH = re.compile(r"[A-Za-z0-9_./:@+=,%~-]+")


class TooLong(ValueError):
    """A text that filled in is over ``MAX_TEXT``."""


def unclosed(text: str) -> bool:
    """Whether an expression is opened and never closed, which GitHub refuses."""
    return "${{" in text[text.rfind("}}") + 2 if "}}" in text else 0 :]


def names_set(script: str) -> set[str]:
    """The variables a script sets itself."""
    return {next(name for name in found.groups() if name) for found in _SETS.finditer(script)}


class Environment:
    """The variables ``env:`` sets where a step runs, from the outermost in; and where the
    repository is checked out, once ``placed``."""

    def __init__(
        self,
        layers: tuple[dict[str, str | None], ...] = (),
        workspace: str | None = None,
        container: bool = False,
    ) -> None:
        self._layers = layers
        self._workspace = workspace
        self._container = container
        # Each variable filled in once, by its name and the layers it sees: a value that names
        # many, each of which names many, was filled in again for each mention (12.3)
        self._found: dict[tuple[str, int], str | None | TooLong] = {}

    def within(self, env: Value | None) -> Environment:
        """With what an ``env:`` inside this one sets."""
        values: dict[str, str | None] = {}
        for name, value in (env.mapping if env is not None else {}).items():
            values[name] = _text(value)
        return self._with((*self._layers, values)) if values else self

    def without(self, names: Iterable[str]) -> Environment:
        """With these names no longer known: an earlier step wrote them to ``GITHUB_ENV``."""
        hidden: dict[str, str | None] = dict.fromkeys(names)
        return self._with((*self._layers, hidden)) if hidden else self

    def placed(self, workspace: str, container: bool) -> Environment:
        """Where the repository is checked out, ``workspace``, a path on this machine, in a job
        that runs in a container or not (LP-3ohh). A path a word could not hold as it is, with a
        space say, is not filled in."""
        if _PLAIN_PATH.fullmatch(workspace) is None:
            return self
        return Environment(self._layers, workspace, container)

    def _with(self, layers: tuple[dict[str, str | None], ...]) -> Environment:
        return Environment(layers, self._workspace, self._container)

    def literals(self) -> dict[str, str]:
        """What ``env:`` sets that is known here, for the shell parser (LP-ur9p): each value with
        its ``${{ env.X }}`` filled in. Not one with any other expression, such as a secret, nor one
        an earlier step may have changed, nor one over ``MAX_TEXT``; nor one with the shell's
        syntax, which ``script`` does not fill in either."""
        out: dict[str, str] = {}
        for name in sorted({name for layer in self._layers for name in layer}):
            try:
                value = self.get(name)
            except TooLong:
                continue
            if value is not None and not _EXPRESSION.search(value) and not _SYNTAX.search(value):
                out[name] = value
        return out

    def known(self, name: str) -> bool:
        """Whether what ``env:`` sets ``name`` to is known where it is set: not after an earlier
        step wrote it to ``GITHUB_ENV``, nor a value GitHub would refuse (LP-9mhm)."""
        for layer in reversed(self._layers):
            if name in layer:
                return layer[name] is not None
        return True

    def get(self, name: str) -> str | None:
        """A variable's value, with the ones it names filled in; None when ``env:`` does not say
        it. ``TooLong`` when that is over the bound."""
        return self._value(name, len(self._layers))

    def _value(self, name: str, layers: int) -> str | None:
        key = (name, layers)
        if key not in self._found:
            try:
                self._found[key] = self._looked_up(name, layers)
            except TooLong as long:
                self._found[key] = long
        found = self._found[key]
        if isinstance(found, TooLong):
            raise found
        return found

    def _looked_up(self, name: str, layers: int) -> str | None:
        for at in range(layers - 1, -1, -1):
            if name in self._layers[at]:
                value = self._layers[at][name]
                # A value sees only what is set outside its own env:
                return None if value is None else self._expressions(value, at)
        return None

    def _expressions(self, text: str, layers: int, place: bool = True) -> str:
        if "${{" in text:

            def value(found: re.Match[str]) -> str | None:
                return self._value(found[1] or found[2], layers)

            text = _filled(text, ((m, value(m)) for m in _ENV.finditer(text)))
        return self._placed(text) if place else _bounded(text)

    def _placed(self, text: str) -> str:
        """``text`` with where the repository is checked out filled in."""
        workspace = self._workspace
        if workspace is None or ("${{" not in text and "/__w/" not in text):
            return _bounded(text)
        changes = [(m, workspace) for m in _WORKSPACE.finditer(text)]
        if self._container:
            changes += [(m, workspace) for m in _IN_CONTAINER.finditer(text) if _same(m[1], m[2])]
        return _filled(text, sorted(changes, key=lambda change: change[0].start()))

    def expressions(self, text: str, place: bool = True) -> str:
        """``text`` with each ``${{ env.X }}`` that ``env:`` sets filled in, as the runner does it
        before anything reads the text, and where the repository is checked out; with ``place``
        False, only what ``env:`` sets."""
        return self._expressions(text, len(self._layers), place)

    def script(self, text: str, env: bool = True) -> str:
        """A step's script with what ``env:`` sets filled in: its expressions, then each ``$X``
        the script does not set itself; and where the repository is checked out. With ``env``
        False, only that, which the runner sets and no step can change."""
        if not env:
            return Environment((), self._workspace, self._container).script(text)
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
            if value is None and name == WORKSPACE_VARIABLE and self.known(name):
                value = self._workspace  # the runner sets it, where env: does not
            if value is not None and not _SYNTAX.search(_EXPRESSION.sub("", value)):
                yield found, value


def _same(first: str, second: str) -> bool:
    """Whether the two names of a container's /__w/<name>/<name> are the repository's, alike."""
    if first.startswith("${{"):
        return second.startswith("${{")
    return first == second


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
