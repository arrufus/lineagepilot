"""Find ``dbt`` invocations in shell command strings and argv lists.

Handles ``cd x && dbt ...``, several dbt commands in one string, global flags before the
sub-command (``dbt --no-write-json run``), env-var prefixes and absolute dbt executables. For the
readers of Phase 10 it also handles (task 10.3, S2):

- the directory the commands start in, which the reader gives: a GitHub Actions step's
  ``working-directory``, a Databricks ``dbt_task``'s ``project_directory``. ``cd`` moves from it;
- the shell's reserved words before a command, as in ``if dbt test; then dbt run; fi``, and the
  head of a loop or a ``case``, which runs nothing;
- the programs that run a command for it, with their options: ``uv run``, ``uvx``, ``poetry run``,
  ``pipenv run``, ``pipx run``, ``pdm run``, ``hatch run``, ``env``, ``sudo``, ``exec`` and
  ``time``. An option that moves the command to another directory moves its working directory.
  OpenLineage's ``dbt-ol`` runs dbt, so it is read as dbt, as are dbt Fusion's ``dbtf`` and
  ``python -m dbt`` or ``python -m dbt.cli.main`` (LP-s0tz). ``dbt-coves dbt`` and
  ``dbt-coves blue-green`` are read as the dbt command each runs (``dbt_coves``, LP-9mhm);
- the templates the reader's tool fills in before the shell runs, named as that tool names them:
  Airflow's Jinja, a GitHub Actions expression, or a Databricks bundle's reference that was not
  filled in (S3). One inside a selector-bearing flag makes that flag unknown, in the category its
  syntax gives.
"""

from __future__ import annotations

import posixpath
import re
import shlex
from bisect import bisect_left
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field

from lineagepilot_core.readers.common import dbt_coves, delimited
from lineagepilot_core.readers.common.bundle_references import CLI_REFERENCE, FILLED_IN
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import env_tail, is_absolute


@dataclass(frozen=True)
class TemplateSyntax:
    """Text a tool fills in before the shell sees a command. ``name`` says what it is in a reason,
    ``opens`` what starts one in a word that was not protected, and ``category`` is the unknown it
    leaves where the reader needs the value."""

    name: str
    pattern: re.Pattern[str]
    opens: tuple[str, ...]
    category: UnknownCategory
    # What opens and closes each kind of template, when ``pattern`` is no more than an open, the
    # least text, and its close. Then each is found with ``str.find`` (``delimited``): the lazy
    # pattern took time quadratic in a text of opens with no close, 4.6 s at 40 KB (12.3)
    pairs: tuple[tuple[str, str], ...] = ()

    def spans(self, text: str) -> Iterator[tuple[int, int]]:
        """Where each template is in ``text``, left to right, as ``pattern.finditer`` finds it."""
        if not self.pairs:
            for found in self.pattern.finditer(text):
                yield found.span()
            return
        yield from delimited.spans(text, self.pairs)

    def search(self, text: str) -> bool:
        """Whether ``text`` holds a template."""
        return next(self.spans(text), None) is not None

    def sub(self, swap: Callable[[str], str], text: str) -> str:
        """``text`` with each template swapped for what ``swap`` gives for it."""
        pieces, at = [], 0
        for start, end in self.spans(text):
            pieces += [text[at:start], swap(text[start:end])]
            at = end
        return "".join(pieces) + text[at:] if pieces else text


JINJA = TemplateSyntax(
    "Jinja template",
    re.compile(r"\{\{.*?\}\}|\{%.*?%\}", re.S),
    ("{{", "{%"),
    UnknownCategory.JINJA,
    (("{{", "}}"), ("{%", "%}")),
)
# ``${{ }}``: the runner fills it in before the step's shell starts. It is an unknown as Jinja is
# (task 10.8), and a ``{{ }}`` without the ``$`` is the shell's own text
GITHUB_EXPRESSION = TemplateSyntax(
    "GitHub Actions expression",
    re.compile(r"\$\{\{.*?\}\}", re.S),
    ("${{",),
    UnknownCategory.JINJA,
    (("${{", "}}"),),
)
# ``${var.x}`` and a bundle's other references, which the Databricks CLI fills in before it deploys
# a job (``bundle_references``): one left unfilled is not literal. Any other ``${X}`` is the
# shell's own variable, as the CLI leaves it
BUNDLE_REFERENCE = TemplateSyntax(
    "Databricks bundle reference",
    CLI_REFERENCE,
    tuple(f"${{{name}." for name in FILLED_IN),
    UnknownCategory.NOT_LITERAL,
)
# What Airflow fills in, and what a reader that does not say gets
AIRFLOW_TEMPLATES = (JINJA,)
PLACEHOLDER = "__LP_TEMPLATE_{}__"
_PLACEHOLDER_RE = re.compile(r"__LP_TEMPLATE_(\d+)__")

# Sub-commands whose output builds or tests dbt nodes. Others are still reported.
BUILDING_COMMANDS = {"run", "build", "test", "seed", "snapshot"}
KNOWN_COMMANDS = BUILDING_COMMANDS | {
    "compile",
    "deps",
    "docs",
    "source",
    "run-operation",
    "ls",
    "list",
    "parse",
    "debug",
    "clean",
    "clone",
    "show",
    "retry",
    "init",
    "freshness",
    "snapshot-freshness",
}

# The commands that run tests: the only ones that which tests are selected matters to
RUN_TESTS = ("test", "build")

# Flags that take exactly one value (we skip their value).
ONE_VALUE_FLAGS = {
    "--vars",
    "--state",
    "--defer-state",
    "--threads",
    "--target-path",
    "--log-path",
    "--log-level",
    "--log-format",
    "--profile",
    "--macro",
    "--args",
    "--output",
    "-o",
    "--output-keys",
    "--favor-state",
    "--event-time-start",
    "--event-time-end",
    "--sample",
    "--printer-width",
    "--log-level-file",
    "--log-format-file",
    "--empty-catalog",
    "--warn-error-options",
    "--inline",
    "--limit",
    "--project-dir-override",
    # dbt-ol's own, which it removes before it runs dbt (openlineage-dbt 1.56.0)
    "--openlineage-dbt-job-name",
}
SELECT_FLAGS = {
    "--select": "select",
    "-s": "select",
    "--models": "select",
    "-m": "select",
    "--model": "select",
}
EXCLUDE_FLAGS = {"--exclude": "exclude"}
# The resource types a command runs, of what it selects, each flag with one value or more, which
# dbt build and dbt test take (LP-tsrw)
RESOURCE_TYPE_FLAGS = {
    "--resource-type": "resource_types",
    "--resource-types": "resource_types",
    "--exclude-resource-type": "exclude_resource_types",
    "--exclude-resource-types": "exclude_resource_types",
}
# The environment variables dbt reads them from when the command has no such flag
RESOURCE_TYPE_VARIABLES = {
    "DBT_RESOURCE_TYPES": "resource_types",
    "DBT_EXCLUDE_RESOURCE_TYPES": "exclude_resource_types",
}
TAKES_RESOURCE_TYPES = ("build", "test")
# The values each takes, in dbt 1.11: any other is an error, and the command runs nothing
_RESOURCE_TYPES = frozenset(
    "metric semantic_model saved_query source analysis function model test unit_test exposure "
    "snapshot seed default".split()
)
RESOURCE_TYPE_CHOICES = {
    "resource_types": _RESOURCE_TYPES | {"all"},
    "exclude_resource_types": _RESOURCE_TYPES,
}
SINGLE_FLAGS = {
    "--selector": "selector",
    "--project-dir": "project_dir",
    "--profiles-dir": "profiles_dir",
    "--target": "target",
    "-t": "target",
    "--indirect-selection": "indirect_selection",
}
# Of those, the ones that decide nothing about which nodes run: they are the manifest's, whatever
# the target and wherever its connection is
NOT_THE_NODES = {"target": "--target", "profiles_dir": "--profiles-dir"}
# The environment variables dbt reads that setting from, when it has no flag: the first that is set.
# dbt 1.12 added the longer name
INDIRECT_SELECTION_VARIABLES = ("DBT_ENGINE_INDIRECT_SELECTION", "DBT_INDIRECT_SELECTION")
# Every variable dbt reads that the parser reads too, from the script or the reader's environment
DBT_VARIABLES = (*INDIRECT_SELECTION_VARIABLES, *RESOURCE_TYPE_VARIABLES)
SHELL_OPERATORS = {"&&", "||", ";", "|", "&", "\n", "(", ")"}
SHELL_VARIABLE = re.compile(r"\$\{?\w+")
ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
# Commands that run another command elsewhere: dbt is in their arguments, not their first word
CONTAINER_COMMANDS = {"docker", "docker-compose", "podman", "kubectl", "ssh"}
# dbt; OpenLineage's dbt-ol, which runs dbt with the same arguments and sends its lineage; and
# dbtf, the name dbt Fusion's installer gives it beside a dbt Core it finds installed
DBT_EXECUTABLES = {"dbt", "dbt.exe", "dbt-ol", "dbtf", "dbtf.exe"}
# The modules `python -m` runs dbt from: dbt-core's __main__, and the CLI it calls
DBT_MODULES = frozenset({"dbt", "dbt.cli.main"})
# A Python interpreter, by the name of its file: `python`, `python3.12`, `/opt/venv/bin/python`
PYTHON = re.compile(r"python[\d.]*")
# dbt as a word or part of a name, as in `dbt_run`, `acme/dbt-duckdb` or `dbtf`, not in `xdbtx`
DBT_NAME = re.compile(r"(?<![a-z])dbtf?(?![a-z])", re.I)

# The shell's reserved words that can come before a command's first word
BEFORE_COMMAND = {"!", "{", "if", "then", "elif", "else", "do", "while", "until"}
# Reserved words whose part of the line runs no command: ``for m in a b``, ``case $x in``. A
# function's head, ``function f``, is skipped up to its body
NO_COMMAND = {"for", "select", "case"}
# Reserved words that end a part of the line, and run nothing themselves
ENDS = {"fi", "done", "esac", "}"}


@dataclass(frozen=True)
class _Wrapper:
    """A program that runs the command after it. ``then`` is the sub-command it needs, as in
    ``uv run``; ``takes_value`` its options that take a value, before or after the sub-command
    (any other option takes none); ``chdir`` those whose value is the directory the command runs
    in, and ``elsewhere`` those that move it to a directory not known from the command."""

    then: tuple[str, ...] = ()
    takes_value: frozenset[str] = frozenset()
    chdir: frozenset[str] = frozenset()
    elsewhere: frozenset[str] = frozenset()
    # hatch run: leading +name and -name filter its matrix, and ENV:command names an environment
    matrix: bool = False
    # uvx dbt@1.9: the command's name may carry the version to run
    versioned: bool = False


# uv 0.9.27, `uv run --help` and `uv tool run --help`: the options that take a value
_UV_ANY = frozenset(
    {
        "--env-file",
        "-w",
        "--with",
        "--with-editable",
        "--with-requirements",
        "--python-platform",
        "--index",
        "--default-index",
        "-i",
        "--index-url",
        "--extra-index-url",
        "-f",
        "--find-links",
        "--index-strategy",
        "--keyring-provider",
        "-P",
        "--upgrade-package",
        "--resolution",
        "--prerelease",
        "--fork-strategy",
        "--exclude-newer",
        "--exclude-newer-package",
        "--no-sources-package",
        "--reinstall-package",
        "--link-mode",
        "-C",
        "--config-setting",
        "--config-settings-package",
        "--no-build-isolation-package",
        "--no-build-package",
        "--no-binary-package",
        "--cache-dir",
        "--refresh-package",
        "-p",
        "--python",
        "--color",
        "--allow-insecure-host",
        "--directory",
        "--project",
        "--config-file",
    }
)
_UV_RUN = _UV_ANY | {"--extra", "--no-extra", "--group", "--no-group", "--only-group", "--package"}
_UV_TOOL_RUN = _UV_ANY | {
    "--from",
    "-c",
    "--constraints",
    "-b",
    "--build-constraints",
    "--overrides",
    "--torch-backend",
}
# uv's --directory: "Change to the given directory prior to running the command"
_UV_DIRECTORY = frozenset({"--directory"})

WRAPPERS: dict[str, tuple[_Wrapper, ...]] = {
    "env": (
        _Wrapper(
            takes_value=frozenset({"-u", "--unset", "-S", "--split-string", "-C", "--chdir"}),
            chdir=frozenset({"-C", "--chdir"}),
        ),
    ),
    "exec": (_Wrapper(takes_value=frozenset({"-a"})),),
    "time": (_Wrapper(takes_value=frozenset({"-f", "--format", "-o", "--output"})),),
    "sudo": (
        _Wrapper(
            takes_value=frozenset(
                {
                    "-u",
                    "--user",
                    "-g",
                    "--group",
                    "-h",
                    "--host",
                    "-p",
                    "--prompt",
                    "-C",
                    "--close-from",
                    "-r",
                    "--role",
                    "-t",
                    "--type",
                    "-U",
                    "--other-user",
                    "-T",
                    "--command-timeout",
                    "-D",
                    "--chdir",
                }
            ),
            chdir=frozenset({"-D", "--chdir"}),
        ),
    ),
    "uv": (
        _Wrapper(then=("run",), takes_value=_UV_RUN, chdir=_UV_DIRECTORY),
        _Wrapper(
            then=("tool", "run"), takes_value=_UV_TOOL_RUN, chdir=_UV_DIRECTORY, versioned=True
        ),
    ),
    "uvx": (_Wrapper(takes_value=_UV_TOOL_RUN, chdir=_UV_DIRECTORY, versioned=True),),
    # Poetry's -C: "The working directory for the Poetry command"
    "poetry": (
        _Wrapper(
            then=("run",),
            takes_value=frozenset({"-C", "--directory", "-P", "--project"}),
            chdir=frozenset({"-C", "--directory"}),
        ),
    ),
    "pipenv": (_Wrapper(then=("run",)),),
    # pipx 1.21.3
    "pipx": (
        _Wrapper(
            then=("run",),
            takes_value=frozenset(
                {
                    "--spec",
                    "--with",
                    "--python-args",
                    "--python",
                    "-i",
                    "--index-url",
                    "--pip-args",
                    "--cooldown",
                    "--backend",
                }
            ),
        ),
    ),
    # pdm 2.29.8. --working-dir is taken from the pdm project's root, which is found at run time
    "pdm": (
        _Wrapper(
            then=("run",),
            takes_value=frozenset(
                {
                    "-c",
                    "--config",
                    "-p",
                    "--project",
                    "-k",
                    "--skip",
                    "--venv",
                    "--env",
                    "--env-file",
                    "--working-dir",
                }
            ),
            elsewhere=frozenset({"--working-dir"}),
        ),
    ),
    # hatch 1.18.2. Its options come before `run`, which takes none of its own
    "hatch": (
        _Wrapper(
            then=("run",),
            takes_value=frozenset(
                {"-e", "--env", "-p", "--project", "--data-dir", "--cache-dir", "--config"}
            ),
            matrix=True,
        ),
    ),
}


@dataclass
class DbtInvocation:
    command: str | None
    select: list[str] = field(default_factory=list)
    exclude: list[str] = field(default_factory=list)
    selector: str | None = None
    project_dir: str | None = None
    profiles_dir: str | None = None
    target: str | None = None
    # Which tests are selected with the nodes they test (LP-ishc)
    indirect_selection: str | None = None
    # --resource-type and --exclude-resource-type, of dbt build and dbt test (LP-tsrw)
    resource_types: list[str] = field(default_factory=list)
    exclude_resource_types: list[str] = field(default_factory=list)
    cwd: str | None = None
    used_models_flag: bool = False
    unknown_fields: dict[str, str] = field(default_factory=dict)
    raw: str = ""
    notes: list[str] = field(default_factory=list)
    # In another machine's or container's file system, so the working directory says nothing
    remote: bool = False
    # The category of each of ``unknown_fields``
    categories: dict[str, UnknownCategory] = field(default_factory=dict)
    # What each of ``unknown_fields`` that takes one value was given, when a template is in it: a
    # reader may know more of the template than the parser does
    templated: dict[str, str] = field(default_factory=dict)
    # The variables of the environment the reader gave that were read (LP-vbch): the reader
    # knows how sure each is
    environment_read: list[str] = field(default_factory=list)
    # What it runs was read from where a reader guessed a file is, as dbt-coves's config beside
    # the only dbt project (LP-9mhm): its link is ``heuristic``
    guessed: bool = False

    def unknown(self, key: str, category: UnknownCategory, reason: str) -> None:
        """``key`` cannot be told, for ``reason``, which files the link under ``category``."""
        self.unknown_fields[key] = reason
        self.categories[key] = category

    def known(self, key: str, value: str | None) -> None:
        """``key`` is ``value`` after all, or is not given."""
        setattr(self, key, value)
        for about in (self.unknown_fields, self.categories, self.templated):
            about.pop(key, None)

    def set_aside(self, when: str) -> bool:
        """Make a note of each unknown that decides nothing about which nodes run: it is known
        only ``when``. Whether there was one, which makes a link ``heuristic``."""
        unknown = [key for key in NOT_THE_NODES if key in self.unknown_fields]
        for key in unknown:
            self.known(key, None)
            self.notes.append(f"{NOT_THE_NODES[key]} is known only when {when}")
        return bool(unknown)

    def asks_for_types(self, key: str) -> bool:
        """Whether the resource types the command runs, or leaves out, as ``key`` names them, are
        worth reading from its environment: it takes them, and neither a flag nor what was read so
        far says (LP-tsrw)."""
        return (
            self.command in TAKES_RESOURCE_TYPES
            and not getattr(self, key)
            and key not in self.unknown_fields
        )

    def asks_for_tests(self) -> bool:
        """Whether which tests are selected matters, and neither a flag nor what was read so far
        says: the environment or the project may."""
        return (
            self.command in RUN_TESTS
            and self.indirect_selection is None
            and "indirect_selection" not in self.unknown_fields
        )

    def unknowns(self) -> list[tuple[UnknownCategory, str]]:
        """Why each field cannot be told, with its category, in the order they were met."""
        return [
            (self.categories.get(key, UnknownCategory.NOT_LITERAL), reason)
            for key, reason in self.unknown_fields.items()
        ]

    def to_dict(self) -> dict:
        return {
            "dbt_command": self.command,
            "select": self.select,
            "exclude": self.exclude,
            "selector": self.selector,
            "project_dir": self.project_dir,
            "profiles_dir": self.profiles_dir,
            "target": self.target,
            "cwd": self.cwd,
            "unknown_fields": self.unknown_fields,
        }


@dataclass
class _Templates:
    """A command's templates, each swapped for a placeholder so that the shell's quoting cannot
    split one, in the syntaxes the reader's tool has."""

    syntaxes: tuple[TemplateSyntax, ...]
    found: list[tuple[TemplateSyntax, str]] = field(default_factory=list)

    def protect(self, text: str) -> str:
        for syntax in self.syntaxes:

            def swap(template: str, syntax: TemplateSyntax = syntax) -> str:
                self.found.append((syntax, template))
                return PLACEHOLDER.format(len(self.found) - 1)

            text = syntax.sub(swap, text)
        return text

    def restore(self, token: str) -> str:
        token = token.replace(_LITERAL_DOLLAR, "$")
        if "__LP_TEMPLATE_" not in token:
            return token
        return _PLACEHOLDER_RE.sub(lambda m: self.found[int(m.group(1))][1], token)

    def syntax_in(self, token: str) -> TemplateSyntax | None:
        """The syntax of the first template in a word, protected or as written."""
        m = _PLACEHOLDER_RE.search(token)
        if m is not None:
            return self.found[int(m.group(1))][0]
        for syntax in self.syntaxes:
            if any(o in token for o in syntax.opens):
                return syntax
        return None


# A ``$`` the shell takes as itself, between single quotes or after a backslash, while a command
# is read: no variable is filled in there. ``restore`` gives it back
_LITERAL_DOLLAR = "\ue000"


def _literal_dollars(text: str) -> str:
    """``text`` with each ``$`` the shell does not expand marked as such."""
    if "$" not in text:
        return text
    out: list[str] = []
    quote: str | None = None
    escaped = False
    for char in text:
        if quote == "'":
            if char == "'":
                quote = None
            elif char == "$":
                char = _LITERAL_DOLLAR
        elif escaped:
            escaped = False
            if char == "$":
                char = _LITERAL_DOLLAR
        elif char == "\\":
            escaped = True
        elif char == '"':
            quote = None if quote == '"' else '"'
        elif char == "'" and quote is None:
            quote = "'"
        out.append(char)
    return "".join(out)


def _tokens(text: str, templates: _Templates) -> list[str] | None:
    protected = _literal_dollars(templates.protect(text)).replace("\\\n", " ")
    lex = shlex.shlex(protected, posix=True, punctuation_chars=";&|()")
    lex.whitespace = " \t\r"
    lex.whitespace_split = True
    lex.commenters = ""
    tokens: list[str] = []
    try:
        for tok in lex:
            tokens.append(tok)
    except ValueError:
        return None
    # shlex does not split on newlines once whitespace excludes them; split manually.
    out: list[str] = []
    for tok in tokens:
        parts = tok.split("\n")
        for i, p in enumerate(parts):
            if i:
                out.append("\n")
            if p:
                out.append(p)
    return out


def tokenize_shell(
    text: str, templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES
) -> list[str] | None:
    """Split a shell string into words and operators. None when it cannot be tokenised."""
    return _tokens(text, _Templates(templates))


def _is_dbt_executable(token: str) -> bool:
    return posixpath.basename(token) in DBT_EXECUTABLES


def _segments(tokens: list[str]) -> list[list[str]]:
    segs: list[list[str]] = [[]]
    for tok in tokens:
        if tok in SHELL_OPERATORS or set(tok) <= set(";&|()"):
            segs.append([])
        else:
            segs[-1].append(tok)
    return [s for s in segs if s]


def _join(base: str | None, path: str) -> str:
    """``path`` from ``base``, as ``cd`` would take it."""
    if base and not is_absolute(path) and env_tail(path) is None:
        return posixpath.normpath(posixpath.join(base, path))
    return path


@dataclass
class _Command:
    """A simple command from its first word on, past what runs it: the shell's reserved words,
    variable assignments and wrappers. ``chdir`` is a directory a wrapper runs it in,
    ``elsewhere`` says why where it runs is not known, and ``env`` is what the assignments set, of
    the variables read here."""

    words: list[str]
    chdir: str | None = None
    elsewhere: str | None = None
    env: dict[str, str] = field(default_factory=dict)


def _options(
    words: list[str], i: int, spec: _Wrapper, templates: _Templates
) -> tuple[int, list[tuple[str, str]]]:
    """Skip a wrapper's options from ``i``: where its next word is, and the options that place
    the command, with their values."""
    placed: list[tuple[str, str]] = []
    while i < len(words) and words[i].startswith("-"):
        word = words[i]
        if word == "--":
            return i + 1, placed
        name, eq, value = word.partition("=")
        if eq:
            i += 1
        elif name in spec.takes_value and i + 1 < len(words):
            value = words[i + 1]
            i += 2
        else:
            i += 1
            continue
        if name in spec.chdir or name in spec.elsewhere:
            placed.append((name, templates.restore(value)))
    return i, placed


def _unwrap(cmd: _Command, templates: _Templates) -> bool:
    """Take a wrapper off the front of ``cmd``. Whether there was one."""
    words = cmd.words
    for spec in WRAPPERS.get(posixpath.basename(words[0]), ()):
        i, placed = _options(words, 1, spec, templates)
        if tuple(words[i : i + len(spec.then)]) != spec.then:
            continue
        i += len(spec.then)
        if spec.matrix:
            while i < len(words) and words[i][:1] in ("+", "-"):
                i += 1
        else:
            i, after = _options(words, i, spec, templates)
            placed += after
        rest = words[i:]
        if rest and spec.matrix:
            rest[0] = rest[0].rpartition(":")[2]
        if rest and spec.versioned:
            name, at, _ = rest[0].partition("@")
            rest[0] = name if at and name else rest[0]
        for option, value in placed:
            if option in spec.elsewhere:
                cmd.elsewhere = f"{words[0]} {' '.join(spec.then)} {option} {value}".replace(
                    "  ", " "
                )
            elif templates.syntax_in(value) or SHELL_VARIABLE.search(value):
                if env_tail(value) is not None:
                    cmd.chdir = _join(cmd.chdir, value)
                else:
                    cmd.elsewhere = value
            else:
                cmd.chdir = _join(cmd.chdir, value)
        cmd.words = rest
        return True
    return False


def _assignments(words: list[str]) -> dict[str, str]:
    """What ``X=1 Y=2``, before a command or after ``export``, sets, of the variables read here."""
    pairs = (word.partition("=") for word in words if "=" in word)
    return {name: value for name, _, value in pairs if name in DBT_VARIABLES}


def _given(*environments: dict[str, str]) -> dict[str, str]:
    """What the environments set, the last one first, in the order dbt looks."""
    env = {name: value for e in environments for name, value in e.items()}
    return {name: env[name] for name in DBT_VARIABLES if name in env}


# A variable a word reads (LP-vbch): $NAME, ${NAME}, or ${NAME:-word} and ${NAME-word}, which give
# the word when NAME is empty or not set. Any other expansion is left as it is written
_READS = re.compile(r"\$(?:\{([A-Za-z_]\w*)(?:(:?-)([^{}$]*))?\}|([A-Za-z_]\w*))")
_APPENDS = re.compile(r"([A-Za-z_]\w*)\+=")
_NAME = re.compile(r"[A-Za-z_]\w*")
# What sets a variable other than NAME=value: its values are not followed
_SETTERS = frozenset({"read", "getopts", "mapfile", "readarray", "unset", "printf", "let"})
# What may set any variable: a script that runs one is read as it was before
_SOURCES = frozenset({"source", ".", "eval"})
_DECLARES = frozenset({"export", "local", "declare", "typeset", "readonly"})
# The options of those that keep a value a plain string
_PLAIN_OPTIONS = frozenset({"-x", "-r", "-g", "+x", "-xr", "-rx", "-gx", "-xg"})
# The most ways of filling a command's variables that are tried, and of values one may hold
MAX_READINGS = 16
# How deep a value made from other values is followed
_MAX_DEPTH = 32
# The constructs a statement can be in: what runs it may be run more than once, or not at all
_OPENS = {"if": "if", "case": "case", "for": "loop", "select": "loop", "while": "loop"}
_OPENS |= {"until": "loop", "{": "group"}
_CLOSES = {"fi": "if", "esac": "case", "done": "loop", "}": "group"}
# An operator after which a statement may not run, or runs in a shell of its own
_MAY_NOT_RUN = frozenset({"&&", "||", "|", "|&"})
_OWN_SHELL = frozenset({"|", "|&", "&"})


@dataclass
class _Statement:
    """A simple command as ``_segments`` gives it, with the operators around it and the kinds
    of construct it is in: "if", "case", "loop", or "group" for braces, a function's body and a
    subshell. The kinds, not the constructs: a copy of all those open for each statement took
    memory quadratic in a text of unclosed braces, 403 MB for 10,000 (12.3)."""

    words: list[str]
    before: str | None = None
    after: str | None = None
    within: frozenset[str] = frozenset()

    @property
    def in_order(self) -> bool:
        """Whether it runs once, after the statements written before it: a statement in a
        loop or a function may run again after later ones."""
        return "loop" not in self.within and "group" not in self.within


class _Open:
    """The constructs open, innermost last, and how many of each kind, so that the kinds are
    known without a look through them all."""

    def __init__(self) -> None:
        self.stack: list[str] = []
        self.counts: dict[str, int] = {}

    def push(self, kind: str) -> None:
        self.stack.append(kind)
        self.counts[kind] = self.counts.get(kind, 0) + 1

    def pop(self) -> None:
        self.counts[self.stack.pop()] -= 1

    def close(self, kind: str) -> None:
        """Close the innermost ``kind``, and every construct inside it."""
        if self.counts.get(kind):
            while self.stack[-1] != kind:
                self.pop()
            self.pop()

    def kinds(self) -> frozenset[str]:
        return frozenset(kind for kind, count in self.counts.items() if count)


def _statements(tokens: list[str]) -> list[_Statement]:
    """``_segments``, each with where it is."""
    out: list[_Statement] = []
    open_ = _Open()
    words: list[str] = []
    since: list[str] = []  # the operators since the last statement: `a &&` and a newline, say

    def end(after: str | None) -> None:
        nonlocal words
        if not words:
            return
        for word in words:
            if word in _OPENS:
                open_.push(_OPENS[word])
            if word not in BEFORE_COMMAND:
                break
        before = next((op for op in since if op in _MAY_NOT_RUN), since[-1] if since else None)
        out.append(_Statement(words, before, after, open_.kinds()))
        if words[0] in _CLOSES:
            open_.close(_CLOSES[words[0]])
        words = []
        since.clear()

    for tok in tokens:
        if tok in SHELL_OPERATORS or set(tok) <= set(";&|()"):
            end(tok)
            if tok == "(":
                open_.push("group")
            elif tok == ")" and open_.stack and open_.stack[-1] == "group":
                open_.pop()
            since.append(tok)
        else:
            words.append(tok)
    end(None)
    return out


@dataclass
class _Set:
    """``NAME=value`` at statement ``at``. ``value`` is None when it is not literal."""

    at: int
    value: str | None
    sure: bool  # it runs whenever the script does, in the script's own shell
    in_order: bool
    floating: bool  # in a function's body, which may run whenever it is called


@dataclass
class _Reading:
    """A command's words with variables filled in, and the variables it read."""

    words: list[str]
    script: set[str]
    environment: set[str]
    several: set[str]  # those that may hold more than one value


class _Variables:
    """What a script's own assignments, and the environment the reader gives it, may set each
    variable to where a command reads it (LP-vbch). A variable is read only when every way it is
    set is a plain ``NAME=value`` whose value is literal, apart from other variables, and it is
    set for sure before it is read, or the environment sets it. A script that sources a file,
    runs ``eval`` or has a here-document is read as before."""

    def __init__(
        self, statements: list[_Statement], env: Mapping[str, str], templates: _Templates
    ) -> None:
        self.sets: dict[str, list[_Set]] = {}
        self.lost: set[str] = set()
        self.sourced = False
        self.env = {
            name: value
            for name, value in env.items()
            if isinstance(value, str) and templates.syntax_in(value) is None
        }
        self._done: dict[int, tuple[list[str], set[str], set[str]] | None] = {}
        self._busy: set[int] = set()
        self._depth = 0
        for at, statement in enumerate(statements):
            self._read(at, statement)

    def _read(self, at: int, statement: _Statement) -> None:
        words = statement.words
        i = 0
        while i < len(words) and words[i] in BEFORE_COMMAND:
            i += 1
        rest = words[i:]
        if not rest:
            return
        first = rest[0]
        for word in rest:
            m = _APPENDS.match(word)
            if m:
                self.lost.add(m.group(1))
        if first in ("for", "select") and len(rest) >= 2:
            self.lost.add(rest[1])
        elif first in _SOURCES:
            self.sourced = True
        elif first in _SETTERS:
            self.lost.update(m.group(0) for w in rest[1:] if (m := _NAME.match(w)))
        elif first in _DECLARES:
            keeps = True  # whether its options keep a value a plain string
            for n, word in enumerate(rest[1:], 2):
                if word[:1] in ("-", "+"):
                    keeps = keeps and word in _PLAIN_OPTIONS
                elif ASSIGNMENT.match(word) and keeps:
                    self._assign(at, statement, word, n == len(rest))
                elif ASSIGNMENT.match(word) or first not in ("export", "readonly"):
                    self.lost.add(word.partition("=")[0])  # local X: empty in its function
        elif all(ASSIGNMENT.match(word) for word in rest):
            for n, word in enumerate(rest, 1):
                self._assign(at, statement, word, n == len(rest))

    def _assign(self, at: int, statement: _Statement, word: str, last: bool) -> None:
        name, _, value = word.partition("=")
        # X=$(...), X=$((...)), X=(...) and X=<(...) are split at the parenthesis by the tokeniser
        opened = last and (statement.after or "").startswith("(")
        literal = "`" not in value and "$(" not in value and not opened
        self.sets.setdefault(name, []).append(
            _Set(
                at,
                value if literal else None,
                sure=not statement.within
                and statement.before not in _MAY_NOT_RUN
                and statement.after not in _OWN_SHELL,
                in_order=statement.in_order,
                floating="group" in statement.within,
            )
        )

    def values(
        self, name: str, at: int, in_order: bool
    ) -> tuple[list[str], set[str], set[str]] | None:
        """What ``name`` may hold at statement ``at``, and the variables of the script and of
        the environment that came from. None when it is not known."""
        if self.sourced or name in self.lost or self._depth > _MAX_DEPTH:
            return None
        sets = self.sets.get(name, [])
        if in_order:
            reach = [s for s in sets if s.at < at]
            last = max((s.at for s in reach if s.sure), default=None)
            if last is not None:
                reach = [s for s in reach if s.floating or s.at >= last]
        else:
            reach = list(sets)
            last = max((s.at for s in sets if s.sure and s.at < at), default=None)
        if last is None and name not in self.env:
            return None  # it may be unset, or set where the script cannot see
        out = [self.env[name]] if last is None else []
        script = {name} if reach else set()
        environment = {name} if last is None else set()
        for s in reach:
            got = self._value_of(s)
            if got is None:
                return None
            out.extend(got[0])
            script |= got[1]
            environment |= got[2]
        out = list(dict.fromkeys(out))
        return (out, script, environment) if len(out) <= MAX_READINGS else None

    def _value_of(self, s: _Set) -> tuple[list[str], set[str], set[str]] | None:
        key = id(s)
        if key in self._done:
            return self._done[key]
        if s.value is None or key in self._busy:
            return None
        self._busy.add(key)
        self._depth += 1
        try:
            readings = self._fill([s.value], s.at, s.in_order, split=False)
        finally:
            self._depth -= 1
            self._busy.discard(key)
        got: tuple[list[str], set[str], set[str]] = ([s.value], set(), set())
        if readings:
            got = ([r.words[0] for r in readings], readings[0].script, readings[0].environment)
        self._done[key] = got
        return got

    def readings(
        self, words: list[str], at: int, in_order: bool, single: bool = False
    ) -> list[_Reading]:
        """Each way of filling in the variables of ``words`` the script lets be known, at most
        ``MAX_READINGS``; with ``single``, only those that hold one value. None of them when no
        variable can be read."""
        return self._fill(words, at, in_order, split=True, single=single)

    def _fill(
        self, words: list[str], at: int, in_order: bool, split: bool, single: bool = False
    ) -> list[_Reading]:
        names = list(
            dict.fromkeys(m.group(1) or m.group(4) for word in words for m in _READS.finditer(word))
        )
        known = {}
        for name in names:
            got = self.values(name, at, in_order)
            if got is not None and (not single or len(got[0]) == 1):
                known[name] = got
        ways = 1
        for got in known.values():
            ways *= len(got[0])
        if ways > MAX_READINGS:
            known = {name: got for name, got in known.items() if len(got[0]) == 1}
        if not known:
            return []
        out: list[_Reading] = []
        combos: list[dict[str, str]] = [{}]
        for name, got in known.items():
            combos = [{**combo, name: value} for combo in combos for value in got[0]]
        script = set().union(*(got[1] for got in known.values()))
        environment = set().union(*(got[2] for got in known.values()))
        several = {name for name, got in known.items() if len(got[0]) > 1}
        for combo in combos:
            filled: list[str] = []
            for word in words:
                filled.extend(_fill_word(word, combo, split))
            out.append(_Reading(filled, script, environment, several))
        return out


def _filled(m: re.Match[str], combo: Mapping[str, str]) -> str | None:
    value = combo.get(m.group(1) or m.group(4))
    if value is not None and m.group(2) == ":-" and value == "":
        return m.group(3)
    return value


def _fill_word(word: str, combo: Mapping[str, str], split: bool) -> list[str]:
    """``word`` with the values of ``combo``. A word that is one variable is split on blanks, as
    the shell splits a variable out of quotes; an empty one is no word. A variable within a word
    whose value has a blank is left as it is written."""
    whole = _READS.fullmatch(word)
    if split and whole is not None:
        value = _filled(whole, combo)
        if value is not None:
            return value.split()

    def sub(m: re.Match[str]) -> str:
        value = _filled(m, combo)
        if value is None:
            return m.group(0)
        if split and any(c.isspace() for c in value):
            raise _LeftAsWritten
        return value

    try:
        return [_READS.sub(sub, word)]
    except _LeftAsWritten:
        return [word]


class _LeftAsWritten(Exception):
    pass


def _same(a: DbtInvocation, b: DbtInvocation) -> bool:
    """Whether two parses of a command run the same nodes in the same place."""
    return _parsed(a) == _parsed(b)


def _parsed(inv: DbtInvocation) -> tuple:
    return (
        inv.command,
        inv.select,
        inv.exclude,
        inv.selector,
        inv.project_dir,
        inv.profiles_dir,
        inv.target,
        inv.indirect_selection,
        inv.used_models_flag,
        inv.unknown_fields,
        inv.categories,
        inv.templated,
    )


def _names(names: set[str]) -> str:
    """``$A``, or ``$A and $B``, as a note names them."""
    named = [f"${name}" for name in sorted(names)]
    return named[0] if len(named) == 1 else f"{', '.join(named[:-1])} and {named[-1]}"


def _them(names: set[str]) -> str:
    return "it" if len(names) == 1 else "them"


def _read_notes(reading: _Reading, readings: int) -> list[str]:
    """What a command's notes say of the variables read in it."""
    notes = []
    if reading.script:
        notes.append(f"read as the script sets {_them(reading.script)}: {_names(reading.script)}")
    if reading.environment:
        them = _them(reading.environment)
        notes.append(f"read as the environment sets {them}: {_names(reading.environment)}")
    if reading.several:
        notes.append(
            f"each of the {readings} ways the script may set {_names(reading.several)} "
            "reads the same"
        )
    return notes


def _parse_read(
    argv: list[str],
    templates: _Templates,
    cwd: str | None,
    variables: _Variables,
    at: int,
    in_order: bool,
) -> DbtInvocation:
    """``_parse_dbt_argv``, with the variables of ``argv`` read when the script sets them (LP-vbch).
    Each way of filling them in is parsed: when all of them select the same nodes in the same
    place, that is what the command does. When they do not, only the variables that hold one
    value are read."""
    plain = _parse_dbt_argv(argv, templates, cwd)
    for single in (False, True):
        readings = variables.readings(argv, at, in_order, single=single)
        parses = [_parse_dbt_argv(r.words, templates, cwd) for r in readings]
        if parses and all(_same(parses[0], p) for p in parses[1:]):
            break
    else:
        return plain
    inv = parses[0]
    if _same(inv, plain):
        return plain
    inv.raw = plain.raw
    inv.notes.extend(_read_notes(readings[0], len(readings)))
    inv.environment_read.extend(sorted(readings[0].environment))
    return inv


def _command(words: list[str], templates: _Templates) -> _Command:
    cmd = _Command(list(words))
    while cmd.words:
        first = cmd.words[0]
        if first in BEFORE_COMMAND or ASSIGNMENT.match(first):
            cmd.env.update(_assignments([first]))
            cmd.words = cmd.words[1:]
        elif first == "function" and len(cmd.words) >= 2:
            cmd.words = cmd.words[2:]  # function f { dbt run; }: its body
        elif not _unwrap(cmd, templates):
            break
    return cmd


def _set(inv: DbtInvocation, key: str, flag: str, written: str, templates: _Templates) -> None:
    """Keep the value of a flag that takes one, or of the variable dbt reads it from, or why it
    is not known. ``flag`` names it in a reason. Of a flag given twice, dbt takes the last."""
    inv.known(key, None)
    real = templates.restore(written)
    syntax = templates.syntax_in(written) or templates.syntax_in(real)
    if syntax is not None:
        inv.unknown(key, syntax.category, f"{syntax.name} in {flag}: {real}")
        inv.templated[key] = real
    elif key == "project_dir" and env_tail(real) is not None:
        # $AIRFLOW_HOME/dbt/x: the project is matched by the path after it (LP-0o1)
        inv.project_dir = real
    elif SHELL_VARIABLE.search(real):
        if key in ("selector", "project_dir", "indirect_selection"):
            inv.unknown(key, UnknownCategory.NOT_LITERAL, f"shell variable in {flag}: {real}")
    elif key == "indirect_selection":
        inv.indirect_selection = real.lower()  # dbt takes it in any case
    else:
        setattr(inv, key, real)


def _indirect_selection(
    inv: DbtInvocation, given: Mapping[str, str | None], templates: _Templates
) -> None:
    for name, written in given.items():
        if not inv.asks_for_tests():
            return
        if written is None:
            reason = f"{name} is not literal"
            inv.unknown("indirect_selection", UnknownCategory.NOT_LITERAL, reason)
        elif written:  # dbt takes an empty variable as one that is not set
            _set(inv, "indirect_selection", name, written, templates)


def _from_environment(
    inv: DbtInvocation, given: Mapping[str, str | None], templates: _Templates
) -> None:
    """What dbt reads from its environment when the command's flags do not say: which tests it
    selects (LP-ishc), and the resource types it runs (LP-tsrw)."""
    tests = {name: value for name, value in given.items() if name not in RESOURCE_TYPE_VARIABLES}
    _indirect_selection(inv, tests, templates)
    for name, key in RESOURCE_TYPE_VARIABLES.items():
        if name not in given or not inv.asks_for_types(key):
            continue
        written = given[name]
        if written is None:
            inv.unknown(key, UnknownCategory.NOT_LITERAL, f"{name} is not literal")
        else:  # dbt takes an empty variable as one that is not set
            _resource_types(inv, key, name, written, templates)


def from_environment(
    inv: DbtInvocation,
    given: Mapping[str, str | None],
    templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES,
) -> None:
    """What the command reads from what the reader's tool gives it beside its words, when they
    do not say: the resource types it runs, from ``RESOURCE_TYPE_VARIABLES`` (LP-tsrw), and which
    tests it selects, from the first of the rest of ``given`` that is set, when it runs tests
    (LP-ishc). Each of ``given`` is named as a reason names it. None is a value that is not
    literal."""
    _from_environment(inv, given, _Templates(templates))


def _resource_types(
    inv: DbtInvocation, key: str, name: str, written: str, templates: _Templates
) -> None:
    """The resource types ``name``, a flag or a variable, gives ``key``, as dbt reads them: split
    on blanks, whatever their case (LP-tsrw)."""
    real = templates.restore(written)
    syntax = templates.syntax_in(written) or templates.syntax_in(real)
    if syntax is not None:
        inv.unknown(key, syntax.category, f"{syntax.name} in {name}: {real}")
        return
    if SHELL_VARIABLE.search(real):
        inv.unknown(key, UnknownCategory.NOT_LITERAL, f"shell variable in {name}: {real}")
        return
    for kind in real.lower().split():
        if kind not in RESOURCE_TYPE_CHOICES[key]:
            reason = f"{name} {kind}: not a resource type dbt takes, so the command fails"
            inv.unknown(key, UnknownCategory.UNSUPPORTED_SELECTOR, reason)
        elif kind not in getattr(inv, key):
            getattr(inv, key).append(kind)


def _parse_dbt_argv(argv: list[str], templates: _Templates, cwd: str | None) -> DbtInvocation:
    inv = DbtInvocation(command=None, cwd=cwd, raw=" ".join(templates.restore(a) for a in argv))
    i = 0
    n = len(argv)

    def take_values(start: int) -> tuple[list[str], int]:
        vals: list[str] = []
        j = start
        while j < n and not argv[j].startswith("-"):
            vals.append(argv[j])
            j += 1
        return vals, j

    def template_in(written: str, real: str) -> TemplateSyntax | None:
        return templates.syntax_in(written) or templates.syntax_in(real)

    while i < n:
        tok = argv[i]
        flag, eq, inline_val = tok.partition("=") if tok.startswith("--") else (tok, "", "")
        if flag in SELECT_FLAGS or flag in EXCLUDE_FLAGS:
            key = SELECT_FLAGS.get(flag) or EXCLUDE_FLAGS[flag]
            if flag in ("--models", "-m", "--model"):
                inv.used_models_flag = True
            if eq:
                vals, i = [inline_val], i + 1
            else:
                vals, i = take_values(i + 1)
            for v in vals:
                real = templates.restore(v)
                syntax = template_in(v, real)
                if syntax is not None:
                    inv.unknown(key, syntax.category, f"{syntax.name} in --{key}: {real}")
                    continue
                if SHELL_VARIABLE.search(real):
                    inv.unknown(
                        key, UnknownCategory.NOT_LITERAL, f"shell variable in --{key}: {real}"
                    )
                    continue
                # a single quoted argument may hold several space-separated specs
                getattr(inv, key).extend(real.split())
            continue
        if flag in RESOURCE_TYPE_FLAGS:
            key = RESOURCE_TYPE_FLAGS[flag]
            vals, i = ([inline_val], i + 1) if eq else take_values(i + 1)
            for v in vals:
                _resource_types(inv, key, flag, v, templates)
            continue
        if flag in SINGLE_FLAGS:
            key = SINGLE_FLAGS[flag]
            if eq:
                val: str | None = inline_val
                i += 1
            elif i + 1 < n:
                val = argv[i + 1]
                i += 2
            else:
                val = None
                i += 1
            if val is not None:
                _set(inv, key, flag, val, templates)
            continue
        if flag in ONE_VALUE_FLAGS:
            i += 1 if eq else 2
            continue
        if tok.startswith("-"):
            i += 1
            continue
        word = templates.restore(tok)
        if inv.command is not None:
            if template_in(tok, word) is not None or SHELL_VARIABLE.search(word):
                # `dbt run $FLAGS`: it may hold --select, so the selection is not known
                if "arguments" not in inv.unknown_fields:
                    inv.unknown(
                        "arguments",
                        UnknownCategory.NOT_LITERAL,
                        f"a variable or template among the arguments: {word}",
                    )
        else:
            syntax = template_in(tok, word)
            if syntax is not None:
                inv.unknown(
                    "dbt_command", syntax.category, f"{syntax.name} as dbt sub-command: {word}"
                )
                inv.command = "unknown"
            elif SHELL_VARIABLE.search(word):
                # `dbt $CMD`: which sub-command runs is not known. Reported as unknown, never
                # read as a command that builds nothing
                inv.unknown(
                    "dbt_command",
                    UnknownCategory.NOT_LITERAL,
                    f"shell variable as dbt sub-command: {word}",
                )
                inv.command = "unknown"
            else:
                inv.command = word
                # `dbt docs generate`, `dbt source freshness`: keep the second word
                if word in ("docs", "source") and i + 1 < n and not argv[i + 1].startswith("-"):
                    inv.command = f"{word} {argv[i + 1]}"
                    i += 1
        i += 1
    if inv.command not in RUN_TESTS:
        inv.known("indirect_selection", inv.indirect_selection)  # it decides nothing
    if inv.command not in TAKES_RESOURCE_TYPES:
        # dbt refuses them; read as the command they are given to
        for key in RESOURCE_TYPE_CHOICES:
            inv.known(key, None)
            setattr(inv, key, [])
    return inv


def parse_dbt_argv(
    argv: list[str],
    cwd: str | None = None,
    templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES,
) -> DbtInvocation:
    """Parse the words after the ``dbt`` executable."""
    return _parse_dbt_argv(argv, _Templates(templates), cwd)


def find_dbt_in_shell(
    text: str,
    cwd: str | None = None,
    templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES,
    env: Mapping[str, str] | None = None,
    unread: Collection[str] = (),
    coves: dbt_coves.SettingsReader | None = None,
) -> tuple[list[DbtInvocation], str | None]:
    """Return dbt invocations in a shell string, plus an error reason if tokenising failed.

    ``cwd`` is the directory the string starts in, as the reader's tool sets it, or None when it
    is not known; ``cd`` moves from it. ``templates`` are what the tool fills in before the shell
    runs. ``env`` is what the tool sets the shell's variables to, of those it knows; with the
    script's own assignments, it fills in a variable in a dbt command or a ``cd`` (LP-vbch).
    ``unread`` are variables never filled in: a reader's placeholders, such as ``${NAME}`` for an
    environment variable a DAG file reads when it is parsed, not when the command runs. ``coves``
    reads what a command of dbt-coves reads besides its words, for a reader that can."""
    found = _Templates(templates)
    written = text
    # What the shell runs: not a comment, whose apostrophe would open a quote over the commands
    # after it, nor a file a here-document writes (LP-eh19)
    text = executed(text)
    tokens = _tokens(text, found)
    if tokens is None:
        if mentions_dbt(text):
            return [], "shell command mentions dbt but could not be tokenised"
        return [], None
    invocations: list[DbtInvocation] = []
    exported: dict[str, str] = {}
    unknown_cd: str | None = None
    statements = _statements(tokens)
    variables = _Variables(statements, env or {}, found)
    variables.lost.update(unread)
    if _HERE_DOCUMENT.search(written):
        # A here-document given to a shell is kept, and that shell's NAME=value would be read as
        # this script's: the script's variables are not read
        variables.sourced = True
    moved: _Reading | None = None  # the variables the working directory was read from
    for at, statement in enumerate(statements):
        seg = statement.words
        if seg[0] in NO_COMMAND:
            continue
        cmd = _command(seg, found)
        words = cmd.words
        if not words:
            continue
        if words[0] == "cd" and len(words) >= 2:
            written = words[1]
            filled = variables.readings([written], at, statement.in_order, single=True)
            if len(filled) == 1 and len(filled[0].words) == 1:
                written = filled[0].words[0]
            else:
                filled = []
            target = found.restore(written)
            if found.syntax_in(written) is None and env_tail(target) is not None:
                # cd $AIRFLOW_HOME/dbt/x: kept, so the project is matched by the path after the
                # variable (LP-0o1)
                cwd = target
                unknown_cd = None
                moved = None
            elif found.syntax_in(written) is not None or SHELL_VARIABLE.search(target):
                cwd = None
                unknown_cd = target
                moved = None
            elif is_absolute(target):
                cwd = target
                unknown_cd = None
                moved = None
            elif unknown_cd is None:
                cwd = _join(cwd, target)
            if filled and unknown_cd is None:
                moved = _merged(moved, filled[0])
            continue
        if words[0] == "export":
            exported.update(_assignments(words[1:]))
            continue
        # Where this command runs: a wrapper can move it, for it alone
        if cmd.elsewhere:
            here = None
        elif cmd.chdir is None:
            here = cwd
        elif is_absolute(cmd.chdir) or env_tail(cmd.chdir) is not None:
            here = cmd.chdir
        else:
            here = None if unknown_cd is not None else _join(cwd, cmd.chdir)
        notes = []
        if unknown_cd is not None:
            notes.append(f"working directory comes from {unknown_cd}, not known")
        if cmd.elsewhere:
            notes.append(f"working directory comes from {cmd.elsewhere}, not known")
        script = shell_command_at(words) if words[0] in SHELLS else None
        if script is not None:
            inner, _ = find_dbt_in_shell(
                found.restore(words[script]), here, templates, env, unread, coves
            )
            for invocation in inner:
                if not invocation.remote:
                    _from_environment(invocation, _given(exported, cmd.env), found)
                    _moved_by(invocation, moved if here == cwd else None)
                invocation.notes[:0] = [note for note in notes if note not in invocation.notes]
            invocations.extend(inner)
            continue
        call = None
        if posixpath.basename(found.restore(words[0])) == dbt_coves.PROGRAM:
            call = _coves(words, statements, at, found, env or {}, coves, here)
            if call is None:
                continue
            words = call.words
            if call.elsewhere is not None:
                here = None
                notes.append(f"working directory comes from {call.elsewhere}, not known")
            elif call.project_dir is not None:
                here, why = _project_of(call.project_dir, here, found)
                notes.extend([why] if why else [])
        if runs_a_dbt_module([found.restore(w) for w in words[:3]]):
            words = ["dbt"] + words[3:]
        remote = words[0] in CONTAINER_COMMANDS
        if remote:
            # `docker compose run dbt dbt run`: the first may be the service's name
            start = next(
                (
                    i
                    for i, w in enumerate(words)
                    if i
                    and _is_dbt_executable(found.restore(w))
                    and not (i + 1 < len(words) and _is_dbt_executable(found.restore(words[i + 1])))
                ),
                None,
            )
            if start is None:
                continue
            words = words[start:]
        if _is_dbt_executable(found.restore(words[0])):
            invocation = _parse_read(
                words[1:], found, None if remote else here, variables, at, statement.in_order
            )
            invocation.remote = remote
            if not remote:
                _from_environment(invocation, _given(exported, cmd.env), found)
                _moved_by(invocation, moved if here == cwd else None)
            invocation.notes.extend(notes)
            if call is not None:
                invocation.notes[:0] = call.notes
                if call.unknown is not None:
                    invocation.unknown(*call.unknown)
                invocation.guessed = not call.sure
                invocation.environment_read.extend(
                    name for name in call.environment if name not in invocation.environment_read
                )
            invocations.append(invocation)
    return invocations, None


def _coves(
    words: list[str],
    statements: list[_Statement],
    at: int,
    found: _Templates,
    env: Mapping[str, str],
    coves: dbt_coves.SettingsReader | None,
    here: str | None,
) -> dbt_coves.Call | None:
    """A command of dbt-coves as the dbt command it runs (``dbt_coves.read``), with what the
    command's own assignments set and whether the script sets ``MANIFEST_FOUND`` elsewhere."""
    seg = statements[at].words
    before = [w.partition("=") for w in seg[: len(seg) - len(words)] if ASSIGNMENT.match(w)]
    inline = {name: value for name, _, value in before}
    sets = f"{dbt_coves.MANIFEST_FOUND}="
    elsewhere = any(
        word.startswith(sets)
        for i, statement in enumerate(statements)
        if i != at
        for word in statement.words
    )
    return dbt_coves.read(words, found.restore, inline, elsewhere, env, coves, here)


def _project_of(written: str, here: str | None, found: _Templates) -> tuple[str | None, str | None]:
    """Where ``dbt-coves dbt`` runs dbt when its project directory is ``written``, from ``here``,
    and why that is not known, when it is not."""
    real = found.restore(written)
    if found.syntax_in(written) is None and env_tail(real) is not None:
        return real, None  # $AIRFLOW_HOME/dbt/x: matched by the path after it (LP-0o1)
    if found.syntax_in(written) is not None or SHELL_VARIABLE.search(real):
        return None, f"working directory comes from {real}, not known"
    if is_absolute(real):
        return real, None
    return (None if here is None else _join(here, real)), None


def _merged(a: _Reading | None, b: _Reading) -> _Reading:
    if a is None:
        return b
    return _Reading([], a.script | b.script, a.environment | b.environment, set())


def _moved_by(invocation: DbtInvocation, moved: _Reading | None) -> None:
    """Note the variables the command's working directory was read from, when it has one."""
    if moved is None or invocation.cwd is None:
        return
    for note in _read_notes(moved, 1):
        invocation.notes.append(note.replace("read as", "the working directory is read as", 1))
    invocation.environment_read.extend(
        name for name in sorted(moved.environment) if name not in invocation.environment_read
    )


def commands_in_shell(
    text: str, templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES
) -> list[list[str]]:
    """The simple commands of a shell string, each as its words from its first on, past what runs
    it (reserved words, assignments and wrappers), as ``find_dbt_in_shell`` reads them. What
    ``bash -c`` runs is one of its words. None of them when the string cannot be tokenised."""
    found = _Templates(templates)
    tokens = _tokens(text, found)
    commands = []
    for seg in _segments(tokens or []):
        if seg[0] not in NO_COMMAND:
            words = _command(seg, found).words
            if words and words[0] not in ENDS:
                commands.append([found.restore(w) for w in words])
    return commands


def commands_with_directories(
    text: str, templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES
) -> list[tuple[list[str], str | None]]:
    """The simple commands of a shell string, as ``commands_in_shell`` gives them, each with the
    directory it runs in, relative to the one the string starts in (LP-8jmx): ``.`` until ``cd``,
    ``pushd`` or ``popd`` moves it. A ``cd`` to a path the string writes out moves there; one to
    a variable, a template, ``-`` or home makes it None, not known, from then on, as does a
    ``popd`` past what ``pushd`` saved. A ``cd`` in a subshell or a branch is read as if it ran,
    as ``find_dbt_in_shell`` reads it."""
    found = _Templates(templates)
    here: str | None = "."
    saved: list[str | None] = []
    commands = []
    for words in commands_in_shell(text, templates):
        commands.append((words, here))
        if words[0] == "popd":
            here = saved.pop() if saved and len(words) == 1 else None
        elif words[0] in ("cd", "pushd"):
            if words[0] == "pushd":
                saved.append(here)
            targets = [w for w in words[1:] if not _CD_OPTION.fullmatch(w)]
            here = _moved_to(here, targets, found)
    return commands


_CD_OPTION = re.compile(r"-[LPe@]+")


def _moved_to(here: str | None, targets: list[str], found: _Templates) -> str | None:
    """Where a ``cd`` or ``pushd`` to ``targets`` moves from ``here``; None when not known."""
    if len(targets) != 1 or here is None:
        return None
    target = targets[0]
    if (
        not target
        or target.startswith(("~", "+", "-"))
        or any(c in target for c in "$`*?[")
        or found.syntax_in(target) is not None
    ):
        return None
    return posixpath.normpath(posixpath.join(here, target))


# Where reading a script as characters has something to decide
_SPECIAL = re.compile(r"[\\'\"#\n]|<<|\$\{\{")
_HERE_DOCUMENT = re.compile(r"<<(-?)[ \t]*(?:'([^'\n]+)'|\"([^\"\n]+)\"|\\?([\w.-]+))")
# A line whose here-document is run: ``bash <<EOF``, ``ssh host <<EOF``, ``cat <<EOF | sh``
_RUNS_ITS_INPUT = re.compile(r"(?:^|[\s;&|(/])(?:(?:ba|z|da|k)?sh|ssh)(?=\s|$)")


def executed(text: str) -> str:
    """A script without what the shell does not run: its comments, and the text of its
    here-documents, such as a ``profiles.yml`` written with ``cat <<EOF``. A here-document given to
    a shell is kept, as that shell runs it.

    A script in a file has comments, where a command in a string rarely does, and an apostrophe in
    one would otherwise open a quote that takes in the commands after it. ``${{ }}`` is passed
    over whole: what is in it is not the shell's."""
    out: list[str] = []
    documents: list[tuple[str, bool]] = []  # each one's last line, and whether tabs may indent it
    quote: str | None = None
    lines = _Lines(text)
    line_start = 0  # in ``out``, where the line being read starts
    i, n = 0, len(text)
    while i < n:
        special = _SPECIAL.search(text, i)
        if special is None:
            out.append(text[i:])
            break
        if special.start() > i:
            out.append(text[i : special.start()])
        i = special.start()
        found = special.group()
        if found == "${{":
            end = text.find("}}", i)
            end = n if end < 0 else end + 2
            out.append(text[i:end])
            i = end
        elif found == "\\" and quote != "'":
            out.append(text[i : i + 2])
            i += 2
        elif found in ("'", '"'):
            if quote is None:
                quote = found
            elif quote == found:
                quote = None
            out.append(found)
            i += 1
        elif quote is None and found == "#" and _starts_a_word(out):
            end = text.find("\n", i)
            i = n if end < 0 else end
        elif quote is None and found == "<<" and not text.startswith("<<<", i):
            document = _HERE_DOCUMENT.match(text, i)
            if document is None:
                out.append(found)
                i += 2
                continue
            dash, *names = document.groups()
            last = next(name for name in names if name)
            documents.append((last, bool(dash)))
            out.append(" ")
            i = document.end()
        elif found == "\n" and quote is None:
            out.append(found)
            i += 1
            if documents and not _RUNS_ITS_INPUT.search("".join(out[line_start:])):
                for last, tabs in documents:
                    i = lines.after(last, tabs, i)
            documents = []
            line_start = len(out)
        else:
            width = 3 if text.startswith("<<<", i) else len(found)
            out.append(text[i : i + width])
            i += width
    return "".join(out)


def _starts_a_word(out: list[str]) -> bool:
    before = next((part for part in reversed(out) if part), "")
    return not before or before[-1] in " \t\r\n;&|()"


class _Lines:
    """Where each line of a script is, so that looking for a here-document's last line costs the
    same however many there are. Read only if there is one."""

    def __init__(self, text: str) -> None:
        self.text = text
        self._starts: dict[bool, dict[str, list[int]]] = {}

    def after(self, last: str, tabs: bool, start: int) -> int:
        """Where the script goes on after the here-document that starts at ``start``. One with no
        last line is not one, as in ``$((1 << n))``: the script goes on at ``start``."""
        if tabs not in self._starts:
            self._starts[tabs] = self._read(tabs)
        found = self._starts[tabs].get(last, [])
        at = bisect_left(found, start)
        if at == len(found):
            return start
        end = self.text.find("\n", found[at])
        return len(self.text) if end < 0 else end + 1

    def _read(self, tabs: bool) -> dict[str, list[int]]:
        starts: dict[str, list[int]] = {}
        at = 0
        for line in self.text.split("\n"):
            name = line.rstrip("\r")
            starts.setdefault(name.lstrip("\t") if tabs else name, []).append(at)
            at += len(line) + 1
        return starts


def runs_a_variable(text: str, templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES) -> bool:
    """Whether a command in the string is itself a variable, as in ``$CMD`` or ``${RUN} x``:
    what that runs is not known, so nothing can be said about the string as a whole. Also true
    when it cannot be tokenised."""
    found = _Templates(templates)
    tokens = _tokens(text, found)
    if tokens is None:
        return True
    for seg in _segments(tokens):
        if seg[0] in NO_COMMAND:
            continue
        words = _command(seg, found).words
        if words and words[0].startswith("$"):
            return True
    return False


def find_dbt_in_argv(
    argv: list[str],
    cwd: str | None = None,
    templates: tuple[TemplateSyntax, ...] = AIRFLOW_TEMPLATES,
    env: Mapping[str, str] | None = None,
    unread: Collection[str] = (),
) -> list[DbtInvocation]:
    """As :func:`find_dbt_in_shell`, for an exec-style argv (Kubernetes ``cmds + arguments``).
    ``env`` fills in only what a shell it starts reads: an argv's own words are not expanded."""
    if not argv:
        return []
    script = shell_command_at(argv) if posixpath.basename(argv[0]) in SHELLS else None
    if script is not None:
        found, _ = find_dbt_in_shell(" ".join(argv[script:]), cwd, templates, env, unread)
        return found
    if len(argv) == 1:
        found, _ = find_dbt_in_shell(argv[0], cwd, templates)
        return found
    found, _ = find_dbt_in_shell(shlex.join(argv), cwd, templates)
    return found


def shell_command_at(words: Sequence[str]) -> int | None:
    """Where a shell's command string is, after its options: ``bash -c CMD``, ``-lc``, ``-cx``,
    ``-e -x -c`` or ``-euo pipefail -c`` (LP-x29). None when no ``-c`` comes before another word,
    or an option is one the shell would read differently."""
    i = 1
    while i < len(words):
        word = words[i]
        if word in _SHELL_LONG_OPTIONS:
            i += 1
            continue
        if not _SHELL_OPTIONS.fullmatch(word):
            return None
        letters = word[1:]
        takes = sum(letters.count(o) for o in "oO")  # each names its option in the next word
        if "c" in letters and word[0] == "-":
            return i + 1 if takes == 0 and i + 1 < len(words) else None
        i += 1 + takes
    return None


def shell_file_at(words: Sequence[str]) -> int | None:
    """Where the file a shell runs is, after its options: ``bash x.sh``, ``sh -eu x.sh`` or
    ``bash -o pipefail x.sh`` (LP-669c). None with ``-c`` or ``-s``, which run no file, or an
    option the shell would read differently."""
    i = 1
    while i < len(words):
        word = words[i]
        if word in _SHELL_LONG_OPTIONS:
            i += 1
            continue
        if word == "--":
            return i + 1 if i + 1 < len(words) else None
        if not _SHELL_OPTIONS.fullmatch(word):
            return i
        letters = word[1:]
        if "c" in letters or "s" in letters:
            return None
        i += 1 + sum(letters.count(o) for o in "oO")
    return None


# A shell whose -c is followed, and the options it may come with (LP-x29)
SHELLS = frozenset({"bash", "sh", "zsh", "dash", "ksh"})
_SHELL_OPTIONS = re.compile(r"[-+][A-Za-z]+")
_SHELL_LONG_OPTIONS = frozenset({"--login", "--norc", "--noprofile", "--posix"})


def mentions_dbt(text: str) -> bool:
    return bool(re.search(r"(^|[\s/;&|(\"'])dbt(-ol|f)?(\.exe)?(\s|$)", text))


# A string in code that is dbt's executable, as in `subprocess.run(["dbtf", "build"])`
_QUOTES_DBT = re.compile(r"([\"'])(?:[^\"'\s]*/)?dbt(?:-ol|f)?(?:\.exe)?\1")


def quotes_dbt(code: str) -> bool:
    """Whether code has a string that is dbt's executable: ``"dbt"``, ``'dbtf'`` or
    ``"/opt/venv/bin/dbt"``."""
    return _QUOTES_DBT.search(code) is not None


def runs_a_dbt_module(words: Sequence[str]) -> bool:
    """Whether a command's words run dbt as a Python module: ``python -m dbt``, or
    ``python3.12 -m dbt.cli.main`` (LP-s0tz)."""
    if len(words) < 3 or words[1] != "-m" or words[2] not in DBT_MODULES:
        return False
    name = posixpath.basename(words[0].replace("\\", "/")).lower().removesuffix(".exe")
    return PYTHON.fullmatch(name) is not None
