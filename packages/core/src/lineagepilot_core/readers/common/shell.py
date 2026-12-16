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
  OpenLineage's ``dbt-ol`` runs dbt, so it is read as dbt;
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
from dataclasses import dataclass, field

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


JINJA = TemplateSyntax(
    "Jinja template",
    re.compile(r"\{\{.*?\}\}|\{%.*?%\}", re.S),
    ("{{", "{%"),
    UnknownCategory.JINJA,
)
# ``${{ }}``: the runner fills it in before the step's shell starts. It is an unknown as Jinja is
# (task 10.8), and a ``{{ }}`` without the ``$`` is the shell's own text
GITHUB_EXPRESSION = TemplateSyntax(
    "GitHub Actions expression",
    re.compile(r"\$\{\{.*?\}\}", re.S),
    ("${{",),
    UnknownCategory.JINJA,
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
    "--resource-type",
    "--resource-types",
    "--indirect-selection",
    "--favor-state",
    "--event-time-start",
    "--event-time-end",
    "--sample",
    "--printer-width",
    "--log-level-file",
    "--log-format-file",
    "--empty-catalog",
    "--warn-error-options",
    "--exclude-resource-type",
    "--exclude-resource-types",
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
SINGLE_FLAGS = {
    "--selector": "selector",
    "--project-dir": "project_dir",
    "--profiles-dir": "profiles_dir",
    "--target": "target",
    "-t": "target",
}
SHELL_OPERATORS = {"&&", "||", ";", "|", "&", "\n", "(", ")"}
SHELL_VARIABLE = re.compile(r"\$\{?\w+")
ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
# Commands that run another command elsewhere: dbt is in their arguments, not their first word
CONTAINER_COMMANDS = {"docker", "docker-compose", "podman", "kubectl", "ssh"}
# dbt, and OpenLineage's dbt-ol, which runs dbt with the same arguments and sends its lineage
DBT_EXECUTABLES = {"dbt", "dbt.exe", "dbt-ol"}
# dbt as a word or part of a name, as in `dbt_run` or `acme/dbt-duckdb`, but not in `xdbtx`
DBT_NAME = re.compile(r"(?<![a-z])dbt(?![a-z])", re.I)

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
    cwd: str | None = None
    used_models_flag: bool = False
    unknown_fields: dict[str, str] = field(default_factory=dict)
    raw: str = ""
    notes: list[str] = field(default_factory=list)
    # In another machine's or container's file system, so the working directory says nothing
    remote: bool = False
    # The category of each of ``unknown_fields``
    categories: dict[str, UnknownCategory] = field(default_factory=dict)

    def unknown(self, key: str, category: UnknownCategory, reason: str) -> None:
        """``key`` cannot be told, for ``reason``, which files the link under ``category``."""
        self.unknown_fields[key] = reason
        self.categories[key] = category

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

            def swap(m: re.Match[str], syntax: TemplateSyntax = syntax) -> str:
                self.found.append((syntax, m.group(0)))
                return PLACEHOLDER.format(len(self.found) - 1)

            text = syntax.pattern.sub(swap, text)
        return text

    def restore(self, token: str) -> str:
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


def _tokens(text: str, templates: _Templates) -> list[str] | None:
    protected = templates.protect(text).replace("\\\n", " ")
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
    variable assignments and wrappers. ``chdir`` is a directory a wrapper runs it in, and
    ``elsewhere`` says why where it runs is not known."""

    words: list[str]
    chdir: str | None = None
    elsewhere: str | None = None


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


def _command(words: list[str], templates: _Templates) -> _Command:
    cmd = _Command(list(words))
    while cmd.words:
        first = cmd.words[0]
        if first in BEFORE_COMMAND or ASSIGNMENT.match(first):
            cmd.words = cmd.words[1:]
        elif first == "function" and len(cmd.words) >= 2:
            cmd.words = cmd.words[2:]  # function f { dbt run; }: its body
        elif not _unwrap(cmd, templates):
            break
    return cmd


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
                real = templates.restore(val)
                syntax = template_in(val, real)
                if syntax is not None:
                    inv.unknown(key, syntax.category, f"{syntax.name} in {flag}: {real}")
                elif key == "project_dir" and env_tail(real) is not None:
                    # $AIRFLOW_HOME/dbt/x: the project is matched by the path after it (LP-0o1)
                    inv.project_dir = real
                elif SHELL_VARIABLE.search(real):
                    if key in ("selector", "project_dir"):
                        inv.unknown(
                            key, UnknownCategory.NOT_LITERAL, f"shell variable in {flag}: {real}"
                        )
                else:
                    setattr(inv, key, real)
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
) -> tuple[list[DbtInvocation], str | None]:
    """Return dbt invocations in a shell string, plus an error reason if tokenising failed.

    ``cwd`` is the directory the string starts in, as the reader's tool sets it, or None when it
    is not known; ``cd`` moves from it. ``templates`` are what the tool fills in before the shell
    runs."""
    found = _Templates(templates)
    tokens = _tokens(text, found)
    if tokens is None:
        if mentions_dbt(text):
            return [], "shell command mentions dbt but could not be tokenised"
        return [], None
    invocations: list[DbtInvocation] = []
    unknown_cd: str | None = None
    for seg in _segments(tokens):
        if seg[0] in NO_COMMAND:
            continue
        cmd = _command(seg, found)
        words = cmd.words
        if not words:
            continue
        if words[0] == "cd" and len(words) >= 2:
            target = found.restore(words[1])
            if found.syntax_in(words[1]) is None and env_tail(target) is not None:
                # cd $AIRFLOW_HOME/dbt/x: kept, so the project is matched by the path after the
                # variable (LP-0o1)
                cwd = target
                unknown_cd = None
            elif found.syntax_in(words[1]) is not None or SHELL_VARIABLE.search(target):
                cwd = None
                unknown_cd = target
            elif is_absolute(target):
                cwd = target
                unknown_cd = None
            elif unknown_cd is None:
                cwd = _join(cwd, target)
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
        if (
            words[0] in ("bash", "sh", "zsh")
            and len(words) >= 3
            and words[1] in ("-c", "-lc", "-ec")
        ):
            inner, _ = find_dbt_in_shell(found.restore(words[2]), here, templates)
            for invocation in inner:
                invocation.notes[:0] = [note for note in notes if note not in invocation.notes]
            invocations.extend(inner)
            continue
        if (
            words[0] in ("python", "python3")
            and len(words) >= 3
            and words[1] == "-m"
            and words[2] == "dbt"
        ):
            words = ["dbt"] + words[3:]
        remote = words[0] in CONTAINER_COMMANDS
        if remote:
            # `docker compose run dbt dbt run`: the first may be the service's name
            at = next(
                (
                    i
                    for i, w in enumerate(words)
                    if i
                    and _is_dbt_executable(found.restore(w))
                    and not (i + 1 < len(words) and _is_dbt_executable(found.restore(words[i + 1])))
                ),
                None,
            )
            if at is None:
                continue
            words = words[at:]
        if _is_dbt_executable(found.restore(words[0])):
            invocation = _parse_dbt_argv(words[1:], found, None if remote else here)
            invocation.remote = remote
            invocation.notes.extend(notes)
            invocations.append(invocation)
    return invocations, None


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
) -> list[DbtInvocation]:
    """As :func:`find_dbt_in_shell`, for an exec-style argv (Kubernetes ``cmds + arguments``)."""
    if not argv:
        return []
    if (
        posixpath.basename(argv[0]) in ("bash", "sh", "zsh")
        and len(argv) >= 3
        and argv[1] in ("-c", "-lc", "-ec")
    ):
        found, _ = find_dbt_in_shell(" ".join(argv[2:]), cwd, templates)
        return found
    if len(argv) == 1:
        found, _ = find_dbt_in_shell(argv[0], cwd, templates)
        return found
    found, _ = find_dbt_in_shell(shlex.join(argv), cwd, templates)
    return found


def mentions_dbt(text: str) -> bool:
    return bool(re.search(r"(^|[\s/;&|(\"'])dbt(-ol)?(\.exe)?(\s|$)", text))
