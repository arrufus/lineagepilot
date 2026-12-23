"""dbt-coves's commands that run dbt, each read as the dbt command it runs (LP-9mhm).

dbt-coves is Datacoves's command line. As the source of its version 1.12.5 runs them (its
``core/main.py``, ``config/config.py``, ``utils/flags.py``, ``tasks/dbt/main.py`` and
``tasks/blue_green/main.py``):

- ``dbt-coves dbt [options] -- <dbt command>`` runs ``dbt`` with the words its own options leave,
  in the project's directory: its ``--project-dir``, else ``dbt.project_dir`` in its config file,
  else the environment's ``DBT_PROJECT_DIR``, else ``DATACOVES__DBT_HOME``. With none of them it
  stops, and runs no dbt. Its own options, such as ``--target``, are not given to dbt. It parses
  its words strictly, so an option it does not know before the ``--`` stops it too;
- ``dbt-coves blue-green`` builds the project into a copy of the production database and swaps
  the two. It runs ``dbt build --fail-fast`` where it runs. It defers when it is given
  ``--defer``, when its config's ``blue_green.defer`` is true, or when the environment's
  ``MANIFEST_FOUND`` is ``true``: it then adds ``--defer --state logs -s state:modified+``, whose
  state is a manifest from outside the repository. Otherwise it adds what ``--dbt-selector``, or
  else ``blue_green.dbt_selector``, holds, split at spaces; with neither, it builds the whole
  project. ``--full-refresh`` (or ``blue_green.full_refresh``) and its ``-t`` come after.

Its config file is ``.dbt_coves/config.yml`` (or ``.yaml``) in ``DATACOVES__DBT_HOME``, or where
it runs when that is not set, or else the file ``--config-path`` names. A reader that reads it,
and knows the environment, gives ``Settings``; without them, what they decide is an unknown. Its
other commands (``generate``, ``setup``, ``extract``, ``load``, ``data-sync``) build nothing.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from lineagepilot_core.readers.common.categories import UnknownCategory

PROGRAM = "dbt-coves"
VERSION = "1.12.5"

# The options of every command (core/main.py's base_subparser), those that take a value, then
# those that take none
_VALUES = frozenset(
    "--log-level --config-path --project-dir --profiles-dir --profile -t --target --vars "
    "--threads --target-path --log-path --indirect-selection".split()
)
_FLAGS = frozenset(
    "-vv --verbose --macro-debugging --version-check --log-cache-events "
    "--send-anonymous-usage-stats --partial-parse --static-parser --disable-tracking "
    "--partial-parse-file-diff --require-names-without-spaces".split()
)
# What prints and stops: --version and --help
_STOPS = frozenset({"-v", "--version", "-h", "--help"})
# The options of the two commands that run dbt
_OWN_VALUES = {
    "dbt": _VALUES | {"--virtualenv"},
    "blue-green": _VALUES
    | {"--prod-db-env-var", "--staging-database", "--staging-suffix", "--dbt-selector"},
}
_OWN_FLAGS = {
    "dbt": _FLAGS | {"--cleanup"},
    "blue-green": _FLAGS
    | {
        "--drop-staging-db-at-start",
        "--drop-staging-db-on-failure",
        "--keep-staging-db-on-success",
        "--full-refresh",
        "--defer",
    },
}
# Its commands that build nothing
BUILD_NOTHING = frozenset({"generate", "setup", "extract", "load", "data-sync"})
# What blue-green adds to ``dbt build`` when it defers
DEFER = ("--defer", "--state", "logs", "-s", "state:modified+")
# The variable that makes it defer, and those its project's directory may come from
MANIFEST_FOUND = "MANIFEST_FOUND"
PROJECT_VARIABLES = ("DBT_PROJECT_DIR", "DATACOVES__DBT_HOME")
CONFIG_FILES = (".dbt_coves/config.yml", ".dbt_coves/config.yaml")
_NOT_READ = (
    f"{PROGRAM} reads its settings from {CONFIG_FILES[0]}, which is not read here, nor what the "
    "environment sets"
)


@dataclass(frozen=True)
class Settings:
    """What a command of dbt-coves reads besides its words: its config file and the environment.
    ``selector`` is ``blue_green.dbt_selector``, ``defer`` ``blue_green.defer``, ``full_refresh``
    ``blue_green.full_refresh``, and ``manifest_found`` whether the environment's
    ``MANIFEST_FOUND`` is ``true``. ``project_dir`` is where ``dbt-coves dbt`` runs dbt when it is
    given no ``--project-dir``: "" when nothing sets it. Each is None when it is not known, and
    ``why`` says why. ``notes`` say where they were read from, ``environment`` the variables of
    the environment whose values were read, and ``sure`` is False when where the config is was a
    guess."""

    selector: str | None = ""
    defer: bool | None = False
    full_refresh: bool | None = False
    manifest_found: bool | None = False
    project_dir: str | None = ""
    notes: tuple[str, ...] = ()
    why: tuple[UnknownCategory, str] | None = None
    environment: tuple[str, ...] = ()
    sure: bool = True


# A reader's settings: given the command (``dbt`` or ``blue-green``), the file ``--config-path``
# names, as it is written, or None, and the directory dbt-coves runs in, or None when it is not
# known
SettingsReader = Callable[[str, str | None, str | None], Settings]


def without_reader(env: Mapping[str, str]) -> Settings:
    """What is known with no reader: the environment's values that the parser was given, and none
    of the config file's."""
    found = env.get(MANIFEST_FOUND)
    return Settings(
        selector=None,
        defer=None,
        full_refresh=None,
        manifest_found=None if found is None else found == "true",
        project_dir=None,
        why=(UnknownCategory.OTHER_OPERATOR, _NOT_READ),
        environment=() if found is None else (MANIFEST_FOUND,),
    )


@dataclass
class Call:
    """A command of dbt-coves, as the dbt command it runs. ``words`` are that command's, from
    ``dbt`` on. ``project_dir`` is where ``dbt-coves dbt`` runs it, as written, or None for where
    dbt-coves runs; ``elsewhere`` says why that is not known, when it is not. ``unknown`` is a
    field of the command that is not known, with its category and why: ``select`` when the
    settings that choose what it builds are not known, ``dbt_command`` when it may run no dbt.
    ``environment`` names the variables whose values were read."""

    words: list[str]
    project_dir: str | None = None
    elsewhere: str | None = None
    notes: list[str] = field(default_factory=list)
    unknown: tuple[str, UnknownCategory, str] | None = None
    environment: list[str] = field(default_factory=list)
    sure: bool = True


def read(
    words: list[str],
    restore: Callable[[str], str],
    inline: Mapping[str, str],
    script_sets: bool,
    env: Mapping[str, str],
    settings: SettingsReader | None,
    cwd: str | None,
) -> Call | None:
    """``words``, a command of dbt-coves from its name on, as the dbt command it runs; None when
    it runs none that builds. ``restore`` gives a word as it is written. ``inline`` is what the
    command's own assignments set, as written, and ``script_sets`` whether the script sets
    ``MANIFEST_FOUND`` elsewhere. ``env`` is what the reader's tool sets, of what it knows, and
    ``settings`` reads the rest, if the reader can; ``cwd`` is where dbt-coves runs."""
    task = _task(words)
    stops = any(w in _STOPS for w in words[1:])
    if task in BUILD_NOTHING or len(words) == 1 or (stops and task not in _OWN_VALUES):
        return None
    if task is None:
        return _refused(f"{PROGRAM} is given no command it knows: {_shown(words, restore)}")
    at = words.index(task)
    given, rest, stray = _options(words[at + 1 :], task, restore)
    if any(w in _STOPS for w in words[1:at]) or "--help" in given or "-h" in given:
        return None
    if at > 1:
        stray = restore(words[1])  # its options come after its command
    if stray:
        return _refused(
            f"{PROGRAM} {task} is given {stray}, which it does not take, and stops: "
            f"{_shown(words, restore)}"
        )
    path = given.get("--config-path")
    read_settings = settings or (lambda _task, _path, _cwd: without_reader(env))
    found = read_settings(task, None if path is None else restore(path), cwd)
    if task == "dbt":
        return _dbt(rest, given, found, restore)
    if rest:
        return _refused(
            f"{PROGRAM} blue-green is given {restore(rest[0])}, which it does not take, and stops"
        )
    return _blue_green(given, found, inline, script_sets, restore)


def _task(words: list[str]) -> str | None:
    """dbt-coves's command: the first word that names one, as dbt-coves finds it."""
    return next((w for w in words[1:] if w in _OWN_VALUES or w in BUILD_NOTHING), None)


def _options(
    words: list[str], task: str, restore: Callable[[str], str]
) -> tuple[dict[str, str], list[str], str | None]:
    """A command's options, the last value of each, ``--defer`` and the other flags as ""; the
    words they leave, without the first ``--``; and the first option it does not know, before
    that ``--``, which stops it."""
    values, flags = _OWN_VALUES[task], _OWN_FLAGS[task]
    given: dict[str, str] = {}
    rest: list[str] = []
    i = 0
    while i < len(words):
        word = words[i]
        if word == "--":
            rest.extend(words[i + 1 :])
            break
        name, equals, value = word.partition("=")
        if name in values:
            if not equals:
                i += 1
                value = words[i] if i < len(words) else ""
            given["--target" if name == "-t" else name] = value
        elif word in flags or word in ("-h", "--help"):
            given[word] = ""
        elif word.startswith("-") and word != "-":
            return given, rest, restore(word)
        else:
            rest.append(word)
        i += 1
    return given, rest, None


def _dbt(
    rest: list[str], given: dict[str, str], found: Settings, restore: Callable[[str], str]
) -> Call:
    if not rest:
        return _refused(f"{PROGRAM} dbt is given no dbt command, and stops")
    call = Call(["dbt", *rest], notes=list(found.notes), sure=found.sure)
    call.environment = [] if "--project-dir" in given else list(found.environment)
    call.notes.insert(0, f"{PROGRAM} dbt runs dbt {' '.join(restore(w) for w in rest)}")
    if "--project-dir" in given:
        call.project_dir = given["--project-dir"]
    elif found.project_dir is None:
        why = found.why[1] if found.why else _NOT_READ
        call.elsewhere = f"{PROGRAM}'s project directory ({why})"
    elif found.project_dir:
        call.project_dir = found.project_dir
    else:
        return _refused(
            f"{PROGRAM} dbt is given no project directory (--project-dir, dbt.project_dir in its "
            f"config, {' or '.join(PROJECT_VARIABLES)}), and stops without running dbt"
        )
    return call


def _blue_green(
    given: dict[str, str],
    found: Settings,
    inline: Mapping[str, str],
    script_sets: bool,
    restore: Callable[[str], str],
) -> Call:
    words = ["dbt", "build", "--fail-fast"]
    call = Call(words, notes=list(found.notes), environment=list(found.environment))
    call.sure = found.sure
    # What MANIFEST_FOUND says: the command's own assignment, the script's, or the environment's
    unknown: tuple[UnknownCategory, str] | None = None
    manifest: bool | None
    if MANIFEST_FOUND in inline:
        written = restore(inline[MANIFEST_FOUND])
        manifest = None if "$" in written or "{" in written else written == "true"
        if manifest is None:
            unknown = (UnknownCategory.NOT_LITERAL, f"{MANIFEST_FOUND} is {written}, not known")
    elif script_sets:
        manifest = None
        unknown = (
            UnknownCategory.NOT_LITERAL,
            f"the script sets {MANIFEST_FOUND}, which decides whether {PROGRAM} blue-green defers",
        )
    else:
        manifest = found.manifest_found
    defer: bool | None
    if "--defer" in given or found.defer is True or manifest is True:
        defer = True
    elif found.defer is None or manifest is None:
        defer = None
    else:
        defer = False
    if defer is True:
        words.extend(DEFER)
    else:
        selector = given.get("--dbt-selector") or found.selector
        if defer is None or selector is None:
            unknown = unknown or found.why or (UnknownCategory.OTHER_OPERATOR, _NOT_READ)
        elif selector:
            words.extend(selector.split())
    if "--full-refresh" in given or found.full_refresh:
        words.append("--full-refresh")
    if given.get("--target"):
        words.extend(["-t", given["--target"]])
    runs = " ".join(restore(w) for w in words[1:])
    call.notes.insert(0, f"{PROGRAM} blue-green runs dbt {runs}")
    if unknown is not None:
        category, why = unknown
        call.unknown = ("select", category, f"what {PROGRAM} blue-green builds: {why}")
    return call


def _refused(why: str) -> Call:
    return Call(["dbt"], unknown=("dbt_command", UnknownCategory.OTHER_OPERATOR, why))


def _shown(words: list[str], restore: Callable[[str], str]) -> str:
    return " ".join(restore(w) for w in words)[:200]
