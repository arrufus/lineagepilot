# Held-out DAG corpus (task 5.5, the Phase 5 exit)

How well the Airflow scanner does on repositories it had never seen. Spike S3's 0% miss rate was in-sample: the scanner was built while reading those repositories, and its own held-out check had only 9 links. This measures it properly.

There are two corpora. The first, in this folder, measured the Phase 5 scanner. The second, in [fresh/](fresh/), was labelled after the Entry phase's fixes (LP-aax), and is reported in [A second corpus](#a-second-corpus-after-the-entry-fixes-lp-aax).

## The result

**On 106 links in 17 unseen repositories, the frozen scanner got 17 right: a miss rate of 84.0%.**

It was rarely wrong, and it usually said so when it could not tell:

| What the scanner did | Links | |
|---|---|---|
| Correct: right DAG, task, project and model set | 17 | 16.0% |
| Said "unknown", at the line that caused it | 78 | 73.6% |
| Said nothing at all | 9 | 8.5% |
| Wrong (one model set, one task's DAG) | 2 | 1.9% |
| False positives: a link where there was none | 0 | |

So on repositories like these, the review's Airflow section is mostly a list of tasks it could not read, not a list of tasks it linked. Nothing suggests it would mislead a reviewer. It would often fail to help one.

The 9 silent links broke the plan's definition of done, so they were fixed afterwards (see [After the freeze](#after-the-freeze)). Everything else stands as measured.

**This corpus is now in-sample.** It has been read, and the Entry fixes were aimed at its three largest causes, so a figure on it no longer counts as held out. The second corpus is the out-of-sample one.

| Scanner | Correct | Miss rate | Sample |
|---|---|---|---|
| S3, in-sample | 75 of 75 resolvable, 84 links | 0% | Built while reading them |
| S3, its small hold-out | 5 of 5 resolvable, 9 links | 0% | 4 repositories, chosen by a search for `"dbt run" BashOperator` |
| **Phase 5, frozen** | **17 of 106** | **84.0%** | **17 repositories, labelled blind** |
| Phase 5, default DAG folder (`**/dags`) | 15 of 106 | 85.8% | The same, with no setting touched |
| After the Entry fixes, in-sample | 55 of 106 | 46.2% | This corpus, after it was read: [results/after-entry-fixes.json](results/after-entry-fixes.json) |
| **0.2.0 and Entry, on the second corpus** | **15 of 35** | **57.1%** | **12 other repositories, labelled blind: [fresh/](fresh/)** |

## Why it misses

Every miss, with its cause, is in [results/adjudication.json](results/adjudication.json). Three causes make up 62 of the 89, and each is a general gap rather than one repository's quirk:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 35 | `os.environ["AIRFLOW_HOME"]` has no default, so the project path is unknown, though its tail names the project | Unknown | LP-0o1 |
| 16 | A helper imported from another workspace file builds the operator | Unknown | LP-z2x |
| 11 | A container path such as `/app` matches no project by its tail; a mount names the host folder | Unknown | LP-c05 |
| 8 | Repo-local operator subclasses, and factories driven by YAML | Unknown | LP-2cd (decided: a subclass's constructor is followed; these 8 build their command in `execute()` or from YAML, out of reach) |
| 7 | A pod whose dbt command is in its image (4); `cmds=["/bin/bash", "-cx"]`, not recognised as a shell (3) | **Nothing** | LP-x29 (the 3 fixed) |
| 4 | `cd ${AIRFLOW_HOME}` with several projects in the workspace | Unknown | LP-1o11 (a decision) |
| 3 | A shell variable after a selector, such as `--select x ${FULL_REFRESH_FLAG}` | Unknown | LP-vbch (fixed) |
| 2 | A factory from a library. Expected unknown, but it must be said | **Nothing** | Fixed |
| 2 | A date in an f-string makes the command unknown (1); a task with no `dag=` takes its DAG from the task before it (1, wrong) | Unknown; wrong | LP-ppdq and LP-4aw (both fixed) |
| 1 | The stand-in manifest counted a test with `enabled: false`. A real manifest leaves it out | Wrong | LP-ykj (fixed) |

The shell-variable rule (3 links) was added in Phase 5, before the freeze, by reasoning about a selector that would silently select nothing. Here it was too strict.

### How to read the number

- **The labels are demanding.** They count what a careful person can work out from the whole repository. For 12 links the answer is outside the DAG files altogether: an image's entrypoint, a setup script, a YAML config. No scanner of DAG files reaches those. They stay misses, because a person can follow them.
- **One repository is a third of the corpus.** `astronomer/cosmos-ebook-companion` has 34 of the 106 links, and all 34 miss for one reason. Without it the scanner gets 17 of 72, a miss rate of 76.4%. Four repositories are fully right, and a fifth has 4 of 5.
- **Only 2 links were expected to be unknown,** so this says little about how the scanner handles legitimately unknown links.
- **All 17 correct links are `heuristic`,** as S3 predicted.
- **Without the 10 labels marked `UNSURE:`**, the scanner gets 16 of 96, a miss rate of 83.3%.

### By operator

| Operator | Correct | Links |
|---|---|---|
| `BashOperator` | 12 | 18 |
| `DockerOperator` | 4 | 35 |
| `KubernetesPodOperator` | 0 | 7 |
| `DbtDag` | 0 | 18 |
| `DbtTaskGroup` | 1 | 16 |
| `DbtBuildLocalOperator` | 0 | 2 |
| Repo-local subclasses (`DbtK8Operator`, `DbtSpark*`) | 0 | 8 |
| A library's factory (`compile_dbt_af_dags`) | 0 | 2 |

### By repository

| Repository | Correct | Links |
|---|---|---|
| astronomer/cosmos-ebook-companion | 0 | 34 |
| dataengineerankur/dms-snowpipe-dbt-airflow | 0 | 16 |
| 21voidx/F1_RealtimeReplay_Historical_Project | 1 | 14 |
| dungtran174/ecommerce-lakehouse-platform | 6 | 6 |
| Som-Energia/somenergia-jardiner | 4 | 5 |
| anhhoangdev/KonohaDataPlatform | 0 | 4 |
| feast-dev/feast-workshop | 0 | 4 |
| teamdatatonic/dop | 0 | 4 |
| datamindedbe/eu-data-platform | 0 | 3 |
| sungchun12/airflow-toolkit | 0 | 3 |
| halltape/HalltapeETL | 2 | 2 |
| Kevin-Nduati/My-Spotify-Wrapped | 0 | 2 |
| Nathnael12/Datawarehouse | 2 | 2 |
| Toloka/dbt-af | 0 | 2 |
| UsmanAdnan234/flight-elt-airflow-dbt-snowflake | 2 | 2 |
| zhfem05-star/steam_analysis | 0 | 2 |
| feluelle/kind-data-platform | 0 | 1 |

## How it was done

1. **Labelled blind.** An agent that was told not to read the scanner, its spike or the design chose the repositories and labelled them, from their own files only. It worked out model sets with a script of its own that applies dbt's selection rules to project text, and checked them by eye. Nothing from the repositories was run.
2. **Chosen without looking for easy ones.** GitHub code search for `BashOperator`, `KubernetesPodOperator`, `DockerOperator` and Cosmos with dbt, taking hits in the order returned. S3's repositories and their copies were excluded. The queries, the stopping points and the 7 rejected candidates are in [repos.json](repos.json).
3. **Frozen, then read.** The scanner was committed, and its hash recorded, before anyone on the scanning side opened a label or a repository:

   | | |
   |---|---|
   | Commit | `5a50fc8` |
   | Scanner sha256 | `78b914834e14f62a11a7f9f620f73d95959e14d129d56c6a06e99fc2a6bf0a07` |
   | Run | [results/first.json](results/first.json), the first and only run on that hash |

4. **Scored by S3's definition.** A link is correct when the DAG, the task or group, the dbt project and the model set all match. The scorer, now [../score.py](../score.py) and [tool.py](tool.py), was written before the labels were read.
5. **Adjudicated, without changing a label.** Each miss was read against its DAG file afterwards, to find its cause. No label was corrected, and no miss was excused.

### Limits

- **One labeller, not two.** Nobody checked the labels independently. 10 are marked `UNSURE:`.
- **The blind was not perfect.** The agent's report, read before the freeze, mentioned in passing that some links used repo-local subclasses or a library's factory. No scanner support was added for either. The scanner's author had also read S3's own held-out repositories, which are excluded here.
- **Manifests are mostly stand-ins.** Public repositories rarely commit `target/manifest.json`, so most model sets come from the approximate manifest built from project files. A real workspace has a real manifest, which is what the extension uses.

## After the freeze

One change, made because the plan's definition of done forbids silence: a task that mentions dbt and shows no readable command is now an unknown, not nothing. It only adds unknowns (commit `64ce438`).

| | Frozen | After |
|---|---|---|
| Correct | 17 | 17, the same links |
| Silent | 9 | 0 |
| Misses | 89 (84.0%) | 87 (82.1%): 2 expected-unknown links now match |
| False positives | 0 | 0 |

[results/after-silence-fixed.json](results/after-silence-fixed.json) has this run. It is not a new out-of-sample result. Nothing else was tuned: the causes above are filed, not fixed, so that a fresh corpus can measure the fixes.

## A second corpus, after the Entry fixes (LP-aax)

The Entry phase ([implementation_plan_next_phase.md](../../docs/implementation_plan_next_phase.md)) fixed the three largest causes above: environment variables with no default (LP-0o1), helpers imported from other files (LP-z2x) and container paths (LP-c05). A fresh corpus, in [fresh/](fresh/), was labelled blind while they were built, to measure the scanner again.

**On 35 links in 12 unseen repositories, the frozen scanner got 15 right: a miss rate of 57.1%, with no false positives. The 0.2.0 scanner, from before the fixes, gets the same 15.**

| Scanner, on the second corpus | Correct | Miss rate | Said nothing | Wrong | False positives |
|---|---|---|---|---|---|
| 0.2.0, before the Entry fixes ([baseline-0.2.0.json](fresh/results/baseline-0.2.0.json)) | 15 of 35 | 57.1% | 4 | 1 | 0 |
| **Entry, frozen** ([first.json](fresh/results/first.json)) | **15 of 35** | **57.1%** | **4** | **1** | **0** |
| Entry, after the silence fixes ([after-silence-fixed.json](fresh/results/after-silence-fixed.json)) | 15 of 35 | 57.1% | 0 | 1 | 0 |
| Entry, frozen, default DAG folder (`**/dags`) | 8 of 35 | 77.1% | | | |
| Entry, frozen, without the 3 labels marked `UNSURE:` | 15 of 32 | 53.1% | | | |

All 15 correct links are `heuristic`.

### How to read it

- **This sample does not measure the Entry fixes.** One of its 35 links passes through one of them: `cd $AIRFLOW_HOME/restaurant_analytis && dbt run`, now matched by the path after the variable. 0.2.0 linked it too, through its only-project fallback. No link here needs a container mount, the only-project fallback for a container path, or an imported helper. What the fixes do is shown by their fixtures and, in-sample, by the first corpus: 17 to 55 correct of 106, with no false positives ([results/after-entry-fixes.json](results/after-entry-fixes.json)). That second figure was made after reading the corpus the fixes were aimed at, so it is not a held-out claim.
- **The fall from 84.0% to 57.1% is the sample, not the scanner.** The same 0.2.0 scanner scores both. In this sample 11 of 35 links run dbt in a container, against 50 of 106 in the first, and 6 are Cosmos, against 36: the Cosmos searches ran dry, and the first corpus's largest cause was one Cosmos repository.
- **It is small, and two repositories weigh heavily.** 35 links against the first corpus's 106. `harrydevforlife/building-lakehouse` has 11, 10 of them generated from `manifest.json`; `hainguyenle89/airflow-dags` has 6, all correct. Without the first, the scanner gets 14 of 24.
- **Read together, the two corpora say the scanner misses about half to four-fifths of links on repositories it has not seen, says so at the line nearly every time, and has not yet linked a task that does not run dbt.**

### Why it misses

Every miss, with its cause, is in [fresh/results/adjudication.json](fresh/results/adjudication.json), read after the first run without changing a label.

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 10 | One `BashOperator` per model, made in a loop over the nodes of a `manifest.json` read at parse time. The reason names `HOME` in the same command, not the loop | Unknown | LP-244 (fixed: the loop is read) |
| 3 | A DockerOperator whose image's entrypoint is dbt, given only `run --target dev` (2, as a string) or a list (1) | **Nothing** (2); unknown (1) | Silence fixed; LP-245 (fixed) |
| 2 | A repo-local operator subclass, `DbtDockerOperator` | Unknown | LP-2cd (fixed: its constructor is followed) |
| 2 | The task is under `if os.getenv("DBT_ENABLED", "false").lower() == "true":`. The default decided the test, and the branch was skipped. Both labels `UNSURE:` | **Nothing** | Silence fixed; LP-246 (fixed: the branch is read) |
| 1 | `cmds=["bash", "-cx"]`, not recognised as a shell | Unknown | LP-x29 (fixed) |
| 1 | The pod's command is in its `pod_template_file`, outside the DAG files | Unknown | None: out of reach |
| 1 | `dbt test` where the only tests are YAML under `test-paths`, which the stand-in manifest does not read. Label `UNSURE:` | Wrong model set | LP-248 (fixed: [the properties files in every resource path](#properties-files-in-every-resource-path-lp-248)) |

### How it was done

As for the first corpus, with these differences:

1. **Labelled blind** by an agent told to read only the first corpus's labels, its selection record and the scorer, never the scanner, the spike, the design or the first corpus's results. It took the same five searches' hits in returned order, aiming at three repositories per operator family and passing over the first corpus's repositories and its exclusions. The two Cosmos searches ran dry, 60 hits giving one new repository, so the mix is 4 `BashOperator`, 3 `KubernetesPodOperator`, 4 `DockerOperator` and 1 Cosmos. It rejected none. Its stopping points are in [fresh/repos.json](fresh/repos.json).
2. **The scorer came first.** `score.py --corpus` was committed (`9033508`) before any label existed, and the labels were committed unread (`dcc30a0`) before the scanner was frozen.
3. **Frozen, then read.**

   | | |
   |---|---|
   | Commit | `fd686c8` |
   | Scanner sha256 | `22444f3d5c9bdcec106c7307c0bb7ecbcd8dc5bac9173671eb39dbda8bacf777` |
   | Run | [fresh/results/first.json](fresh/results/first.json), the first and only run on that hash |

4. **A baseline afterwards.** The 0.2.0 scanner (sha256 `9eaf8e94…`, unchanged from `v0.2.0` to `dcc30a0`) was scored on the same labels once the first run was recorded. It tunes nothing; it shows what the fixes changed here.

**After the freeze**, as with the first corpus, the 4 silent links were fixed, because the definition of done forbids silence, by changes that only add unknowns (`08c6ee6`). The same 15 links are correct. On the first corpus that commit leaves the in-sample result unchanged.

Limits: one labeller; 3 labels `UNSURE:`; every link was labelled resolvable, so this says nothing about how the scanner handles links that are rightly unknown; manifests are stand-ins, as before.

## Reproduce

The repositories are data. They are fetched at a pinned commit into `corpus/airflow/work/`, which git ignores, with hooks off and without submodules or LFS, and read only as text and syntax. Nothing from them is imported, executed or installed, and no code from them is in this folder. The labels hold names, paths and short quotes. Review them before this repository goes public, along with LP-0tf.

```sh
export UV_PYTHON_PREFERENCE=only-managed
uv run --project packages/core python corpus/score.py fetch airflow         # the pinned commits
uv run --project packages/core python corpus/score.py hash airflow          # the reader's hash
uv run --project packages/core python corpus/score.py run airflow my-run    # writes results/my-run.json
uv run --project packages/core python corpus/score.py --corpus fresh fetch airflow        # the second corpus,
uv run --project packages/core python corpus/score.py --corpus fresh run airflow my-run   # in fresh/
uv run --project packages/core python corpus/score.py --corpus assets fetch airflow       # the assets corpus,
uv run --project packages/core python corpus/score.py --corpus assets run airflow my-run  # in assets/
```

`--work DIR` puts the repositories somewhere else. To reproduce a frozen run, check out its commit first: `5a50fc8` for the first corpus (in the private archive's history; the public history was rewritten when the source moved), `fd686c8` for the second (in the public history). The corpus was then at `corpus/`, and its commands took no tool. It needs third-party repositories, so it does not run in CI.

### The move to `corpus/airflow/`, and the merge

The scanner of 0.3.0 scores both corpora exactly as the Entry phase's runs recorded, link for link: [results/merged.json](results/merged.json) equals [results/after-entry-fixes.json](results/after-entry-fixes.json), and [fresh/results/merged.json](fresh/results/merged.json) equals [fresh/results/after-silence-fixed.json](fresh/results/after-silence-fixed.json). Those runs were made in the public repository, where the Entry phase was built, before its work was merged with Phase 7's on 18 November 2026.


Task 7.9 moved this corpus here, and the Airflow-only parts of the scorer into [tool.py](tool.py), so that one scorer serves every reader. The scanner scored the same before and after the move: [results/moved.json](results/moved.json) equals a run of the old scorer on the same clones, link for link. That is 17 correct and 87 misses, 82.1%, as after the freeze, and the reader's hash is the same, `d5786081bf4e9abbcc779e8b3d0a9831ea928346e7c11287d9b04e9dfbbabd40`. A run since task 7.9 records `reader_sha256` and `tool` where older runs have `scanner_sha256`.

### The shared evaluator (task 8.4)

Task 8.4 moved the scanner's safe evaluator to `readers/common/evaluator.py`, so that the Dagster reader reads Python the same way. The DAG scan subclasses it, and what Airflow's calls mean stays in `dag_static.py`. Both corpora score the same after the move, link for link: [results/shared-evaluator.json](results/shared-evaluator.json) equals [results/merged.json](results/merged.json), and [fresh/results/shared-evaluator.json](fresh/results/shared-evaluator.json) equals [fresh/results/merged.json](fresh/results/merged.json), apart from the commit and the reader's hash. The runs were made on the change, on top of the commit they record. The scanner's whole output was also compared, byte for byte: every repository in both corpora, in both scans, and the fixtures. None of it changed.

### The shared dbt commands (task 10.3)

Task 10.3 moved the scanner's code that turns a dbt command into a project and the nodes it runs to `readers/common/dbt_commands.py`, so that Phase 10's readers use it too (LP-85x). The scanner still turns the DAG file's values into strings. Both corpora score the same after the move, link for link: [results/shared-dbt-commands.json](results/shared-dbt-commands.json) equals [results/shared-evaluator.json](results/shared-evaluator.json), apart from the commit and the reader's hash. The second corpus scores the same too, and its links are the same: [fresh/results/shared-dbt-commands.json](fresh/results/shared-dbt-commands.json) has every row of [fresh/results/shared-evaluator.json](fresh/results/shared-evaluator.json). One count differs. In `ansamAY/end-to-end-data-engineering-dbt-snowflake-airflow`, the labelled folders now give 40 unresolved records, not 123. The code on `main` before the move gives 40 too, so a change since 20 November made that difference, not the move. The runs were made on the change, on top of the commit they record. The scanner's whole output was also compared, byte for byte, keys in order: all 60 scans of the two corpora and the fixtures. None of it changed.

### The shell parser and selector (task 10.3)

Task 10.3 taught the shared shell parser and selector what Phase 10's readers need (LP-nrk): a starting directory, the shell's reserved words, more wrappers, a template named as its tool names it, with its category from its syntax, and `group:`, `access:`, `version:` and `state:modified`. Both corpora score the same after it, link for link: [results/shell-and-selector.json](results/shell-and-selector.json) equals [results/shared-dbt-commands.json](results/shared-dbt-commands.json), and [fresh/results/shell-and-selector.json](fresh/results/shell-and-selector.json) equals [fresh/results/shared-dbt-commands.json](fresh/results/shared-dbt-commands.json), apart from the commit and the reader's hash. The runs were made on the change, on top of the commit they record. The scanner's whole output was also compared, byte for byte, with the code on `main`: all 58 scans of the two corpora, and the fixtures. One thing changed, in a fixture: the reason given for Cosmos's `state:modified+`, which now says it selects what changed.

### The bundle pieces (task 10.3)

Task 10.3's last shared pieces are for Databricks bundles and GitHub workflows (LP-96p). They add a resolver for a bundle's `${...}` references, which the shell parser names when one is left unfilled, Go's glob for a bundle's includes beside Looker's `**`, YAML 1.2 for workflows and bundles, `.databricks` as a folder scans skip, and escaped IDs for Phase 10's nodes. Both corpora score the same after it, link for link: [results/bundle-pieces.json](results/bundle-pieces.json) equals [results/shell-and-selector.json](results/shell-and-selector.json), and [fresh/results/bundle-pieces.json](fresh/results/bundle-pieces.json) equals [fresh/results/shell-and-selector.json](fresh/results/shell-and-selector.json), apart from the commit and the reader's hash. The runs were made on the change, on top of the commit they record. The scanner's whole output was also compared, byte for byte, with the code on `main`: all 58 scans of the two corpora, and the fixtures. None of it changed.

### A task's DAG from the task it is joined to (LP-4aw)

Airflow puts a task that has no DAG in the DAG of the task that `>>`, `<<`, `set_upstream`, `set_downstream` or `chain()` joins it to. The scanner gave such a task no DAG, so `Kevin-Nduati/My-Spotify-Wrapped`'s `dbt_test`, made with no `dag=` and joined by `... >> dbt_run >> dbt_test`, was found with the wrong identity. Its records are made where the task is made, before the line that joins it, so a file where a task takes a DAG this way is read again, with the task in that DAG from the start. On the first corpus that link is now correct with both settings: 56 of 106 in the labels' folders (45.3% missed) and 54 with the default folders (49.1%). Nothing else changed, link for link, and the second corpus is unchanged. [results/dag-from-a-joined-task.json](results/dag-from-a-joined-task.json) and [fresh/results/dag-from-a-joined-task.json](fresh/results/dag-from-a-joined-task.json) have the runs, on the scanner `c17396c1…cc64` at `bf4254e`.

### A dbt image's entrypoint (LP-245)

A DockerOperator's `command` is the image's CMD, which a dbt image's entrypoint, `dbt`, is given. So `command="run --target dev"` or `command=["run", "--project-dir", "/dbt"]` runs dbt, as a pod's `arguments` with no `cmds` already did. A command whose first word is a dbt sub-command that runs nodes (`run`, `build`, `test`, `seed` or `snapshot`) is now read as dbt's, `heuristic`, with a note. Any other command is as before. On the second corpus the three links this cause held are correct: 18 of 35 in the labels' folders (48.6% missed) and 11 with the default folders (68.6%). The first corpus is unchanged, link for link. These three are no longer out of sample. [results/docker-entrypoint.json](results/docker-entrypoint.json) and [fresh/results/docker-entrypoint.json](fresh/results/docker-entrypoint.json) have the runs, on the scanner `ef255214…6302` at `d362033`.

### A shell's options (LP-x29)

A shell's command string comes after its options, which may be grouped (`-cx`, `-xc`), set one by one (`-e -x -c`) or name an option of their own (`-euo pipefail -c`). Only `-c`, `-lc` and `-ec` were read, so a pod with `cmds=["/bin/bash", "-cx"]` hid its dbt command. The shared shell parser now finds the command string after any of these, in a shell command, a pod's `cmds` and a GitHub Actions step. An option it would read differently, such as `--rcfile f`, leaves the command unread, as before. The first corpus has 3 more links right, `airflow-toolkit`'s seed, run and test: 59 of 106 in the labels' folders (42.5% missed) and 57 with the default folders (46.2%). The second has 1 more, `airflow_k8_dbt_demo`'s: 19 of 35 in the labels' folders (45.7%) and 12 with the default folders (65.7%). Nothing else changed, link for link, and the GitHub Actions and Databricks corpora score exactly as before. [results/shell-options.json](results/shell-options.json) and [fresh/results/shell-options.json](fresh/results/shell-options.json) have the runs, on the scanner `186784c4…d024` at `3307387`.

LP-x29's other causes are filed apart: a variable the same script assigns (LP-vbch), `cd ${AIRFLOW_HOME}` with several projects (LP-1o11, for the owner), and a date computed at parse time (LP-ppdq).

### Slices, lengths and lists grown with `append` (LP-249)

`dataengineerankur/dms-snowpipe-dbt-airflow`'s DAGs make every dbt task with `build_dbt_task(task_id, "dbt run --select …")`. That helper runs the command in a dbt image with `dbt ` cut off: `trimmed[len("dbt ") :] if trimmed.startswith("dbt ") else trimmed`. `21voidx/F1_RealtimeReplay_Historical_Project` starts with `DBT_MOUNTS = []`, then calls `DBT_MOUNTS.append(Mount(source=…, target="/app", type="bind"))` under a test that an environment variable's default decides. The shared evaluator now works out four more things:
- a slice of a known string or list, with literal bounds or none;
- a string's index;
- `len()` of a known string, list or dict;
- `.append()` and `.extend()`, as a statement, on a list that the same scope holds.

An append inside a loop that is not unrolled, or on one side of a test that is not known, leaves the list unknown, as an assignment there does.

On the first corpus 19 more links are right: dms-snowpipe's 16, and F1's 3, whose `/app` is now its bind mount's folder. That makes 78 of 106 in the labels' folders (24.5% missed) and 76 with the default folders (28.3%). Nothing else changed, link for link: there are no false positives and no new unknowns. The second corpus, Dagster, Databricks and GitHub Actions score exactly as before. dms-snowpipe's ECS branch, under `if DBT_EXECUTION_MODE == "ecs"`, is still an unknown at each task's line (LP-246, [below](#a-branch-an-environment-variables-default-skips-lp-246)). [results/slices-and-appends.json](results/slices-and-appends.json) and [fresh/results/slices-and-appends.json](fresh/results/slices-and-appends.json) have the runs, on the scanner `ea95e6ca…0fa5`, this change on `3515edf`.

### A branch an environment variable's default skips (LP-246)

When an environment variable's default decides a test, as in `if os.getenv("DBT_ENABLED", "false").lower() == "true":`, the scanner takes the branch the default chooses. The other branch was left out, and since `08c6ee6` each dbt operator in it was an unknown at its line. That branch may well run, so it is now scanned too, in a copy of the file's names: what it binds does not change the rest of the file. Each link it makes is `heuristic`, with a note: "created only if the test at line N goes the other way: an environment variable's default decided it". So is each unknown it reports.

A skipped branch can build the same task another way, as in `if MODE == "docker": return DockerOperator(...)` followed by `return BashOperator(...)`. When its link runs the same command, over the same project and nodes, in the same DAG and task, as one that the chosen code makes, it is dropped as a repeat. One that runs something else is kept.

On the second corpus, `Victor-Kipruto-Rop/cloud-etl-pipeline`'s `dbt_run_and_test` (two links, both labels `UNSURE:`) is now read as two links. They are still unknowns, because the command's `--project-dir "$DBT_PROJECT_DIR"` comes from `env=` with the default `.`, and `.` is a BashOperator's temporary working directory. The figures are unchanged: 19 of 35 in the labels' folders. dms-snowpipe's ECS branch is read too, as an `EcsRunTaskOperator` whose command cannot be read, with the note. The first corpus, Dagster, Databricks and GitHub Actions score exactly as before, link for link, with no false positives. [results/skipped-branches.json](results/skipped-branches.json) and [fresh/results/skipped-branches.json](fresh/results/skipped-branches.json) have the runs, on the scanner `cdb3daf6…4104`, this change on `3be02f1`.

### A variable the script sets (LP-vbch)

F1's `openf1_dbt_snowflake` runs a script in its container that keeps its flags in variables. `FULL_REFRESH_FLAG=""` is set to `--full-refresh` under an `if`, and `DBT_COMMON_FLAGS="--profiles-dir ${DBT_PROFILES_DIR} --project-dir ${DBT_PROJECT_DIR} --target ${DBT_TARGET}"`. The script then runs `dbt build --select path:models/staging ${DBT_COMMON_FLAGS} ${FULL_REFRESH_FLAG}`. `--select` took `${DBT_COMMON_FLAGS}` as one of its values, so the selection was unknown, and so was the project.

The shell parser now reads a variable that the same script sets with a plain `NAME=value`. It also reads one that the task's `env=` or `environment=` gives a literal value, unless the script sets it. A variable may hold more than one value, as `FULL_REFRESH_FLAG` does. Each way of filling the command's variables in is parsed, up to 16. When every way selects the same nodes in the same place, that is what the command does. When they do not, the command is read as before. A value is read as the shell expands it where it is set, so `${DBT_PROJECT_DIR}` in `DBT_COMMON_FLAGS` is `/app`, from the container's `environment=`.

Some variables are not read, because they may be unset, or hold something else, where the command runs:

- one set only under a test, after `&&` or `||`, in a subshell, or after the command;
- one set some other way: `$(...)`, `read`, `for`, `+=`, `unset` and the like.

A script is read as before when it sources a file, runs `eval`, or has a here-document. The command's text stays as it is written, and its notes name the variables read. A value from `environment=` is as sure as the DAG file makes it, with its notes.

On the first corpus F1's 3 links are now right: 81 of 106 in the labels' folders (21.7% missed) and 79 with the default folders (25.5%). On the second corpus, `cloud-etl-pipeline`'s two links are still unknowns, for the reason itself now: the project path `.` that `env=` gives matches no project. The figures are unchanged, 19 of 35. Nothing else changed, link for link: there are no false positives and no new unknowns. Databricks and GitHub Actions, which use the same parser, score exactly as before. [results/script-variables.json](results/script-variables.json) and [fresh/results/script-variables.json](fresh/results/script-variables.json) have the runs, on the scanner `6f0bf0d7…fa9e`, this change on `798f3ba`.

### A date worked out when the DAG file is parsed (LP-ppdq)

My-Spotify-Wrapped's `dbt_run` puts `date.today().strftime("%Y-%m-%d")`, and the date a week before, in its command's `--vars`. That is the date the DAG file is parsed on, which cannot be read statically, so the whole command was unknown.

Such a date is now written out as the placeholder `${LP_PARSE_TIME}`, as an environment variable with no default is written as `${NAME}`. It comes from `date.today()`, `datetime.now()`, `utcnow()` or `today()`, or pendulum's `now()` or `today()`. It may be a `timedelta` away, or taken through `.date()` or `.replace()`. It is written out by `.strftime()` with a literal format, `.isoformat()`, `str()` of a date, an f-string, or `time.strftime()`.

In `--vars` the date decides nothing about the nodes, so the command is read, and the link's note says it is built on the date the DAG file is parsed. In a selector it is unknown, with that reason. A format that may write a blank, such as `%Y-%m-%d %H:%M` or `%c`, stays unknown as before, as does `str()` of a date and time, because the shell would split the command at the blank.

On the first corpus My-Spotify-Wrapped's `dbt_run` is now right: 82 of 106 in the labels' folders (20.8% missed) and 80 with the default folders (24.5%). Nothing else changed, link for link. The second corpus, Dagster and Databricks score exactly as before. [results/parse-time-dates.json](results/parse-time-dates.json) and [fresh/results/parse-time-dates.json](fresh/results/parse-time-dates.json) have the runs, on the scanner `7287cc57…274a`, this change on `d5c87b9`.

### A comment or a here-document in a command (LP-eh19)

Only the GitHub Actions reader passed a script through `executed()`, which drops the comments and the text of a here-document that writes a file. In the others, `# don't run in dev` before `dbt run --select a` opened a quote at the apostrophe, so the task gave neither a link nor an unknown. `cat <<EOF > notes.txt` with `dbt test` inside gave a `dbt test` that never runs. The shell parser now reads what the shell runs, for every reader and for a script that `bash -c` runs, and the Airflow reader looks for a script it runs, such as `run.sh`, in that text only. No DAG in either corpus has such a comment or here-document: the first corpus, the second, Databricks and GitHub Actions score exactly as before, link for link.

### Other names for dbt (LP-s0tz)

The shell parser knew `dbt`, `dbt.exe`, `dbt-ol` and `python -m dbt`, the last only after the bare words `python` or `python3`. It now reads dbt Fusion's `dbtf`, `python -m dbt.cli.main`, and either module after an interpreter's path, such as `/opt/venv/bin/python3.12`. In Python code, a string that is one of these executables, or a path to one, is dbt run from Python, as `"dbt"` already was. No DAG in either corpus runs dbt by these names: the first corpus, the second, Dagster, Databricks and GitHub Actions score exactly as before, link for link.

### The resource types a command runs (LP-tsrw)

The shell parser skipped `--resource-type` and `--exclude-resource-type`, so `dbt build --resource-type test -s a` linked to `a` whether or not one of its tests ran. They are now read for dbt build and dbt test, with several values, repeated, or from `DBT_RESOURCE_TYPES` and `DBT_EXCLUDE_RESOURCE_TYPES`. They cut what the command runs as dbt 1.11 does: a node of a type it does not run is linked only when one of its tests runs. In the corpora, only a `dbt ls` in a GitHub Actions step's Python uses them, and `dbt ls` runs no node: the first corpus, the second, Dagster, Databricks and GitHub Actions score exactly as before, link for link.

### Tasks made from a manifest.json the DAG file reads (LP-244)

`harrydevforlife/building-lakehouse`'s two DAG files open `restaurant_analytis/target/manifest.json` when they are parsed, by a path built on `HOME`. A loop over its nodes makes one `BashOperator` per model, running `cd {dbt_path} && dbt run --models {name}`, and a second loop joins them by each model's `depends_on`. Each loop was one unknown, and its reason named `HOME`, not the loop: an unknown joined to an unknown kept the left one's reason.

When a dbt project of the workspace has the manifest the path names, the scanner now reads it as Python does. The project is found as a task's project is: as written, after an environment variable, or by its last path components. A loop over what the manifest holds is run pass by pass, as the Databricks reader runs a loop over a literal list. Any other loop in a DAG file is read as one, as before. A test of a node's `resource_type` is decided by the manifest, and is not a guess. Each task made is `heuristic`, with a note that names the loop and the manifest, because the manifest where the DAG runs may differ. Its dependencies are `heuristic` too. Two things that loops of this kind use are now read, in every reader: whether a dict a loop fills has a key, as in `if upstream in dbt_tasks:`, and `list(d.values())`. A manifest over 32 MB, or with more than 200,000 values, is not read, and reading one costs the file one step for every 8 values. When it cannot be read, the unknown says why, and the loop's unknown names the loop.

On the second corpus the 10 links are now right: 29 of 35 in the labels' folders (17.1% missed) and 22 with the default folders (37.1%), with no false positives. Nothing else changed, link for link. The first corpus, Dagster, Databricks and GitHub Actions score exactly as before. [results/manifest-loops.json](results/manifest-loops.json) and [fresh/results/manifest-loops.json](fresh/results/manifest-loops.json) have the runs, on the scanner `25514b0f…c7bd`, this change on `50f98af`.

### `render_config=` on a Cosmos operator (LP-247)

`astronomer/cosmos-ebook-companion`'s `bulk_dbt_project` is a `DbtBuildLocalOperator` given `render_config=RenderConfig(select=["resource_type:seed", "path:models/staging"])`. `render_config=` is an argument of `DbtDag` and `DbtTaskGroup`; an operator takes `select=` itself. Cosmos's local operators keep only the arguments they name, so the selection is dropped and the whole project is built. Older versions pass it on to Airflow, which refuses an argument an operator does not take, so the DAG does not load. The scanner linked the whole project, which the label, marked `UNSURE:`, does not expect. A Cosmos operator given `render_config=` is now an unknown, `unsupported_selector`, that says so.

On the first corpus that link is now an unknown, not a wrong model set: still 82 of 106 in the labels' folders, and 80 with the default folders. The second corpus scores exactly as before, link for link, and the Dagster, Databricks and GitHub Actions readers do not read Cosmos operators. [results/render-config.json](results/render-config.json) has the run, on the scanner `b9da60b2…bdb9`, this change on `d0410cb`.

### Operator classes of the workspace (LP-2cd)

`seon99il/airflow-template` imports `DbtDockerOperator` from `dags/dataplatform/operators/dbt.py`. It is a subclass of `DockerOperator` whose constructor builds `command=["dbt-ol", "build", "--project-dir", project, "--select", select]` and hands it to `super().__init__()`. The scanner knew `DockerOperator`, not the subclass, so each task was an unknown that said only that it mentions dbt.

A call to an operator class that the DAG file defines, or imports from another module of the workspace, is now followed through its constructor. Its `__init__` runs as Python runs it, with the call's arguments and its own module's names. The task is the one its base makes from what it hands `super().__init__()` or `Base.__init__(self, ...)`. A class with no `__init__` of its own hands its base the call's arguments. A class made from another class of the workspace is followed to it, through at most 4 classes. The link has a note that names the class and its file. In every reader, `kwargs.setdefault()`, `kwargs.update()` and `kwargs.pop()` are now read on a dict whose keys are all known, and a keyword-only parameter is no longer counted in `**kwargs`.

Two kinds stay out of reach, and are unknowns that now say why. `KonohaDataPlatform`'s `DbtSparkRunOperator` and its siblings are made from `BaseOperator`: the dbt command is built in `execute()`, when the task runs, and run in a pod it starts then. `teamdatatonic/dop` builds its tasks in a loop, through a factory of its own, from a YAML file it reads when it is parsed. A constructor that hands its base nothing, or more than one call, is an unknown too.

On the second corpus the two `DbtDockerOperator` links are now right: 31 of 35 in the labels' folders (11.4% missed) and 24 with the default folders (31.4%), with no false positives. The repository's `PythonDockerOperator`, followed the same way, is a `DockerOperator` whose command cannot be read: an unknown that does not mention dbt, as one written in the DAG file is. On the first corpus only the reasons of KonohaDataPlatform's four unknowns changed: 82 of 106, as before. Dagster, Databricks and GitHub Actions score exactly as before. [results/operator-classes.json](results/operator-classes.json) and [fresh/results/operator-classes.json](fresh/results/operator-classes.json) have the runs, on the scanner `b1980087…f35c`, this change on `79729fa`.

### A for-loop or a comprehension over a literal list (LP-nle4)

The scanner ran a loop pass by pass only when the loop went over what a manifest of the workspace holds (LP-244). It now does the same for a `for` over a literal list, tuple, set or dict, or a dict's `items()`, `keys()` or `values()`, of up to 100 items, as Python runs it when it parses the file. It also runs a list, set or generator comprehension over one that makes tasks, such as `[BashOperator(task_id=m, …) for m in MODELS]` or `[make(m) for m in MODELS]` with a helper that makes one and returns nothing, pass by pass. Each pass's task is its own, and as sure as the same task written out, not `heuristic` as a pass over a manifest is. A value a loop leaves, such as a list of commands it appends to, is known after it.

Neither corpus scores differently, link for link: 106 rows and 35 rows, 0 changed.

### DAG files outside a folder called dags (LP-nqk)

The default `**/dags` found no DAG file in `hainguyenle89/airflow-dags`, whose DAG files are at its root, as git-sync puts a repository in Airflow's DAG folder, nor in `ansamAY/end-to-end-data-engineering-dbt-snowflake-airflow`, whose one DAG file is at its root. With the default, a workspace where no folder called `dags` holds a DAG file is now read as the DAG folder. Airflow's safe-mode check and `.airflowignore` apply, and dbt projects are left out, as in any DAG folder. A file is taken for a DAG file only if it makes a DAG when it is loaded: read with the rest of the workspace, a library's modules and its tests mention DAGs and Airflow too. A DAG made only in a function that nothing at module level calls, such as a SubDAG's factory, does not count. The scan's problems say the whole workspace was read, and the editor watches every Python file in it. Folders that are set are read as before, and a file in them is read whether it makes a DAG or not.

A folder with `pyvenv.cfg`, or one called `site-packages`, is now left out of every DAG folder too: ansamAY's labelled scan read the 374 files of the virtual environment `dbt-env/`, and its 40 unknowns, beside its one DAG file.

On the second corpus the default folders now get the labels' folders' 31 of 35 (11.4% missed), up from 24, with no false positives. With the labels' folders it scores as before, link for link, and ansamAY reads 1 file, not 375. On the first corpus nothing scores differently: 82 of 106 in the labels' folders, and 80 with the default folders. Konoha's and feast-workshop's DAG files are now read with the default folders, but their links were misses there already. `halltape/HalltapeETL` has a `dags` folder, so its two DAG files under `scripts/legacy`, which its compose file mounts outside the DAG folder, are still not read by default. `Toloka/dbt-af` is a library whose `examples/dags` is itself a dbt project: its own 21 modules mention DAGs and Airflow, none makes one when it is loaded, and none is read. The Dagster, Databricks and GitHub Actions readers score exactly as before. [results/whole-workspace.json](results/whole-workspace.json) and [fresh/results/whole-workspace.json](fresh/results/whole-workspace.json) have the runs, on the scanner `4b8a5c92…916c`, this change on `f5ab9f1`.

### A test that is turned off (LP-ykj)

The stand-in manifest, built when a project has no `manifest.json`, counted every test in a properties file. dbt makes none of one whose `config:` sets `enabled: false`, whose `enabled` is written beside its arguments, or, when it says nothing, whose folder's `data_tests:` in `dbt_project.yml` turns it off. The stand-in now leaves those out too. Only a literal `false` counts: Jinja is not read.

In `Som-Energia/somenergia-jardiner`, `dbt_test_dset_quality_v2` ran a dbt test whose selection reached `raw_plantmonitor_plants` only through a relationships test turned off. Its row is now correct. So 83 of 106 are correct in the labels' folders, and 81 with the default folders, one more each. The second corpus, Dagster, Databricks and GitHub Actions score exactly as before.

[results/after-disabled-tests.json](results/after-disabled-tests.json) has the run, on the reader `82ec665c…e232` at `58de017`. It is not out of sample.

### Properties files in every resource path (LP-248)

dbt reads a properties file from any of a project's resource paths, not only its `model-paths`. The stand-in manifest, which the scanner builds when a project has no `target/manifest.json`, read only those under `model-paths`. It now reads those under `seed-paths`, `snapshot-paths`, `test-paths`, `analysis-paths` and `macro-paths` too, each file once. A test there is a test node, as it is in dbt.

`ansamAY/end-to-end-data-engineering-dbt-snowflake-airflow` keeps its only tests in `tests/snowflake_test.yml`, under its `test-paths`. Its `dbt test` task tested nothing in the stand-in, so the model it tests, `stg_orders`, was missing. It is now right. On the second corpus the labels' folders now get 32 of 35 (8.6% missed), up from 31, with no false positives. Its label is marked `UNSURE:`, so without those labels the count is unchanged, 31 of 32. Every other link is as before, and the first corpus and the Dagster, Databricks and GitHub Actions readers score exactly as before. [fresh/results/after-test-paths.json](fresh/results/after-test-paths.json) has the run, on the scanner `6b1f94ea…eb8a` at `e7f918a`. It is not out of sample.

### YAML selectors in a stand-in manifest (LP-t2zz)

A project with no `target/manifest.json` gets a stand-in, built from its files, and that had no YAML selectors. The stand-in now reads `selectors.yml` as a manifest has it. A selector whose definition has Jinja, which dbt renders and the stand-in does not, is there without its definition, so what runs by it is still an unknown, and says why. Against dbt's own answers on the test project, the stand-in now selects as dbt does for every case by a YAML selector, those that name other selectors included, except those by group or access, which a stand-in does not have.

`astronomer/cosmos-ebook-companion`'s `yaml_selectors` DAG renders a `DbtDag` with `RenderConfig(selector="staging_only")`, defined in its project's `selectors.yml` as `path: models/staging`. The project has no manifest, so the link was an unknown, and is now right. On the first corpus the labels' folders get 84 of 106 (18.9% missed), up from 83, and the default folders 82, with no false positives. Every other link is as before, and the second corpus and the Dagster, Databricks and GitHub Actions readers score exactly as before. [results/after-standin-selectors.json](results/after-standin-selectors.json) has the run, on the scanner `61b0fec4…fd87` at `1470bd5`. It is not out of sample.

### Assets, and a third corpus (LP-256.3)

Task 11.3 reads Airflow's assets and datasets: outlets, inlets, `@asset` and DAGs scheduled on assets. Both corpora score exactly as before, link for link and repository by repository: [results/assets-in-the-scanner.json](results/assets-in-the-scanner.json) has the 84 of 106 of the run before it, and [fresh/results/assets-in-the-scanner.json](fresh/results/assets-in-the-scanner.json) the 32 of 35, compared with runs of the code before the task on the same clones. The assets are scored on a corpus of their own, labelled blind before the reader was written, in [assets/](assets/README.md): 42 of 64 units right, with no false link.
