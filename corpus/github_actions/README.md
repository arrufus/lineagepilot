# GitHub Actions held-out corpus

Ten public repositories whose GitHub Actions workflows run dbt, labelled by hand with the links a careful person expects. The labels were made blind, before any reader for GitHub Actions workflows was written, so that the reader could be measured on them once, after it was frozen. That was done on 16 December 2026.

| | |
|---|---|
| Repositories | 10, from five searches (3, 3, 2, 0 and 2) |
| Links | 85: 38 `resolved`, 40 `none`, 7 `unknown` |
| Marked `UNSURE:` | 15 |
| Candidates turned down | 12 |

The selection record is [repos.json](repos.json): the plan, written before any search, then what each search returned, where it stopped, the repositories taken, the candidates turned down with reasons, and the labelling conventions. The labels are in [labels/](labels/), one file per repository. The raw search hits are in [searches/](searches/).

## The result

Scored once, on 16 December 2026, after the reader was frozen (task 10.9).

**On 85 links in 10 unseen repositories, the frozen reader got 47 right: a miss rate of 37.6%. It made no false positives, and gave 6 of the 7 links that expect `unknown` an unknown. Of the 38 links that expect a link to dbt, it found 14.**

| What the reader did | Links | |
|---|---|---|
| Correct: exactly the labelled dbt nodes, or nothing where nothing is right | 47 | 55.3% |
| Said "unknown" where only unknown is right | 6 | 7.1% |
| Said "unknown" where a careful person can tell | 30 | 35.3% |
| Said nothing | 2 | 2.4% |
| False positives: a link where there was none | 0 | |
| Unknowns no label expects | 7 | |

33 of the 47 right answers are steps that build nothing, such as `dbt deps`, so read the links on their own too:

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **All 10 repositories** | **47 of 85** | **37.6%** | **14 of 38** |
| Without `bqbooster/dbt-bigquery-monitoring`, the largest | 31 of 57 | 35.1% | 10 of 22 |
| Without the 15 labels marked `UNSURE:` | 45 of 70 | 27.1% | 12 of 24 |

| Repository | Links | Correct | Misses | Links found |
|---|---|---|---|---|
| bqbooster/dbt-bigquery-monitoring | 28 | 16 | 12 | 4 of 16 |
| C00ldudeNoonan/simple-dbt-runner | 12 | 9 | 0, and 3 rightly unknown | 2 of 2 |
| everpeace/dbt-models-metadata | 11 | 0 | 11 | 0 of 5 |
| bruno-szdl/dbt-ci-cd | 8 | 6 | 0, and 2 rightly unknown | none to find |
| jzavala-gonzalez/calcula-apagones | 8 | 8 | 0 | 4 of 4 |
| tuva-health/tuva-core | 8 | 3 | 5 | 0 of 5 |
| mlegall-ippon/deploy-dbt-github-actions | 6 | 5 | 0, and 1 rightly unknown | 4 of 4 |
| dataforgoodfr/quotaclimat | 2 | 0 | 2 | 0 of 1 |
| 1ambda/lakehouse | 1 | 0 | 1 | none to find |
| microsoft/dbt-fabricspark | 1 | 0 | 1 | 0 of 1 |

In four repositories nothing is missed: their steps run `dbt` directly. All 14 links it found are `inferred`.

## Why it misses

Every link's outcome is in [results/rescored.json](results/rescored.json). The 32 misses have these causes:

| Links | Cause | Reported as | Follow-up |
|---|---|---|---|
| 12 | The command uses `test_type:unit`, a selector method the static selector does not have: 10 times to leave unit tests out, and twice to run them (bqbooster/dbt-bigquery-monitoring) | Unknown | LP-9329 |
| 12 | The step runs dbt through a third-party action, `mwhitaker/dbt-action`, whose inputs are not read (2 repositories, both found by the search for that action). 7 of the 12 only run `dbt deps`, which builds nothing | Unknown | LP-deda |
| 5 | `--select "${ci_selectors[@]}"`, a bash array filled from a value another job's script computes (tuva-health/tuva-core) | Unknown | None: rightly unknown (LP-xc0w) |
| 1 | pytest runs dbt (dataforgoodfr/quotaclimat) | Unknown | None: rightly unknown (LP-xc0w) |
| 1 | An Nx target runs dbt (microsoft/dbt-fabricspark). Nothing in the workflow says dbt, so the workflow is left out | **Nothing** | None: out of reach (LP-xc0w) |
| 1 | `docker compose up` starts services that run dbt (dataforgoodfr/quotaclimat), which the label expects to be unknown | **Nothing** | LP-xc0w (fixed: [what only names dbt](#what-only-names-dbt-lp-xc0w)) |

The two silent links were fixed after this score, before the release: see [After the freeze](#after-the-freeze).

The 7 unknowns that no label expects are on steps that name dbt and do not run it: a script, an Nx project or a secret with dbt in its name, and two `actions/github-script` steps with the word in their code. They are part of LP-xc0w, [fixed since](#what-only-names-dbt-lp-xc0w).

## After the freeze

The plan's definition of done forbids silence, so the two silent links were fixed before 0.6.0 (LP-4dz6). Nothing else in the reader was changed.

The reader counted a job whose script it does not read only in a workflow that runs dbt elsewhere. Now it counts one in any workflow, and a job that starts a container counts too (`docker run`, `docker compose up`). Both links are now counted. Every other link's outcome and reason, the 7 unknowns that no label expects, and the 37.6% missed are as before, with no false positive.

A job that only starts a task runner (`make`, `npm run`, Nx) and names neither dbt nor a script is still not counted: most repositories have such jobs, and few run dbt.

[results/after-silent-fixes.json](results/after-silent-fixes.json) has this run, on the reader `18212b5f…4047` at `73aff6e`. **It is not a new out-of-sample result:** the fix was made after reading this corpus. The result to quote is the frozen one.

### `test_type:` (LP-9329, LP-2stu)

After 0.6.0 the selector learnt `test_type:`, the cause of 12 of the 32 misses.

| | Frozen | After |
|---|---|---|
| Correct | 47 | 53 |
| Misses | 32 (37.6%) | 26 (30.6%) |
| Links to dbt found, of 38 | 14 | 20 |
| False positives | 0 | 0 |

Six of the 12 are right now. The other six stay unknown, for another reason: `dbt run -s jobs_from_audit_logs+` selects a model that is disabled unless the step sets `DBT_BQ_MONITORING_GCP_BIGQUERY_AUDIT_LOGS`, so a manifest made without it has no such model. With `test_type:` alone these six would have become silent, as a command that selects nothing was not reported. It is now, as "selects nothing".

Every other link's outcome and reason is as before, and so is every link of the Databricks, Dagster and both Airflow corpora, whose readers share the selector. [results/after-test-type.json](results/after-test-type.json) has this run, on the reader `5c79f5b4…43af` at `fa760d0`. Like the run above, **it is not a new out-of-sample result.**

### `mwhitaker/dbt-action` (LP-deda)

Then the reader learnt to read the inputs of `mwhitaker/dbt-action`, the cause of 12 of the 32 misses. It runs `dbt_command` in `dbt_project_folder`, as the action's entrypoint shows, and `/github/workspace` is the repository's root in its container.

| | Frozen | After `test_type:` | After |
|---|---|---|---|
| Correct | 47 | 53 | 65 |
| Misses | 32 (37.6%) | 26 (30.6%) | 14 (16.5%) |
| Without the labels marked `UNSURE:` | 19 (27.1%) | 15 (21.4%) | 3 (4.3%) |
| Links to dbt found, of 38 | 14 | 20 | 25 |
| False positives | 0 | 0 | 0 |

All 12 are right now: the step in `1ambda/lakehouse` and the 11 in `everpeace/dbt-models-metadata`. The 7 that only run `dbt deps` build nothing, and the 5 that run `dbt build` run their project's nodes. Both repositories were found by the search for this action, so it counts for more here than it would in the wild.

Every other link's outcome and reason is as before, and so are the 7 unknowns that no label expects. [results/after-known-actions.json](results/after-known-actions.json) has this run, on the reader `2cc7a1f5…d089` at `ae651ee`. Like the runs above, **it is not a new out-of-sample result.**

### What only names dbt (LP-xc0w)

The 7 unknowns that no label expects were on steps that name dbt and do not run it. A step now may run dbt only by what it runs, not by a name in it:

- **A secret's name**, `${{ secrets.DBT_ENV_SECRET_PROJECT }}`, says nothing of what runs (bqbooster/dbt-bigquery-monitoring, 2).
- **Of Nx's `project:target`**, the target says what runs, not the project: `npx nx run dbt-fabricspark:build` builds the adapter's package (microsoft/dbt-fabricspark, 2).
- **Python that runs a file of the workspace** may run dbt only if the file's code names dbt as a word of its own, or the command gives it dbt. `tests/unit/test_dbt_var_inventory.py` reads `dbt_project.yml` and runs nothing (tuva-health/tuva-core, 1). The file is then watched, as the workflows are. A file that is not in the workspace may still run dbt, as before.
- **`actions/github-script`** runs JavaScript, which runs dbt only by calling a program, such as `exec.exec('dbt', …)`. Its script is no longer read as shell, which it cannot be (tuva-health/tuva-core, 2: a status message with dbt in it).

A step that names no dbt and runs `docker compose up`, `run` or `start` now reads its compose file: the file given with `-f`, or else the first of `compose.yaml`, `compose.yml`, `docker-compose.yaml` and `docker-compose.yml`. The services it starts, or all of them, whose `command` or `entrypoint` names dbt, or whose `environment` sets a `DBT_` variable, are an unknown at the step. quotaclimat's `docker compose up -d` starts services that set `DBT_PROFILES_DIR` and `DBT_PROJECT_DIR`, and is now rightly unknown, as its label expects.

| | After LP-deda | After |
|---|---|---|
| Correct | 65 | 65 |
| Misses | 14 (16.5%) | 13 (15.3%) |
| Rightly unknown | 6 | 7 |
| Unknowns no label expects | 7 | 0 |
| False positives | 0 | 0 |

Of the other three causes the issue lists, two need no change: tuva-core's array is filled from what another job's script computes, so its unknown is right, and pytest on a folder whose tests run dbt is rightly unknown. The third, Nx's `affected`, names nothing the reader could follow. Every other link's outcome and reason is as before. [results/after-named-only.json](results/after-named-only.json) has this run, on the reader `feeda094…588e` at `d26ba73`. **It is not a new out-of-sample result.**

### dbt-coves (LP-9mhm)

A step that runs `dbt-coves dbt` or `dbt-coves blue-green` is now read as the dbt command each runs, from dbt-coves 1.12.5's source, and any other program whose name starts `dbt-` is an unknown that names it ([fresh/README.md](fresh/README.md#dbt-coves-lp-9mhm-22-december-2026)). No repository of this corpus runs one, and no link changed: [results/after-dbt-coves.json](results/after-dbt-coves.json), on the reader `1c9d6218…8a1b` at `e40df74`. **It is not a new out-of-sample result.**

### The container's checkout (LP-3ohh)

`${{ github.workspace }}`, a script's `$GITHUB_WORKSPACE`, and in a container job `/__w/<name>/<name>`, are now where the repository is checked out ([fresh/README.md](fresh/README.md#the-containers-checkout-lp-3ohh-22-december-2026)). The repositories of this corpus use `$GITHUB_WORKSPACE` only in steps that run no dbt, and no link changed: [results/after-checkout.json](results/after-checkout.json), on the reader `1e851dd6…1ba7` at `30ae541`. **It is not a new out-of-sample result.**

### Shell scripts (LP-669c)

A shell script of the repository that a step runs is now read one level ([fresh/README.md](fresh/README.md#a-script-of-the-repository-lp-669c-22-december-2026)). On this corpus no outcome changed: 65 links right, 13 misses, 7 rightly unknown, no false positives ([results/after-scripts.json](results/after-scripts.json), on the reader `8f6bd308…43a7` at `c38c939`). In `mlegall-ippon/deploy-dbt-github-actions`, the step that runs `./cicd/publish_docs.sh` is now read: the script runs `dbt deps` and `dbt docs generate`, which build nothing, so its job is read rather than only counted. In `microsoft/dbt-fabricspark`, `tools/scripts/run.sh` names dbt only in comments and messages, and runs other scripts by its argument, so its job is still only counted. That repository's one miss is as it was. **It is not a new out-of-sample result.**

### A script after a `cd` (LP-8jmx)

A script that a step runs after a `cd`, `pushd` or `popd` to a path it writes out is now read from there ([fresh/README.md](fresh/README.md#a-script-after-a-cd-lp-8jmx-22-december-2026)). In this corpus, 45 steps (counted with the fresh corpus's) move, and none runs a shell script after it. No outcome changed: 65 links right, 13 misses, 7 rightly unknown, and no false positives ([results/after-cd.json](results/after-cd.json), on the reader `7976a8c6…86ca` at `612f207`). **It is not a new out-of-sample result.**

## The fresh corpus: search 4 as it was meant (LP-6vp4)

`gh search code` puts quotes around a query argument that holds a space, so search 4, `"state:modified" pull_request path:.github/workflows`, looked for the whole string as one phrase and found nothing. It was run again on 21 December 2026, once, through the endpoint gh calls (`gh api -X GET search/code -f q=...`), and returned 207 hits, of which the plan reads the first 100: [searches/q4_planned.json](searches/q4_planned.json). Its first two hits both qualified, which is its quota, so the plan takes 2 more repositories. They were labelled blind into [fresh/](fresh/README.md); this corpus is kept as it was.

On them the reader, unchanged since `591071d`, got 29 of 35 links right, gave 2 of the 3 links that expect `unknown` an unknown, and found 10 of the 11 links to dbt: a miss rate of 11.4%, with no false positives ([fresh/results/first.json](fresh/results/first.json)). Its 4 misses are a container job's working directory (LP-3ohh) and `dbt-coves`, which it drops without a word (LP-9mhm). `dbt-coves` is read since: 30 of 35 are right ([fresh/README.md](fresh/README.md#after-the-first-run)). The 2 misses left ran a script that the reader did not read. Placing the container's checkout (LP-3ohh) did not change them. Reading the script (LP-669c) made both right: 32 of 35, with no misses.

## How it was scored

1. **Frozen before the scorer was written.** The reader's hash was recorded in [tool.py](tool.py) and committed (`f9b428b`) before any scoring rule was written or a label read: `83606721…`, over the reader and its linker, the shared reading code, the selector, the shell parser and the other parsers it reads with. Both runs below have that hash.
2. **The dbt graph.** No repository commits a manifest, so the scorer writes the one `dbt parse` would write from each project's files ([../dbt_files.py](../dbt_files.py)), with the local packages it installs. What the files cannot say is in [targets.json](targets.json) with where it was found, recorded and committed (`9501476`) before the reader was run. Each manifest is the one a user's editor has, with no variable set, also where a workflow sets one.
3. **Scored on the read,** the JSON the linker turns into the job's links, as a step is evidence there and no node of the graph. A command or an unknown is a step's when its line is in the step. The rules are in [tool.py](tool.py).
4. **One scan,** with the default setting.
5. **One fault of the scorer, corrected after reading the first run.** [results/first.json](results/first.json) is the first run: 45 correct, 34 misses (40.0%) and no false positives. In a label with several packages, `project_path` is the folder of the package a node belongs to, as the conventions in [repos.json](repos.json) say. The scorer had compared it with the project dbt runs in, and called two right answers "wrong project". [results/rescored.json](results/rescored.json) is the same reader on the same files, and is the result reported here. Those two links are all that changed. The scorer also said that the status counts the Nx step's job, which it does not, as its workflow is left out. That reason is corrected, and the link is a miss either way.

## How it was chosen

1. The plan came first. The searches, their order, their limits and quotas, the acceptance criteria, the exclusions and the stopping rule were written into repos.json before the first search, and were not changed after the hits were seen.
2. Five GitHub code searches, run on 2026-12-13 in this order, with `gh search code --limit 100`:
   1. `"dbt build" path:.github/workflows`, quota 3
   2. `"dbt run" cron path:.github/workflows`, quota 3
   3. `"mwhitaker/dbt-action" path:.github/workflows` (a third-party action that runs dbt), quota 2
   4. `"state:modified" pull_request path:.github/workflows` (slim CI), quota 2
   5. `"dbt run" extension:sh` (dbt in a shell script, which a workflow may call), quota 2
3. Hits were taken in the order returned. None was skipped for being easy or hard. A repository was judged at its first hit; later hits in it were passed over.
4. A repository was taken only if it holds a `dbt_project.yml` of its own and a workflow directly under `.github/workflows/` has a step that runs dbt, directly, through a wrapper, through a script, task runner or Python file in the repository, or through an action, on a dbt project in the same repository. Forks, unchanged copies of tutorials or templates, and repositories over 200 MB at HEAD were turned down. Hits in the `dbt-labs`, `github` and `actions` organisations were passed over, not counted as turned down.
5. Each candidate was checked with `gh api` (fork flag, size, default branch, license, template repository) and by listing its tree at the default branch's HEAD, and its workflows were read as text before it was taken or turned down.
6. Each search stopped at its quota or after hit 100. No search was topped up from another, and none was added. Search 4 returned no hits, twice, so the corpus has 10 repositories against a quota of 12; the shortfall is recorded in repos.json. It found nothing because gh sent it as one quoted phrase: see [fresh/](fresh/README.md).
7. Each repository is pinned to the HEAD commit of its default branch when it was checked.
8. The repositories were fetched as data, the way [corpus/score.py](../score.py) `fetch` does: `git init`, `remote add`, a shallow fetch of the pinned SHA and a checkout of `FETCH_HEAD`, with `-c core.hooksPath=/dev/null`, no submodules and `GIT_LFS_SKIP_SMUDGE=1`. Nothing from a repository was imported, executed, installed or built.

## How it was labelled

1. **Blind.** The labeller read only the corpus layout, the scorer, the Airflow corpus's method, the Dagster corpus's selection notes, conventions and label format, GitHub's and dbt's public documentation, and the repositories' own files. It did not read any reader, its design or its tests.
2. **The unit is a step that runs dbt.** Every such step in every workflow is a link, with the id `step:<workflow path>:<job id>:<n>`. A step of a local composite action or of a reusable workflow is labelled once, where it is written, with `called_from` naming its callers.
3. **Following what the step runs.** Scripts in the repository are followed, and so are Nx `project.json` targets, Python and pytest files that call dbt through `subprocess`, and `docker compose` services. Third-party actions are read from their documented inputs. What was followed is listed on the link.
4. **Three outcomes.** A link is `resolved` when its commands build or test nodes and all can be told from the files; `none` when its commands build and test nothing (`deps`, `debug`, `compile`, `docs generate`, `ls`, `run-operation`, `--version` and the like); `unknown` when any command's nodes depend on something outside the repository, such as a `state:` selector against a manifest from an earlier run, S3 or `gh-pages`.
5. **dbt's rules, from the project files.** Node sets were worked out with a script of the labeller's own. It reads `dbt_project.yml`, packages, SQL `config()` blocks, YAML properties, `ref()` and `source()` calls (including refs made inside the repository's macros), evaluates the Jinja of configs with vars, `--vars` and literal environment values, calls the repository's own macros where an `enabled` config uses one (re-written from the macro's text), and applies dbt's selection syntax with eager indirect test selection. Only repository nodes are listed: the project's own and those of local packages.
6. **`${{ }}` expressions.** Repository literals are resolved. `inputs`, `secrets`, `vars` and the `github` context are unknown where the nodes depend on them. A step output computed by a repository script from literals is resolved, and marked `UNSURE:`.
7. **Checked by eye.** Every link in every repository was checked against the workflow and the files it reaches, including lines and facts.
8. All conventions, including the ones for multi-project steps, matrices, `if:` conditions, working directories and run-time files, are listed in [repos.json](repos.json) under `conventions`.

## Label format

```json
{
  "repo": "owner/name",
  "url": "https://github.com/owner/name",
  "sha": "<40 hex>",
  "license": "<SPDX id, or 'none found (read as data only)'>",
  "labelled_by": "blind: read the repository's files only; no reader, no execution",
  "pins": [{"file": "...", "requirement": "<as written>", "installed_by": "..."}],
  "dbt_projects": ["<folders holding a dbt_project.yml>"],
  "workflows": [{"file": "...", "name": "...", "triggers": {"events": [], "schedule": [], "filters": {}}}],
  "out_of_scope": [{"file": "...", "what": "..."}],
  "links": [
    {
      "id": "step:<workflow path>:<job id>:<n>",
      "unit": "step",
      "file": "<workflow or action.yml path>", "line": 0,
      "name": "<step name>", "step_id": null, "uses": null, "with": null, "if": null,
      "command": "<the run: text as written>",
      "triggers": {}, "job": "<job id>", "job_if": null, "needs": null, "matrix": null, "container": null,
      "working_directory": {"step": null, "job_defaults": null, "workflow_defaults": null, "project_dir_flag": null, "DBT_PROJECT_DIR": null, "cd_in_script": null},
      "env": {"<KEY>": {"<workflow|job|step>": "<value as written>"}},
      "called_from": null,
      "scripts_followed": null,
      "dbt_commands": ["<each dbt command, with repository literals filled in>"],
      "expect": "resolved | none | unknown",
      "unknown_reason": null,
      "project_path": "<the dbt project folder>", "package": "<its name>",
      "models": ["<model names>"],
      "other_nodes": ["seed.<name>", "snapshot.<name>"],
      "projects": [{"project_path": "...", "package": "...", "models": [], "other_nodes": []}],
      "reason": "<how it was worked out; starts with UNSURE: when unsure>"
    }
  ]
}
```

`projects` appears only when a link's nodes come from more than one package (a second project, or a local package beside the project); the top-level `project_path`, `package`, `models` and `other_nodes` are then empty. A link that is not `resolved` has empty node lists, and an `unknown` link has an `unknown_reason`. Some links also carry `commands_in_scripts` (the dbt commands found in the files they follow) or `action` (for a composite action's step). Steps that run no dbt, and workflows that run none, are in `out_of_scope`.

## Limits

- **One labeller, not two.** Nobody checked the labels independently. 15 links are marked `UNSURE:`; scores should also be read without them, as the scorer does.
- **Node sets are stand-ins.** No repository commits a dbt manifest, so every set comes from the project files through the labeller's script. Macros that gate `enabled` were re-written by hand from their text. A `ref()` inside a Jinja `if` in a model, or inside a macro, is counted whatever the condition; where a label could depend on such an edge, the branches were checked by hand.
- **Many `none` links.** 40 of the 85 links expect `none`, mostly `dbt deps` and `dbt debug` steps, which a reader gets right by saying nothing. Read the `resolved` and `unknown` links on their own too.
- **Few rightly unknown links, of one kind.** 7 links expect `unknown`, 6 of them for a `state:` selector against a manifest from outside the repository, because the slim-CI search returned nothing.
- **One repository dominates.** `bqbooster/dbt-bigquery-monitoring` holds 28 of the 85 links, 13 of them in a reusable workflow that repeats most of another's steps. Read pooled results per repository too.
- **Two repositories share a template.** `jzavala-gonzalez/calcula-apagones` took its workflows from `C00ldudeNoonan/simple-dbt-runner` and changed them.
- **Long chains.** Several links are reached only through scripts, Nx targets, pytest files or `docker compose`. A reader that reads only the workflow YAML will miss them; where a careful person could stop earlier, the label is marked `UNSURE:`.
- **One engine besides dbt Core.** One reusable workflow runs dbt Fusion. Its links follow dbt Core's rules, and are marked `UNSURE:` where the nodes depend on configs that Fusion may treat differently.
- **Versions differ.** The repositories pin dbt from 1.5 to 1.12 (and one does not pin it), some only loosely. The labels use the rules of recent 1.x versions: repeated `--select` flags add up, tests are selected eagerly, and unit tests count for the model they test.
- **Facts are drafted by script.** The `env` facts keep every key a step's command uses, every `DBT_` key and every key the project reads with `env_var()`, so some keys do not bear on the nodes.
- **Files written at run time are not nodes.** Seeds that a step or a test downloads or writes before `dbt seed` are not listed; those links are marked `UNSURE:`.
