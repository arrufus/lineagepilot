# GitHub Actions fresh corpus: query 4 as the plan meant it

Two public repositories whose GitHub Actions workflows run dbt, taken by the original plan's query 4 (slim CI) once it was run as the plan meant it, and labelled by hand, blind, with the links a careful person expects.

| | |
|---|---|
| Repositories | 2, both from query 4 (hits 1 and 2) |
| Links | 35, all steps: 11 `resolved`, 21 `none`, 3 `unknown` |
| Marked `UNSURE:` | 3 |
| Candidates turned down | 0 |

The selection record is [repos.json](repos.json): the original plan, copied unchanged, then what query 4 returned, where it stopped, the repositories taken, and the labelling conventions, with the ones this corpus adds marked as added. The labels are in [labels/](labels/), one file per repository. The search's hits are in [../searches/q4_planned.json](../searches/q4_planned.json).

## The result

Scored once, on 21 December 2026, with the reader as it is on `main` at `591071d` (`d2cd4128…ba16`), unchanged after the labels were seen: [results/first.json](results/first.json). The reader was not built from these repositories, so the result is out of sample.

**On 35 links in 2 repositories, the reader got 29 right and gave 2 of the 3 links that expect `unknown` an unknown: a miss rate of 11.4%. It made no false positives. Of the 11 links that expect a link to dbt, it found 10.**

| | Correct | Miss rate | Links found |
|---|---|---|---|
| **Both repositories** | **29 of 35** | **11.4%** | **10 of 11** |
| Without the 3 labels marked `UNSURE:` | 27 of 32 | 9.4% | 8 of 8 |

| Repository | Links | Correct | Misses | Links found |
|---|---|---|---|---|
| datacoves/datacoves_training | 19 | 13 | 4, and 2 rightly unknown | 2 of 3 |
| sumanoj/hoteliq-analytics | 16 | 16 | 0 | 8 of 8 |

All 4 misses are in `datacoves/datacoves_training`'s container jobs:

- **The container's checkout** (2): a job whose `working-directory` is `/__w/${{ github.event.repository.name }}/${{ github.event.repository.name }}/transform`, the workspace inside a container, is not placed, so a step that runs `../automate/dbt/get_artifacts.sh` is an unknown where the script runs no dbt (LP-3ohh).
- **`dbt-coves`** (2): `dbt-coves blue-green`, with and without `--defer`, gives no link and no unknown, so each step is dropped without a word (LP-9mhm).

The `dbt-coves` misses were fixed after this score: see [After the first run](#after-the-first-run).

## After the first run

These runs come after the labels were seen, so **they are not new out-of-sample results.**

### dbt-coves (LP-9mhm, 22 December 2026)

dbt-coves is now read as the source of its version 1.12.5 runs dbt, the release the labels were read against. `dbt-coves blue-green` runs `dbt build --fail-fast` where the step runs. Its selection comes from `--dbt-selector`, or else from `blue_green.dbt_selector` in `.dbt_coves/config.yml`; with neither, it builds the whole project. With `--defer`, `blue_green.defer` or `MANIFEST_FOUND=true`, it adds `--defer --state logs -s state:modified+`, a state selector against a manifest from outside the repository. `dbt-coves dbt -- <command>` runs that command in its project directory. Any other program whose name starts `dbt-` is now an unknown that names it.

In `datacoves/datacoves_training`, `DATACOVES__DBT_HOME` is under the container's `/__w/${{ github.event.repository.name }}/…`, which the reader does not place (LP-3ohh). So the config is read beside the repository's only dbt project, `transform/`, and the link is `heuristic`. That config sets no selector and no `defer`, so `dbt-coves blue-green` builds the project, and `dbt-coves blue-green --defer` is rightly unknown.

| | First run | After |
|---|---|---|
| Correct | 29 of 35 | 30 of 35 |
| Misses | 4 (11.4%) | 2 (5.7%) |
| Rightly unknown | 2 of 3 | 3 of 3 |
| Links to dbt found | 10 of 11 | 11 of 11 |
| Without the 3 labels marked `UNSURE:` | 27 of 32, 3 misses (9.4%) | 27 of 32, 2 misses (6.3%) |
| False positives | 0 | 0 |

The step that builds the project is one of the 3 marked `UNSURE:`, so without them only the deferred step changes. The 2 misses left are the container's checkout (LP-3ohh). Every other link's outcome and reason is as before. [results/after-dbt-coves.json](results/after-dbt-coves.json) has this run, on the reader `1c9d6218…8a1b` at `e40df74`.

### The container's checkout (LP-3ohh, 22 December 2026)

In a job with a `container:`, `/__w/<name>/<name>` is now where the repository is checked out, with the name written out or as `${{ github.event.repository.name }}`. So are `${{ github.workspace }}` and a script's `$GITHUB_WORKSPACE`, in any job. Each is filled in in `working-directory`, in `env:` values and in scripts. In `datacoves/datacoves_training`, the jobs' directory, `DATACOVES__DBT_HOME` and `DBT_PROFILES_DIR` are now known. So `transform/` is no longer a guess, and dbt-coves's config is read where `DATACOVES__DBT_HOME` points.

No outcome changed, and the 2 misses remain. Their steps run `../automate/dbt/get_artifacts.sh`, a script in the repository that runs only `dbt run-operation`, and the reader reads no script, wherever it runs. Reading one is LP-669c. Two links of the pull-request workflow, rightly found, are now `inferred` where they were `heuristic`. [results/after-checkout.json](results/after-checkout.json) has this run, on the reader `1e851dd6…1ba7` at `30ae541`.

### A script of the repository (LP-669c, 22 December 2026)

A shell script of the repository that a step runs is now read one level, and its dbt commands are the step's. The 2 misses were steps that run `../automate/dbt/get_artifacts.sh`. That script moves to `$DATACOVES__DBT_HOME`, which the job's `env:` sets under the container's checkout, and runs only `dbt run-operation get_last_artifacts`, which builds nothing. Both steps now give no link and no unknown, as their labels expect.

| | first run | after dbt-coves | after the script |
|---|---|---|---|
| links right | 29 of 35 | 30 of 35 | 32 of 35 |
| misses | 4 (11.4%) | 2 (5.7%) | 0 |
| links to dbt found | 10 of 11 | 11 of 11 | 11 of 11 |
| false positives | 0 | 0 | 0 |

Every other link's outcome and reason is as before. Of the 3 that remain `unknown_legit`, none runs a script. [results/after-scripts.json](results/after-scripts.json) has this run, on the reader `8f6bd308…43a7` at `c38c939`.

### A script after a `cd` (LP-8jmx, 22 December 2026)

A script that a step runs after a `cd`, `pushd` or `popd` to a path it writes out is now read where that moves to, and its dbt commands run there. Of the steps in both corpora that move, none runs a shell script after it. So no outcome changed: 32 of 35 links right, no misses, and no false positives. [results/after-cd.json](results/after-cd.json) has this run, on the reader `7976a8c6…86ca` at `612f207`.

## Why this corpus

The original corpus's plan ([../repos.json](../repos.json)) gave query 4, `"state:modified" pull_request path:.github/workflows`, a quota of 2. It returned no hits, twice, so the original corpus has 10 repositories against 12, and few links on pull-request workflows with a state selector. The cause was the command, not GitHub's index: the query holds a space, and `gh search code` sends such an argument to the API wrapped in quotes, so GitHub searched the whole string as one exact phrase. On 2026-12-21 the coordinator ran the query once as the plan meant it, through the endpoint gh calls, and it returned 207 hits. This corpus takes from those hits what the plan would have taken. The original corpus is unchanged.

## How it was chosen

1. The plan is the original's: its searches, quotas, acceptance criteria, exclusions, search rules and stopping rule, copied unchanged into repos.json. Only query 4's hits are new.
2. The query was run once, on 2026-12-21, as `gh api -X GET search/code -f q='"state:modified" pull_request path:.github/workflows' -F per_page=100`. The first 100 of 207 hits were saved in the order returned. That is as deep as the plan reads. The labeller ran no selection search.
3. Hits were read from hit 1 in the saved order, and none was skipped. A repository was judged at its first hit. A repository the original corpus took, turned down or passed over, or one in the `dbt-labs`, `github` or `actions` organisations, would have been passed over. Neither of the two was.
4. Each candidate was checked with `gh api` (fork flag, archived, size, default branch, license, template repository) and by listing its tree at the default branch's HEAD. Its workflows and README were read as text, and it was checked against the original acceptance criteria and exclusions.
5. Hits 1 and 2 qualified, so query 4 reached its quota of 2 at hit 2 and stopped. Hits 3 to 100 were not evaluated. There was no top-up from another search.
6. Each repository is pinned to its default branch's HEAD when it was checked, which is the commit its search hit names. Each was fetched as data into a folder of its own outside the repository: a shallow fetch of the pinned SHA with hooks off, no submodules, no file protocol and no LFS. Nothing from a repository was imported, executed, installed or built.

## How it was labelled

1. **Blind.** The labeller read the corpus layout, this tool's README, its repos.json and three of its labels (for their format and conventions), the Airflow fresh corpus's repos.json, the public source and documentation of the tools the workflows use, and the repositories' own files. It did not read any reader, its design, its tests or any result.
2. **The original's format and conventions.** The labels follow the label format in [../README.md](../README.md#label-format) and the conventions in [../repos.json](../repos.json). The unit is a step that runs dbt, with the id `step:<workflow path>:<job id>:<n>`. Every such step in every workflow is a link. Steps that run no dbt are in `out_of_scope`.
3. **Added conventions,** marked as added in repos.json, cover four cases the original's did not:
   - a third-party command-line tool that runs dbt (dbt-coves), followed from its public source;
   - working directories under a job container's `/__w/<repository>/<repository>` checkout;
   - `actions/download-artifact` with no token, which looks only in the current run;
   - a Snowflake stage, as a store of state outside the repository.
4. **dbt's side from the project files.** Node sets were worked out by hand from `dbt_project.yml`, `config()` blocks, YAML properties and `ref()`/`source()` calls, with dbt Core 1.8 rules (both repositories install or name dbt 1.8). A small script of the labeller's own then checked them against the files.
5. **Checked by eye.** Every link was checked against its workflow and the files it reaches. Every `line` was checked by script: it is the step's `-` item and names the step.
6. **Versions** of the tools whose behaviour a label depends on are in each label's `pins`.

## Limits

- **Small.** Two repositories and 35 links. Read it next to the original corpus, not alone.
- **One labeller, not two.** Nobody checked the labels independently. 3 links are marked `UNSURE:`, so read scores without them too.
- **Many `none` links.** 21 of the 35 links expect `none`, mostly `dbt deps`, `run-operation` and `docs generate` steps, which a reader gets right by saying nothing. Read the `resolved` and `unknown` links on their own too.
- **Few rightly unknown links, of one kind.** All 3 `unknown` links are for a state selector against a manifest from outside the repository.
- **A third-party tool's version is guessed.** In `datacoves/datacoves_training`, some steps run dbt through dbt-coves, installed in a container image whose dbt-coves version the repository does not record. It was read at the release out when the image tag was pushed, and at main, which agree on the commands used here.
- **One repository is a vendor's starter project.** `datacoves/datacoves_training` is Datacoves' own starter repository, with one model. It is the original, not a copy, so it was taken.
- **A shell branch on a downloaded artifact.** In `sumanoj/hoteliq-analytics`, two pull-request steps branch on whether `actions/download-artifact` fetched an artifact that only another workflow uploads. Their labels depend on how that action looks artifacts up (read from its source, see `pins`), so both are marked `UNSURE:`.
- **Node sets are stand-ins.** Neither repository commits a manifest, so every set comes from the project files.
