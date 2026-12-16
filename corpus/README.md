# Held-out corpora

Each reader is measured on repositories it was not built from. The repositories are labelled blind, before the reader is frozen, and the reader is scored once (design_next_phase §6, "How every reader phase runs" in the plan). One scorer, [score.py](score.py), serves every reader. Each tool has a folder:

| Tool | Corpus | Result |
|---|---|---|
| Airflow | [airflow/](airflow/README.md), 17 repositories, 106 links (Phase 5) | 84.0% missed on the frozen run, with no false positives |
| Airflow, the second corpus | [airflow/fresh/](airflow/README.md#a-second-corpus-after-the-entry-fixes-lp-aax), 12 repositories, 35 links (the Entry phase, LP-aax) | 57.1% missed, with no false positives |
| Dagster | [dagster/](dagster/README.md), 12 repositories, 110 links (Phase 8) | 85.5% missed with the default setting, 92.7% in the labels' folders, with no false positives; 69 of the 110 links silent. After the silent links were fixed, in-sample: 83.6% missed, 6 silent |
| Looker | [looker/](looker/README.md), 10 repositories, 493 links (Phase 9) | 8.3% missed, with 2 false positives (0.4%). One repository holds 396 of the links; without it, 5.2% missed. Columns: 407 of 5,809 fields right, most of the rest naming columns no committed manifest documents |
| Lightdash | [lightdash/](lightdash/README.md), 11 repositories, 1,722 links (Phase 9) | 8.9% missed, with no false positives, and 4 of the 5 rightly unknown links unknown. One repository holds 1,142 of the links; without it, 26.0% missed. 91 of the 153 misses are tables of models with no Lightdash `meta` (D-i). Columns: 1,532 of 1,636 fields right |
| Databricks | [databricks/](databricks/README.md), 12 repositories, 76 links (Phase 10) | 43.4% missed, with no false positives; 14 of the 41 links to dbt found, and 13 links silent. After the silent links were fixed, in-sample: none silent, 40.8% missed. One repository holds 39 of the links, all 26 pipeline datasets among them; without it, 78.4% missed. 15 of the 33 misses are Python files and wheels, which are not read, and 12 are jobs that check their code out from Git |
| GitHub Actions | [github_actions/](github_actions/README.md), 10 repositories, 85 links (Phase 10) | 37.6% missed, with no false positives, and 6 of the 7 rightly unknown links unknown; 14 of the 38 links to dbt found, and 2 links silent, which are now counted. One repository holds 28 of the links; without it, 35.1% missed. 12 of the 32 misses are one selector, `test_type:`, and 12 are one third-party action |
| Power BI | [powerbi/](powerbi/README.md), 11 repositories, 646 links (Phase 9) | 32.2% missed, with 4 false positives (0.6%). Three repositories read through connectors the reader does not read and hold 139 of the 208 misses; without them, 13.9% missed. Columns: 555 of 1,355 fields right |

## A tool's folder

`corpus/<tool>/` holds:

- `README.md`: the result, how the repositories were chosen and labelled, and the limits.
- `repos.json`: the searches, the stopping points and the candidates turned down.
- `labels/`: one file per repository, with its URL, the commit it is pinned to, and the links a careful person expects.
- `results/`: each run, with the reader's hash, `reader_sha256`, and the commit it ran on.
- `tool.py`: what is particular to the tool:
  - `HASH_FILES`, the files under `lineagepilot_core` that decide the reader's answer, as globs;
  - `SCANS`, how to scan a repository: first the scan that measures the reader, then any others;
  - `GROUP`, the label field the results are broken down by;
  - `score(label, scan)`, each labelled link's outcome, and what was found that no label expects.
- `targets.json`, for a reader scored on the links it makes to the dbt manifest (Phases 9 and 10): each dbt project's committed manifest, or the target it builds into, with where that was found.

`score.py` holds what every reader shares:
- Fetching the repositories.
- The reader's hash.
- The outcomes:
  - `correct`;
  - `miss`, with its reason;
  - `unknown_legit`, an unknown where only unknown is right;
  - false positives.
- The miss rate, also without the labels marked `UNSURE:`.
- For labels that map fields to dbt columns, how many fields read the labelled columns, and why the others do not.
- Pooling the repositories into one result.

The readers of Phases 9 and 10 are scored on what they link to in the dbt manifest, so two more files serve them:
- [dbt_files.py](dbt_files.py) writes the manifest `dbt parse` would write from a project's files, with its `targets.json` entry, since most repositories commit none and none is run.
- [bi.py](bi.py), for the readers of BI consumers (Phase 9), indexes it as the extension does, runs the reader and its linker over it, and scores what the linker leaves in the graph. The Databricks and GitHub Actions readers (Phase 10) do this in their own `tool.py`, and use its helpers.

A phase that adds a reader adds its folder. It labels the corpus during the phase before, and freezes the reader, recording its hash, before scoring it.

## Running it

The repositories are data. They are fetched at a pinned commit, with hooks off and without submodules or LFS, into `corpus/<tool>/work/`, which git ignores. They are read only as text and syntax: nothing from them is imported, executed or installed. They need the network, so the corpora are scored by hand, not in CI. CI runs the scorer's own tests, on fixtures: `packages/core/tests/test_corpus_score.py`, and one file per tool, `test_corpus_score_<tool>.py`, on impact-shop.

```sh
export UV_PYTHON_PREFERENCE=only-managed
uv run --project packages/core python corpus/score.py fetch airflow
uv run --project packages/core python corpus/score.py hash airflow          # compare with a recorded run
uv run --project packages/core python corpus/score.py run airflow my-run    # writes airflow/results/my-run.json
```

`--work DIR`, before the command, reads and fetches the repositories somewhere else. `--corpus NAME` scores another of the tool's corpora, in `corpus/<tool>/NAME/`, with its own `labels/`, `work/` and `results/`: `--corpus fresh` for the Airflow reader's second.
