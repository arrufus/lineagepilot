# Releasing LineagePilot

How a version of the extension reaches users (task 6.2, LP-7er.2). Releases are built and published by CI only, in the public repository. A VSIX built anywhere else is for testing and never reaches a user.

**Two repositories.**
- [`arrufus/lineagepilot-private`](https://github.com/arrufus/lineagepilot-private) is where the work is done. Its history holds the jaffle-shop fixtures, so it is never made public, and nothing is released from it.
- [`arrufus/lineagepilot`](https://github.com/arrufus/lineagepilot) is public. A release reaches it as one commit that carries the private tree, never its history, and is tagged there ([Copying the private line](#copying-the-private-line)).

**Releases.** Since Gate G1, which passed on 13 November 2026, a release goes to the VS Code Marketplace and Open VSX as well as to GitHub releases.
- **0.7.0**, released on 23 December 2026, is the latest. It added what loads dbt's sources from above: dlt pipelines, Meltano jobs, OpenLineage files and Airflow 3 assets.
- **0.6.0**, released on 16 December 2026, added Databricks jobs and pipelines, GitHub Actions workflows, and what loads a dbt source.
- **0.5.1**, released on 3 December 2026, fixed ten bugs 0.5.0 shipped, among them a way a repository could hang the language server.
- **0.5.0**, released on 30 November 2026, added consumers in Looker, Lightdash and Power BI.
- **0.4.0**, released on 22 November 2026, added Dagster, and was the first not marked Preview.
- **0.3.0**, released on 18 November 2026, was the first copied from the private line, and the first published to the Marketplace with Trusted Publishing.
- **0.2.0**, on both registries since 15 November 2026, was the first public release ([Before the first public release](#before-the-first-public-release-after-gate-g1)).
- **0.1.1** was the closed beta's. Then a release was only a `.vsix` attached to a GitHub release, in what is now the private repository, where it still is ([beta.md](beta.md)).

---

## Cutting a release

Allow about an hour. CI takes about 10 minutes on each pull request, and the release run about 11 before it waits for your approval. The Marketplace then checks the new version before it lists it.

**Before the first release after 0.7.0**, two one-time setups must be done: [Publishing to PyPI](#publishing-to-pypi), which is two pending publishers on PyPI, and [Before the first release of the action](#before-the-first-release-of-the-action), which is done but for listing the action on the Marketplace after the release.

**Never push a `v*` tag to the private repository.** It has the release workflow too, but none of the public repository's protections: no rulesets (they need GitHub Pro on a private repository), no `registries` environment and no `LP_PUBLISH_REGISTRIES`. A tag there would make a GitHub release in it, as 0.1.1 was made.

1. **Bump the version and write the changelog**, in the private repository, on a branch from `main`:

   ```bash
   VERSION=0.4.0
   cd extension && npm version "$VERSION" --no-git-tag-version   # updates package.json and package-lock.json
   cd .. && for f in packages/core/src/lineagepilot_core/__init__.py packages/lsp/src/lineagepilot_lsp/__init__.py; do
     sed -i.bak "s/^__version__ = .*/__version__ = \"$VERSION\"/" "$f" && rm "$f.bak"
   done
   f=packages/lineagepilot/pyproject.toml
   sed -i.bak -e "s/^version = .*/version = \"$VERSION\"/" -e "s/\"lineagepilot-core==[^\"]*\"/\"lineagepilot-core==$VERSION\"/" "$f" && rm "$f.bak"
   ```

   The Python packages the VSIX bundles say the same version: the CLI's `--version`, the server's status report and its snapshots report it. So does the `lineagepilot` package that PyPI gets, and it requires `lineagepilot-core` at exactly that version (design.md §15, D-15). A test fails on any pull request where they differ from `package.json`, and so does the release check.

   Versions are `major.minor.patch`, as both registries require: no `-beta.1` suffix. No release is a GitHub pre-release, even at `0.x`: GitHub never makes a pre-release the latest release, and the latest release's link is the one the READMEs give.

   Then add the version's section to `extension/CHANGELOG.md`, headed `## 0.4.0`. Its text becomes the release notes, and the release fails without it.

2. **Merge it to the private `main`, with CI green**, through a pull request:

   ```bash
   git add extension/package.json extension/package-lock.json extension/CHANGELOG.md packages/*/src/*/__init__.py packages/lineagepilot/pyproject.toml
   git commit -m "Release $VERSION"
   git push -u origin HEAD
   gh pr create --base main --fill
   gh pr checks --watch --fail-fast && gh pr merge --merge --delete-branch
   ```

   The `&&` is what makes it "CI green": `gh pr checks` fails if any check failed, and then nothing is merged. Nothing else enforces it in the private repository, which has no rulesets. Merge with `--merge`, not `--squash` or `--rebase`, so that each change can be reverted as a whole ([Rolling back](#rolling-back-to-an-earlier-release)). If `gh pr checks` says no checks were reported, the workflows have not registered yet: wait a few seconds and run that line again.

3. **Copy the private tree to the public repository, and merge it there**, as in [Copying the private line](#copying-the-private-line), steps 1–4.

4. **Tag the merge commit on the public `main`, and push the tag**, from the `public` clone of step 3.

   **First, wait for the public `main`'s own runs on that commit to pass.** A pull request there tests on Linux only, and the private line's CI runs on one platform, so `main`'s run is the first to test on macOS and Windows. The release run tests them again, and a failure there stops the release before `github-release`, as at 0.8.0's first tag (LP-6j3u):

   ```bash
   git switch main && git pull
   gh run list --commit "$(git rev-parse HEAD)" --json workflowName,status,conclusion \
     --jq '.[] | "\(.workflowName) \(.status) \(.conclusion)"'   # each: completed success
   ```

   Then tag:

   ```bash
   git log -1 --format='%h %s'           # Merge pull request #… from arrufus/release/0.4.0
   git log -1 --format='%ae %ce'         # noreply addresses only
   git tag -a "v$VERSION" -m "LineagePilot $VERSION"
   git push origin "v$VERSION"
   ```

   The tag starts the release run, `lineagepilot-release`. The `Release tags` ruleset lets only the admin role, which is you, create a `v*` tag.

5. **Watch the run, and approve the registries:**

   ```bash
   gh run watch --exit-status "$(gh run list --workflow lineagepilot-release.yml --branch "v$VERSION" --limit 1 --json databaseId --jq '.[0].databaseId')"
   ```

   If it says `failed to get run: HTTP 404: Not Found`, the run has not registered yet: wait a few seconds and run it again.

   After about 11 minutes, `verify`, the tests, the secret scan and `github-release` have passed, and the GitHub release exists. The run then waits at `marketplace`, `open-vsx` and `pypi`, and `gh run watch` waits with it. `action-repository` starts after `pypi`, so it waits for an approval of its own. GitHub notifies you that a deployment needs your review. The run waits for you, for up to 30 days.

   Before you approve, read what is about to be published. From a second terminal, in `public`:

   ```bash
   gh release view "v$VERSION"          # the notes are the CHANGELOG's section, then the VSIX's SHA-256 and the run's link
   ```

   Then approve it, on the run's page (`gh run view <run ID> --web`):
   1. Click **Review deployments**.
   2. Tick `registries`.
   3. Click **Approve and deploy**.

   `marketplace` and `open-vsx` publish the VSIX that was released, after checking its SHA-256, and `pypi` publishes the Python packages the release holds. Then `action-repository` waits at `registries` again: approve it the same way. It gives the action's repository this version, which installs the `lineagepilot-core` just published. When all four pass, `gh run watch` ends and exits 0.

6. **Check the release:**

   ```bash
   uv run --no-project python extension/scripts/verify_release.py "v$VERSION"
   ```

   It prints one line per check, then **The release is complete.** or what is wrong ([Checking a release](#checking-a-release)).

7. **Check that it reached users.**
   - **The Marketplace and Open VSX:** the Marketplace checks a new version before it lists it, which can take some minutes. Then each page shows it:
     - <https://marketplace.visualstudio.com/items?itemName=lineagepilot.lineagepilot>
     - <https://open-vsx.org/extension/lineagepilot/lineagepilot>
   - **VS Code:** LineagePilot updates by itself, or at once with **Extensions: Check for Extension Updates**.
   - **GitHub:** the VSIX is always at <https://github.com/arrufus/lineagepilot/releases/latest>.
   - **PyPI:** <https://pypi.org/project/lineagepilot-core/> and <https://pypi.org/project/lineagepilot/> show the version, and `pip install lineagepilot==$VERSION` in a new virtual environment gives a `lineagepilot --version` of it.
   - **The GitHub Action:** <https://github.com/arrufus/lineagepilot-action> has the tag `v$VERSION`, and the major version's tag (`v0`, then `v1`) is at the same commit. To list this version on the GitHub Marketplace, draft a release there from that tag and tick **Publish this Action to the GitHub Marketplace** ([Before the first release of the action](#before-the-first-release-of-the-action)). Without it, the action works from its tag as before, and the Marketplace page keeps the version it last listed.
   - **The sample project,** as a last look, in a new window: run **LineagePilot: Open Sample Project**, follow its steps, and check that the review shows what the CHANGELOG's section says is new.

8. **Record it**, in the private repository, through a pull request:
   - in [the plan](implementation_plan_next_phase.md), say in the release task's row that the version is on both registries, with the date and the release run's ID;
   - close the phase's issue with `bd close`.

   The record reaches the public repository with the next copy. No tag is made in the private repository.

The tag starts [`lineagepilot-release`](../.github/workflows/lineagepilot-release.yml), for tags `v*.*.*`:

| Job | What it does |
|---|---|
| `verify` | The tagged commit is on `main`. The tag, `package.json` and `CHANGELOG.md` agree, and the release notes are the changelog's section (`extension/scripts/release_check.py`). |
| `core`, `lsp`, `extension`, `action` | The four CI workflows, on the tagged commit. `action` tests the GitHub Action and runs it on a pull request of the acceptance scenario, as a workflow uses it, the folder a release gives its repository included. `extension` builds the one universal VSIX, without npm install scripts, and normalises it so its bytes depend only on its files and the commit's time. Then it tests it on Linux, macOS and Windows with Python 3.10 and 3.13, trusted and in Restricted Mode. |
| `python-dists` | Builds the sdist and wheel of `lineagepilot-core` and of `lineagepilot` (D-15), with the hatchling of the hash-pinned `extension/build-requirements.lock` and the tagged commit's time, and checks them (`extension/scripts/python_dists.py`): named and versioned for the release, MIT with the licence's text, metadata version 2.4, `lineagepilot` requiring exactly this `lineagepilot-core`, and no tests in either sdist. |
| `secret-scan` | gitleaks over the whole git history ([`lineagepilot-secrets`](../.github/workflows/lineagepilot-secrets.yml), allowlist in [`.gitleaks.toml`](../.gitleaks.toml)). |
| `github-release` | Checks that VSIX against both registries' rules, licence included (`check_vsix.py --release`), and that it is normalised for the tagged commit. Checks the Python packages again. Attests the build provenance of each file (public repository only, see below). Attaches the VSIX as `lineagepilot-<version>.vsix`, with the Python packages and `SHA256SUMS`, which lists all five, to a GitHub release, which becomes the latest release. Its notes are the changelog's, ending with the VSIX's SHA-256 and a link to the run. |
| `marketplace`, `open-vsx` | Publish the same file, after checking its SHA-256. These run only when the repository variable `LP_PUBLISH_REGISTRIES` is `true`, and only after a reviewer approves the `registries` environment. `marketplace` signs in with Trusted Publishing, so no Marketplace token is stored (checklist item 5). `open-vsx` uses the environment's `OVSX_PAT` secret. |
| `pypi` | Publishes the Python packages the GitHub release holds, `lineagepilot-core` first, as `lineagepilot` requires it. Like the others, it runs only when `LP_PUBLISH_REGISTRIES` is `true` and a reviewer approves `registries`. It signs in with PyPI's trusted publishing, so no PyPI token is stored ([Publishing to PyPI](#publishing-to-pypi)). `uv publish --check-url` skips a file PyPI already has with the same SHA-256, so a re-run publishes only what is left. |
| `action-repository` | Gives the GitHub Action's own repository, `arrufus/lineagepilot-action`, this version (D-19), after `pypi`. It copies what `action/` runs and the licence, and writes `core.txt`, which pins this `lineagepilot-core` by the SHA-256 of the files just published (`extension/scripts/action_release.py`). It commits that to `main`, tags it `v<version>`, and moves the major version's tag (`v0`, `v1`) to it. Like the publish jobs, it runs only when `LP_PUBLISH_REGISTRIES` is `true` and a reviewer approves `registries`. It pushes with the environment's `LP_ACTION_DEPLOY_KEY`, which can write to that repository alone ([Before the first release of the action](#before-the-first-release-of-the-action)). Run again for a version already there with the same files, it moves the major's tag only. |
| `marketplace-sign-in` | Runs only when the workflow is started by hand from `main`, so a release run always skips it. It checks the Marketplace sign-in and publishes nothing (checklist item 5). |

Nothing is published unless every test passes. The VSIX that is released is the one that was tested: it is built once, in the `extension` job, and never rebuilt. The Python packages are built once too, in `python-dists`. The core workflow's `pypi-packages` job builds them the same way on every pull request that touches them, installs them into a clean environment and runs the command they install.

### If a release fails

A fix always starts in the private repository: merge it there, then copy it again ([Copying the private line](#copying-the-private-line)).

- **`verify` fails, or a test fails**: no release was made. Fix the cause, copy it, then move the tag to the new merge commit on the public `main`. Delete it with `git push origin ":v$VERSION" && git tag -d "v$VERSION"`, then tag again as in step 4. Only you can delete it, through the admin role's bypass of the `Release tags` ruleset.
- **Move the tag only if the run failed before `github-release`**, that is, before a GitHub release exists. Once one exists, never move the tag: re-run a failed publish job, or release the next patch version.
- **A publish job fails** after the GitHub release: re-run that job from the Actions page. It publishes the VSIX already released. Never publish a different file under the same version. If `marketplace` fails at the OIDC token exchange, the Trusted Publishing policy does not match this run: compare it with checklist item 5, correct it on the Marketplace and re-run the job. If `pypi` fails at its token exchange, a publisher on PyPI does not match: compare it with [Publishing to PyPI](#publishing-to-pypi). If `action-repository` fails at the push, the deploy key is missing or cannot write: compare it with [Before the first release of the action](#before-the-first-release-of-the-action). The tag does not change.
- **`verify_release.py` fails** on a release the workflow made: it says which check failed. A pre-release is fixed by the command it prints. For anything else, do not hand the release out: fix the cause and release a new version. Never replace a released file.

### Copying the private line

Each release reaches the public repository as one commit that carries the private tree, never its history: the private history holds the jaffle-shop files and was never rewritten. Then the release is cut there ([Cutting a release](#cutting-a-release), step 4).

**Never push from a clone of the private repository to the public one, and never add the public repository as a remote of a private clone.** Work in two fresh clones in an empty folder, as below.

These steps were rehearsed on 19 November 2026, without committing or pushing, by copying the private `main` at `8877897` onto the public `main` at `9b605f1`. Every check printed what its comment says.

#### 0. Before you start

```bash
gh auth status                    # Logged in to github.com account arrufus
git config --global user.email    # 30685928+arrufus@users.noreply.github.com
command -v rsync uv               # a path for each
```

If the address is not the noreply one, step 1 sets it in the clone, which is enough for this release. [Before the first public release](#before-the-first-public-release-after-gate-g1), item 3, sets it for good.

#### 1. Copy the private tree onto a branch of the public repository

```bash
VERSION=0.4.0
WORK=$(mktemp -d) && cd "$WORK"
git clone https://github.com/arrufus/lineagepilot.git public
git clone --no-local --single-branch --branch main --depth 1 \
  https://github.com/arrufus/lineagepilot-private.git private
git -C private log --oneline -1       # … the merge that bumped the version (step 2 of Cutting a release)
PRIVATE=$(git -C private rev-parse --short HEAD)
LAST=$(git -C public log -1 --format=%s --grep='from the private line at' | sed 's/.* at //')
echo "copying $PRIVATE; the last copy was of $LAST"
cd public
git config user.email 30685928+arrufus@users.noreply.github.com
git switch -c "release/$VERSION"
rsync -a --delete --exclude .git ../private/ ./
```

The private clone holds only its last commit, so none of its history can be copied. `rsync` copies only files:
- `--exclude .git` leaves each clone's history where it is;
- `--delete` removes the files the private tree no longer has.

`LAST` is the private commit the previous release was copied from, which that copy's message names. `PRIVATE` is the one copied now, for step 3.

If the private `main`'s last merge is not the version bump, something was merged after it. Before you go on, check that it belongs in this release, and that the CHANGELOG's section still describes the release.

#### 2. Check the copy before committing

In `public`, run each of these. Each must print what its comment says:

```bash
git log --oneline "$(git describe --tags --abbrev=0 origin/main)"..origin/main   # nothing
git add -A
git ls-files | grep -c -i jaffle                                                 # 0
diff -rq -x .git ../private . && echo identical                                  # identical
LAST_SHA=$(gh api "repos/arrufus/lineagepilot-private/commits/$LAST" --jq .sha)
git -C ../private fetch --quiet --depth 1 origin "$LAST_SHA"
diff <(git diff --cached --no-renames --name-status) \
     <(git -C ../private diff --no-renames --name-status "$LAST_SHA" HEAD) && echo same   # same
uv run --no-project python extension/scripts/release_check.py --tag "v$VERSION"  # release check passed: v0.4.0 is version 0.4.0
```

What the checks show:
- **The first** shows that nothing reached the public `main` after the last release. The copy would undo such a change.
- **The fourth** shows that the copy changes exactly what the private line changed since the last copy: no file is lost or kept by mistake. Fetching `LAST` adds one commit's files to the private clone, after the copy, and none of its history.
- `git diff --cached --name-status` lists those changes, if you want to read them.

**If any check prints something else, stop.** Commit nothing, and delete `$WORK`. If the first check lists a commit, merge that change into the private line first, then start again.

#### 3. Commit, push and open the pull request

```bash
git commit -m "Release $VERSION: <what it brings>, from the private line at $PRIVATE"
git log -1 --format='%ae %s'          # 30685928+arrufus@users.noreply.github.com Release 0.4.0: … at <a commit>
git push -u origin HEAD
gh pr create --base main --title "Release $VERSION: <what it brings>" \
  --body "The private line's tree at $PRIVATE, as one commit (docs/release.md, Copying the private line). The CHANGELOG's $VERSION section says what is in it."
```

Keep `from the private line at $PRIVATE` at the end of the message: the next copy finds its `LAST` there. If you opened a new terminal since step 1, `VERSION` and `PRIVATE` are empty: set them again in `public`, with `PRIVATE=$(git -C ../private rev-parse --short HEAD)`, before committing.

If the copy changes a file under `.github/workflows/`, GitHub refuses the push unless your token has the `workflow` scope: `gh auth refresh -h github.com -s workflow` adds it.

#### 4. Merge it with CI green

```bash
gh pr checks --watch --fail-fast && gh pr merge --merge --delete-branch
```

This takes about 10 minutes. If `gh pr checks` says no checks were reported, the workflows have not registered yet: wait a few seconds and run it again. The `main` ruleset requires a pull request, a merge commit and the `gitleaks` check, but not the core, server and extension checks (checklist item 7), so the `&&` is what holds them. Auto-merge is off.

If a check fails, nothing is merged:
- **A runner problem**, such as a job never picked up or an internal server error: re-run the failed jobs with `gh run rerun <run ID> --failed`. `gh pr checks` links each run.
- **A test that fails:** close the pull request with `gh pr close --delete-branch`. Fix the test in the private repository, through a pull request there, then start again from step 1.

Then tag the merge commit ([Cutting a release](#cutting-a-release), step 4).

#### 0.3.0, the first copy

Phase 7 was built in the private repository, and the Entry phase in the public one. On 18 November 2026 the Entry phase was merged into the private line ([the plan](implementation_plan_next_phase.md)), and 0.3.0 was copied the same day:
- the private `main` at `eff4957` reached the public `main` as one commit, `c70352c`, through the public pull request #13 (209 files);
- #13 was merged as `9b605f1`, which is tagged `v0.3.0`. The release run was 44384336210.

Three files were deleted, because the private line had replaced them:
- `extension/src/views/airflowTree.ts`, replaced by the Pipelines view (task 7.6);
- `packages/core/src/lineagepilot_core/readers/airflow/workspace.py` and `packages/lsp/src/lineagepilot_lsp/reading.py`, the public repository's own 7.1–7.3 modules.

### Rolling back to an earlier release

0.3.0 is the release to fall back on while the next phase is built ([implementation_plan_next_phase.md](implementation_plan_next_phase.md)). 0.2.0 is still on its GitHub release (`v0.2.0`, the merge commit `7e211cb`) and on both registries. Four things keep a fallback to 0.3.0 possible, and none needs doing now:

- **The source.** `v0.3.0` is the public merge commit `9b605f1`, whose tree is the private `main` at `eff4957`. The `Release tags` ruleset blocks creating, moving or deleting any `v*` tag for everyone but the repository's admin role, so only you can move it. Work reaches the private `main` through pull requests merged with `--merge` ([Cutting a release](#cutting-a-release), step 2), so each one can be reverted as a whole.
- **The build.** `lineagepilot-0.3.0.vsix` and `SHA256SUMS` are on the GitHub release, with build provenance attestations. `verify_release.py v0.3.0` checks them end to end. It passed on 19 November 2026, after LP-dai fixed its handling of the sign-in job.
- **The cache.** The server's snapshots are keyed by `SNAPSHOT_FORMAT` and the core's version, and one that does not match is ignored and deleted, so an older server never loads a newer one's cache. Since 0.6.0 the core's version is the release's, so each release indexes again once, the first time a project opens. Before that it stayed `0.1.0.dev0`, and the format was the only guard: `tests/test_snapshot_format.py` still fails when the graph model changes until the format is bumped. 0.3.0 writes format 4.
- **Settings and files.** An editor ignores a setting the installed version does not declare. 0.3.0 reads `.lineagepilot/lineage.yml`, or `airflow.yml` when there is no `lineage.yml` (task 7.4). Whatever a later version adds to that file, 0.3.0 does not read: the CHANGELOG of each version since 0.3.0 says what it adds.

**One person rolls back** by installing the older version. In VS Code: the extension's gear › **Install Specific Version…** › `0.3.0`. Then check that **Auto Update** is off for it in the same menu, or the newer version comes back. Or from the release, after checking it as in [Checking a release](#checking-a-release):

```bash
gh release download v0.3.0 --repo arrufus/lineagepilot --pattern 'lineagepilot-0.3.0.vsix' --pattern SHA256SUMS
sha256sum --check SHA256SUMS && code --install-extension lineagepilot-0.3.0.vsix
```

**Everyone rolls back** with a new version. Neither registry can make an older version the latest again, and a released version is never replaced. So release the old code under the next number, from the private line:

1. In the private repository, on a branch from `main`, revert each pull request merged since the private commit the version was copied from, newest first: `git revert -m 1 <merge commit>`. For 0.3.0 that commit is `eff4957`, and `git log --merges --oneline eff4957..main` lists them. For any release, its copy's message in the public repository names the commit. Keep the release tooling: reverting `.github/workflows/` or `extension/scripts/` can break publishing or the release check. `git diff eff4957 main -- .github extension/scripts extension/package.json` shows what changed in them.
2. Check that the product is 0.3.0's again: `git diff eff4957 -- packages protocol extension/src extension/media fixtures` shows nothing.
3. Bump the version past the newest release, write its changelog section (what was rolled back, and why), and cut it as in [Cutting a release](#cutting-a-release).

### Checking a release

One command checks a release, from a clone of either repository, with the GitHub CLI signed in. It checks `arrufus/lineagepilot` unless `--repo` names another:

```bash
uv run --no-project python extension/scripts/verify_release.py v0.3.0
```

With no tag, it checks the release of the version in `extension/package.json`, the one just cut. It needs Python 3.10 or later; `uv run --no-project` runs it with uv's own Python instead of the system's.

It downloads the release into a temporary directory, so files from an earlier download do not get in its way, and checks that:
- the release is published, not as a draft or a pre-release, and is the latest release;
- the release workflow made it: its author is `github-actions[bot]`, rather than someone who uploaded a file;
- it holds `lineagepilot-<version>.vsix` and `SHA256SUMS`, fully uploaded;
- the VSIX downloaded whole: its SHA-256 is the one in `SHA256SUMS` and the one GitHub recorded on upload, and its `package.json` says the tag's version;
- after 0.7.0, the release also holds the sdist and wheel of `lineagepilot-core` and of `lineagepilot`, each downloaded whole as `SHA256SUMS` gives it, and PyPI has both projects at the version with exactly those files and SHA-256. Only the public repository publishes to PyPI, so for a private repository's release that is noted, not checked;
- after 0.7.0, `arrufus/lineagepilot-action` has the tag `v<version>`, whose `core.txt` pins this `lineagepilot-core` by the SHA-256 of the release's wheel and sdist, and, for the latest release, the major version's tag is at the same commit. Only the public repository's release run pushes there, so for a private repository's release that is noted, not checked;
- the release run for the tag succeeded on the tagged commit;
- every job in that run passed or was not due, and the release job logged the same SHA-256 as it named the file. A job is not due when the run skips it by design: `marketplace`, `open-vsx`, `pypi` and `action-repository` when `LP_PUBLISH_REGISTRIES` is not `true`, which it notes, and `marketplace-sign-in`, which only a run started by hand runs (LP-dai);
- each file has a build provenance attestation, when the repository is public.

It ends by saying who can download the release. It exits 0 if the release is complete, 1 if a check failed, and 2 if it could not ask GitHub or PyPI, for example because `gh` is not signed in.

**What this shows.** `SHA256SUMS` and GitHub's recorded digest show that a download is complete, but they come from the same release, so they cannot show who made the file.

**Every release in the public repository has a build provenance attestation**, from 0.2.0 on, which `verify_release.py` checks. It is signed with a short-lived Sigstore certificate issued to the release workflow's run, and it names the repository, the workflow, the tag and the commit. Without a clone, check it with `gh` alone:

```bash
gh release download v0.3.0 --repo arrufus/lineagepilot --dir lineagepilot-0.3.0 && cd lineagepilot-0.3.0
sha256sum --check SHA256SUMS                               # shasum -a 256 --check, where there is no sha256sum
gh attestation verify lineagepilot-0.3.0.vsix --repo arrufus/lineagepilot \
  --signer-workflow arrufus/lineagepilot/.github/workflows/lineagepilot-release.yml \
  --source-ref refs/tags/v0.3.0 --deny-self-hosted-runners
```

`gh attestation verify` fails unless an attestation for exactly these bytes was made by that workflow, run for that tag. `SHA256SUMS` is attested the same way.

**A release from a private repository has no attestation**, such as 0.1.1, the closed beta's. On this account's plan GitHub makes attestations only in public repositories (private ones need GitHub Enterprise Cloud). So the release workflow skips that step there, and `gh attestation verify` fails with `HTTP 404: Not Found`. What ties such a file to the workflow is the release's author and the hash in the release run's log. Nothing there is signed: it rests on GitHub's records and on who has write access to the repository, so it is weaker than an attestation.

**Rebuilding a release.** The VSIX's bytes depend only on its files and the tagged commit's time. `scripts/bundle_libs.py` leaves out the paths pip records on the build machine, and `scripts/normalise_vsix.py` sorts the entries, sets every timestamp to `SOURCE_DATE_EPOCH` and fixes the file modes, copying each file's compressed bytes unchanged. Two builds on one platform with the same Node and Python versions give the same SHA-256 (checked on macOS arm64, with different directories, umasks and time zones). To rebuild a release, use a clone of the public repository, where the tag is. Use Linux x64, as the release job does, with the Node 22 and Python 3.10 patch versions in the `extension` job's log. The Python one is also in `bundled/libs/BUNDLE.json`.

The Python packages are rebuilt from the tagged commit with `python extension/scripts/python_dists.py build --out DIR`, with Python 3.13 as in the `python-dists` job. Their timestamps are the commit's time, and hatchling is the hash-pinned one, so two builds on one machine give the same SHA-256 (checked on macOS arm64). Compare them with `SHA256SUMS`.

```bash
git switch --detach v0.3.0
cd extension
npm ci --ignore-scripts && npm rebuild esbuild
python scripts/bundle_libs.py
export SOURCE_DATE_EPOCH=$(git log -1 --pretty=%ct)
npm run package
python scripts/normalise_vsix.py dist/lineagepilot.vsix
sha256sum dist/lineagepilot.vsix
```

On another platform the files are the same, but a different zlib can compress them differently. Compare each file's size and CRC-32 instead:

```bash
diff <(unzip -v dist/lineagepilot.vsix | awk 'NR > 3 {print $1, $7, $8}') \
     <(unzip -v lineagepilot-0.3.0.vsix | awk 'NR > 3 {print $1, $7, $8}')
```

---

## One-time setup

### Before the first beta release

This was for the closed beta, in the repository that is now the private one. The public repository follows the next list instead.

- [x] **GitHub Actions runs again** (LP-kf5): billing was fixed on 8 November 2026, under the account's **Billing and plans**. Without it no workflow starts, this one included.
- [ ] **Know who has write access.** A tag on `main` releases, and anyone who can push to this repository can push one. GitHub cannot restrict who creates tags here: rulesets and branch protection need GitHub Pro or a public repository. Beta testers are collaborators, and on a repository owned by a personal account a collaborator always has write access: there is no Read role ([beta.md](beta.md#inviting-a-team)). So invite only people you trust to release. The release workflow refuses a tag that is not on `main`, which stops a stray tag, not a collaborator who pushes to `main` first. For read-only testers, the repository, or a releases-only one, must belong to an organization. If you move to GitHub Pro, add the rulesets in the public-release list below now.
- [ ] **Create the labels the beta's issue forms use.** Never done, and no longer needed: the beta's labels and its weekly check-in form were removed at the public release, which creates the one label it needs.

That is all a GitHub release needs: it uses the workflow's own token.

### Before the first public release, after Gate G1

Gate G1 passed on 13 November 2026. The source goes public as a **new** repository, `arrufus/lineagepilot`, pushed from a copy of this history with the jaffle-shop fixtures filtered out, and this repository becomes a private archive. Replacing the fixtures in a new commit is not enough: the history would still hold them, and so would the refs GitHub keeps for pull request #1, which cannot be deleted. The Marketplace and Open VSX are public too: anyone can find and install what is published there.

Since 0.3.0, the private repository is where the work is done, not only an archive: each release is copied from it ([Copying the private line](#copying-the-private-line)).

Work through these in order:

1. [x] **Replace the jaffle-shop fixtures** (LP-0tf) with a project of our own, with CI green. Done on 13 November 2026 (pull request #2 in the archive): `fixtures/pilot-shop`, written for this repository, with its artifacts built by `make_fixture.py` on dbt 1.12.6 and Fusion 2.0.9. The older copies stay in the archive's history, which is why the source moved ([Publishing the source](#publishing-the-source)).
2. [x] **Trademark search for "LineagePilot"** (decision D-4), by someone qualified to do one. Keep "dbt" out of the name and the publisher, per dbt Labs' trademark guidelines. Done before the 0.2.0 release.
3. [x] **Keep your personal email address out of what you publish.** Done before the 0.2.0 release: on 16 November 2026 every commit and tag in the public repository carried a noreply address. Set git's identity to your GitHub noreply address, in this clone and globally, before any commit or tag for the new repository (an annotated tag records its tagger's address too):

   ```bash
   git config user.email 30685928+arrufus@users.noreply.github.com
   git config --global user.email 30685928+arrufus@users.noreply.github.com
   ```

   Then, under GitHub's **Settings › Emails**, turn on **Keep my email addresses private** and **Block command line pushes that expose my email**. The git identity was set on 13 November 2026; the two GitHub settings are still to do.
4. [x] **Move the source to the new repository**. Done on 13 November 2026: 80 commits, with a tree identical to the archive's `main`, public the same afternoon after a last check of every ref for personal addresses, jaffle-shop paths and secrets. Sub-step 4 started the core, server, extension and S1 workflows by hand (`gh workflow run <file> --repo arrufus/lineagepilot --ref main`): their path filters did not match the first push to an empty repository, and only the secret scan started by itself.
   1. Rename this one: `gh repo rename lineagepilot-private --repo arrufus/lineagepilot`. GitHub redirects the old name to it until another repository takes the name, which the next step does. So point this clone at the new name straight away: `git remote set-url origin https://github.com/arrufus/lineagepilot-private.git` ([Publishing the source](#publishing-the-source), step 1).
   2. Create the new one, private for now: `gh repo create arrufus/lineagepilot --private`.
   3. Push the filtered history to it, as in [Publishing the source](#publishing-the-source).
   4. Let CI run there, and check that every workflow passes on `main`. Secrets, variables, environments and settings do not move with the history: the new repository starts with none.
   5. Create the label the feedback form uses. `bug` exists already in a new repository:

      ```bash
      gh label create feedback --repo arrufus/lineagepilot --color c5def5 --description "An idea, a question or something that could be better"
      ```

   6. Make it public: `gh repo edit arrufus/lineagepilot --visibility public --accept-visibility-change-consequences`. The READMEs' links then work for everyone, releases get build provenance attestations, and the rulesets and environment below can be enforced.
   7. Turn on private vulnerability reporting, which `SECURITY.md` points to: **Settings › Code security › Private vulnerability reporting**, or `gh api -X PUT repos/arrufus/lineagepilot/private-vulnerability-reporting`. GitHub offers it to public repositories only: on the private repository the API answers 404 (checked 13 November 2026).
5. [x] **Marketplace publisher** `lineagepilot`, the `publisher` in `extension/package.json`, created at <https://marketplace.visualstudio.com/manage> with a Microsoft account that has two-factor authentication on. Done on 16 November 2026, with Trusted Publishing: the sign-in check below passed (run 43911789684). 0.2.0 was published with an Azure DevOps personal access token for **All accessible organizations**, with the **Marketplace › Manage** scope, made for that release alone. Azure DevOps stops supporting such global tokens on 1 December 2026. Every later release uses **Trusted Publishing** instead, from 0.3.0 on. The publisher's **Trusted Publishing** page holds this policy, which shows as **Active** (to make it again, **Create** one with these fields):
   - **Policy name**: `Release workflow`
   - **Repository owner**: `arrufus`
   - **Repository**: `lineagepilot`
   - **Workflow**: `lineagepilot-release.yml`
   - **Environment**: `registries`

   The Marketplace stores the owner and the repository by their numeric IDs (30685928 and 1456595272), so a repository deleted and made again under the same name would not match. The `marketplace` job trades its GitHub OIDC token for a Marketplace credential that lasts 15 minutes (`vsce publish --oidc`). That takes vsce 4.1.0 or later: 4.0.0 had the option, but its exchange did not yet match the Marketplace's. No Marketplace token is stored anywhere: the `VSCE_PAT` secret is gone from the `registries` environment, and the token was revoked in Azure DevOps on 16 November 2026.

   **Checking the sign-in without releasing.** The release workflow's `marketplace-sign-in` job signs in with the policy and publishes nothing. It offers the latest release's VSIX, which the Marketplace already has, so vsce signs in, sees the version is there and stops before uploading. A step before it stops the job if the Marketplace lacks that version. Run it after creating or changing the policy, renaming the workflow, or changing the `registries` environment. It runs on GitHub, so any machine with a browser will do; the `gh` commands are alternatives, from an account that can administer the repository.
   1. **Let the environment admit `main`, for this check only.** **Settings › Environments › registries › Deployment branches and tags › Add deployment branch or tag rule**: ref type **Branch**, name pattern `main`. Or: `gh api -X POST repos/arrufus/lineagepilot/environments/registries/deployment-branch-policies -f name=main -f type=branch`.
   2. **Start it.** **Actions › lineagepilot-release › Run workflow**, branch `main`. Or: `gh workflow run lineagepilot-release.yml --repo arrufus/lineagepilot --ref main`. Every release job is skipped; only `marketplace-sign-in` runs.
   3. **Approve it.** The run waits at **Review deployments**: tick `registries`, then **Approve and deploy**.
   4. **Read the result.** The job passes only if its last step's log shows `Version 0.3.0 is already published. Skipping publish.`, with the latest release's version, which vsce prints after signing in. On the Marketplace, the policy's **Last used** should no longer say **Never**.
   5. **Take `main` out again**, so that only `v*` tags reach the environment: delete the rule from step 1. Or: `gh api repos/arrufus/lineagepilot/environments/registries/deployment-branch-policies --jq '.branch_policies[] | select(.name == "main") | .id'` gives its ID, and `gh api -X DELETE repos/arrufus/lineagepilot/environments/registries/deployment-branch-policies/<ID>` deletes it.

   If it fails: a refusal to deploy `main` to `registries` means step 1 is missing. `The Marketplace does not have …` means the job stopped itself before signing in. `Marketplace OIDC token exchange failed with 401` (or 403) means the policy does not match this run: compare it with the fields above. Nothing is published in any of these cases.
6. [x] **Open VSX namespace** `lineagepilot`. Done on 14 and 15 November 2026:
   - Register an Eclipse Foundation account at <https://accounts.eclipse.org/user/register>, with its **GitHub Username** set to the GitHub account you sign in to <https://open-vsx.org> with. Sign in there, then under **Settings › Profile** choose **Log in with Eclipse**, **Show Publisher Agreement** and **Agree**.
   - Generate a token under **Settings › Access Tokens**. It is shown once and does not expire. Create the namespace with it: `npx ovsx create-namespace lineagepilot`, with the token in `OVSX_PAT`. That makes you a contributor, and the namespace stays unverified until it is claimed.
   - Claim it with the namespace template at <https://github.com/EclipseFdn/open-vsx.org/issues/new/choose>. Because `lineagepilot` is not your GitHub username, say why it is yours, and show that you own the Marketplace publisher of the same name. Granted in [EclipseFdn/open-vsx.org#15712](https://github.com/EclipseFdn/open-vsx.org/issues/15712), before the first publish, so every version shows as verified.
7. [x] **Protect the new, public repository** (audit H8 and H9, LP-qy0.9). Set up on 13 November 2026, with the secrets added on 14 and 15 November. Checked as below on 19 November 2026:
   - **A GitHub environment called `registries`**, under **Settings › Environments**: add yourself as a required reviewer, allow only tags `v*` to deploy, and add the secret `OVSX_PAT`. The token lives only there, so only an approved release job can read it. The Marketplace needs no secret (item 5), and the Trusted Publishing policy names this environment, so only an approved release job can publish there either. Check that the required reviewer and the tag rule show as saved before you add a secret.
   - **Set the repository variable** `LP_PUBLISH_REGISTRIES` to `true`, under **Settings › Secrets and variables › Actions › Variables**.
   - **Rulesets**, under **Settings › Rules › Rulesets**:
     - a tag ruleset for `v*` (**Release tags**) that only you can create, update or delete: it blocks all three, and the repository admin role bypasses it;
     - a branch ruleset for `main` that blocks deletion and force pushes, requires a pull request merged with a merge commit, and requires the secret scan's `gitleaks` check, from GitHub Actions, to pass. It does not require the core, server and extension checks. Their workflows run only when their paths change, and GitHub would hold a pull request that touches none of them forever, waiting for checks that never come. Their job names (`test (ubuntu-latest, 3.13)`, `lint-and-audit`) are also shared between workflows, so a required name could be met by the wrong one. Requiring them needs one job that always runs and reports their result: until then, the `&&` in [Copying the private line](#4-merge-it-with-ci-green), step 4, is what holds them.
   - **Workflows from forks**: under **Settings › Actions › General**, require approval for workflows from fork pull requests by all outside contributors, so a stranger's pull request runs nothing until you have read it.
8. [x] **Confirm that the leaked Snowflake key was rotated** (DCS-hov, in data-capsule's tracker), as the security audit asks before a public release (LP-qy0.9). Done before the 0.2.0 release.
9. [x] **Remove the beta collaborators** from the private archive ([beta.md](beta.md#after-g1)). None are added to the new repository. Done before the 0.2.0 release.

Then **cut 0.2.0** in the new repository and approve the `registries` deployment when the run asks. `verify_release.py v0.2.0` then checks the attestations too. Done: tagged on 13 November 2026, and on both registries since 15 November. The files the Marketplace and Open VSX serve are byte-for-byte the VSIX on the GitHub release.

**Marketplace pre-releases are not used** (decided 13 November 2026). Every version is a normal release on both registries, and `vsce publish --pre-release` is not set up. Instead, 0.2.0 was marked **Preview** on the Marketplace, from `"preview": true` in `extension/package.json` (design.md §15).

**Not a Preview from 0.4.0** (decided 21 November 2026, LP-7ah). `"preview"` became `false` on 16 November 2026, in `bd290b7` ("Implementation plan for the next phase"), whose message does not mention it. So 0.3.0 was not marked Preview on the Marketplace either, though its CHANGELOG entry says "It is still a **Preview**". That entry is left as it was published. The READMEs no longer call LineagePilot a Preview, and 0.4.0's release notes say that it no longer is.

**Long-lived tokens** (security audit H4). The Marketplace job holds none (item 5). Open VSX still uses `OVSX_PAT`, which does not expire and can publish to the namespace from anywhere until it is deleted. Keep it only in the `registries` environment, and replace it at once if it may have leaked. ovsx 1.3.0, the version in `extension/package-lock.json`, also has `--oidc`, for Open VSX's own trusted publishing: check Open VSX's documentation before switching to it.

### Publishing to PyPI

**What is published.** Two packages, at the extension's version:
- `lineagepilot-core`, LineagePilot's engine and its `lineagepilot` command;
- `lineagepilot`, which has no code of its own and requires exactly that `lineagepilot-core`, so that `pip install lineagepilot` works and nobody else can take the name (D-15).

**Who publishes them.** You never upload anything to PyPI yourself. The release run builds both packages once, in `python-dists`, and attaches them to the GitHub release. After you approve the `registries` environment, its `pypi` job uploads those same files. It signs in with PyPI's trusted publishing: PyPI accepts an upload from this workflow, in this environment of the public repository, and from nothing else. So there is no PyPI token or password to store or to leak. The private repository never publishes, because it has no `registries` environment and no `LP_PUBLISH_REGISTRIES`.

#### Once, before the first release after 0.7.0

PyPI must be told to trust the release workflow before the two projects exist. That is a *pending publisher*, one for each project.

1. [ ] **Sign in to PyPI** as the account that is to own both projects: <https://pypi.org/account/login/>. PyPI requires two-factor authentication of every account that publishes.
2. [ ] **Open the publishing page:** <https://pypi.org/manage/account/publishing/>.
3. [ ] **Add the first pending publisher**, for `lineagepilot-core`. Under **Add a new pending publisher**, choose the **GitHub** tab, fill in the fields from the first column below, and click **Add**.
4. [ ] **Add the second pending publisher**, for `lineagepilot`, on the same page and in the same way, from the second column. It is a publisher of its own, because PyPI trusts a publisher for one project only. Without it, the `pypi` job publishes `lineagepilot-core` and then fails on `lineagepilot` with `invalid-publisher`: add it then, and re-run the job.

   | Field | First: `lineagepilot-core` | Second: `lineagepilot` |
   |---|---|---|
   | PyPI Project Name | `lineagepilot-core` | `lineagepilot` |
   | Owner | `arrufus` | `arrufus` |
   | Repository name | `lineagepilot` | `lineagepilot` |
   | Workflow name | `lineagepilot-release.yml` | `lineagepilot-release.yml` |
   | Environment name | `registries` | `registries` |

   **Repository name** is the public repository, `lineagepilot`, never `lineagepilot-private`: only the public one publishes. Only **PyPI Project Name** differs between the two.
5. [ ] **Check the list** under **Pending publishers**, on the same page: it shows both projects, each with `arrufus/lineagepilot`, `lineagepilot-release.yml` and `registries`.

Nothing changes on GitHub. The `pypi` job uses the `registries` environment, its reviewer and its `v*` tag rule, as the other publish jobs do, and it needs no secret.

**A pending publisher does not reserve the name.** Until the first upload, anyone can still register `lineagepilot-core` or `lineagepilot`, and then the pending publisher cannot be used. Both names were free on 1 January 2027. Cut the first release soon after these steps, and just before you push its tag (step 4 of [Cutting a release](#cutting-a-release)), check that both names are still free:

```bash
for p in lineagepilot-core lineagepilot; do curl -s -o /dev/null -w "$p %{http_code}\n" "https://pypi.org/pypi/$p/json"; done
```

Each should say `404`: PyPI has no such project yet. If either says `200`, someone has taken the name. Do not tag: the packages need another name first.

#### At each release

There is nothing extra to do:
- **Step 5 of [Cutting a release](#cutting-a-release):** `pypi` waits with `marketplace` and `open-vsx`, and the one approval of `registries` lets all three run. It uploads `lineagepilot-core`'s sdist and wheel first, then `lineagepilot`'s. Then `action-repository`, which installs the `lineagepilot-core` just published, waits for a second approval.
- **Step 6:** `verify_release.py` checks that PyPI has both projects at the version, with exactly the release's files.
- **Step 7:** check both project pages, and `pip install lineagepilot==$VERSION` in a new virtual environment.

At the first release, PyPI creates both projects, owned by the account that added the pending publishers. It turns each pending publisher into that project's trusted publisher, which the project's **Publishing** settings then list. Later releases use them as they are.

#### If `pypi` fails

- **`invalid-publisher`:** a field of a pending publisher does not match the run. Compare it with the table in step 4 above. A pending publisher cannot be edited, so remove it, add it again correctly, and re-run the `pypi` job from the run's page.
- **It stopped partway,** on a network failure for instance: re-run the job. `uv publish --check-url` skips each file PyPI already has with the same SHA-256, so it uploads only what is left.
- **Never upload other files under the same version.** PyPI never accepts a file name twice, even after the file is deleted. A wrong file is fixed by the next patch release.

### Before the first release of the action

The release run gives the GitHub Action its own public repository, `arrufus/lineagepilot-action`, because the GitHub Marketplace lists an action only from a repository of its own (D-19). The action's source and tests stay here, under `action/`. The run pushes to that repository over SSH, with a deploy key that can write to it and to no other repository.

1. [x] **Create the repository** `arrufus/lineagepilot-action`: public, empty (no README, licence or `.gitignore`; the first release writes them), with the description "What a dbt change breaks, on the pull request." Under **Settings › General**, turn off **Wikis**, **Issues** and **Projects**: the action's README sends issues to `arrufus/lineagepilot`. Done on 31 December 2026.
2. [x] **Make the deploy key**, on your own machine, with no passphrase, in a folder of its own:

   ```bash
   ssh-keygen -t ed25519 -N "" -C "lineagepilot-release" -f lineagepilot-action-deploy
   ```

   Done on 31 December 2026: its fingerprint is `SHA256:FzRs/TlPpC51Ze4f8t0VTU+Y+nR53zS97jnq/dKrHeA`.
3. [x] **Give the public half to the action's repository**: **Settings › Deploy keys › Add deploy key**, titled `lineagepilot-release`, with the contents of `lineagepilot-action-deploy.pub`, and **Allow write access** ticked. Done on 31 December 2026.
4. [x] **Give the private half to the release run**: in `arrufus/lineagepilot`, **Settings › Environments › registries › Add environment secret**, named `LP_ACTION_DEPLOY_KEY`, with the contents of `lineagepilot-action-deploy`. Then delete both files. Done on 31 December 2026: the key signed in to the repository over SSH, and both files were deleted.
5. [ ] **After the first release**, list the action on the Marketplace: in `arrufus/lineagepilot-action`, **Releases › Draft a new release**, choose the tag the run made, tick **Publish this Action to the GitHub Marketplace**, and accept the Marketplace's terms when GitHub asks. Pick the categories that fit, such as code review and continuous integration. Do the same for each later version you want the Marketplace to show.

If the first `action-repository` job fails with `Permission denied (publickey)`, the secret or the deploy key is missing, or the key cannot write: correct it and re-run the job.

### Publishing the source

Done once, on 13 November 2026, to create the public repository. Later releases reach it by [Copying the private line](#copying-the-private-line) instead.

The new repository gets `main` only, with every commit rewritten so that:
- the five folders that held copies of dbt-labs/jaffle-shop are gone from all of history, not just from the latest commit (LP-0tf);
- every author and committer address is the GitHub noreply address.

The `v0.1.1` tag and its release stay in the private archive. The first release in the new repository is 0.2.0.

1. **Point this clone at the archive first.** Once the new repository takes the name `arrufus/lineagepilot`, a clone whose `origin` still says that name would push to it, and this clone's history holds the jaffle-shop files. So, straight after renaming:

   ```bash
   git remote set-url origin https://github.com/arrufus/lineagepilot-private.git
   ```

   Work on the public repository from a fresh clone of it, never from this one.

2. **Make the filtered copy**, from a clone of `main` alone in an empty folder. The mailmap is built from the history itself, so no address is written here:

   ```bash
   WORK=$(mktemp -d) && cd "$WORK"
   git clone --no-local --single-branch --branch main --no-tags \
     https://github.com/arrufus/lineagepilot-private.git lineagepilot
   cd lineagepilot
   git log --format='%ae%n%ce' | sort -u \
     | grep -v -e '@users\.noreply\.github\.com$' -e '^noreply@github\.com$' \
     | sed 's/.*/Rotimi Ademola <30685928+arrufus@users.noreply.github.com> <&>/' > ../mailmap
   uvx --from git-filter-repo git-filter-repo --force --mailmap ../mailmap --invert-paths \
     --path fixtures/jaffle-shop/ \
     --path packages/core/tests/fixtures/dbt/jaffle-1.12/ \
     --path packages/core/tests/fixtures/dbt/jaffle-fusion-2.0/ \
     --path spikes/s2-parse-perf/tests/fixtures/jaffle-1.12/ \
     --path spikes/s2-parse-perf/tests/fixtures/jaffle-fusion-2.0/
   ```

   `noreply@github.com` is left alone: it is GitHub's own address, as committer of commits made on github.com.

3. **Check it before pushing.** Each of these must print what its comment says:

   ```bash
   git log --all --format= --name-only | grep -c -i -E 'jaffle-shop/|jaffle-1\.12/|jaffle-fusion-2\.0/'   # 0
   git log --all --format='%ae%n%ce' | sort -u                     # only noreply addresses
   git log --all -p --format='%an %ae %cn %ce %B' \
     | grep -c -F -f <(sed -E 's/.*<([^>]*)>$/\1/' ../mailmap)     # 0: no old address in any file or message
   git tag | wc -l                                                 # 0
   git status --short && git log --oneline -1                      # clean, at the tip of main
   ```

4. **Push `main`, and nothing else.** Pushing a `v*` tag starts the release workflow, so no tag goes until the repository is ready for 0.2.0:

   ```bash
   git remote add origin https://github.com/arrufus/lineagepilot.git
   git push -u origin main
   ```

5. **Work on the public repository only from a fresh clone of it**, with the noreply address set in it (step 3 of the checklist above), never from a private clone.

This was rehearsed on 13 November 2026 on a scratch copy: all 75 commits survived, no jaffle-shop path and no personal address remained, and `v0.1.1`'s tagger was mapped too (the steps above leave tags out altogether).

---

## Building a VSIX to test locally

```bash
cd extension
npm ci --ignore-scripts && npm rebuild esbuild   # as CI: esbuild's install script only
python scripts/bundle_libs.py          # the pure-Python libraries, from requirements.lock with hashes
npm run package                        # also builds the sample project and THIRD_PARTY_NOTICES.md
SOURCE_DATE_EPOCH=$(git log -1 --pretty=%ct) python scripts/normalise_vsix.py dist/lineagepilot.vsix
python scripts/check_vsix.py dist/lineagepilot.vsix --release
code --install-extension dist/lineagepilot.vsix
```

What the VSIX holds:
- the bundled extension: its three views (Lineage, Pipelines and Consumers), and the graph and review pages;
- the language server and its pure-Python libraries;
- the walkthrough's pages;
- the sample project, built from `fixtures/impact-shop` by `scripts/build_sample.py`;
- `LICENSE`, the changelog, and `THIRD_PARTY_NOTICES.md`, with the licence of every npm and Python package it carries code from.

`scripts/third_party_notices.py` fails the build if a package's licence is not on its allowed list, so shipping a new licence is a deliberate decision. `scripts/check_vsix.py` fails if the VSIX carries a pip `direct_url.json`, which records the build machine's paths.

CI audits the npm dependencies in two steps. `npm audit --omit=dev --audit-level=high` covers what ships. `scripts/npm_audit_gate.py` covers the rest of the tree: it fails on a high advisory in the tools that build and publish the VSIX (vsce, ovsx, esbuild), and on a critical one in the test tools. Moderate and low advisories are listed in the log, not gated.

An advisory over its gate that has no fix can be accepted in the script's `ACCEPTED`, with why and until when. An accepted advisory is still listed, marked `acc`. It fails again after its date, or if it reaches what ships or turns up in another package. One is accepted now, until 1 February 2027: GHSA-fc5q-39xc-vjpf, a ReDoS in picomatch (every version to 4.0.7, none patched), which vsce and ovsx reach through tinyglobby. It needs a glob pattern the attacker chooses, and the release tools only use the patterns in this repository's `.vscodeignore` and `package.json`. When a patched picomatch is published, update the lockfile and remove the entry.

---

## CI on runners of your own

When GitHub's own runners cannot be used, as when the account's Actions budget is spent, CI can run on self-hosted runners registered to the private repository. The repository variable `RUNNER` chooses. Unset, every job runs on GitHub's runners, as described above. Set to a runner label, such as `self-hosted`, every job of the core, server, extension, secret-scan and drift workflows runs on a runner with that label.

```bash
gh variable set RUNNER --body self-hosted --repo arrufus/lineagepilot-private   # our runners
gh variable delete RUNNER --repo arrufus/lineagepilot-private                   # GitHub's again
```

While it is set:

- **Each test matrix runs once for each Python, on the runner.** Windows is not run, and neither is the server's Windows memory watch. If the runners are Macs, Linux is not run either.
- **uv's own Pythons are used**, kept in each runner's tool cache (`.github/actions/own-runner`). setup-python is not used, because its macOS installers need `sudo`. The machine's own Pythons are not used either, because one may have packages installed and the end-to-end tests need an interpreter with none.
- **gitleaks's macOS binary is checked** against its own pinned SHA-256.
- **The extension's test jobs take the build from the Actions cache**, not from an artifact, and a log or coverage upload that fails does not fail its job. The cache is free up to 10 GB, apart from the artifact storage quota, which can be full when the budget is.
- **The release workflow's own jobs, and S1's, stay on GitHub's runners.** The workflows a release calls follow `RUNNER`, so a release made while it is set builds its VSIX on the runner. Delete the variable before tagging to build it on Linux, as [Cutting a release](#cutting-a-release) describes.

A runner of your own runs each job as the user who started it, with that user's files in reach. So:
- Register it to the private repository only.
- Never set `RUNNER` in the public repository: a pull request there may come from anyone.

Each runner takes one job at a time, so register several for a pull request's jobs to run side by side. A runner started with `./run.sh` stops with its terminal. `./svc.sh install` and then `./svc.sh start`, in the runner's folder, make it a service that starts at login. A machine that sleeps runs nothing.
