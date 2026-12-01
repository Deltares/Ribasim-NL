# AGENTS.md

## Goal

Build and maintain a reproducible [DVC (Data Version Control)](https://dvc.org/) pipeline that turns source data and Python code into a nationwide [Ribasim](https://github.com/Deltares/Ribasim) schematization.

## Working agreements

- Use Pixi for commands and dependencies.
- Only support the Python and dependency versions in the lockfile; do not use compatibility features such as `from __future__ import annotations`.
- In a new git worktree, run `pixi run setup-worktree` before running stages or model runs. It shares the `.env` credentials and DVC cache of the main checkout and installs the Ribasim core, without pulling data. Do not run `pixi run install` in a worktree: it points the git hooks, which all worktrees share, to that worktree.
- Define reproducible stages in `dvc.yaml`, with complete inputs and outputs. Stages depend on their scripts, and on the `src/ribasim_nl/ribasim_nl` package as a whole, since every stage imports most of it.
- Run only the smallest relevant DVC stage while developing. Do not run complete reproductions unless asked; they are started manually, locally with `pixi run repro-local` or on SLURM with `repro.sh`.
- Follow `docs/dev/pull-requests.qmd` for the full runs of pull requests. In short: `dvc.lock` on main is the latest reproduced state and may lag the code. Push the outputs of every committed run. When main's `dvc.lock` changed since the base of a run, keep main's `dvc.lock` and `data/Rijkswaterstaat/metrics/lhm_coupled.json` together, without rerunning, also if git merges them cleanly; never combine two runs by hand. Catch-up runs on main, `pixi run repro-main`, record the merged pull requests. To start one right away, like the nightly timer does, run `systemctl --user start --no-block ribasim-nl-repro-main`; it opens the pull request, publishes the model viewer preview and the figures of the docs, and describes the run. To redo a run of main with all stages, see `docs/dev/pull-requests.qmd`. Describe the effect of a run with the `describe-run` skill.
- Pull requests are squash merged. In a stack, once the pull request below is merged, replay only the commits of the next one on main, with `git rebase --onto origin/main <head commit of the merged pull request>` and `git push --force-with-lease`; do not merge main into it. If that conflicts in `dvc.lock`, keep main's, as above.
- Run `pixi run check` before finishing; it includes Ruff linting and formatting, and ty type checking.
- Add tests for new behavior where practical.
- Add type hints and concise docstrings to new Python code.
- Use defensive programming: validate inputs and invariants, and assert assumptions close to where they are made.
- Add reusable model-wide checks to `ribasim_nl.validation.validate_model`, with regression tests.
- Strive for DRY (don't repeat yourself) code without introducing unnecessary abstractions.
- Keep changes focused and maintainable; reuse existing repository patterns.
- This repository is public, but the code is not used outside this repository. Backward compatibility is not required, so prefer clear improvements over preserving obsolete APIs.

## Local improvements

- Keep the pipeline simple and general. For a model that is wrong in one place, look for a fix in this order:
  1. Source data that has it right: a newer delivery or version.
  2. A rule for all places like it, when there are several.
  3. A correction of that place, as data or a line in an existing place: the fix script, edit files and feedback forms of the authority, the user data of the main water system, the tables at the top of `koppelen`.
- The first two change more of the model than the issue asks for. That is fine: describe the effect with the run.
- Do not add a script, function or data layer for a single place.
- If the source data lacks it, say in the pull request what is missing and who delivers it: with that delivery the pipeline should get it right without help.
- Leave out refinements that do not change the results. The steps that an issue prescribes are a suggestion: when they need more than this, propose the simpler alternative first.

## Model conventions

- Node IDs in the coupled LHM model, and in the model viewer, are the `waterbeheercode` of the authority (`ribasim_nl.aquo`) times 100 000 plus the node ID in the model of that authority. For instance, 203892 is node 3892 of Wetterskip Fryslân. Fix an authority's nodes in its own stages where possible, rather than in `koppelen`.
- Scripts, edit files and feedback forms refer to nodes by their key, the node column `meta_key`, and never by node ID: `n = model.node_id` right after the model is read, and `NodeKey(authority, key)` in the coupled model. A key follows from the source data. A node that a script or model edit adds gets the next free node ID, never a chosen one; give it a readable key if it is referred to later. Find the key of a node ID of an older model, as in an issue, with `pixi run node-key`. See `docs/dev/node-keys.qmd`.
- Code that numbers nodes, links and basin areas gives the same IDs on every run, with any library version or CPU: sort with `kind="stable"`. See `docs/dev/reproducing-models.qmd`.
- Analyse model behavior with the results of the latest coupled run in `data/Rijkswaterstaat/runs/lhm_coupled/results` before changing the model; a new coupled run takes about 2.5 hours.
