# Contributing to OSGB Grids Plus

Thanks for helping improve OSGB Grids Plus. This repository follows an issue-first workflow.

## Before you start

- Search [existing issues](https://github.com/charlesroper/OSGB_Grids_Plus/issues) before opening a new one.
- Open or claim an issue describing the bug or change before writing code. Discuss larger changes first so we can agree the approach.
- Use the issue templates for bug reports and new enrichment **Domain** requests. Report security vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## Set up a development environment

Install Python 3.14 and [`uv`](https://docs.astral.sh/uv/), then run these commands from the repository root:

```bash
uv sync --dev
git config core.hooksPath .githooks
```

`uv sync --dev` installs the locked dependencies from `pyproject.toml` and `uv.lock`, including test, lint, and type-checking tools. The second command activates the pre-commit hook that runs `ruff check`, `ruff format --check`, and `ty check` before each commit.

Keep dependencies in `pyproject.toml` and `uv.lock`; do not add PEP 723 script headers to repository scripts. Run the flat CLI scripts from the repository root with `uv run <script>.py`.

## Run checks

Target fast tests while developing:

```bash
uv run pytest -k <test>
```

Run the full test suite and workflow lint before opening a pull request:

```bash
uv run pytest
uvx --from actionlint-py actionlint
```

Run the `actionlint` command after changing files in `.github/workflows/`.

## Completion gates

Match the gates in [AGENTS.md](AGENTS.md):

1. `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, and `uv run pytest` pass.
2. `uv run verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green. This requires a local built output directory (`dist/`), cached boundaries (`data/cache/`), or downloaded release assets.
3. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
4. `docs/FIELD_NOTES.md` has a telemetry-backed entry appended for epics, milestones, or changes that meaningfully alter built outputs, schema, or performance.

Every issue requires gate 1. Non-behavioural refactors also require gate 2 verification when local outputs exist; they do not need a rebuild, manifest update or `docs/FIELD_NOTES.md` entry. Epic or milestone completion, changes to `dist/` outputs, or behavioural changes to `build_grids.py`, `build_bridge.py`, or `verify_pipeline.py`, require all four gates.

Check off each `- [ ]` acceptance criterion in the issue body when it passes. Use the close procedure in [docs/agents/issue-tracker.md](docs/agents/issue-tracker.md) only when the user asks to close the issue or merge the branch.
