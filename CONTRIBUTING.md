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

`uv sync --dev` installs the locked dependencies from `pyproject.toml` and `uv.lock`, including test, lint, and type-checking tools (add `--group publish` to include `huggingface_hub` for Hugging Face mirror sync, matching CI). The second command activates the pre-commit hook that runs `ruff check`, `ruff format --check`, and `ty check` before each commit.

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

## Writing changelogs, PR summaries, and release notes

Use short, active sentences (STE-80) and canonical terms from [GLOSSARY.md](GLOSSARY.md) so humans can review changes quickly. Group related changes under a plain heading with two bullets:

- **What changed:** State the concrete change (files, behaviour, or outputs).
- **Why:** State the significance, problem solved, or benefit to users and maintainers.

Apply this format to [CHANGELOG.md](CHANGELOG.md), pull request descriptions, and human-facing notes. Keep [docs/FIELD_NOTES.md](docs/FIELD_NOTES.md) on its own five-section engineering template.

Keep software history separate from data releases:

- **`CHANGELOG.md` (project and pipeline):** Human-curated entries for code, schema, licensing, metadata, workflow, and data-contract changes. Do not copy routine monthly boundary refreshes into `CHANGELOG.md`.
- **GitHub Releases (data release notes):** Automated by `ci_sync.py publish-release` for each **CalVer** (`YYYY.0M.MICRO`) dataset release. Reports what changed in the data vs the previous **Latest** release (or notes a rebuild/metadata update), lists all assets with sizes, SHA-256 digests, URLs, and licences, and links back to `CHANGELOG.md` for code changes.

## Completion gates

Match the gates in [AGENTS.md](AGENTS.md):

1. `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, and `uv run pytest` pass.
2. `uv run verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green. This requires a local built output directory (`dist/`), cached boundaries (`data/cache/`), or downloaded release assets.
3. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
4. `docs/FIELD_NOTES.md` has a telemetry-backed entry appended for epics, milestones, or changes that meaningfully alter built outputs, schema, or performance.

Every issue requires gate 1. Non-behavioural refactors also require gate 2 verification when local outputs exist; they do not need a rebuild, manifest update or `docs/FIELD_NOTES.md` entry. Epic or milestone completion, changes to `dist/` outputs, or behavioural changes to `build_grids.py`, `build_bridge.py`, or `verify_pipeline.py`, require all four gates.

Check off each `- [ ]` acceptance criterion in the issue body when it passes. Use the close procedure in [docs/agents/issue-tracker.md](docs/agents/issue-tracker.md) only when the user asks to close the issue or merge the branch.

## External and AI-assisted pull requests

- **AI-assisted contributions:** AI-assisted pull requests are welcome if you review and test the changes yourself. Disclose any AI tools in the pull request description. List the checks you ran.
- **Field notes:** External pull requests for bug fixes do not need a [docs/FIELD_NOTES.md](docs/FIELD_NOTES.md) entry. Put local benchmark notes in the pull request description unless an issue asks for a field notes update. If you add an entry, follow the five-section template at the top of [docs/FIELD_NOTES.md](docs/FIELD_NOTES.md).
- **Contributor credit:** Merged commits keep the contributor as Git author. [CHANGELOG.md](CHANGELOG.md) credits external pull requests inline on the entry heading (eg ``(`#51`, PR `#59` by `@handle`)``). [CITATION.cff](CITATION.cff), [LICENSE](LICENSE) and [NOTICE](NOTICE) remain reserved for primary authors and upstream data licences.
