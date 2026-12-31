# AGENTS.md — OSGB Grids Plus

British National Grid (`EPSG:27700`) dataset generator and geospatial pipeline built on DuckDB, Terrio, and GitHub Actions.

## Navigation Pointers
- **Domain vocabulary & canonical terms:** read `GLOSSARY.md`.
- **Contributor workflow, `CHANGELOG.md` vs data release notes split (`What changed` / `Why`), and completion gates:** read `CONTRIBUTING.md`.
- **Schemas, DuckDB pragmas, CRS & spatial predicates:** read `docs/DATA_MODEL.md`.
- **Mechanical guardrails (banned GDAL calls, workflow process substitution, root-`*.py` CLI-script registration, and single Release Asset catalogue):** enforced by `tests/test_macros.py`.
- **Architecture decisions (ADRs):** read `docs/adr/`.
- **DuckDB spatial gotchas, spatial joins, subdivision, SVG inspection, `curl` / GitHub Release uploads, browser previews, DuckDB Shell links, or UK upstream URLs:** read `docs/RUNBOOK.md`.
- **Code review standards (judgement calls):** read `CODING_STANDARDS.md`.
- **Milestone engineering journal:** append telemetry-backed entries to `docs/FIELD_NOTES.md`.

## Setup
- Run `uv sync --dev` (add `--group publish` for Hugging Face mirror sync, matching CI) after pulling or changing `pyproject.toml` or `uv.lock`.
- Activate the repository hooks once per clone: `git config core.hooksPath .githooks`.
- Lint workflows with `uvx --from actionlint-py actionlint` after editing `.github/workflows/`.
- Before running full builds on a constrained host, check available memory with `free -h`; the data pipeline can need more memory than small containers provide.

## Scope & Licensing
- **Geography & Licence:** Great Britain (`england`, `wales`, `scotland`) in `EPSG:27700` across the **Great Britain 12NM Extent**. Pipeline code is `MIT`, compiled and derived datasets are `CC-BY-4.0`, and upstream boundary data retains its upstream licence (`OGL-UK-3.0` or `GPL-3.0-only`) declared per entry in `enrichments.toml` (see `README.md` and `NOTICE`).

## Runnable Scripts
- `pipeline_common.py` — non-runnable shared helper holding `WorkspacePaths`, DuckDB pragmas, atomic I/O and hashing helpers, SPDX/bridge-target/formatting helpers, and the canonical **Release Asset**, **Grid Tile** resolution, schema, and GeoPackage index catalogue.
- `boundary_snapshots.py` — non-runnable shared helper owning the **Boundary Snapshot** registry parser, snapshot index, hydration store with its downloader seam, and CRS/vertex validation.
- `github_adapter.py` — non-runnable shared GitHub Releases & Issues adapter used by the pipeline scripts.
- `geopackage.py` — non-runnable shared GeoPackage packaging helper for atomic builds, layers, OGC attributes/indexes, JSON metadata, and the `terrio` → `sqlite3` fallback.
- `ci_helpers/` — non-runnable internal package behind `ci_sync.py`, with `ci_reporting.py` (STE-80 reports and diffs), `release_packaging.py` (metadata and **CalVer** releases), and `hf_mirror.py` (Hugging Face mirror sync).
- `fetch_boundaries.py` — fetch GB 12NM boundaries and build the subdivided GeoParquet cache.
- `build_grids.py` — generate the seven **Grid Tile** layers and `dist/osgb_grids.gpkg`.
- `fetch_enrichments.py` — fetch, repair, and subdivide **Domain** **Boundary Snapshots**.
- `build_bridge.py` — build the offline **Administrative Bridge** and GeoPackage attributes table.
- `verify_pipeline.py` — verify CRS, schemas, parity, snapshot hashes, and manifest hashes.
- `check_upstream.py` — probe upstream endpoints for boundary changes.
- `build_cartography.py` — regenerate SVG preview maps in `docs/assets/`.
- `build_site.py` — render the static GitHub Pages landing site and assemble `_site/`.
- `benchmark_subdivide.py` — benchmark raw versus subdivided spatial joins.
- `ci_sync.py` — CI helpers for staging promotion, **CalVer** releases, Hugging Face mirror sync, PR summaries, and alerts.

## Testing Loop
- During TDD iterations, target individual tests with `uv run pytest -k <test>` (stays under 10s); run `uv run pytest` in full before completing a change.

## Issue Completion Gate
Every issue requires gate 1. Non-behavioural refactors and I/O-safety or verifier-only fixes also require gate 2 verification when local outputs exist; they do not need a rebuild, manifest update, or `docs/FIELD_NOTES.md` entry. Epic or milestone completion, or changes that alter built `dist/` outputs, schemas, or performance, require all four gates:
1. `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, and `uv run pytest` pass.
2. `uv run verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green. Requires a local built output directory (`dist/`), cached boundaries (`data/cache/`), or downloaded release assets.
3. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
4. `docs/FIELD_NOTES.md` has a telemetry-backed entry appended for epics, milestones, or changes that meaningfully alter built outputs, schema, or performance (see the entry template at the top of `docs/FIELD_NOTES.md`).

For user-facing code, CLI, schema, licensing, metadata, workflow, or data-contract changes (not routine monthly boundary syncs or test-only edits), also add a `What changed` / `Why` entry under `## Unreleased` in `CHANGELOG.md` (see `CONTRIBUTING.md`).

Check off each `- [ ]` acceptance criterion in the issue body and latest `## Agent Brief` comment before closing or merging. Run the close procedure in `docs/agents/issue-tracker.md` only when the user asks to close the issue or merge the branch. Pushing `main` with a `manifest.json` edit triggers `.github/workflows/release.yml` and publishes a live `Latest` **CalVer** release immediately.

## Agent skills

### Issue tracker

Issues, specs, and external PR review/merge procedures are tracked in `charlesroper/OSGB_Grids_Plus` via `gh`; read issues with `gh issue view <n> --json number,title,body,labels,comments` or REST. See `docs/agents/issue-tracker.md`.

### Triage labels

Default canonical triage labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` and `docs/adr/` at the repo root). See `docs/agents/domain.md`.
