# Coding Standards — OSGB Grids Plus

Judgement-call standards for `/code-review`. Mechanical rules are enforced deterministically by `tests/test_macros.py` and `.github/workflows/ci.yml`.

## SQL & Geospatial Code
- **No string-mutating SQL templates:** Pass macro or column names cleanly and interpolate `{macro}(x, y)` rather than mutating SQL strings with `.replace('x', ...)`.
- **Self-contained SQL macros:** Every BNG coordinate macro (`bng_100km`..`bng_1km`) must map *any* `(x, y)` coordinate inside a tile to that tile's reference via integer floor division — never rely implicitly on caller step alignment.
- **No dead columns in CTEs:** Drop diagnostic columns (e.g. `zone`) from intermediate SQL tables if no downstream query reads them.
- **Keep asset splits consistent across docs and CI:** When splitting or adding a built output, update `pipeline_common.RELEASE_ASSETS` first, then check every consumer summary (`README.md` overview, usage examples and build steps, `llms.txt`, `docs/DATA_MODEL.md`), verify prerequisites on remote SQL snippets (`httpfs`/`spatial`), and confirm release notes and diff tables include the new asset.

## Python CLI Scripts
- **Single locked environment:** Keep all dependencies in `pyproject.toml` + `uv.lock` (no `# /// script` PEP 723 sandboxes); keep repo-root CLI scripts runnable via `uv run <script>.py` from repo root.
- **Deduplicate shared I/O and ingestion helpers:** Share one helper across branches for repeated patterns (e.g. `force` vs cached staging, single-request vs ObjectID-chunked FeatureServer fetches, atomic temp-file Parquet writes, or SHA-256 verification assertions).
- **Derive catalog metadata from the catalogue and manifests:** Read **Release Asset** definitions, filenames, keys, licence labels and titles (`LICENCE_DEFS`, `asset_licence_label()`), **Grid Tile** resolutions, schemas, and mirror routing from `pipeline_common.py` (`RELEASE_ASSETS`, `GRID_RESOLUTIONS`); read URLs, CRS, build metadata licences, and upstream source lists from `manifest.json` and `enrichment_snapshots.json` instead of hardcoding copies.
- **Test new CLI flags:** When adding or modifying `argparse` options, add a unit test exercising `main()` with those flags.
- **Update `CHANGELOG.md` for user-facing changes:** Code, CLI, schema, licensing, metadata, workflow, or data-contract changes get a `What changed` / `Why` entry under `## Unreleased` in `CHANGELOG.md` (skip routine monthly boundary syncs and internal refactors).
- **Keep workflow and PR-guide hydration aligned with verifier gates:** When tightening preconditions in `verify_pipeline.py`, check snapshot hydration and metadata generation in `.github/workflows/release.yml`, `.github/workflows/monthly-boundary-sync.yml`, and `ci_helpers/ci_reporting.py` (`render_pr_body()` Option 2).
- **Harden verifier checks at the trust boundary:** Verify SHA-256 digests before parsing binary or Parquet files in DuckDB, and strip whitespace before deny-list comparisons.
- **Explicit shortcuts:** Any deliberate shortcut with a known limit carries a one-line comment: `shortcut: <the limit>, <when to upgrade>`.
