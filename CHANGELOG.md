# Changelog

All notable changes to OSGB Grids Plus are recorded here using bare **CalVer** tags (`YYYY.0M.MICRO`). Each entry uses **What changed** and **Why** in short, plain sentences with canonical terms from [GLOSSARY.md](GLOSSARY.md). For engineering benchmarks and tradeoffs, see [docs/FIELD_NOTES.md](docs/FIELD_NOTES.md).

## Unreleased

### Use atomic writes for boundary fetch and build outputs and verify OS MD5 (`#49`)

- **What changed:** Added shared `atomic_output_path()`, `copy_parquet_atomic()`, and `md5_file()` helpers in `pipeline_common.py` (with cleanup in `atomic_write_text()`). `fetch_boundaries.py` now downloads the OS Boundary-Line archive to a sibling temp path, verifies its MD5 against the OS API before atomic replacement, and writes extracted GeoPackage, converted Parquets, subdivided boundary cache, and `boundary_sources.json` atomically. `build_grids.py`, `build_bridge.py`, and `build_cartography.py` now write grid Parquets, `manifest.json`, and staged/optimised SVGs atomically via temporary paths with cleanup on failure. Added failure-simulation tests across `tests/test_fetch_boundaries.py`, `tests/test_build_grids.py`, `tests/test_bridge.py`, and `tests/test_cartography.py`.
- **Why:** Prevents interrupted downloads, checksum mismatches, failed conversions, or build crashes from corrupting or overwriting previous valid local caches and outputs.

### Always download boundary cache in sync PR reviewer commands (`#48`)

- **What changed:** `ci_helpers/ci_reporting.py` (`render_pr_body()`) now renders an unconditional `mkdir -p` and download of `gb_12nm_subdivided.parquet` and `boundary_sources.json` before `uv run build_grids.py` (from the **Staging Release** when changed and `boundaries-cache` otherwise), downloads changed **Domain** **Boundary Snapshot** files from the **Staging Release**, hydrates unchanged **Domains** and intact snapshots from `boundaries-cache`, and runs `uv run ci_sync.py generate-metadata` before `uv run verify_pipeline.py`. Added changed and unchanged boundary-cache tests in `tests/test_ci_reporting.py`.
- **Why:** Prevents Option 2 local verification commands in Domain-only monthly sync pull requests from failing on clean clones where `data/` and `dist/` do not exist.

### Detect GeoPackage Domain registry changes in upstream probe (`#47`)

- **What changed:** `check_upstream.py` now compares each GeoPackage **Domain**'s `source`, `layers`, and `where` filter in `enrichments.toml` against its recorded `sources` entry in `enrichment_snapshots.json`, flagging mismatches as `changed=True` with status `config_changed` and expected-versus-recorded detail while keeping OS Boundary-Line MD5 checks intact. Added unit tests in `tests/test_check_upstream.py`.
- **Why:** Prevents edits to a GeoPackage **Domain**'s layer list, `where` filter, or source from being reported as unchanged when the upstream OS Boundary-Line MD5 has not changed.

### Require intact Boundary Snapshots and vice-county boundaries in verification (`#46`)

- **What changed:** `BoundarySnapshotStore.validate_intact_snapshot()` and `verify_pipeline.check_boundary_snapshots()` now require every configured **Domain**'s intact **Boundary Snapshot** to exist, be non-empty, carry `EPSG:27700` CRS metadata, and match its recorded SHA-256 hash in `enrichment_snapshots.json`. `verify_pipeline.check_vice_county_gpkg()` now requires the `vice_county` boundaries Parquet to exist and match the GeoPackage polygon row count. `.github/workflows/release.yml` and `.github/workflows/monthly-boundary-sync.yml` now hydrate missing intact snapshots from `boundaries-cache` before verification. Added tests in `tests/test_verify_pipeline.py` and `tests/test_ci_sync.py`.
- **Why:** Prevents missing, empty, or stale intact **Boundary Snapshots** and missing vice-county boundary inputs from bypassing verification without contacting upstream UK agency servers during release rebuilds.

### Include national parks bridge SVG in cartography verification (`#57`)

- **What changed:** `check_cartography_outputs()` in `verify_pipeline.py` now generates and validates `national_parks_bridge.svg` alongside `gb_overview.svg` and `coastal_hectad_inset.svg` for valid XML, `viewBox`, and size between 1 KB and 100 KB. Added synthetic cartography verification tests in `tests/test_cartography.py` covering valid, oversized, malformed, and missing-`viewBox` bridge SVGs.
- **Why:** Prevents an oversized, malformed, or stale `national_parks_bridge.svg` from passing verification.

### Require per-output licences in manifest verification (`#56`)

- **What changed:** `check_manifest_hashes()` in `verify_pipeline.py` now requires a non-empty `licence` on every `manifest.json` output, requires `GPL-3.0-only` on `vice_county` outputs, and forbids `GPL-3.0-only` on all other outputs. Updated `tests/test_verify_pipeline.py` to test missing, empty, wrong GPL, and permissive-GPL cases.
- **Why:** Prevents manifest licensing metadata from disappearing silently or mislabelling permissive **Release Assets** as `GPL-3.0-only`.

### Fail when `update_manifest()` has no manifest (`#55`)

- **What changed:** `update_manifest()` in `build_bridge.py` now raises `FileNotFoundError` when `manifest.json` is absent instead of returning silently. Added regression tests for both `update_manifest()` and the `build_bridge.py` CLI in `tests/test_bridge.py`.
- **Why:** Prevents local `build_bridge.py` runs from printing `Updated manifest.json` and exiting `0` when no manifest was written.

### Ignore sync metadata and SVGs in Pages push trigger (`#52`)

- **What changed:** `.github/workflows/pages.yml` now lists `manifest.json`, `enrichment_snapshots.json`, `datapackage.json`, and `docs/assets/*.svg` under `on.push.paths-ignore`. Updated workflow contract tests in `tests/test_build_site.py` to verify sync-only pushes do not trigger a push deploy while site-source pushes still do.
- **Why:** Prevents merged Monthly Boundary Sync pull requests from deploying GitHub Pages with new manifest metadata and the old **Latest** release tag before `release.yml` finishes.

### Derive copyright attribution year from build timestamp (`#54`)

- **What changed:** `pipeline_common.upstream_attribution()` now accepts `built_at` and derives the Crown copyright year from the UTC build timestamp instead of hardcoding `2026`. `build_grids.py` and `build_bridge.py` pass their build timestamp into Parquet and GeoPackage attribution metadata, and `build_cartography.py` accepts `--built-at` and uses the same year rule for all three SVG footer attributions. `.github/workflows/monthly-boundary-sync.yml` captures one UTC `BUILT_AT` timestamp and passes `--built-at "$BUILT_AT"` to all three build commands. Added tests and a mechanical guardrail preventing hardcoded `2026` attribution strings.
- **Why:** Ensures builds in future years publish the correct attribution year while keeping deterministic release rebuilds byte-identical across year boundaries.

### Pin `svgo@4.1.0` in cartography (`#50`)

- **What changed:** `build_cartography.py` now invokes `npx --yes svgo@4.1.0` via `SVGO_PACKAGE` instead of an unpinned `svgo` package. Added unit and guardrail tests in `tests/test_cartography.py` and `tests/test_macros.py` asserting the exact version pin, SVG ID/class/description preservation, and 100 KB size budget.
- **Why:** Prevents unpinned npm package updates from altering generated preview SVGs or running unreviewed code during Monthly Boundary Sync runs.

### Report monthly sync crashes as failed (`#45`)

- **What changed:** `.github/workflows/monthly-boundary-sync.yml` now initializes `/tmp/sync/state.env` and the `always()` step summary fallback to `STATUS=failed`, and writes `STATUS=no_changes` only after a clean probe finds no upstream changes. The summary step also overrides `STATUS` to `failed` if the probe step does not succeed or the rebuild step fails or is cancelled. Updated the `failed` summary headline in `ci_helpers/ci_reporting.py` and added workflow contract tests in `tests/test_ci_sync.py`.
- **Why:** Prevents crashes in `check_upstream.py`, rebuild steps, or verification from producing a misleading `no_changes` step summary.

### Verified Promotion, deterministic CalVer releases and transactional snapshots (`#37`)

- **What changed:** `manifest.json` now records `boundary_cache.boundary_sources_sha256`, and `verify_pipeline.py` checks it. `build_grids.py` and `build_bridge.py` accept `--built-at` and derive the `YYYY.0M` version and GeoPackage timestamps from it. `ci_sync.py promote-staging` validates staged **Release Assets** against checked-out `main` metadata before upload. It skips unchanged assets, ignores extra staged files and deletes the **Staging Release** on success; `ci_sync.py cleanup-staging` deletes it when an unmerged sync pull request closes. Snapshot publishing uploads the intact snapshot, subdivided snapshot and index file for each **Domain** before replacing local files. `release.yml` promotes before it rebuilds with committed `built_at`, then generates tag-pinned metadata and runs `verify_pipeline.py` and `check-release-drift`. It creates a draft release and marks it published and **Latest** only after all uploads succeed. A failed upload deletes the draft release and tag. Root `manifest.json` and `datapackage.json` are regenerated for the new contract.
- **Why:** Stale staged files, partial snapshot uploads, non-deterministic rebuilds and mutable release descriptors can no longer break checksums or expose incomplete **Latest** releases. Root metadata matches the **Latest** release files exactly, while each pinned **CalVer** release keeps verifiable metadata and checksums.

### Bounded GeoPackage attribute imports (`#51`, PR `#59` by `@rishikrrontala-bot`)

- **What changed:** The `sqlite3` fallback in `geopackage.py` (`GeoPackageBuilder.add_attributes()`) now streams Parquet rows from DuckDB in batches of 8,192 inside a single transaction.
- **Why:** Large **Administrative Bridge** tables no longer need to fit in memory as Python rows when Terrio cannot convert them.

### GeoPackage metadata declarations and `osgb_grids.gpkg` metadata (`#36`)

- **What changed:** `geopackage.set_metadata()` now declares the `gpkg_metadata` extension with two `gpkg_extensions` rows for `gpkg_metadata` and `gpkg_metadata_reference`, so `osgb_vice_counties.gpkg` passes `terrio.validate_gpkg`. `build_bridge.py` now writes dataset metadata for `osgb_grids.gpkg` (`CC-BY-4.0 + OGL-UK-3.0` licence label, `CC-BY-4.0` licence URL, combined upstream attribution, version, and no `source`) and human-readable `gpkg_contents` identifiers and descriptions for `bng_admin_bridge`; `build_grids.py` adds layer identifiers and descriptions for the seven **Grid Tile** layers. `verify_pipeline.py` checks dataset metadata on both GeoPackages and runs `terrio.validate_gpkg`.
- **Why:** Both desktop GeoPackages are self-describing and pass OGC metadata validation, so GIS users and scripts can identify layers, licences, and provenance directly from each file.

### Catalogue-derived CI helper Markdown (`#35`)

- **What changed:** Updated CI helper Markdown in `ci_helpers/ci_reporting.py`, `ci_helpers/release_packaging.py`, and `ci_helpers/hf_mirror.py` to derive **Grid Tile** resolutions, licence labels, licence titles, and **Release Asset** filenames from `pipeline_common.py`. Reworded the Term Key **Grid Tile** line to canonical equal-area wording without "square", and derived Hugging Face Dataset Card resolution ranges, licence strings, and GeoPackage filenames from the catalogue.
- **Why:** Keeps pull request bodies, release notes, and Hugging Face Dataset Cards aligned with the single **Release Asset** catalogue and glossary when resolutions, licences, or assets change.

### Dry-run preview for `publish-release` (`#24`)

- **What changed:** Added `--dry-run` to `ci_sync.py publish-release` and `dry_run: bool = False` to `publish_calver_release()`. Dry runs print exact **CalVer** release notes to stdout and include the **What changed in the data** diff when `--prev-manifest` and `--prev-snapshots` are supplied. If `--json-out` is set, the command writes `{"tag": ..., "dry_run": true, "url": null}`. No GitHub commands run, no assets upload and no metadata files change. Missing core assets or missing pre-generated `datapackage.json` or `SHA256SUMS` files raise `FileNotFoundError`.
- **Why:** Maintainers can preview exact **CalVer** release notes locally before a push to `main` triggers `.github/workflows/release.yml` and publishes a live **Latest** release.

### Standalone `osgb_vice_counties.gpkg` (`#29`)

- **What changed:** Added `dist/osgb_vice_counties.gpkg` (`GPL-3.0-only`, GitHub Releases only) containing the 111 Watsonian vice-county `MULTIPOLYGON` boundaries (`vice_county`, `EPSG:27700`, R-tree indexed) and the non-spatial `bng_admin_bridge_vice_county` attributes table (indexed on `bng_ref`, `resolution`, and `entity_code`), with `gpkg_contents` and OGC `gpkg_metadata` / `gpkg_metadata_reference` attribution. Kept `osgb_grids.gpkg` and `bng_admin_bridge.parquet` strictly free of `vice_county` data, kept `bng_entities.parquet` pointing to `bng_admin_bridge_vice_county.parquet`, and kept the `charlesroper/osgb-grids-plus-vice-county` Hugging Face mirror Parquet-only. Updated `build_bridge.py`, `verify_pipeline.py`, `ci_sync.py`, `build_site.py`, `docs/adr/0003-vice-county-bridge-split.md`, `docs/DATA_MODEL.md`, `README.md`, and `llms.txt`.
- **Why:** Desktop GIS users on MapInfo Pro (no native GeoParquet reader) and ArcGIS can open Watsonian vice-county boundaries and their **Administrative Bridge** table directly without DuckDB conversion, while permissive outputs stay free of `GPL-3.0-only` terms.

### Separate data release notes from code changelog

- **What changed:** Updated `ci_sync.py` and `.github/workflows/release.yml` so **CalVer** GitHub Release notes compare the build against the previous **Latest** release's manifests, prepend a **What changed in the data** block (with a diff table or rebuild/metadata note), and link to `CHANGELOG.md` for pipeline and code changes. Documented this separation in `CONTRIBUTING.md`, `AGENTS.md`, and `docs/RUNBOOK.md`.
- **Why:** GitHub Releases in this repository publish data, not software. Keeping routine data diffs in release notes and code/contract history in `CHANGELOG.md` keeps release emails clear and relevant for data consumers.

### Release metadata, integrity, and verifier contract (`#21`)

- **What changed:** Both `manifest.json` and `enrichment_snapshots.json` now use `"schema_version": "1.0"`. `manifest.json` adds `release_tag`, `download_url`, `crs` (`EPSG:27700`), `licence` (`CC-BY-4.0`), and per-output licences (`GPL-3.0-only` only on `bng_admin_bridge_vice_county`). `enrichment_snapshots.json` records the official Ordnance Survey Boundary-Line API URL instead of `data/raw/bdline_gb.gpkg`. New `datapackage.json` (Frictionless v2, derived from both manifests) and `dist/SHA256SUMS` accompany every release. Release notes now list all 15 files with sizes, SHA-256 digests, direct download URLs, and a licence summary, and use `Eryri` (`W18000003`) instead of `Snowdonia`. `verify_pipeline.py` enforces all new invariants.
- **Why:** Consumers, scripts, and AI agents can discover schemas, licences, URLs, and upstream provenance from small metadata files before downloading large datasets, and verify every downloaded release file with `sha256sum -c SHA256SUMS`. Enforcing every invariant in `verify_pipeline.py` stops broken manifests, stale hashes, or mislabelled `GPL-3.0-only` assets from shipping. Reusing verified metadata in `release.yml` avoids a push loop back to `main`.

### Embedded Parquet metadata and GeoPackage indexes (`#20`)

- **What changed:** All exported **Grid Tile**, **Administrative Bridge**, and `bng_entities.parquet` files now carry `title`, `licence`, `attribution`, and `version` in Parquet `KV_METADATA`. **Grid Tile** files use `GEOPARQUET_VERSION 'BOTH'` for native `GeometryType` and row-group bounding-box stats alongside GeoParquet `1.0` `geo` metadata. `bng_admin_bridge` inside `osgb_grids.gpkg` adds single-column SQLite indexes on `domain`, `resolution`, `bng_ref`, and `entity_code`.
- **Why:** Downloaded files stay self-describing even in isolation, bounding-box stats let spatial readers skip irrelevant row groups, and SQLite indexes replace slow full-table scans across 1.46 million rows in desktop GIS tools such as QGIS.

### `vice_county` bridge split and `bng_entities.parquet` lookup (`#19`)

- **What changed:** `GPL-3.0-only` Watsonian vice-county rows (`346,955` rows) moved into a standalone Parquet-only file (`bng_admin_bridge_vice_county.parquet`). Both `bng_admin_bridge.parquet` and `osgb_grids.gpkg` now hold only the six `OGL-UK-3.0` **Domains**. A new compact `bng_entities.parquet` table lists all `1,057` distinct **Entities** with SPDX `licence` and `target_bridge_file` hints. Recorded in [ADR 0003](docs/adr/0003-vice-county-bridge-split.md).
- **Why:** Permissive users can redistribute the default **Administrative Bridge** and GeoPackage without triggering strong-copyleft `GPL-3.0-only` obligations, while ecologists keep full vice-county coverage in a separate file. Agents can check valid **Entity** names and codes from a `13 KiB` lookup instead of scanning megabytes of bridge rows.

### Three-layer licensing, discovery files, and community docs

- **What changed:** Added root `LICENSE` (`MIT`), `LICENSES/` (`CC-BY-4.0`, `OGL-UK-3.0`, `GPL-3.0-only`), and `NOTICE` covering all upstream publishers. Added `llms.txt` and `CITATION.cff`. Added `CONTRIBUTING.md`, `SECURITY.md`, issue templates, PR template, `CLAUDE.md` symlink, and Copilot instructions. Rewrote `README.md` and refined `GLOSSARY.md`.
- **Why:** Separates code licensing from compiled and upstream data licensing so GitHub and legal reviewers see exact terms. Discovery files make the **British National Grid (BNG)** datasets easier for researchers and AI agents to find and cite. Contributor docs and templates keep future changes consistent.

### Python hygiene, dependency pins, and CI fixes

- **What changed:** Extracted shared DuckDB connection, hashing, and release helpers into `pipeline_common.py`, pinned Python 3.14 and `uv.lock` (dropping inline PEP 723 headers), pinned `setup-uv@v10.4.2`, ran `actionlint` via `uvx`, and bumped `terrio` from `0.14.2` to `0.15.0` (built `dist/` binaries remain from `0.14.2` until the next rebuild).
- **Why:** Removes duplicated helper code across root scripts, keeps one locked environment for both local runs and CI, and keeps workflow checks reliable.

## 2026.12.1 — 2026-12-16

### Release workflow JSON parsing fix

- **What changed:** Updated `.github/workflows/release.yml` to read the created release URL from the JSON output written by `ci_sync.py publish-release`.
- **Why:** Prevents step-summary URL extraction from breaking when command output includes progress logs.

## 2026.12.0 — 2026-12-16

First published **CalVer** release across the **Great Britain 12NM Extent** (`EPSG:27700`).

### Automated monthly boundary sync and CalVer releases

- **What changed:** Added `check_upstream.py`, `ci_sync.py`, `.github/workflows/monthly-boundary-sync.yml`, and `.github/workflows/release.yml` using a `boundaries-cache-staging` pre-release for open sync PRs. Recorded in [ADR 0002](docs/adr/0002-staged-sync-and-calver-releases.md). Added transient `curl --retry` handling and synced `uv` execution in CI.
- **Why:** Checks UK upstream agencies automatically every month without breaking SHA-256 verification on `main` while a pull request waits for human review, and publishes new releases without manual uploads.

### Preview cartography and full-extent grid flag

- **What changed:** Added `build_cartography.py` to generate compact SVG preview maps (`docs/assets/gb_overview.svg`, `docs/assets/coastal_hectad_inset.svg`), a CI SVG budget check, and `--full-extent` on `build_grids.py`.
- **Why:** Gives readers fast visual proof of the **Great Britain 12NM Extent** and **DINTY Tetrad** layout, and lets advanced users build the unfiltered `700 km × 1,300 km` grid rectangle when needed.

### Decoupled Boundary Snapshots and all seven Domains

- **What changed:** Added `fetch_enrichments.py`, `enrichments.toml`, and `enrichment_snapshots.json` to store immutable, repaired, `ST_Subdivide`-capped **Boundary Snapshots** on the `boundaries-cache` tag. Ingested `country`, `county_unitary`, `itl1`, `westminster_const`, `national_park`, `national_landscape`, and `vice_county`. Reworked `build_bridge.py` to run offline from verified snapshots. Recorded in [ADR 0001](docs/adr/0001-decoupled-boundary-snapshots.md).
- **Why:** Keeps bridge builds fast and reproducible even when external UK government servers go offline, and prevents invalid MultiPolygons with enclave holes from double-counting overlap areas.

### Core British National Grid pipeline and Administrative Bridge

- **What changed:** Built `fetch_boundaries.py`, `build_grids.py`, `build_bridge.py`, `benchmark_subdivide.py`, and `verify_pipeline.py` with DuckDB SQL macros, `ST_Hilbert` sorting, **Sliver** filtering (`>= 1.0 m²`), `EPSG:27700` GeoParquet CRS checks, `osgb_grids.gpkg` output, and `100%` parity checks against `osbng`. Added `GLOSSARY.md`, `docs/DATA_MODEL.md`, `docs/RUNBOOK.md`, `docs/FIELD_NOTES.md`, `ruff`, `ty`, `pytest` guardrails, and GitHub Actions CI.
- **Why:** Produces ready-to-use, verified **Grid Tiles** (`100km` to `1km`) and pre-computed **Administrative Bridge** tables without open-ocean bloat, manual spatial overlays, or GDAL runtime dependencies.
