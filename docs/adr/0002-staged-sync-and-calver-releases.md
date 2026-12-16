# Staged Boundary Cache Promotion and CalVer Dataset Releases

Monthly automated boundary syncs (`monthly-boundary-sync.yml`) must never break SHA-256 verification on `main` while a sync PR is open for human review. We stage newly fetched **Boundary Snapshots** (and `gb_12nm_subdivided.parquet` + `boundary_sources.json` when changed) on a separate `boundaries-cache-staging` pre-release tag during the PR run, and promote them automatically to `boundaries-cache` in `release.yml` when the PR merges and `manifest.json` changes on `main`. On merge, `release.yml` rebuilds `dist/*` solely from `boundaries-cache` (without contacting external UK agency servers), verifies with `verify_pipeline.py`, and publishes a bare CalVer (`YYYY.0M.MICRO`, e.g. `2026.12.0`) GitHub Release marked `Latest`, keeping `boundaries-cache` non-latest.

## Considered Options

- **Overwrite `boundaries-cache` live during the monthly PR run:** Rejected because `build_bridge.py` verifies downloaded assets against the SHA-256s in `enrichment_snapshots.json`; overwriting `boundaries-cache` before merge breaks reproducible builds on `main` until the PR is merged or reverted.
- **Content-addressed asset filenames on `boundaries-cache` (e.g. `<domain>_subdivided_<sha8>.parquet`):** Rejected for now because `boundaries-cache` would accumulate stale assets indefinitely unless a pruning job is maintained, whereas a single `boundaries-cache-staging` pre-release stays bounded and clean.
- **Date-only (`YYYY.0M.0D`) or SemVer release tags:** Rejected in favour of official CalVer `YYYY.0M.MICRO` (bare, no `v` prefix) because the dataset follows a monthly sync cadence with occasional same-month re-releases (`MICRO` bumps).

## Consequences

- Merging a monthly sync PR requires zero manual uploads: `release.yml` handles staging promotion, rebuild, verification, and CalVer release publishing via the existing `gh` + `curl --http1.1` (>25 MiB) uploader.
- Closing or rejecting a monthly sync PR leaves `main` and `boundaries-cache` untouched; the next run overwrites `boundaries-cache-staging`.
- Local testing of an unmerged sync PR branch requires passing `--release-base-url https://github.com/charlesroper/OSGB_Grids_Plus/releases/download/boundaries-cache-staging` to `build_bridge.py` (documented inline in every generated PR body).
- Every generated PR body and `pipeline-alert` issue must use short STE-80 sentences and include an inline plain-English key for project terms (**Domain**, **Entity**, **Boundary Snapshot**, **Administrative Bridge**, **Grid Tile**) so future maintainers can act without consulting external docs.
