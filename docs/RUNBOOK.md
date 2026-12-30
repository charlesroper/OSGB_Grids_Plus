# Operations Runbook — OSGB Grids Plus

Operational gotchas, verified commands, and authoritative UK geospatial endpoints for running and extending the pipeline.

## DuckDB Spatial Gotchas

1. **Repair invalid MultiPolygons before `ST_Dump`, then dump before `ST_Subdivide`:**
   Run `CASE WHEN ST_IsValid(geom) THEN geom ELSE ST_MakeValid(geom) END` *before* `(unnest(ST_Dump(geom))).geom` so invalid MultiPolygons with overlapping enclave rings (e.g. ArcGIS GeoJSON exports for Eryri or Kent Downs) have their holes carved out instead of splitting into double-counted `200%` parts. Valid MultiPolygons bypass `ST_MakeValid` and still unpack across CPU cores before `ST_Subdivide(geom, 256)`.
2. **Unpack `ST_Subdivide` output:**
   In DuckDB, `ST_Subdivide(geom, 256)` returns a single `GEOMETRYCOLLECTION` per row. Always unpack with `(unnest(ST_Dump(ST_Subdivide(geom, 256)))).geom` and filter `ST_Area(geom) > 0`.
3. **Never place `ST_Union_Agg` inside a `HAVING` clause:**
   SQL evaluates every aggregate in `HAVING` before short-circuiting `OR` predicates, forcing DuckDB to re-union thousands of subdivided fragments per coarse tile. Use `SUM(CASE WHEN ST_Contains(b.geom, tile.geometry) THEN tile_area ELSE ST_Area(ST_Intersection(tile.geometry, b.geom)) END) >= 1.0`.
4. **Check available host memory before full builds:**
   Run `free -h` before full builds on constrained environments. Never run unsubdivided GB coastline joins finer than `100km` on a small container (`50km`+ can OOM when replicating multi-million-vertex polygons across candidate tiles). Use `flush=True` on long-running CLI progress lines.
5. **`ST_AsSVG` precision & `ST_ReducePrecision`:**
   `ST_AsSVG(geom, relative, precision)` requires all 3 arguments and does **not** truncate IEEE-754 float tails after `ST_Scale`. Always call `ST_ReducePrecision` *before* `ST_Scale` when exporting compact SVGs.
6. **GeoParquet 1.1 `covering.bbox` limitation in DuckDB `2.0.1`:**
   `COPY ... (FORMAT PARQUET, GEOPARQUET_VERSION ...)` only accepts `'NONE'`, `'V1'` (default), or `'BOTH'`. Neither `'V1'` nor `'BOTH'` emits GeoParquet `1.1.0` `covering.bbox` metadata (even when a `bbox` struct column `{xmin, ymin, xmax, ymax}` is present), and supplying a custom `geo` entry via `KV_METADATA` emits a duplicate `'geo'` footer key alongside DuckDB's own `1.0.0` entry. Grid exports use `GEOPARQUET_VERSION 'BOTH'` to keep GeoParquet `1.0.0` `geo` metadata while also writing native Parquet `GeometryType(crs=...)` logical types and row-group `geo_bbox` statistics.

## GeoPackage Non-Spatial `attributes` Tables

- Register `bng_admin_bridge` natively with Terrio while preserving existing spatial `features` layers:
  ```bash
  terrio convert dist/bng_admin_bridge.parquet dist/osgb_grids.gpkg --nln bng_admin_bridge --nlt NONE --overwrite
  ```
- This sets `gpkg_contents.data_type = 'attributes'` and is idempotent on re-run.
- In consumer DuckDB exports of non-spatial Parquet tables, `COPY (...) TO '...gpkg' (FORMAT GDAL, DRIVER 'GPKG')` writes `data_type = 'features'` (no geometry) named after the file stem unless `LAYER_NAME '<name>'` is passed.

### Terrio Upgrade Checklist

`tests/test_macros.py` compares `terrio.__version__` with the audited version. If the check fails, reassess the GeoPackage workarounds before you update the audited version.

1. Read the Terrio release notes for GeoPackage changes.
2. Compare the new CLI and Python API with the audited capabilities.
3. Check these questions:
   - Can Terrio create attribute indexes for `bng_admin_bridge` and `bng_admin_bridge_vice_county`?
   - Can Terrio write the JSON `gpkg_metadata` row that `docs/DATA_MODEL.md` requires?
   - Can Terrio assemble multi-layer packages with atomic replacement?
4. Remove the `sqlite3` or copy-and-replace workarounds in `geopackage.py` if Terrio now supports them.
5. Run `uv run pytest tests/test_geopackage.py tests/test_bridge.py tests/test_macros.py`.
6. Update the audited version in `tests/test_macros.py`.
7. Update the GeoPackage Packaging Contract in `docs/DATA_MODEL.md` if behaviour changes.

## GeoPackage Validation

Validate the desktop GeoPackages with the Terrio CLI. The CLI subcommand is `gpkg-validate`. The Python API function is `terrio.validate_gpkg()`.

```bash
uv run terrio gpkg-validate dist/osgb_grids.gpkg
uv run terrio gpkg-validate dist/osgb_vice_counties.gpkg
```

- A valid GeoPackage prints `<path>: valid GeoPackage` and exits `0`.
- An invalid GeoPackage prints requirement numbers and exits non-zero.
- `terrio.validate_gpkg(path)` returns a dictionary with `valid`, `errors`, `warnings`, `complete`, `version`, and `unsupported_checks` keys. It returns `valid: False` for an invalid package and does not raise an exception.
- On the build host, the full check took about 56 s for `dist/osgb_grids.gpkg` and 5 s for `dist/osgb_vice_counties.gpkg`.

`verify_pipeline.py` runs `terrio.validate_gpkg()` on both GeoPackages.

## HTTP Transfers & Large GitHub Release Uploads

- **Silent `curl`:** Always use `curl -fsSL` (suppresses progress-bar `\r` floods while preserving errors).
- **Large release assets (`> LARGE_ASSET_THRESHOLD_BYTES` in `github_adapter.py`):** `gh release create` / `gh release upload` can hit `HTTP 408` timeouts or stall over HTTP/2 on large files (e.g. `gb_12nm_subdivided.parquet`, 70 MB). Create the release with small metadata files first, then upload large assets over HTTP/1.1:
  ```bash
  REL_ID=$(gh api repos/charlesroper/OSGB_Grids_Plus/releases/tags/boundaries-cache -q .id)
  curl --http1.1 -fsSL \
    -H "Authorization: Bearer $(gh auth token)" \
    -H "Content-Type: application/octet-stream" \
    --data-binary @data/cache/gb_12nm_subdivided.parquet \
    "https://uploads.github.com/repos/charlesroper/OSGB_Grids_Plus/releases/${REL_ID}/assets?name=gb_12nm_subdivided.parquet"
  ```

## Authoritative UK Geospatial Endpoints

Administrative enrichment endpoints are registered in `enrichments.toml`.

| Domain / Layer | Source & Access Pattern | Licence |
| --- | --- | --- |
| `country` (`country_region`), `county_unitary` (`county` + `district_borough_unitary`), `westminster_const` (`westminster_const`) — sharing `Census_Code`, `Name`, `Area_Code` | OS OpenData Boundary-Line API (unauthenticated): `https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage` (`bdline_gpkg_gb.zip` -> `Data/bdline_gb.gpkg`) | OGL v3.0 |
| England 0–12NM Inshore | MMO FeatureServer (`regionref LIKE '%_i'`, `outSR=27700`): `https://services.arcgis.com/JJzESW51TqeY9uat/arcgis/rest/services/MMO_Marine_Plan_Areas/FeatureServer/0/query` | OGL v3.0 |
| Wales 0–12NM Inshore | Welsh National Marine Plan FeatureServer (`name = 'Inshore Region'`, `outSR=27700`): `https://services.arcgis.com/JJzESW51TqeY9uat/arcgis/rest/services/Welsh_National_Marine_Plan_Areas/FeatureServer/0/query` | OGL v3.0 |
| Scotland 0–12NM Inshore | Marine Scotland `S41` FeatureServer (**requires 2-step ObjectID chunking**, single request stalls): `https://services5.arcgis.com/lxSAUdLBzqpQJnUP/arcgis/rest/services/Scottish_Marine_Regions/FeatureServer/1/query` | OGL v3.0 |
| `itl1` (ONS Statistical Layers) | Direct `services1.arcgis.com` FeatureServer via 2-step ObjectID chunker (`returnIdsOnly=true`, then `objectIds=...&outSR=27700&f=geojson`) | OGL v3.0 |
| `vice_county` (111 GB Watsonian Vice-Counties) | BRC / NBN GitHub mirror (`BiologicalRecordsCentre/vice-counties` commit `7f5da04052`, `MLWM/County_Coastal_Terrestrial_region.shp`, `VCNUMBER <> 71` omitting Isle of Man) | GPL-3.0 |
| `national_park` (15 GB National Parks) | ONS Open Geography Portal FeatureServer (`National_Parks_December_2022_Boundaries_GB_BFC_V4/FeatureServer/0/query`, `NPARK22CD`/`NPARK22NM`, `outSR=27700`) | OGL v3.0 |
| `national_landscape` (34 England + 4 Wales-only AONBs + 40 Scottish NSAs) | Composite `[[enrichments.sources]]`: Natural England `Areas_of_Outstanding_Natural_Beauty_England/FeatureServer/0` (`ENL-`), NRW `Area_of_Outstanding_Natural_Beauty/FeatureServer/0` filtered `AONB_NAME NOT LIKE 'WYE VALLEY%'` (`WNL-`), Scottish Government `ScotGov/ProtectedSites/MapServer/3` (`SNSA-`) | OGL v3.0 |

## Decoupled Boundary Snapshot Refresh & Offline Bridge Workflow

Boundary ingestion is decoupled from the **Administrative Bridge** build per [ADR 0001](adr/0001-decoupled-boundary-snapshots.md):

1. **Ingest and validate upstream Domains (`fetch_enrichments.py`):**
   ```bash
   # All registered Domains, publishing verified dual Boundary Snapshots and index to boundaries-cache
   uv run fetch_enrichments.py --publish

   # Re-fetch selected Domains only (eg recovering after an upstream agency outage)
   uv run fetch_enrichments.py --domain itl1 --domain national_park --force --publish

   # CI staging run (uploads to boundaries-cache-staging and prints FAILURE_SUMMARY_JSON={...} on stderr if any Domain fails)
   uv run fetch_enrichments.py --domain itl1 --force --publish --release-tag boundaries-cache-staging
   ```
   - Builds dual `EPSG:27700` GeoParquets per **Domain** in temporary staging (`<domain>.parquet` intact and `<domain>_subdivided.parquet` `<= 256` vertices/fragment). It repairs invalid MultiPolygons via `ST_MakeValid` *before* `ST_Dump`, then checks `EPSG:27700` CRS and BNG bounds.
   - With `--publish`, each **Domain** uploads the intact snapshot, subdivided snapshot and updated `enrichment_snapshots.json` to the target release before replacing local files or saving the index. A failed upload keeps the previous local snapshots and index entry; other **Domains** can still succeed.
   - A failing upstream agency never overwrites prior snapshots or index entries (`0`-exit only when every requested **Domain** succeeds; partial failures exit `1` and print `FAILURE_SUMMARY_JSON={...}` on `stderr`).
   - Assets `<= LARGE_ASSET_THRESHOLD_BYTES` (see `github_adapter.py`) upload via `gh release upload boundaries-cache ... --clobber`; larger assets skip upload when the remote asset `digest` already matches SHA-256, otherwise delete the stale asset ID and stream via `curl --http1.1 -fsSL` with retries and Bearer tokens redacted from error messages.
2. **Build the offline bridge (`build_bridge.py`):**
   ```bash
   # Hydrate any missing subdivided Boundary Snapshots from boundaries-cache, verify SHA-256, and join
   uv run build_bridge.py

   # Selective forced re-join for one or more Domains (reuses cached data/cache/bridge/<domain>.parquet for others)
   uv run build_bridge.py --domain national_park --force
   ```
   - Verifies local or `boundaries-cache`-hydrated subdivided snapshots against `enrichment_snapshots.json` *before* running any spatial join, failing fast on SHA-256 mismatch.
   - Asserts `MAX(coverage_pct) <= 100.0001` and `MIN(intersection_area_m2) >= 1.0` inside every **Domain** join before updating `data/cache/bridge/<domain>.parquet` or registering `bng_admin_bridge` in `dist/osgb_grids.gpkg`.
3. **Verify end-to-end (`verify_pipeline.py`):**
   ```bash
   uv run verify_pipeline.py
   ```
   - Validates `EPSG:27700` CRS, `<= 256` vertices/fragment and SHA-256 parity between on-disk **Boundary Snapshots** and `enrichment_snapshots.json` for all 7 configured **Domains**. It also checks all 7 core grid layers, GeoPackage row parity, bridge schema/FK/offshore invariants and `manifest.json` output, boundary cache, boundary source metadata and index hashes.

## UK Open-Data Endpoint Discovery Recipe

When onboarding a new UK ArcGIS FeatureServer/MapServer or WFS source to `enrichments.toml`:

1. **Inspect service capabilities (`?f=pjson`):** Check `extent.spatialReference.wkid`, field names/types (`fields[]`), and `maxRecordCount` before writing config. Only use sources licensed compatibly (UK OGL v3.0).
2. **Check statutory feature count (`?where=1=1&returnCountOnly=true&f=json`):** Cross-check returned counts against published UK statutory totals before indexing geometries (e.g. `administrative:nsareas` on `ogc.nature.scot` returns 5 NatureScot Operational Areas rather than all 40 Scottish National Scenic Areas on `ScotGov/ProtectedSites/MapServer/3`).
3. **Request native BNG coordinates (`outSR=27700`):** Fetch ArcGIS REST services directly in `EPSG:27700` (`f=geojson`) via 2-step ObjectID chunking (`returnIdsOnly=true`, then `objectIds=...`) so `featureserver` and `composite` **Domains** resume cleanly per chunk without hitting server payload caps.
4. **Prevent cross-border duplication and integer ID collisions:** Check cross-border extents visually/quantitatively (e.g. Natural England covers all of Wye Valley across the Wales border, so NRW requires `where = "AONB_NAME NOT LIKE 'WYE VALLEY%'"`) and namespace integer codes on `composite` sub-sources with `code_prefix` (`ENL-`, `WNL-`, `SNSA-`).

## Automated Monthly Sync, Staging Promotion & CalVer Releases

Automated CI/CD separates upstream checks from dataset release builds per [ADR 0002](adr/0002-staged-sync-and-calver-releases.md).

### Upstream Probes (`check_upstream.py`)

Run lightweight probes before full downloads start:

```bash
uv run check_upstream.py --json-out /tmp/probe.json
```

- Compares OS Boundary-Line API `md5` against `manifest.json` (`upstream_sources.os_boundary_line.upstream_md5`).
- Checks ArcGIS `editingInfo.lastEditDate > fetched_at` and `returnCountOnly=true` counts against `entity_count` or `object_ids`.
- Flags a **Domain** for SHA-256 verification if its ArcGIS server omits `editingInfo`.
- Skips commit-pinned `vice_county` unless its URL commit SHA changes in `enrichments.toml`.
- Pass `--force` to mark all boundaries and **Domains** for refresh without probes.

### Monthly Sync Workflow (`.github/workflows/monthly-boundary-sync.yml`)

Runs on the 1st of each UTC month at `06:00` (`schedule: '0 6 1 * *'`) and supports `workflow_dispatch`:

- Leave `force` and `run_benchmark` set to `false` for normal upstream checks.
- Set `force: true` to download boundaries and all **Domains** even when probes show zero changes.
- Set `run_benchmark: true` to run `uv run benchmark_subdivide.py --resolutions 100km 50km 20km 10km` from `boundaries-cache` and skip the sync job.
- During a sync with updates, the workflow uploads changed **Boundary Snapshots** (plus `gb_12nm_subdivided.parquet` and `boundary_sources.json` via `fetch_boundaries.py --publish --release-tag boundaries-cache-staging`) to the `boundaries-cache-staging` pre-release.
- The workflow commits `enrichment_snapshots.json`, `manifest.json`, `datapackage.json` and regenerated `docs/assets/*.svg` to `sync/monthly-boundaries` via `git push --force-with-lease` and creates or edits one rolling PR with an STE-80 Data Diff Summary and reviewer commands. It never modifies `docs/FIELD_NOTES.md`.
- When a sync pull request closes without merging, the `cleanup-staging` job runs `uv run ci_sync.py cleanup-staging --repo "${{ github.repository }}"` and deletes the **Staging Release**. A merged pull request skips this job because the release workflow owns cleanup after **Promotion**.

### Failure Handling & `pipeline-alert` Deduplication

- If an external **Domain** endpoint fails during download, the workflow keeps its previous valid **Boundary Snapshot**, opens healthy **Domain** updates in the PR and records a `pipeline-alert` issue.
- If `verify_pipeline.py` or `DOMAIN_INVARIANTS` fails, the workflow blocks PR creation and opens or updates a `pipeline-alert` issue with the error diff.
- `ci_sync.py alert` creates the `pipeline-alert` label if absent and checks `<!-- pipeline-alert-key: ... -->` markers on open issues so repeated failures add dated comments instead of duplicate issues.

### Release Workflow (`.github/workflows/release.yml`)

Triggers on `push` to `main` when `manifest.json` changes, or via `workflow_dispatch`. The workflow uses this order:

1. **Read committed build metadata:** Copy root `manifest.json` and `datapackage.json` to `$RUNNER_TEMP`. Read `built_at` from `manifest.json` into `BUILT_AT` for later steps.
2. **Validate and Promote staged Release Assets:** Run `uv run ci_sync.py promote-staging --repo charlesroper/OSGB_Grids_Plus --manifest manifest.json --snapshots enrichment_snapshots.json --staging-tag boundaries-cache-staging --target-tag boundaries-cache --json-out /tmp/promote.json`. **Promotion** builds expected SHA-256 digests from checked-out `manifest.json` (`boundary_cache`) and `enrichment_snapshots.json` (intact snapshot, subdivided snapshot and index). It validates every expected staged asset before any upload. A missing or mismatched asset aborts with no uploads and names expected and actual digests. It skips assets that already match the target digest, ignores unreferenced staged assets and deletes the **Staging Release** after a successful **Promotion**.
3. **Hydrate and rebuild deterministically:** Download `gb_12nm_subdivided.parquet` and `boundary_sources.json` from `boundaries-cache`. Run `uv run build_grids.py --built-at "$BUILT_AT"` and `uv run build_bridge.py --built-at "$BUILT_AT"`. Both scripts use only saved boundary files and the committed timestamp. Run `uv run ci_sync.py generate-metadata --repo charlesroper/OSGB_Grids_Plus` to write root `datapackage.json` and `dist/SHA256SUMS`.
4. **Generate tag-pinned release metadata:** Run `uv run ci_sync.py next-calver --repo charlesroper/OSGB_Grids_Plus` to compute the bare **CalVer** tag (`YYYY.0M.MICRO`). Run `uv run ci_sync.py generate-metadata --repo charlesroper/OSGB_Grids_Plus --base-url "https://github.com/charlesroper/OSGB_Grids_Plus/releases/download/${CALVER_TAG}" --datapackage-out "dist/release/${CALVER_TAG}/datapackage.json" --sha256sums-out "dist/release/${CALVER_TAG}/SHA256SUMS"`. The pinned `datapackage.json` uses URLs for that tag. The release `SHA256SUMS` covers the 14 core **Release Assets** and the pinned file.
5. **Verify and gate publishing:** Run `uv run verify_pipeline.py`. Run `uv run ci_sync.py check-release-drift --committed-manifest "${RUNNER_TEMP}/committed-manifest.json" --committed-datapackage "${RUNNER_TEMP}/committed-datapackage.json" --manifest manifest.json --snapshots enrichment_snapshots.json --dist-dir dist`. The drift check requires a byte-identical rebuilt `manifest.json` and matching core asset hashes and sizes against committed root metadata. A verification or drift failure stops the run before release creation.
6. **Publish draft then mark Latest:** Download the previous **Latest** `manifest.json` and `enrichment_snapshots.json` when available for data diff notes. Run `uv run ci_sync.py publish-release --tag "$CALVER_TAG" --repo charlesroper/OSGB_Grids_Plus --committed-manifest "${RUNNER_TEMP}/committed-manifest.json" --committed-datapackage "${RUNNER_TEMP}/committed-datapackage.json" --prev-manifest /tmp/prev_manifest.json --prev-snapshots /tmp/prev_snapshots.json --json-out /tmp/release.json`. Omit the previous metadata flags when that download fails. `publish-release` creates the release as a draft and uploads all core assets, `manifest.json`, `enrichment_snapshots.json`, the pinned `datapackage.json` and `SHA256SUMS`. It regenerates the same pinned metadata under `dist/release/<tag>/` for upload, then marks the release published and **Latest**. If an upload fails, it deletes the draft release and tag. Publishing keeps `boundaries-cache` non-**Latest** and never commits or pushes to `main`.
7. **Report failures normally:** **Promotion** validation, metadata drift, verification and upload failures fail the workflow run and step summary. The release workflow does not open a `pipeline-alert` issue.

After a local rebuild and `generate-metadata`, preview **CalVer** release notes with `uv run ci_sync.py publish-release --tag <tag> --dry-run`. A dry run computes pinned metadata in memory and creates no release or files. Run `uv run verify_pipeline.py` and `check-release-drift` locally against saved committed metadata to check the release contract.

## Visual SVG Inspection

After regenerating `docs/assets/*.svg` via `uv run build_cartography.py`, rasterise to scratch PNGs with `sharp-img` (`libvips` + `librsvg`) and inspect directly via `read_file` to catch label overlaps or clipping (use `npx --yes sharp-cli` if `sharp-img` is not on `PATH`; avoid `magick` here because its internal `MSVG` renderer lacks `librsvg` and misparses CSS-only fills and `<g transform>`):

```bash
sharp-img docs/assets/gb_overview.svg /tmp/gb_overview.png --lossless
sharp-img docs/assets/coastal_hectad_inset.svg /tmp/coastal_hectad_inset.png --lossless
```

## Live Infrastructure State Check

Run these read-only commands before you advise from open issues about secrets, Pages or Hugging Face mirrors:

```bash
gh secret list
gh api repos/charlesroper/OSGB_Grids_Plus/pages --jq '{status, html_url, build_type}'
curl -sSIL -H "Origin: https://web.geolibre.app" https://huggingface.co/datasets/charlesroper/osgb-grids-plus/resolve/main/bng_grid_10km.parquet | rg -i '^(http/|access-control-|accept-ranges:)'
curl -sS -o /dev/null -w "croissant_primary=%{http_code}\n" https://huggingface.co/api/datasets/charlesroper/osgb-grids-plus/croissant
curl -sS -o /dev/null -w "croissant_vc=%{http_code}\n" https://huggingface.co/api/datasets/charlesroper/osgb-grids-plus-vice-county/croissant
```

## Browser Previews & SQL Formatting

- **Browser preview query parameters & limits:**
  - `web.geolibre.app` uses `?data=<parquet-url>` for spatial GeoParquet and `?url=<project-json>` for `.geolibre.json` projects. Hugging Face `resolve/main/...` URLs return `access-control-allow-origin` and `accept-ranges: bytes` on both `302` and `200`/`206` CDN responses, so `bng_grid_10km.parquet` loads directly via `?data=`. However, GeoLibre rejects geometry-less Parquet tables (`bng_admin_bridge.parquet`, `bng_entities.parquet`) via `?data=` (`No geometry column found in source (format: geoparquet)`), so multi-layer exploration uses `site/osgb_grids_plus_10km.geolibre.json` served from GitHub Pages (`HTTP/2 200`, `ACAO: *`, no redirect). Its embedded National Parks / Peak District GeoJSON layers are a static snapshot from `2026.12.3`; users can refresh them via the embedded DuckDB SQL queries.
  - `web.rustgis.app` parses `?data=` and starts a suffix range fetch, but rejects cross-origin HTTP `302` redirects (`The browser cannot verify this redirect's destination. Use the final service address.`) even when CORS headers are valid. Link desktop/mobile `https://rustgis.app` instead of `web.rustgis.app/?data=<hf-url>`.
- **DuckDB-WASM (`shell.duckdb.org`):** Requires Hugging Face CORS URLs (not GitHub Releases) and ships DuckDB `v2.0.1` with `geometry_minimum_shredding_size` already registered; `geometry_always_xy` is absent until `LOAD spatial`. Deep links use `#queries=v0,<encoded-sql>` where `extraswaps` swaps `' '` <-> `'-'` and `';'` <-> `'~'` before `encodeURIComponent` (regression-checked by `tests/test_build_site.py`).
- **`sqruff` (`--dialect duckdb`):** Use `[sqruff:rules:capitalisation.functions] extended_capitalisation_policy = lower` and `exclude_rules = CP02` so `read_parquet()` and `round()` match the repository idiom (default `consistent` creates mixed casing across blocks, and `CP02` lowercases `FORMAT PARQUET`). `sqruff` rejects `LAYER_NAME` inside `COPY (...) TO '...' (FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME '...')` until a release includes [the upstream fix](https://github.com/quarylabs/sqruff/pull/5433); format only the inner `SELECT` before then.
