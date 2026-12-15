# AGENTS.md — OSGB Grids Plus

Greenfield British National Grid (`EPSG:27700`) dataset generator and geospatial pipeline built on DuckDB 2, Terrio, and GitHub Actions.

## Scope & Licensing
- **Geography:** Great Britain (`england`, `wales`, `scotland`) in `EPSG:27700` out to the 12 Nautical Mile (12NM) territorial sea limit. Exclude Northern Ireland, the Republic of Ireland, and the Isle of Man (including its 12NM territorial sea).
- **Licence:** UK Open Government Licence v3.0 (OS/ONS/UKHO Crown copyright attribution lives in `README.md`).

## Tooling & Runtime Rules
- **Vector I/O:** Use `terrio` (`terrio convert` / Python API) for all vector format conversions (GeoPackage / GeoJSON / TopoJSON <-> GeoParquet). Avoid GDAL (`ST_Read`, `FORMAT GDAL`). For OGC non-spatial GeoPackage `attributes` tables (`bng_admin_bridge`), prefer `terrio` first and fall back to Python stdlib `sqlite3` only if `terrio` cannot register `gpkg_contents.data_type = 'attributes'`.
- **Compute:** Use DuckDB 2 native readers (`read_parquet()`, `read_json()`) and vectorised SQL Macros at full CPU/memory concurrency (no Python scalar UDFs, no artificial memory/thread caps).
- **Dependencies:** Keep `pyproject.toml` minimal (`duckdb`, `terrio`; `osbng` in `dev` strictly for parity verification). Add PEP 723 inline script metadata (`#!/usr/bin/env -S uv run`) to every standalone CLI script.
- **DuckDB 2 Connection Pragmas (mandatory on every connection):**
  ```sql
  INSTALL spatial; LOAD spatial;
  SET geometry_always_xy = true;
  SET geometry_minimum_shredding_size = 0;
  ```
- **Spatial Sorting:** Sort exported grid layers and subdivided boundary caches using native `ST_Hilbert(geom, bounds::BOX_2D)` from `spatial`. Skip Hilbert sorting on tiny (3-row) raw country tables.
- **CRS Tagging:** Apply `ST_SetCRS(geometry, 'EPSG:27700')` before every GeoParquet write and assert in verification that the Parquet `geo` footer contains `EPSG:27700` PROJJSON.
- **Sliver-Proof 2D Predicate:** Use `ST_Intersects(tile.geometry, b.geom) AND ST_Area(ST_Intersection(tile.geometry, b.geom)) >= 1.0` for both core country flags and administrative bridge rows.

## Data Model Invariants
- **7 Core Layers (identical schema):** `bng_grid_100km`, `bng_grid_50km`, `bng_grid_20km`, `bng_grid_10km`, `bng_grid_5km`, `bng_grid_2km`, `bng_grid_1km`.
  - Columns: `bng_ref` (VARCHAR PK, unspaced), `tile_100km` (VARCHAR), `tile_10km` (VARCHAR, NULL coarser than 10km), `england` (BOOLEAN), `wales` (BOOLEAN), `scotland` (BOOLEAN), `geometry` (GEOMETRY, `EPSG:27700`; `geom` in GPKG if required by driver).
  - 20km `bng_ref`: SW-corner even-digit hectad (e.g. `TQ28`).
  - 2km `bng_ref`: DINTY tetrad (`A`–`Z` omitting `O`, South-to-North then West-to-East, e.g. `TQ38A`).
  - Default filter: ship only tiles where `england OR wales OR scotland` is `TRUE`.
- **Star Schema Bridge (`bng_admin_bridge`):** `[bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct]`. `resolution` uses lowercase strings (`'100km'`..`'1km'`); `coverage_pct = intersection_area_m2 / tile_area_m2 * 100`. Offshore tiles (Mean Low Water to 12NM) may have country flags `TRUE` with zero onshore bridge rows.

## Upstream Ingestion & Cache
- Query static CDN-hosted OS Boundary-Line (`https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage`), direct ONS FeatureServer ObjectID chunking, or static mirrors. Never use ArcGIS Hub `/api/download/` dynamic queues.
- Cache pre-subdivided, coordinate-shredded boundaries on the `boundaries-cache` GitHub Release tag so rebuilds do not depend on live government APIs.

## Journal-Driven Development (`docs/FIELD_NOTES.md`)
Frame all writing strictly as a greenfield architecture build. At the end of every completed issue, append an entry to `docs/FIELD_NOTES.md` with:
1. The Engineering Problem & Why It Matters
2. Concept Primer
3. Implementation & Tradeoffs
4. Empirical Telemetry (exact timings, vertex/row counts, file sizes, speedup ratios)
5. Gotchas & Edge Cases Encountered

## Issue Completion Gate
An issue is complete only when:
1. `verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green.
2. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
3. `docs/FIELD_NOTES.md` has the milestone's telemetry-backed entry appended.
