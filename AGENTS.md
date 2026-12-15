# AGENTS.md — OSGB Grids Plus

Greenfield British National Grid (`EPSG:27700`) dataset generator and geospatial pipeline built on DuckDB 2, Terrio, and GitHub Actions.

## Navigation Pointers
- **Domain vocabulary & canonical terms:** read `GLOSSARY.md`.
- **Spatial joins, subdivision, `curl` / large GitHub Release uploads, or UK upstream URLs:** read `docs/RUNBOOK.md`.
- **Code review standards (judgement calls):** read `CODING_STANDARDS.md`.
- **Milestone engineering journal:** append telemetry-backed entries to `docs/FIELD_NOTES.md`.

## Scope & Licensing
- **Geography:** Great Britain (`england`, `wales`, `scotland`) in `EPSG:27700` out to the 12 Nautical Mile (12NM) territorial sea limit. Exclude Northern Ireland, the Republic of Ireland, and the Isle of Man (including its 12NM territorial sea).
- **Licence:** UK Open Government Licence v3.0 (OS/ONS/UKHO Crown copyright attribution lives in `README.md`).

## Tooling & Runtime Rules
- **Vector I/O:** Use `terrio` (`terrio convert` / Python API) for all vector format conversions (GeoPackage / GeoJSON / TopoJSON <-> GeoParquet). Avoid GDAL (`ST_Read`, `FORMAT GDAL`). Register OGC non-spatial `attributes` tables (`bng_admin_bridge`) via `terrio` (see `docs/RUNBOOK.md`), with stdlib `sqlite3` fallback only if `terrio` fails.
- **Compute:** Use DuckDB 2 native readers (`read_parquet()`, `read_json()`) and vectorised SQL Macros at full CPU/memory concurrency (no Python scalar UDFs, no artificial memory/thread caps).
- **Dependencies:** Keep `pyproject.toml` minimal (`duckdb`, `terrio`; `osbng`, `pytest`, `ruff`, `ty` in `dev`). Add PEP 723 inline script metadata (`#!/usr/bin/env -S uv run`) to every standalone CLI script.
- **DuckDB 2 Connection Pragmas (mandatory on every connection):**
  ```sql
  INSTALL spatial; LOAD spatial;
  SET geometry_always_xy = true;
  SET geometry_minimum_shredding_size = 0;
  ```
- **Spatial Sorting:** Sort exported grid layers and subdivided boundary caches using native `ST_Hilbert(geom, bounds::BOX_2D)` from `spatial`. Skip Hilbert sorting on tiny (3-row) raw country tables.
- **CRS Tagging:** Apply `ST_SetCRS(geometry, 'EPSG:27700')` before every GeoParquet write and assert in verification that the Parquet `geo` footer contains `EPSG:27700` PROJJSON (`id == {"authority": "EPSG", "code": 27700}`).
- **Sliver-Proof 2D Predicate:** Use `ST_Intersects(tile.geometry, b.geom)` with areal overlap `>= 1.0` m² for both core country flags and administrative bridge rows.

## Data Model Invariants
- **7 Core Layers (identical schema):** `bng_grid_100km`, `bng_grid_50km`, `bng_grid_20km`, `bng_grid_10km`, `bng_grid_5km`, `bng_grid_2km`, `bng_grid_1km`.
  - Columns: `bng_ref` (VARCHAR PK, unspaced), `tile_100km` (VARCHAR), `tile_10km` (VARCHAR, NULL coarser than 10km), `england` (BOOLEAN), `wales` (BOOLEAN), `scotland` (BOOLEAN), `geometry` (GEOMETRY, `EPSG:27700`; `geom` in GPKG if required by driver).
  - 20km `bng_ref`: SW-corner even-digit hectad (e.g. `TQ28`).
  - 2km `bng_ref`: DINTY tetrad (`A`–`Z` omitting `O`, South-to-North then West-to-East, e.g. `TQ38A`).
  - Default filter: ship only tiles where `england OR wales OR scotland` is `TRUE`.
- **Star Schema Bridge (`bng_admin_bridge`):** `[bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct]`. `resolution` uses lowercase strings (`'100km'`..`'1km'`); `coverage_pct = intersection_area_m2 / tile_area_m2 * 100`. Offshore tiles (Mean Low Water to 12NM) may have country flags `TRUE` with zero onshore bridge rows.

## Upstream Ingestion & Cache
- Query static CDN-hosted OS Boundary-Line, direct FeatureServer ObjectID chunking, or static mirrors (see `docs/RUNBOOK.md`). Never use ArcGIS Hub `/api/download/` dynamic queues.
- Cache pre-subdivided, coordinate-shredded boundaries on the `boundaries-cache` GitHub Release tag so rebuilds do not depend on live government APIs.

## Issue Completion Gate
An issue is complete only when:
1. `uv run ruff check .`, `uv run ruff format --check .`, and `uv run pytest` pass.
2. `uv run verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green.
3. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
4. `docs/FIELD_NOTES.md` has the milestone's telemetry-backed entry appended (5 sections: Engineering Problem, Concept Primer, Implementation & Tradeoffs, Empirical Telemetry, Gotchas & Edge Cases — framed strictly as a greenfield build).
