# AGENTS.md — OSGB Grids Plus

Greenfield British National Grid (`EPSG:27700`) dataset generator and geospatial pipeline built on DuckDB 2, Terrio, and GitHub Actions.

## Navigation Pointers
- **Domain vocabulary & canonical terms:** read `GLOSSARY.md`.
- **Architecture decisions (ADRs):** read `docs/adr/`.
- **Spatial joins, subdivision, `curl` / large GitHub Release uploads, or UK upstream URLs:** read `docs/RUNBOOK.md`.
- **Code review standards (judgement calls):** read `CODING_STANDARDS.md`.
- **Milestone engineering journal:** append telemetry-backed entries to `docs/FIELD_NOTES.md`.

## Scope & Licensing
- **Geography & Licence:** Great Britain (`england`, `wales`, `scotland`) in `EPSG:27700` across the **Great Britain 12NM Extent** under UK Open Government Licence v3.0 (see `GLOSSARY.md` and `README.md`).

## Tooling & Runtime Rules
- **Vector I/O:** Use `terrio` (`terrio convert` / Python API) for all vector format conversions and OGC non-spatial `attributes` tables (`bng_admin_bridge`, see `docs/RUNBOOK.md`), with stdlib `sqlite3` fallback only if `terrio` fails.
- **Compute:** Use DuckDB 2 native readers (`read_parquet()`, `read_json()`) and vectorised SQL Macros at full CPU/memory concurrency.
- **Dependencies:** Keep `pyproject.toml` minimal and add PEP 723 inline script metadata (`#!/usr/bin/env -S uv run`) to every standalone CLI script.
- **DuckDB 2 Connection Pragmas (mandatory on every connection):**
  ```sql
  INSTALL spatial; LOAD spatial;
  SET geometry_always_xy = true;
  SET geometry_minimum_shredding_size = 0;
  ```
- **Spatial Sorting:** Sort exported grid layers and subdivided boundary caches using native `ST_Hilbert(geom, ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000)))` from `spatial`. Skip Hilbert sorting on tiny (3-row) raw country tables.
- **CRS Tagging:** Apply `ST_SetCRS(geometry, 'EPSG:27700')` before every GeoParquet write and assert in verification that the Parquet `geo` footer contains `EPSG:27700` PROJJSON (`id == {"authority": "EPSG", "code": 27700}`).
- **Sliver-Proof 2D Predicate:** Use `ST_Intersects(tile.geometry, b.geom)` with areal overlap `>= 1.0` m² for both core country flags and administrative bridge rows.

## Data Model Invariants
- **7 Core Layers:** `bng_grid_100km`, `bng_grid_50km`, `bng_grid_20km`, `bng_grid_10km`, `bng_grid_5km`, `bng_grid_2km`, `bng_grid_1km` (`bng_ref` VARCHAR PK, `tile_100km` VARCHAR, `tile_10km` VARCHAR NULL coarser than 10km, `england` BOOLEAN, `wales` BOOLEAN, `scotland` BOOLEAN, `geometry` GEOMETRY `EPSG:27700`; shipped filtered to `england OR wales OR scotland`). See `GLOSSARY.md` for hectad and DINTY tetrad naming.
- **Star Schema Bridge (`bng_admin_bridge`):** `[bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct]`, with lowercase `resolution` (`'100km'`..`'1km'`). See `GLOSSARY.md` for `coverage_pct` and **Offshore Tile** semantics.

## Upstream Ingestion & Cache
- Use static CDN-hosted OS Boundary-Line, direct FeatureServer ObjectID chunking, or static mirrors (see `docs/RUNBOOK.md`), and cache subdivided boundaries on the `boundaries-cache` GitHub Release tag.

## Issue Completion Gate
Every issue requires gate 1; end-to-end pipeline/release issues (or epic completion) require all four gates:
1. `uv run ruff check .`, `uv run ruff format --check .`, `uv run ty check`, and `uv run pytest` pass.
2. `uv run verify_pipeline.py` exits 0 with all parity, CRS, schema, and invariant checks green.
3. `manifest.json` reflects the exact inputs, outputs, versions, and SHA-256 hashes.
4. `docs/FIELD_NOTES.md` has the milestone's telemetry-backed entry appended (5 sections: Engineering Problem, Concept Primer, Implementation & Tradeoffs, Empirical Telemetry, Gotchas & Edge Cases — framed strictly as a greenfield build).
