# Data Model & Geospatial Conventions — OSGB Grids Plus

Reference for SQL predicates, DuckDB 2 runtime settings, and Parquet/GeoPackage schemas. Mechanical rules below are enforced by `tests/test_macros.py` and `verify_pipeline.py`.

## Tooling & Runtime Rules
- **Vector I/O:** Use `terrio` (`terrio convert` / Python API) for all vector format conversions and OGC non-spatial `attributes` tables (`bng_admin_bridge`, see `docs/RUNBOOK.md`), with stdlib `sqlite3` fallback only if `terrio` fails.
- **Compute:** Use DuckDB 2 native readers (`read_parquet()`, `read_json()`) and vectorised SQL Macros at full CPU/memory concurrency.
- **Dependencies:** Keep `pyproject.toml` minimal (`uv.lock`) and run repo-root CLI scripts against the locked project environment via `#!/usr/bin/env -S uv run` (`uv run <script>.py`, no inline `# /// script` sandboxes).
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
- **Boundary Snapshot Geometry Columns:** Intact snapshots (`data/cache/enrichments/<domain>.parquet`) expose `(entity_code, entity_name, geometry)`, whereas `ST_Subdivide`-capped caches (`*_subdivided.parquet` and `data/cache/gb_12nm_subdivided.parquet`) expose `geom`.

## Upstream Ingestion & Cache
- Use static CDN-hosted OS Boundary-Line, direct FeatureServer ObjectID chunking, or static mirrors (see `docs/RUNBOOK.md`), and cache subdivided boundaries on the `boundaries-cache` GitHub Release tag.
