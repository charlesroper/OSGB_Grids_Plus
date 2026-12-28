# Data Model & Geospatial Conventions — OSGB Grids Plus

Reference for SQL predicates, DuckDB runtime settings, and Parquet/GeoPackage schemas. Mechanical rules below are enforced by `tests/test_macros.py` and `verify_pipeline.py`.

## Tooling & Runtime Rules
- **Vector I/O:** Use `terrio` (`terrio convert` / Python API) for all vector format conversions and OGC non-spatial `attributes` tables (`bng_admin_bridge`, see `docs/RUNBOOK.md`), with stdlib `sqlite3` fallback only if `terrio` fails.
- **Compute:** Use DuckDB native readers (`read_parquet()`, `read_json()`) and vectorised SQL Macros at full CPU/memory concurrency.
- **Dependencies:** Keep `pyproject.toml` minimal (`uv.lock`) and run repo-root CLI scripts against the locked project environment via `#!/usr/bin/env -S uv run` (`uv run <script>.py`, no inline `# /// script` sandboxes).
- **DuckDB Connection Pragmas (mandatory on every connection):**
  ```sql
  INSTALL spatial; LOAD spatial;
  SET geometry_always_xy = true;
  SET geometry_minimum_shredding_size = 0;
  ```
- **Spatial Sorting:** Sort exported grid layers and subdivided boundary caches using native `ST_Hilbert(geom, ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000)))` from `spatial`. Skip Hilbert sorting on tiny (3-row) raw country tables.
- **CRS Tagging & Metadata:** Apply `ST_SetCRS(geometry, 'EPSG:27700')` before every GeoParquet write and assert in verification that the Parquet `geo` footer contains `EPSG:27700` PROJJSON (`id == {"authority": "EPSG", "code": 27700}`). Grid Tile exports use `GEOPARQUET_VERSION 'BOTH'` to keep GeoParquet `1.0.0` `geo` metadata while also writing native Parquet `GeometryType(crs=...)` and row-group `geo_bbox` stats (DuckDB `2.0.1` does not emit GeoParquet `1.1.0` `covering.bbox`; see `docs/RUNBOOK.md`). All exported dataset Parquets embed `title`, `licence`, `attribution`, and `version` (`YYYY.0M` CalVer series) via `KV_METADATA`, with `GPL-3.0-only` on `bng_admin_bridge_vice_county.parquet` and `CC-BY-4.0` on permissive outputs.
- **Sliver-Proof 2D Predicate:** Use `ST_Intersects(tile.geometry, b.geom)` with areal overlap `>= 1.0` m² for both core country flags and administrative bridge rows.

## Data Model Invariants
- **7 Core Layers:** `bng_grid_100km`, `bng_grid_50km`, `bng_grid_20km`, `bng_grid_10km`, `bng_grid_5km`, `bng_grid_2km`, `bng_grid_1km` (`bng_ref` VARCHAR PK, `tile_100km` VARCHAR, `tile_10km` VARCHAR NULL coarser than 10km, `england` BOOLEAN, `wales` BOOLEAN, `scotland` BOOLEAN, `geometry` GEOMETRY `EPSG:27700`; shipped filtered to `england OR wales OR scotland`). See `GLOSSARY.md` for hectad and DINTY tetrad naming.
- **Star Schema Bridge (`bng_admin_bridge`):** `[bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct]`, with lowercase `resolution` (`'100km'`..`'1km'`). Contains the six `OGL-UK-3.0` **Domains** only (also registered in `osgb_grids.gpkg` as an OGC `attributes` table with single-column SQLite indexes on `domain`, `resolution`, `bng_ref`, and `entity_code`). See `GLOSSARY.md` for `coverage_pct` and **Offshore Tile** semantics.
- **Standalone `vice_county` Bridge (`bng_admin_bridge_vice_county`) & GeoPackage (`osgb_vice_counties.gpkg`):** `bng_admin_bridge_vice_county.parquet` shares the schema of `bng_admin_bridge` and contains only `GPL-3.0-only` `vice_county` rows (absent from `osgb_grids.gpkg` per `docs/adr/0003-vice-county-bridge-split.md`). For desktop GIS users (MapInfo Pro, ArcGIS, QGIS), **`osgb_vice_counties.gpkg`** ships on GitHub Releases only under `GPL-3.0-only`, containing two layers: `vice_county` (111 Watsonian vice-county `MULTIPOLYGON` features in `EPSG:27700` with an R-tree spatial index) and `bng_admin_bridge_vice_county` (non-spatial OGC `attributes` table matching `bng_admin_bridge_vice_county.parquet`, with SQLite indexes on `bng_ref`, `resolution`, and `entity_code`, joinable on `bng_ref` to `osgb_grids.gpkg`). Dataset-level `GPL-3.0-only` and BRC attribution metadata are stored in `gpkg_metadata` / `gpkg_metadata_reference` and `gpkg_contents`. The Hugging Face mirror `charlesroper/osgb-grids-plus-vice-county` remains Parquet-only (`bng_admin_bridge_vice_county.parquet`).
- **GeoPackage Dataset Metadata (`gpkg_metadata`):** Standalone GeoPackages carrying custom dataset metadata store one JSON row with `md_scope = 'dataset'`, `md_standard_uri = 'https://github.com/charlesroper/OSGB_Grids_Plus'`, `mime_type = 'application/json'`, and keys `title`, `crs`, `licence`, `licence_url`, `attribution`, `source` (from `enrichment_snapshots.json`), and `version`, linked via `gpkg_metadata_reference` (`reference_scope = 'geopackage'`).
- **Entity Lookup (`bng_entities`):** `[domain, entity_code, entity_name, licence, target_bridge_file]` across all seven **Domains** (`1,057` distinct **Entities**, including factual Watsonian vice-county numbers and names), using SPDX identifiers (`OGL-UK-3.0`, `GPL-3.0-only`) and the target Parquet filename (`bng_admin_bridge.parquet` or `bng_admin_bridge_vice_county.parquet`).
- **Boundary Snapshot Geometry Columns:** Intact snapshots (`data/cache/enrichments/<domain>.parquet`) expose `(entity_code, entity_name, geometry)`, whereas `ST_Subdivide`-capped caches (`*_subdivided.parquet` and `data/cache/gb_12nm_subdivided.parquet`) expose `geom`.

## Release Metadata & Integrity Contract
- **Build Manifest (`manifest.json`):** Uses `"schema_version": "1.0"` and records `extent` (`"gb_12nm"`), `release_tag` (`"latest"`), `download_url`, `crs` (`"EPSG:27700"`), `licence` (`"CC-BY-4.0"`), tool versions, SHA-256 digests for all 12 `dist/` outputs, per-output SPDX licences (`"GPL-3.0-only"` on `bng_admin_bridge_vice_county` and `osgb_vice_counties_gpkg`), and hashes for `enrichments.toml` and `enrichment_snapshots.json`.
- **Boundary Snapshot Manifest (`enrichment_snapshots.json`):** Uses `"schema_version": "1.0"` and records authoritative upstream `https://` source URLs (including the OS Boundary-Line API URL rather than local scratch paths), licences, attribution, fragment/entity counts, and SHA-256 digests for all seven **Domains**.
- **Frictionless Data Package (`datapackage.json`):** Auto-generated via `uv run ci_sync.py generate-metadata` (committed at the repository root and attached to every **CalVer** release), describing all 14 core assets with remote `Latest` download URLs, byte sizes, `sha256:<hex>` digests, SPDX licences, column schemas, and deduplicated upstream sources read directly from `manifest.json` and `enrichment_snapshots.json`.
- **Checksums (`dist/SHA256SUMS`):** Coreutils `sha256sum`-compatible digest list covering all 15 other release assets (flat filenames matching the GitHub Release layout); verify downloaded assets with `sha256sum -c SHA256SUMS`.

## Upstream Ingestion & Cache
- Use static CDN-hosted OS Boundary-Line, direct FeatureServer ObjectID chunking, or static mirrors (see `docs/RUNBOOK.md`), and cache subdivided boundaries on the `boundaries-cache` GitHub Release tag.

## Boundary Snapshot Store Contract
- **Store ownership:** `BoundarySnapshotStore` owns `enrichments.toml` parsing, `enrichment_snapshots.json` read/write/validation, **Boundary Snapshot** hydration, and GeoParquet `EPSG:27700` plus 256-vertex checks.
- **Workspace root:** `WorkspacePaths(base_dir)` derives canonical paths from one base directory (default `.`). It keeps the path as given and does not call `Path.resolve()`.
- **Relative paths:** Store methods resolve relative explicit paths (`load_enrichments`, `load_index`, `save_index`) against `workspace.base_dir`. Relative `raw_parquet`, `cache_parquet`, `intact.path`, and `subdivided.path` values also resolve against `workspace.base_dir`.
- **Index validation:** `load_index(create=False)` requires an existing JSON object with a `domains` object and string `schema_version` equal to `"1.0"`. With `create=True`, a missing file returns a new `"1.0"` index. Domain entries validate on access.
- **Errors:** The store raises `ValueError` or `FileNotFoundError`. `verify_pipeline.py` converts these store failures to `AssertionError`.
- **Local-only mode:** If callers omit `snapshot_index`, the store reads local snapshot files without SHA-256 verification. Validation methods still check CRS and the 256-vertex cap.
- **Download seam:** The store accepts `download(url, dest)`. It owns the temporary file, SHA-256 verification, and atomic rename.

## GeoPackage Packaging Contract
- **Ownership:** `GeoPackageBuilder` in `geopackage.py` owns temporary `.tmp.gpkg` assembly, multi-layer append via in-process `terrio.convert`, atomic replacement on success, cleanup on failure, and `preserve_existing=True` copy-before-update behavior (raising `FileNotFoundError` when the target is missing).
- **Attributes and indexes:** `add_attributes()` registers one non-spatial Parquet table as an OGC `attributes` table with in-process `terrio.convert` and falls back to `sqlite3` only when `terrio` fails or does not mark `data_type = 'attributes'`. Attribute indexes are always created with `sqlite3`.
- **Metadata and contents:** `set_contents()` updates `gpkg_contents` identifier and description. `set_metadata()` writes the JSON `gpkg_metadata` / `gpkg_metadata_reference` / `gpkg_extensions` rows. `GeoPackageBuilder.row_count()`, `has_attributes_table()`, and `table_row_count()` expose the small GeoPackage reads used by `build_bridge.py`; `verify_pipeline.py` keeps independent raw `sqlite3` checks.
