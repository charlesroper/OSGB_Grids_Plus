# Field Notes — OSGB Grids Plus

An engineering journal documenting the greenfield construction of `OSGB_Grids_Plus` with DuckDB, Terrio, and GitHub Actions. Each milestone entry captures the problem, core geospatial/database concepts, implementation tradeoffs, empirical telemetry, and edge cases encountered.

<!--
Entry Template (5 sections — describe the architecture as built, not diffs against earlier versions):
1. Engineering Problem
2. Concept Primer
3. Implementation & Tradeoffs
4. Empirical Telemetry
5. Gotchas & Edge Cases
-->

---

## Issue #1 — Greenfield Foundation, 12NM Boundary Ingestion & MVP Core Grids

### 1. The Engineering Problem & Why It Matters

Generating British National Grid (`EPSG:27700`) grids across seven resolutions (100 km down to 1 km) is mathematically trivial in isolation — a pair of nested loops over `(0..700000, 0..1300000)` produces 910,000 1 km squares. The real engineering problem is **coastal and maritime classification at scale**:

1. Roughly 60% of the 700 km × 1,300 km BNG rectangle is open ocean. Shipping unfiltered ocean tiles bloats storage and slows every downstream join.
2. Users need Great Britain (`england`, `wales`, `scotland`) out to the **12 Nautical Mile (12NM) territorial sea limit**, excluding Northern Ireland, the Republic of Ireland, and the Isle of Man (including its 12NM enclave).
3. Authoritative UK coastlines contain **7.33 million vertices** across 2,717 onshore and devolved marine polygons. Running point-in-polygon or intersection tests against unsubdivided multi-million-vertex coastlines turns a sub-minute build into an hours-long bottleneck.

### 2. Concept Primer

- **DuckDB SQL Macros & Vectorised Execution:** Instead of calling Python functions row-by-row (UDF overhead), DuckDB SQL Macros inline pure arithmetic and string expressions directly into the C++ vectorised execution engine. All 506,866 BNG grid references across seven layers are computed inside DuckDB without touching Python loops.
- **DINTY Tetrads (2 km):** Used extensively in UK ecological recording, a 10 km hectad divides into 25 squares of 2 km × 2 km labelled `A`–`Z` omitting `O`, running South-to-North up each column and then West-to-East across columns. Row 4 spells **D-I-N-T-Y** (`TQ38D`, `TQ38I`, `TQ38N`, `TQ38T`, `TQ38Y`).
- **Why `ST_Subdivide` Solves the Coastal Bounding-Box Problem:** A spatial join runs in two steps: a fast primary filter comparing Minimum Bounding Boxes (MBBs), followed by an exact secondary polygon intersection test. A single unsubdivided polygon for England or Scotland has an MBB covering half of Great Britain, defeating the primary filter for nearly every tile. `ST_Subdivide(geom, 256)` dices complex polygons into fragments capped at 256 vertices each, shrinking MBBs to tight local tiles so DuckDB's spatial join operator prunes >99% of candidates before exact geometry tests run.
- **2D Sliver-Proof Intersection (`>= 1.0 m²`):** `ST_Intersects` alone returns `TRUE` for 0D corner touches and 1D shared edges, causing adjacent countries to bleed across borders. Requiring `ST_Area(ST_Intersection(tile, boundary)) >= 1.0` keeps only genuine 2D areal overlaps.
- **Columnar Coordinate Shredding & Hilbert Curves:** Setting `geometry_minimum_shredding_size = 0` tells DuckDB to shred geometries into columnar coordinate arrays rather than opaque WKB blobs. Sorting outputs by `ST_Hilbert(geometry, bounds::BOX_2D)` clusters spatially adjacent tiles into contiguous Parquet row groups, dramatically improving ZSTD compression and bounding-box pushdown.

### 3. Implementation & Tradeoffs

- **Boundary Sources (Zero GDAL, Zero ArcGIS Hub Dynamic Queues):**
  - **Onshore GB:** OS OpenData Boundary-Line (`bdline_gpkg_gb.zip`, `country_region` layer, native `EPSG:27700`) extracted directly to GeoParquet via `terrio convert`.
  - **0–12NM Devolved Territorial Sea:** Combined three official OGL v3.0 inshore marine plan datasets (`outSR=27700`): MMO England Inshore (`regionref LIKE '%_i'`), Welsh National Marine Plan (`name = 'Inshore Region'`), and Marine Scotland's 11 Scottish Marine Regions (`entitycode = 'S41'`) fetched via a 2-step ObjectID chunker (`fetch_boundaries.py`).
- **Pre-Dump Parallel Subdivision:** In DuckDB 2.0.1, `ST_Subdivide(geom, 256)` returns a single `GEOMETRYCOLLECTION` per input row and must be unpacked with `(unnest(ST_Dump(ST_Subdivide(geom, 256)))).geom`. Crucially, we also run `ST_Dump` on MultiPolygons *before* `ST_MakeValid` and `ST_Subdivide`, allowing repair and subdivision to parallelise across cores rather than stalling single-threaded on a single multi-million-vertex MultiPolygon.
- **Two-Stage Hierarchical Pruning (`build_grids.py`):** Stage 1 identifies the 60 active 100 km squares intersecting GB 12NM (pruning 31/91 open-ocean squares immediately). Stage 2 generates 50 km down to 1 km candidates strictly within those 60 squares, applies `ST_Contains` short-circuiting for interior tiles, tags every layer with `ST_SetCRS(geometry, 'EPSG:27700')`, sorts by native `ST_Hilbert`, and packages all seven layers into `dist/osgb_grids.gpkg` via `terrio convert --append --nln`.
- **Native `ST_Hilbert` vs `lindel`:** Dropped the third-party `lindel` community extension in favour of `spatial`'s built-in `ST_Hilbert` (~20 m grid precision over GB, zero extra extension dependency).

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1`, Terrio `0.14.0`, and `osbng` `0.5.1`:

| Metric | Value |
| --- | --- |
| Raw boundary rows / vertices / invalid geoms | 2,717 rows / 7,325,758 vertices / 8 repaired |
| Subdivided cache (`gb_12nm_subdivided.parquet`) | 75,446 fragments (max 256 vertices/frag) / 69.71 MB / 100.55 s |
| Stage 1 active 100 km squares | 60 / 91 (5.35 s) |
| Total pipeline (`build_grids.py`, all 7 layers + GPKG) | **58.95 s** |
| Combined GeoParquet size (7 layers, ZSTD) | **6.35 MB** (506,866 total tiles) |
| Multi-layer GeoPackage (`dist/osgb_grids.gpkg`) | **98.23 MB** (all 7 layers, `EPSG:27700`) |

| Layer | Tiles | Parquet Size | DuckDB Build | Terrio GPKG Append |
| --- | ---: | ---: | ---: | ---: |
| `bng_grid_100km` | 60 | 3.8 KB | 0.17 s | 0.52 s |
| `bng_grid_50km` | 204 | 5.8 KB | 5.62 s | 0.41 s |
| `bng_grid_20km` | 1,106 | 18.3 KB | 5.92 s | 0.36 s |
| `bng_grid_10km` | 4,130 | 64.0 KB | 6.61 s | 0.44 s |
| `bng_grid_5km` | 15,971 | 214.9 KB | 8.01 s | 0.54 s |
| `bng_grid_2km` | 97,680 | 1.31 MB | 4.34 s | 2.03 s |
| `bng_grid_1km` | 387,715 | 4.74 MB | 8.80 s | 8.34 s |

Verification (`verify_pipeline.py`) passed in 13 s with **100% mathematical parity against `osbng`** across all 408,080 tiles in the 100 km, 50 km, 10 km, 5 km, and 1 km layers, plus DINTY/20 km unit tests, Isle of Man exclusion checks, and GeoParquet `EPSG:27700` PROJJSON footer assertions.

### 5. Gotchas & Edge Cases Encountered

1. **Scottish Marine Regions Single-Request Timeout:** Querying all 11 Scottish Marine Regions (`entitycode = 'S41'`) in one FeatureServer GeoJSON request stalled indefinitely. Switching to the 2-step ObjectID chunker (`returnIdsOnly=true`, then per-FID `objectIds=<id>`) fetched all 11 regions (~52 MB total) reliably in 37.4 s.
2. **Pre-Dump Before `ST_MakeValid`:** Eight polygons across the 7.33M-vertex raw boundaries failed `ST_IsValid`. Running `ST_MakeValid` on raw MultiPolygons stalled single-threaded; unpacking MultiPolygons with `ST_Dump` first let DuckDB repair only the broken rings and subdivide in parallel across cores.
3. **Never Put `ST_Union_Agg` Inside a `HAVING` Clause:** Even when guarded by an `OR` short-circuit, SQL evaluates every aggregate function in `HAVING` before filtering. Putting `ST_Union_Agg(b.geom)` in `HAVING` forced DuckDB to union tens of thousands of subdivided fragments back together per 100 km tile (30.0 s for Stage 1). Removing it and short-circuiting interior tiles via `ST_Contains` cut Stage 1 to 5.35 s (5.6× faster).

---

## Issue #2 — Star Schema Bridge Engine & Benchmarking

### 1. The Engineering Problem & Why It Matters

A single BNG grid tile frequently straddles multiple administrative boundaries (countries, counties, constituencies, vice-counties, national parks). Storing administrative attributes as wide columns directly on the seven core grid tables fails on two fronts:

1. **Many-to-Many Cardinality:** A 10 km or 100 km tile can intersect dozens of counties or constituencies; flattening them into a single row either loses data (picking a "majority" winner) or bloats every spatial layer with array columns that GIS tools like QGIS cannot filter cleanly.
2. **Duplicated Geometry & Pipeline Coupling:** Adding a new boundary domain should never require rewriting core grid geometries or hardcoding new Python joins. We need a declarative registry (`enrichments.toml`) feeding a single generic spatial-join engine (`build_bridge.py`) that emits one compact non-spatial bridge table (`bng_admin_bridge`) for both GeoParquet and GeoPackage consumers.

### 2. Concept Primer

- **Star Schema Bridge Table (`bng_admin_bridge`):** Keeps the 7 core spatial grid layers lean and immutable while recording every many-to-many tile-to-entity overlap in a normalised fact table: `[bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct]`. Consumers join on `(bng_ref, resolution)` and filter by `domain` (or `coverage_pct`).
- **Onshore vs. Offshore Semantics:** Core grids include GB out to the 12NM territorial sea limit, whereas administrative boundaries (countries, counties, constituencies) end at Mean Low Water. Computing `coverage_pct = intersection_area_m2 / tile_area_m2 * 100` over total tile area preserves true areal coverage for coastal tiles, while offshore tiles legitimately carry core country flags with zero onshore bridge rows.
- **OGC GeoPackage `attributes` Tables:** The OGC GeoPackage spec defines `gpkg_contents.data_type = 'attributes'` for non-spatial tables stored alongside spatial feature layers in the same `.gpkg` container, letting GIS clients open and join `bng_admin_bridge` natively without dummy geometries.

### 3. Implementation & Tradeoffs

- **Declarative Registry (`enrichments.toml`) + Stdlib `tomllib`:** Zero new runtime dependencies. Each `[[enrichments]]` block declares its `domain`, `source_type` (`gpkg` or `parquet`), source/cache paths, `code_column`, `name_column`, and optional `where` filter. Seeded with onshore GB `country` (`data/raw/country_region.parquet` from OS Boundary-Line `bdline_gb.gpkg`) so the engine is verified end-to-end immediately; subsequent enrichments (#3–#6) append entries declaratively.
- **Single-Pass Aggregation CTE (`build_bridge.py`):** Each domain is pre-dumped, repaired (`ST_MakeValid`), subdivided (`ST_Subdivide(geom, 256)`), Hilbert-sorted, and cached in `data/cache/enrichments/<domain>_subdivided.parquet`. The join evaluates `ST_Contains` short-circuiting and `ST_Area(ST_Intersection(...))` once inside a `WITH agg AS (...)` CTE, then filters `intersection_area_m2 >= 1.0` and computes `coverage_pct`.
- **Terrio-First OGC Attributes Registration:** Tested `terrio convert dist/bng_admin_bridge.parquet dist/osgb_grids.gpkg --nln bng_admin_bridge --nlt NONE --overwrite` on Terrio `0.14.0` — it natively registers `gpkg_contents.data_type = 'attributes'`, preserves all 7 spatial feature layers, and is idempotent on re-run. Retained a Python stdlib `sqlite3` fallback in `register_gpkg_attributes()` if Terrio fails or omits `data_type = 'attributes'`.
- **Empirical Benchmarking (`benchmark_subdivide.py`):** Benchmarks raw (`country_region.parquet`) vs. subdivided (`country_subdivided.parquet`) spatial joins with exact row-count parity assertions and graceful `duckdb.OutOfMemoryException` handling when raw joins exhaust memory.

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1` (2.6 GiB container memory cap) and Terrio `0.14.0` using OS Boundary-Line onshore GB countries (`country_region`, 2,699 polygons / 4,642,851 vertices, max 1,664,088 vertices/poly → subdivided to 48,068 fragments / 4,868,950 vertices, max 256 vertices/frag):

| Metric | Value |
| --- | --- |
| Subdivided cache (`country_subdivided.parquet`) | 48,068 fragments (max 256 verts/frag) / 58.15 s |
| Bridge join across all 7 resolutions (`build_bridge.py`) | **34.62 s** (320,845 total rows) |
| `dist/bng_admin_bridge.parquet` (ZSTD) | **0.90 MB** (948,415 bytes) |
| GPKG `attributes` registration via Terrio (`--nlt NONE --overwrite`) | **2.03 s** (`dist/osgb_grids.gpkg` = 117.81 MB) |
| Offshore 1 km tiles with zero onshore `country` rows | 144,918 / 387,715 tiles (37.4%) |

**Raw vs. Subdivided Throughput (`benchmark_subdivide.py`):**

| Resolution | Grid Tiles | Bridge Rows | Raw (s) | Subdivided (s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| `100km` | 60 | 62 | 18.76 s | 3.87 s | **4.8×** |
| `50km` | 204 | 181 | OOM (>2.6 GiB) | 4.91 s | — |
| `20km` | 1,106 | 837 | skipped (OOM) | 5.37 s | — |
| `10km` | 4,130 | 2,918 | skipped (OOM) | 7.12 s | — |
| `5km` | 15,971 | 10,690 | skipped (OOM) | 6.47 s | — |
| `2km` | 97,680 | 62,604 | skipped (OOM) | 8.53 s | — |
| `1km` | 387,715 | 243,553 | skipped (OOM) | 7.70 s | — |

Subdivision keeps join latency nearly flat across a **6,462× increase in tile count** (3.87 s for 60 tiles vs. 7.70 s for 387,715 tiles), whereas unsubdivided polygons OOM at just 204 tiles (`50km`).

### 5. Gotchas & Edge Cases Encountered

1. **Unsubdivided Polygons OOM at 204 Tiles:** Joining `bng_grid_50km` (only 204 tiles) against raw `country_region.parquet` triggered `duckdb.OutOfMemoryException` at 2.6 GiB because the 1.66M-vertex England polygon is replicated across intersecting candidate tiles during spatial join probing. `ST_Subdivide(geom, 256)` eliminates both the memory blow-up and the latency cliff.
2. **DuckDB `DECIMAL` Literals vs. `sqlite3` Binding:** In the `sqlite3` fallback path, Parquet columns written from SQL numeric literals (e.g. `100.0`) come back as `decimal.Decimal` in Python, which `sqlite3.executemany` rejects (`ProgrammingError`). Explicitly casting `CAST(intersection_area_m2 AS DOUBLE)` and `CAST(coverage_pct AS DOUBLE)` in the DuckDB reader guarantees native `float` binding.
3. **Terrio `--nlt NONE --overwrite` Preserves Feature Layers:** Verified that `terrio convert ... --nln bng_admin_bridge --nlt NONE --overwrite` cleanly replaces only the `bng_admin_bridge` attributes table while leaving all 7 spatial `features` layers in `osgb_grids.gpkg` intact.

---

## Issue #3 — Enrichment: ITL1 Regions & Counties/Unitary Authorities

### 1. The Engineering Problem & Why It Matters

Extending `bng_admin_bridge` with upper-tier local authorities (`county_unitary`) and ONS International Territorial Level 1 regions (`itl1`) introduces two distinct ingestion challenges that must plug cleanly into `enrichments.toml` and `build_bridge.py`:

1. **Multi-Layer Wall-to-Wall Authority Partition (`county_unitary`):** OS Boundary-Line splits upper-tier Great Britain local government across two separate GeoPackage layers: `county` (21 English Shire Counties `CTY` + 1 overlapping `Greater London Authority` `GLA` polygon) and `district_borough_unitary` (117 Unitary Authorities `UTA` across England/Wales/Scotland, 36 Metropolitan Districts `MTD`, 33 London Boroughs `LBO`, and 164 lower-tier Shire Districts `DIS`). Selecting all rows from both layers would double-count London (`GLA` vs. 33 `LBO`s) and all 21 Shire Counties (`CTY` vs. 164 `DIS`s).
2. **Remote ONS FeatureServer Pagination (`itl1`):** ONS statistical boundaries are hosted on ArcGIS FeatureServer (`services1.arcgis.com`), where bulk GeoJSON queries over multi-million-vertex national regions can stall or truncate. Fetching via a 2-step ObjectID chunker (`returnIdsOnly=true`, then per-OID `objectIds=...&outSR=27700&f=geojson`) makes ingestion deterministic and resumable.

### 2. Concept Primer

- **Upper-Tier CTYUA Partition:** Filtering `county` + `district_borough_unitary` to `Area_Code IN ('CTY', 'UTA', 'MTD', 'LBO')` yields an exact 207-entity wall-to-wall partition of Great Britain with zero overlaps and zero `NULL` `Census_Code` values.
- **2-Step ObjectID Chunking:** Instead of issuing a single unbounded FeatureServer export, Step 1 requests only matching `objectIds` (`returnIdsOnly=true&f=json`), and Step 2 fetches each feature individually with `outSR=27700&f=geojson`, converts each chunk to GeoParquet via `terrio convert --a-srs EPSG:27700`, and unions them in DuckDB with `union_by_name=true` and `ST_SetCRS(geometry, 'EPSG:27700')`.

### 3. Implementation & Tradeoffs

- **Multi-Layer `gpkg` Support (`build_bridge.py`):** Extended `Enrichment` with `layers: tuple[str, ...]` (validated as mutually exclusive with `layer`) and updated `ensure_raw_parquet()` to convert each layer via `terrio convert` into a temporary directory and union them with `_union_parquets()`. Because both `county` and `district_borough_unitary` share the identical 17-column OS Boundary-Line schema, `where = "Area_Code IN ('CTY', 'UTA', 'MTD', 'LBO')"` applies uniformly after unioning.
- **Resumable `featureserver` Chunker (`build_bridge.py`):** Added `source_type = "featureserver"` (keeping `Enrichment.source` as `str` so URLs are never mangled by `Path`). Per-ObjectID GeoJSON and Parquet chunks are cached in `data/raw/<domain>_chunks/` so interrupted downloads resume cleanly without re-fetching completed regions.
- **GB Scope Filtering:** `itl1` queries `International_Territorial_Level_1_January_2021_UK_BFC_2022` with `where = "ITL121CD <> 'TLN'"` to exclude Northern Ireland (`TLN`), leaving the 11 Great Britain ITL1 regions (`TLC`–`TLM`).

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1` (2.6 GiB container memory cap) and Terrio `0.14.0`:

| Domain | Source | Entities | Fragments (max 256 verts) | Subdivide (s) | Bridge Join (s) | Bridge Rows |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `country` | OS Boundary-Line (`country_region`) | 3 | 48,068 | 0.00 s (cached) | 33.18 s | 320,845 |
| `county_unitary` | OS Boundary-Line (`county` + `district_borough_unitary`) | 207 | 67,103 | 66.52 s | 55.22 s | 349,898 |
| `itl1` | ONS FeatureServer (11 ObjectID chunks) | 11 | 37,208 | 39.32 s | 29.93 s | 322,016 |

- **Total `build_bridge.py` runtime (with `itl1` download + subdivision + 3-domain join + GPKG registration):** **347.67 s**
- **`dist/bng_admin_bridge.parquet` (ZSTD):** **992,759 rows**, **4.02 MB** (`4,214,008` bytes)
- **GPKG `attributes` registration (`terrio --nlt NONE --overwrite`):** **6.09 s** (`dist/osgb_grids.gpkg` = **163.08 MB** / `171,003,904` bytes)
- **`verify_pipeline.py`:** Exited `0` in **13 s** — all 3 domains present across all 7 resolutions, `itl1` = 11 entities (0 `TLN`, `TQ38` → `TLI` London), `county_unitary` = 207 entities (0 `GLA`/`DIS`, `TQ38` includes `E09000001` City of London), and all `manifest.json` SHA-256 hashes verified.

### 5. Gotchas & Edge Cases Encountered

1. **String vs. `Path` for `Enrichment.source`:** Storing `source` as `pathlib.Path` collapses `https://` into `https:/` on POSIX, breaking `featureserver` URLs. Keeping `Enrichment.source: str` and converting to `Path` only for local `parquet`/`gpkg` branches avoids URL corruption.
2. **GLA & Lower-Tier Shire Districts in OS Boundary-Line:** `county` includes `Greater London Authority` (`E61000001`, `GLA`) which overlaps the 33 London Boroughs (`LBO`), and `district_borough_unitary` includes 164 lower-tier Shire Districts (`DIS`) which overlap the 21 Shire Counties (`CTY`). Filtering `Area_Code IN ('CTY', 'UTA', 'MTD', 'LBO')` is verified in `verify_pipeline.py` to yield the exact 207 upper-tier authorities.

---

## Issue #4 — Enrichment: Westminster Parliamentary Constituencies

### 1. The Engineering Problem & Why It Matters

Adding Great Britain's 632 Westminster Parliamentary Constituencies (`westminster_const`) to `bng_admin_bridge` completes the core electoral geography domain for the Star Schema bridge. Because constituency boundaries follow detailed coastal, riverine, and ward-level geometry across 632 entities, unsubdivided spatial joins against 506,866 BNG grid tiles would exceed local container memory (`~2.6 GiB`); they must flow through the same `ST_Subdivide(geom, 256)` cache and declarative `enrichments.toml` registry as `country` and `county_unitary`.

### 2. Concept Primer

- **Great Britain Westminster Constituencies:** OS OpenData Boundary-Line (`bdline_gb.gpkg`, layer `westminster_const`) ships all 632 Great Britain constituencies (543 England `E14`, 57 Scotland `S14`, 32 Wales `W07`), already omitting Northern Ireland's 18 constituencies. Every row carries `Area_Code = 'WMC'`, a non-null `Census_Code`, and `Name`.

### 3. Implementation & Tradeoffs

- **Declarative Registry (`enrichments.toml`):** Registered `[[enrichments]]` with `domain = "westminster_const"`, `source_type = "gpkg"`, `layer = "westminster_const"`, `code_column = "Census_Code"`, `name_column = "Name"`, and `where = "Area_Code = 'WMC'"`. No changes to `build_bridge.py` were required because the single-layer GeoPackage → `terrio convert` → `ST_Subdivide` → 7-resolution bridge pipeline already handles it generically.
- **Verification & Invariants (`verify_pipeline.py`, `tests/test_bridge.py`):** Added `westminster_const` to the 7-resolution coverage check, asserted exactly 632 distinct `entity_code` values with zero Northern Ireland (`N%`) codes, and spot-checked `TQ38` (`10km`) for `E14001172` (`Cities of London and Westminster Boro Const`).

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1` and Terrio `0.14.0`:

| Domain | Source | Entities | Fragments (max 256 verts) | Subdivide (s) | Bridge Join (s) | Bridge Rows |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `country` | OS Boundary-Line (`country_region`) | 3 | 48,068 | 0.00 s (cached) | 30.73 s | 320,845 |
| `county_unitary` | OS Boundary-Line (`county` + `district_borough_unitary`) | 207 | 67,103 | 0.00 s (cached) | 48.34 s | 349,898 |
| `itl1` | ONS FeatureServer (11 ObjectID chunks) | 11 | 37,208 | 0.01 s (cached) | 30.85 s | 322,016 |
| `westminster_const` | OS Boundary-Line (`westminster_const`) | 632 | 85,683 | 73.66 s | 65.05 s | 380,071 |

- **Total `build_bridge.py` runtime (subdividing `westminster_const` + 4-domain join + GPKG registration):** **292.24 s**
- **`dist/bng_admin_bridge.parquet` (ZSTD):** **1,372,830 rows**, **6.78 MB** (`7,113,119` bytes)
- **GPKG `attributes` registration (`terrio --nlt NONE --overwrite`):** **23.35 s** (`dist/osgb_grids.gpkg` = **198.38 MB** / `208,015,360` bytes)
- **`verify_pipeline.py`:** Exited `0` in **16 s** — all 4 domains present across all 7 resolutions, `westminster_const` = 632 entities (0 `N%`, `TQ38` includes `E14001172`), and all `manifest.json` SHA-256 hashes verified.

### 5. Gotchas & Edge Cases Encountered

1. **Higher Fragment Count Drives Join Time:** With 632 entities, `westminster_const` subdivides into 85,683 fragments (more than `county_unitary`'s 67,103) and produces 380,071 bridge rows across 7 resolutions, making it the largest single domain in `bng_admin_bridge` while remaining well within the 2.6 GiB container memory ceiling.

---

## Issue #6 — Enrichment: National Parks & National Landscapes (AONBs / NSAs)

### 1. Engineering Problem

Add Great Britain-wide statutory conservation designations to the **Administrative Bridge** (`bng_admin_bridge`) across all 7 resolutions (`100km` through `1km`):

- `national_park`: all 15 National Parks across England, Wales, and Scotland.
- `national_landscape`: all 38 England and Wales National Landscapes (formerly Areas of Outstanding Natural Beauty) plus all 40 Scottish National Scenic Areas (78 **Entities** total).

Because no single agency publishes a Great Britain-wide National Landscapes / NSAs service, `build_bridge.py` must ingest multiple agency REST endpoints with heterogeneous column schemas and colliding integer IDs into one unified **Domain** while preserving zero-duplication across cross-border designations (Wye Valley) and `<= 100%` **Coverage Percentage** invariants.

### 2. Concept Primer

- **National Parks (`national_park`):** ONS Open Geography Portal publishes a single GB-wide Full Resolution Clipped (`BFC`) FeatureServer (`National_Parks_December_2022_Boundaries_GB_BFC_V4`) covering all 15 statutory parks with official GSS codes (`E26*` for 10 English parks including The Broads, `W18*` for 3 Welsh parks, and `S21*` for 2 Scottish parks).
- **National Landscapes & Scottish NSAs (`national_landscape`):** Three OGL v3.0 agencies publish native `EPSG:27700` ArcGIS REST services:
  1. Natural England (`Areas_of_Outstanding_Natural_Beauty_England/FeatureServer/0`, 34 **Entities**, including the full cross-border Wye Valley polygon covering both England and Wales).
  2. Natural Resources Wales (`Area_of_Outstanding_Natural_Beauty/FeatureServer/0`, 4 Wales-only **Entities** after excluding `WYE VALLEY (England)` and `WYE VALLEY (Wales)`).
  3. Scottish Government (`ScotGov/ProtectedSites/MapServer/3`, 40 Scottish National Scenic Areas).
- **Code Namespacing:** Natural England (`CODE`: `1`–`37`) and Scottish Government (`nsacode`: `1`–`40`) share overlapping integer IDs. Prefixing codes at ingest (`ENL-`, `WNL-`, `SNSA-`) guarantees globally unique `entity_code` keys within the `national_landscape` **Domain**.

### 3. Implementation & Tradeoffs

- **Composite Source Support (`build_bridge.py`, `enrichments.toml`):** Added `source_type = "composite"` with `[[enrichments.sources]]` sub-entries (`CompositeSource` dataclass: `source`, `code_column`, `name_column`, optional `where`, optional `code_prefix`). Extracted a shared `_fetch_featureserver_chunks()` helper reused by both single-endpoint `featureserver` and multi-endpoint `composite` **Domains**. Each composite sub-source is normalised to `(entity_code, entity_name, ST_SetCRS(geometry, 'EPSG:27700'))` before unioning into `raw_parquet`.
- **Invalid MultiPolygon Repair Before `ST_Dump` (`build_bridge.py`):** Moved `CASE WHEN ST_IsValid(geom) THEN geom ELSE ST_MakeValid(geom) END` ahead of `(unnest(ST_Dump(geom))).geom` in `ensure_subdivided_cache()`. Valid MultiPolygons bypass `ST_MakeValid` and still unpack across CPU cores before `ST_Subdivide(geom, 256)`, while invalid MultiPolygons with overlapping enclave rings are repaired as whole geometries before dumping.
- **Verification (`verify_pipeline.py`, `tests/test_bridge.py`):** Added unit tests for `composite` registry parsing/validation, multi-source chunked fetch with `code_prefix` normalisation, and invalid MultiPolygon enclave repair. Generalised the `domain_invariants` loop in `verify_pipeline.py` to support multiple 10 km spot-checks per **Domain** (`national_park`: 15 entities, `NY20`/`SH65`/`NN99`; `national_landscape`: 78 entities, zero `WNL-2456`, `SO50`/`SS48`/`HU34`).

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1` and Terrio `0.14.0` (incremental rebuild using `data/cache/bridge/` for the 4 existing **Domains**):

| Domain | Source | Entities | Fragments (max 256 verts) | Subdivide (s) | Bridge Join (s) | Bridge Rows |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `country` | OS Boundary-Line (`country_region`) | 3 | 48,068 | 0.00 s (cached) | 0.00 s (cached) | 320,845 |
| `county_unitary` | OS Boundary-Line (`county` + `district_borough_unitary`) | 207 | 67,103 | 0.00 s (cached) | 0.00 s (cached) | 349,898 |
| `itl1` | ONS FeatureServer (11 ObjectID chunks) | 11 | 37,208 | 0.00 s (cached) | 0.00 s (cached) | 322,016 |
| `westminster_const` | OS Boundary-Line (`westminster_const`) | 632 | 85,683 | 0.00 s (cached) | 0.00 s (cached) | 380,071 |
| `national_park` | ONS FeatureServer (15 ObjectID chunks) | 15 | 5,799 | 5.03 s | 8.31 s | 34,989 |
| `national_landscape` | Composite NE + NRW + ScotGov (78 ObjectID chunks) | 78 | 24,806 | 20.87 s | 16.43 s | 56,787 |

- **Incremental `build_bridge.py` runtime (subdividing + joining both new domains + GPKG registration):** **82.79 s**
- **`dist/bng_admin_bridge.parquet` (ZSTD):** **1,464,606 rows**, **7.41 MB** (`7,765,543` bytes)
- **GPKG `attributes` registration (`terrio --nlt NONE --overwrite`):** **23.85 s** (`dist/osgb_grids.gpkg` = **205.30 MB** / `215,277,568` bytes)
- **`verify_pipeline.py`:** Exited `0` in **15.88 s** — all 6 **Domains** verified across all 7 resolutions, zero rows with `coverage_pct > 100.0001`, and all `manifest.json` SHA-256 hashes verified.

### 5. Gotchas & Edge Cases Encountered

1. **Invalid MultiPolygon Enclaves Caused `200%` Coverage Before Repair-First Fix:** ArcGIS GeoJSON exports for Eryri (`W18000003`) and several English National Landscapes (e.g. Kent Downs `ENL-18`, High Weald `ENL-14`) contain invalid MultiPolygons where enclave rings appear as separate overlapping outer polygon parts. Running `ST_Dump` before `ST_MakeValid` split those parts into independent rows and double-counted enclave **Grid Tiles** at `200%` coverage (64 rows in `national_park`, 185 rows in `national_landscape`). Repairing invalid MultiPolygons with `ST_MakeValid` before `ST_Dump` restored Eryri's exact ONS area (`2,123,068,320 m²`) and eliminated all `> 100%` rows.
2. **Cross-Border Wye Valley Duplication:** Natural England's `Wye Valley` polygon (`STAT_AREA = 327.35 km²`) already covers both the English (`210.04 km²`) and Welsh (`117.28 km²`) sides of the Wye Valley National Landscape, while NRW's service also ships both `WYE VALLEY (England)` and `WYE VALLEY (Wales)` (`ISIS_ID = 2456`). Filtering NRW with `AONB_NAME NOT LIKE 'WYE VALLEY%'` keeps all 38 E/W National Landscapes with zero overlap.
3. **NatureScot WFS Naming Trap:** `administrative:nsareas` on `ogc.nature.scot` holds NatureScot's 5 Operational Areas rather than the 40 National Scenic Areas; the authoritative 40-feature NSA layer lives on Scottish Government's `maps.gov.scot/server/rest/services/ScotGov/ProtectedSites/MapServer/3`.

---

## Epic #10 (Issues #11–#13) — Decoupled Boundary Snapshot Ingestion & Offline Bridge Build

### 1. Engineering Problem

Upstream UK geospatial agencies (ArcGIS REST FeatureServers, OS Boundary-Line GeoPackage mirrors) routinely experience SSL hiccups, schema variation, and timeouts, making live network fetches unsuitable inside core build steps. Separating upstream ingestion (`fetch_enrichments.py`) from the offline Star Schema spatial join (`build_bridge.py`) provides reproducible **Administrative Bridge** builds backed by versioned **Boundary Snapshots**, cryptographic SHA-256 verification, per-**Domain** fault isolation, fail-fast spatial invariant guards, and automated end-to-end verification.

### 2. Concept Primer

- **Dual Boundary Snapshots (`enrichment_snapshots.json`):** Each registered **Domain** in `enrichments.toml` is materialised into two `EPSG:27700` ZSTD GeoParquet files under `data/cache/enrichments/`:
  1. `<domain>.parquet` — repaired intact **Entities** normalised to `(entity_code, entity_name, geometry)` for GIS consumers and downstream analytical inspection.
  2. `<domain>_subdivided.parquet` — `ST_MakeValid`-before-`ST_Dump` repaired and `ST_Subdivide(geom, 256)`-capped fragments ordered by `ST_Hilbert` for fast **Administrative Bridge** joins.
- **Content-Addressed Hydration:** `enrichment_snapshots.json` (`schema_version: 1`) records exact byte sizes, `entity_count`, fragment counts, `max_vertices`, UK OGL v3.0 attribution, and SHA-256 digests for all 12 assets. When local subdivided snapshots are absent, `build_bridge.py` streams them from the `boundaries-cache` GitHub Release and verifies their SHA-256 hashes before joining.
- **Pre-Cache Join Guards:** Before atomically writing `data/cache/bridge/<domain>.parquet` or registering `bng_admin_bridge` in `dist/osgb_grids.gpkg`, every **Domain** join asserts `MAX(coverage_pct) <= 100.0001` and `MIN(intersection_area_m2) >= 1.0`.

### 3. Implementation & Tradeoffs

- **Standalone Snapshot Ingestion CLI (`fetch_enrichments.py`):** Owns `load_enrichments()` strict per-`source_type` key validation (`ALLOWED_KEYS_BY_SOURCE_TYPE`), `gpkg` / `featureserver` / `composite` conversion, dual snapshot generation via temporary staging directories, GeoParquet `EPSG:27700` + BNG-bounds validation, per-**Domain** failure isolation (`run_ingestion`, `FAILURE_SUMMARY_JSON`), and `boundaries-cache` release publishing (`gh release upload --clobber` for `<= 50 MB`, existing-asset `DELETE` + `curl --http1.1 -fsSL` with Bearer token redaction for `> 50 MB`). Reusing a single DuckDB `con` across raw inspection and conversion eliminates repeated ~`0.30 s` spatial extension loads.
- **Offline Bridge Engine (`build_bridge.py`):** Runs strictly from local or `boundaries-cache`-hydrated subdivided snapshots via `load_snapshot_index()` and pre-join `ensure_subdivided_snapshot()` verification across all configured **Domains**. Supports repeatable `--domain` targeting paired with `--force` for selective bridge rebuilds while reusing unaffected cached `data/cache/bridge/<domain>.parquet` files, alongside `validate_domain_bridge_invariants()` on both fresh joins and reused caches.
- **End-to-End Snapshot Gate (`verify_pipeline.py`):** Implements `check_boundary_snapshots()` to verify every domain in `enrichments.toml` against `enrichment_snapshots.json` for `EPSG:27700` CRS, `<= 256` vertices per fragment, and exact SHA-256 parity (for both subdivided and present intact Parquets), alongside `manifest.json` output, `registry_sha256`, and `snapshot_index_sha256` verification.

### 4. Empirical Telemetry

All 6 registered OGL v3.0 **Domains** verified on DuckDB `2.0.1` and Terrio `0.14.0`:

| Domain | Entities | Fragments (max 256v) | Intact Size | Subdivided Size | Bridge Join (s) | Bridge Rows |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `country` | 3 | 48,068 | 31,600,798 B | 33,410,449 B | 32.86 s | 320,845 |
| `county_unitary` | 207 | 67,103 | 47,465,069 B | 46,131,937 B | 50.32 s | 349,898 |
| `itl1` | 11 | 37,208 | 28,352,690 B | 29,254,093 B | 30.82 s | 322,016 |
| `westminster_const` | 632 | 85,683 | 65,554,745 B | 59,433,890 B | 69.44 s | 380,071 |
| `national_park` | 15 | 5,799 | 5,606,525 B | 5,896,912 B | 5.33 s | 34,989 |
| `national_landscape` | 78 | 24,806 | 23,368,753 B | 24,052,685 B | 17.83 s | 56,787 |

- **Offline `build_bridge.py` runtime (6 local SHA-256 checks + full 6-domain 7-resolution join + Terrio GPKG registration):** **256.19 s** (`bng_admin_bridge.parquet`: **1,464,606 rows**, **7,765,543 B** / **7.41 MB**; `dist/osgb_grids.gpkg`: **215,277,568 B** registered via `terrio` in **39.66 s**).
- **`verify_pipeline.py`:** Exited `0` in **32.30 s** — verified all 7 core grid layers (`osbng` parity, DINTY/20km/Isle of Man invariants), all 6 subdivided & intact **Boundary Snapshots** (`EPSG:27700`, `<= 256` vertices/fragment, exact `enrichment_snapshots.json` SHA-256 parity), **1,464,606** bridge rows (`144,918` offshore 1km tiles, zero slivers/over-100% rows, GPKG attributes parity), and `manifest.json` output/index hashes.

### 5. Gotchas & Edge Cases

1. **HTTP/1.1 Replacement for `> 50 MB` GitHub Release Assets:** `westminster_const.parquet` (`65.6 MB`) and `westminster_const_subdivided.parquet` (`59.4 MB`) exceed `gh release upload` HTTP/2 reliability thresholds, and `uploads.github.com` rejects duplicate asset filenames with HTTP 422. Fetching asset IDs and issuing `gh api -X DELETE` before streaming via `curl --http1.1 -fsSL` handles idempotent asset replacement reliably, while sanitising any Bearer token from `CalledProcessError` output.
2. **Transient Upstream Failure Preservation:** During live `boundaries-cache` upload runs, intermittent DNS timeouts occurred on 2 of 6 uploads (`county_unitary`, `itl1`); staging snapshots locally and updating `enrichment_snapshots.json` per verified **Domain** preserved the 4 succeeded domains and allowed targeted `--domain county_unitary --domain itl1 --publish` recovery with zero corrupted state.
3. **Fail-Fast Validation Before Replacing Caches:** Validating `snapshot_index` hashes before joining *and* asserting `MAX(coverage_pct) <= 100.0001` / `MIN(intersection_area_m2) >= 1.0` before atomically replacing `data/cache/bridge/<domain>.parquet` ensures neither tampered release assets nor invalid overlapping polygons can overwrite last-known-good build caches.

---

## Issue #5 — Enrichment: Watsonian Vice-Counties

### 1. Engineering Problem

Ecological and biological recording schemes across Great Britain aggregate species observations by Watsonian Vice-Counties rather than modern administrative authorities. Adding `vice_county` to `bng_admin_bridge` requires ingesting a static GitHub-hosted ESRI Shapefile bundle (`.shp`, `.shx`, `.dbf`, `.prj`) with `EPSG:27700` CRS integrity, excluding the non-GB Isle of Man (`VC71`), repairing coastline self-intersections, subdividing multi-hundred-thousand-vertex island archipelagos, and joining all 111 GB vice-counties across all seven BNG resolutions under strict `<= 100%` coverage invariants.

### 2. Concept Primer

- **Watsonian Vice-Counties (`vice_county`):** Fixed 1852 biological recording divisions (`VCNUMBER` `1`–`112`) maintained by the Biological Records Centre (BRC) from NBN shapefiles under `GPL-3.0`. Selecting the Mean Low Water Mark (`MLWM`) layer aligns the **Domain** with Great Britain's **Onshore Extent** (matching `country`, `county_unitary`, `itl1`, and `westminster_const`), and filtering `VCNUMBER <> 71` excludes Isle of Man to match the **Great Britain 12NM Extent** (`111` **Entities**).
- **Remote Shapefile Sidecars (`source_type = "shapefile"`):** An ESRI Shapefile is a multi-file dataset whose geometry (`.shp`), spatial index (`.shx`), attribute table (`.dbf`), and CRS projection (`.prj`) live as sibling sidecar URLs. `fetch_enrichments.py` streams all four sidecars into an isolated temporary staging directory before converting to `EPSG:27700` GeoParquet via `terrio`.

### 3. Implementation & Tradeoffs

- **Immutable Commit Pinning & Attribution (`enrichments.toml`):** `vice_county` pins `BiologicalRecordsCentre/vice-counties` at commit `7f5da04052ea5179e8b24bec896eebe7dd368db3` (`MLWM/County_Coastal_Terrestrial_region.shp`) with `code_column = "VCNUMBER"`, `name_column = "VCNAME"`, `where = "VCNUMBER <> 71"`, `licence = "GPL-3.0"`, and explicit BRC/NBN attribution. Raw `VCNUMBER` strings (`"1"`..`"112"`, omitting `"71"`) serve as `entity_code`.
- **Shapefile Ingestion Support (`fetch_enrichments.py`):** `VALID_SOURCE_TYPES` and `ALLOWED_KEYS_BY_SOURCE_TYPE` validate `source_type = "shapefile"` entries (requiring `raw_parquet` and a `.shp` path or URL), and `ensure_raw_parquet()` handles both local `.shp` files and remote `http(s)://` `.shp` URLs by downloading `SHAPEFILE_SIDECAR_EXTS` (`.shp`, `.shx`, `.dbf`, `.prj`) into a temporary directory and converting atomically via `terrio.convert(..., a_srs="EPSG:27700")`.
- **HTTP/1.1 Release Threshold (`LARGE_ASSET_THRESHOLD_BYTES`):** `LARGE_ASSET_THRESHOLD_BYTES` is set to `25 MiB` in `fetch_enrichments.py` so `30–50 MiB` GeoParquet snapshots stream over HTTP/1.1 (`curl --http1.1`) rather than using `gh release upload` HTTP/2 transfers.
- **Verification Invariants (`verify_pipeline.py`):** Registered `vice_county` in `domain_invariants` verifying `111` distinct `entity_code` values, zero `entity_code = '71'`, and `10km` spot-checks in England (`TQ38` → `'21'` Middlesex and `'17'` Surrey), Wales (`SH65` → `'49'` Caernarvonshire), and Scotland (`NT27` → `'83'` Midlothian).

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1` and Terrio `0.14.0` (incremental rebuild reusing cached `data/cache/bridge/` Parquets for the 6 existing **Domains**):

| Metric | Measured Value |
| --- | --- |
| Raw shapefile (`data/raw/vice_county.parquet`) | `112` rows (`111` post-`where`), `3,540,840` vertices (`3` invalid geometries pre-repair) |
| Intact snapshot (`vice_county.parquet`) | `111` entities, `48,525,097 B` (`46.28 MB`), `EPSG:27700` |
| Subdivided snapshot (`vice_county_subdivided.parquet`) | `37,089` fragments, max `256` vertices, `43,706,158 B` (`41.68 MB`) |
| `vice_county` 7-resolution join (`build_bridge.py`) | `36.61 s`, `346,955` bridge rows (`max coverage_pct <= 100.0001`) |
| Full `build_bridge.py` rebuild + Terrio GPKG registration | `63.99 s` total (`23.81 s` Terrio `attributes` write) |
| `dist/bng_admin_bridge.parquet` (all 7 **Domains**) | `1,811,561` rows, `9,923,301 B` (`9.46 MB`) |
| `dist/osgb_grids.gpkg` | `238,489,600 B` (`227.44 MB`), all 7 grid layers + `bng_admin_bridge` |
| `verify_pipeline.py` | Exited `0` — all 7 **Domains**, 7 grid layers, `144,918` offshore 1km tiles, and `manifest.json` SHA-256 hashes verified |

### 5. Gotchas & Edge Cases

1. **Invalid Geometries & Huge Archipelagos:** Three polygons in the raw BRC MLWM shapefile failed `ST_IsValid`, and Scottish island vice-counties (`Outer Hebrides` `371,706` vertices / `1,921` parts, `Shetland` `265,029` vertices / `2,458` parts, `Orkney` `164,515` vertices) are dense multi-part geometries. Running `ST_MakeValid` before `ST_Dump` and `ST_Subdivide(geom, 256)` kept peak fragment complexity at `256` vertices (`37,089` fragments) with zero `> 100%` overlap rows.
2. **DBF Integer Column Type (`VCNUMBER`):** `terrio.convert` preserved `VCNUMBER` from the DBF schema as DuckDB `INTEGER` rather than `DOUBLE`, so `TRIM(CAST("VCNUMBER" AS VARCHAR))` cleanly produced `"1"`..`"112"` with no `.0` decimal suffix.
3. **Sub-50 MiB HTTP/2 Upload Reliability:** `vice_county.parquet` (`46.28 MiB` / `48.5 MB`) stalls on `gh release upload` HTTP/2, so `LARGE_ASSET_THRESHOLD_BYTES` is configured at `25 MiB` to route `> 25 MiB` release assets through the `curl --http1.1` path.

---

## Issue #7 — Zero-Dependency SVG Cartography & Optional `--full-extent` Flag

### 1. Engineering Problem

1. Downstream GIS and documentation consumers benefit from lightweight visual previews of the **Great Britain 12NM Extent** and **DINTY Tetrad** naming geometry without pulling heavy plotting stacks (`matplotlib`, `geopandas`, `cairo`) into a minimal `duckdb` + `terrio` environment.
2. While shipped `dist/` deliverables filter to `england OR wales OR scotland` across the **Great Britain 12NM Extent**, occasional analytical workflows need the full, unfiltered `700 km × 1,300 km` **British National Grid (BNG)** rectangle (`91` × `100 km` down to `910,000` × `1 km` tiles) with open-ocean tiles flagged `FALSE`.

### 2. Concept Primer

- **DuckDB Native `ST_AsSVG(geom, relative, precision)` & `ST_ReducePrecision`:** Emits compact SVG path `d` strings directly inside DuckDB's C++ spatial engine, automatically negating Y (`y -> -y`) so north-up `EPSG:27700` coordinates map cleanly into SVG `viewBox` space. Because `ST_AsSVG`'s `precision` parameter does not truncate IEEE-754 float tails after `ST_Scale`, applying `ST_ReducePrecision(..., 500)` (`10` m for the inset) before scaling removes floating-point noise and cuts `gb_overview.svg` roughly in half (`~37 KB`).
- **`ST_SimplifyPreserveTopology` + Scale-Space Thresholding:** Dropping sub-`4 km²` skerries and simplifying polygons at `1,500 m` tolerance for the National Overview (`25 m` for the `10 km` Coastal Hectad Inset) preserves topological coastline boundaries while bounding path byte budgets.
- **`LEFT JOIN` vs Inner `JOIN` Extent Filtering:** Toggling Stage 1 and Stage 2 spatial hit joins in `build_grids.py` between `JOIN hits` (default GB 12NM extent) and `LEFT JOIN hits` (`--full-extent`) preserves identical column schemas, Hilbert ordering, and `EPSG:27700` PROJJSON CRS metadata while emitting every tile in the `700 km × 1,300 km` rectangle with `FALSE` country flags on open-ocean tiles.

### 3. Implementation & Tradeoffs

- **Optional `--full-extent` Flag (`build_grids.py`):** Added `parse_args()` (`--full-extent`) and `_run_build(con, full_extent=...)`, recording `"extent": "full"` vs `"gb_12nm"` in `manifest.json`. Default invocations keep the shipped GB 12NM extent unchanged so `verify_pipeline.py` stays deterministic.
- **Zero-Dependency SVG Generator (`build_cartography.py`):** Standalone PEP 723 CLI (`duckdb>=2.0.0` + Python stdlib only) producing two `<100 KB` SVGs under `docs/assets/`:
  - `gb_overview.svg`: renders the `700 × 1,300 km` BNG frame, the `ST_Union_Agg` stepped `10 km` **Great Britain 12NM Extent** silhouette, simplified `country.parquet` polygons (`England`, `Wales`, `Scotland`), and all `60` active `100 km` **Grid Tiles** with two-letter **Grid References**.
  - `coastal_hectad_inset.svg`: renders coastal **Hectad** `SS48` (Gower Peninsula, selectable via `--hectad`) with `1 km` onshore vs **Offshore Tiles**, clipped coastline, and all `25` `2 km` **DINTY Tetrads** (`A`–`Z` omitting `O`).

### 4. Empirical Telemetry

Measured on DuckDB `2.0.1` against the real `dist/` layers and `data/cache/enrichments/country.parquet`:

| Asset / Check | Measured Value |
| --- | --- |
| `docs/assets/gb_overview.svg` | `37,687` bytes (`36.8 KB` < `100 KB` budget), `78` `<path>` elements, `60` active `100 km` tiles |
| `docs/assets/coastal_hectad_inset.svg` (`SS48`) | `25,028` bytes (`24.4 KB` < `100 KB` budget), `100` `1 km` tiles (`51` onshore, `49` offshore), `25` DINTY tetrads |
| `uv run build_cartography.py` total runtime | `11.30 s` (zero Python dependencies beyond `duckdb`) |
| `build_grids.py --full-extent` (synthetic 100 km & 50 km test) | `91` / `91` `100 km` tiles, `364` / `364` `50 km` tiles, `manifest.json` `"extent": "full"` |

### 5. Gotchas & Edge Cases

1. **Three-Argument `ST_AsSVG` Signature in DuckDB 2.0.1:** `ST_AsSVG(geom)` raises a Binder Error because DuckDB spatial exposes only the 3-argument overload `ST_AsSVG(geom, relative BOOLEAN, precision INTEGER)`.
2. **Column Naming in Intact Snapshot (`country.parquet`):** Unlike raw OS Boundary-Line exports (`Name`, `geometry`) or subdivided caches (`geom`), `data/cache/enrichments/country.parquet` uses `(entity_code, entity_name, geometry)` and must be dumped before `ST_Area` filtering so `4 km²` island pruning operates per polygon part rather than per MultiPolygon country.

---

## Issue #8 — Monthly Staged Boundary Sync, CalVer Releases & 16 GiB CI Benchmark

### 1. Engineering Problem

Manually running `fetch_boundaries.py`, `fetch_enrichments.py`, `build_grids.py`, `build_bridge.py`, and `verify_pipeline.py` does not scale as a long-term maintenance loop, and mutating `boundaries-cache` while a monthly update PR is open breaks SHA-256 verification on `main`. The CI/CD pipeline must:

1. Probe upstream UK endpoints cheaply before downloading multi-hundred-megabyte archives (`check_upstream.py`).
2. Stage updated **Boundary Snapshots** on a separate `boundaries-cache-staging` pre-release during open PRs, promoting them to `boundaries-cache` and publishing bare CalVer (`YYYY.0M.MICRO`) releases only on merge (`release.yml`).
3. Degrade gracefully on upstream outages (`pipeline-alert` deduplication) while blocking invariant drift (`verify_pipeline.py`), and explain every PR and alert in plain STE-80 language.
4. Measure raw vs `ST_Subdivide(256)` join scaling beyond the 2.6 GiB local memory ceiling on GitHub Actions (`ubuntu-latest`, 16 GiB RAM).

### 2. Concept Primer

- **Staged Cache Promotion (`boundaries-cache-staging` -> `boundaries-cache`):** Keeping open-PR **Boundary Snapshots** on a separate pre-release preserves reproducible `main` builds until a human reviews and merges the sync PR (see [ADR 0002](adr/0002-staged-sync-and-calver-releases.md)).
- **Why `ST_Subdivide` Speedup Grows With Tile Density:** Every spatial join runs a coarse Minimum Bounding Box (MBB) filter before exact `ST_Intersection` geometry checks. An unsubdivided country polygon (up to `1.66M` vertices) has an MBB covering half of Great Britain, forcing DuckDB to test millions of vertices against almost every candidate tile. Splitting coastlines into `<= 256`-vertex fragments shrinks each MBB to a local strip, so interior tiles short-circuit via `ST_Contains` and coastal tiles touch only a few small fragments.
- **Bare CalVer (`YYYY.0M.MICRO`):** Monthly syncs publish `YYYY.0M.0` (eg `2026.12.0`), same-month re-releases increment `MICRO`, and `boundaries-cache` stays non-latest.

### 3. Implementation & Tradeoffs

- **Lightweight Upstream Probes (`check_upstream.py`):** Compares OS Boundary-Line `md5` against `manifest.json`, ArcGIS `editingInfo.lastEditDate` and `returnCountOnly=true` counts against `enrichment_snapshots.json`, and skips commit-pinned `vice_county` unless `enrichments.toml` changes. When an ArcGIS server omits `editingInfo` (eg Scottish Government `MapServer/3` for `national_landscape`), only that **Domain** is flagged for SHA-256 verification, and `ci_sync.py has-data-diff` suppresses timestamp-only PRs when hashes match `main`.
- **STE-80 Reviewer & Alert Tooling (`ci_sync.py`):** Generates Markdown Data Diff Summary tables, inline plain-English Term Keys, copy-paste Merge/local-staging-test/Close commands, `$GITHUB_STEP_SUMMARY` reports, and deduplicated `pipeline-alert` issues keyed by `<!-- pipeline-alert-key: ... -->`.
- **Workflows (`.github/workflows/monthly-boundary-sync.yml`, `release.yml`):** Scripts with `dependencies = []` in PEP 723 headers run via `uv run python <script>.py` inside the synced `.venv` so shared imports never trigger isolated-venv `duckdb` lookup failures, and release asset `curl` downloads use `--retry 3 --retry-delay 5` against transient GitHub CDN `HTTP 504` responses.

### 4. Empirical Telemetry

Measured live on GitHub Actions (`ubuntu-latest`, 16 GiB RAM) across runs [`49933421794`](https://github.com/charlesroper/OSGB_Grids_Plus/actions/runs/49933421794) (`monthly-boundary-sync.yml`), [`49935081362`](https://github.com/charlesroper/OSGB_Grids_Plus/actions/runs/49935081362) (`release.yml` -> `2026.12.1`), and [`49937631471`](https://github.com/charlesroper/OSGB_Grids_Plus/actions/runs/49937631471) (`run_benchmark: true`):

- **`build_grids.py` (all 7 resolutions + `dist/osgb_grids.gpkg` `98.23 MB`):** **27.10 s** (`100km` `0.00 s`, `50km` `2.92 s`, `20km` `3.14 s`, `10km` `3.40 s`, `5km` `4.08 s`, `2km` `2.77 s`, `1km` `4.75 s`).
- **Benchmark (`country.parquet`: 2,699 raw polygons, 4,642,851 vertices, max 1,664,088/poly vs `country_subdivided.parquet`: 48,068 fragments, 4,868,950 vertices, max 256/frag):**

| Resolution | Grid Tiles | Bridge Rows | Raw (s) | Subdivided (s) | Speedup |
| --- | ---: | ---: | ---: | ---: | ---: |
| `100km` | 60 | 62 | 7.83 s | 1.70 s | **4.6×** |
| `50km` | 204 | 181 | 19.11 s | 1.71 s | **11.2×** |
| `20km` | 1,106 | 837 | 84.61 s | 1.81 s | **46.7×** |
| `10km` | 4,130 | 2,918 | 215.59 s | 1.97 s | **109.7×** |

**What the benchmark numbers mean:**
1. **Nearly constant subdivided latency (`1.70 s` -> `1.97 s`):** Increasing **Grid Tile** count by **68.8×** (`60` -> `4,130` tiles) added only `0.27 s` (`+16%`) to the subdivided join because tight 256-vertex MBBs prune irrelevant fragments in O(log N) and interior tiles bypass geometry intersection via `ST_Contains`.
2. **Super-linear raw collapse (`7.83 s` -> `215.59 s`):** Over the same 68.8× tile increase, raw unsubdivided join time grew **27.5×** (3.6 minutes at `10km` alone) because every coastal tile must clip a multi-hundred-thousand-vertex country polygon. Extrapolating that curve to `1km` (`387,715` tiles, 94× more tiles than `10km`) puts an unsubdivided `country` join on the order of hours even with 16 GiB RAM, whereas `ST_Subdivide(256)` keeps `build_bridge.py` across all 7 resolutions and 7 **Domains** inside a few minutes.

### 5. Gotchas & Edge Cases

1. **Isolated PEP 723 Script Environments vs `.venv`:** Running `uv run check_upstream.py` in CI ignores `pyproject.toml` because `# /// script` is present, failing with `ModuleNotFoundError: No module named 'duckdb'` when importing `fetch_boundaries`. Invoking `uv run python check_upstream.py` and `uv run python ci_sync.py` inside workflows uses the already-synced `.venv` cleanly.
2. **Multi-Line `$GITHUB_OUTPUT` Capture:** Capturing stdout from `publish-release` directly (`RELEASE_URL=$(...)`) included `Uploading ...` progress lines and broke `$GITHUB_OUTPUT`; reading `url` from `--json-out /tmp/release.json` keeps progress logs visible and outputs clean.
3. **Transient GitHub CDN `HTTP 504` on Release Downloads:** `curl -fsSL` without retries failed once on a 70 MB `boundaries-cache` download; adding `--retry 3 --retry-delay 5` resolved it cleanly.

---

## Issue #19 — Isolated `vice_county` Bridge Asset & `bng_entities` Lookup

### 1. The Engineering Problem & Why It Matters

Bundling `346,955` `GPL-3.0-only` Watsonian vice-county (`vice_county`) rows into `bng_admin_bridge.parquet` and `osgb_grids.gpkg` forced permissive downstream users to comply with strong copyleft terms even when they never queried vice-counties. Consuming agents also had to scan the full bridge table to list valid **Entities** across the seven **Domains**.

### 2. Concept Primer

- **Mere Aggregation vs Combined Work:** Publishing `bng_admin_bridge_vice_county.parquet` as a standalone release file keeps `bng_admin_bridge.parquet` and `osgb_grids.gpkg` strictly `OGL-UK-3.0` / `CC-BY-4.0` (see [ADR 0003](adr/0003-vice-county-bridge-split.md)).
- **SPDX Routing Hints (`bng_entities.parquet`):** Recording `licence` and `target_bridge_file` per distinct `(domain, entity_code, entity_name)` lets consumers discover **Entities** from a `13KB` Parquet scan and route queries to the right bridge file before loading multi-megabyte tables.

### 3. Implementation & Tradeoffs

- `build_bridge.py` partitions per-**Domain** bridge Parquet caches into `bng_admin_bridge.parquet` (six `OGL-UK-3.0` **Domains**) and `bng_admin_bridge_vice_county.parquet` (`vice_county` only), registering only `bng_admin_bridge.parquet` into `osgb_grids.gpkg` via `terrio`.
- `_write_entities_lookup()` emits `bng_entities.parquet` directly from the subdivided snapshot caches with SPDX normalisation (`OGL v3.0` -> `OGL-UK-3.0`, `GPL-3.0` -> `GPL-3.0-only`).
- `ci_sync.py` publishes both new Parquet files and lists their row counts in release notes; `verify_pipeline.py` enforces zero `vice_county` leakage in `bng_admin_bridge.parquet` and `osgb_grids.gpkg`, Parquet-only placement of `bng_admin_bridge_vice_county`, and exact entity-count parity against `enrichment_snapshots.json`.
- GeoPackage users wanting `vice_county` use a one-line DuckDB `COPY ... (FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'bng_admin_bridge_vice_county')` recipe rather than shipping a duplicate GeoPackage asset.

### 4. Empirical Telemetry

Measured locally from `manifest.json` and `uv run verify_pipeline.py` (DuckDB `2.0.1`, Terrio `0.14.0`):

| Output | Rows | Size (bytes) | Notes |
| --- | ---: | ---: | --- |
| `dist/bng_admin_bridge.parquet` | `1,464,606` | `7,765,543` (`7.8MB`) | 0 `vice_county` rows; 144,918 offshore 1km tiles |
| `dist/bng_admin_bridge_vice_county.parquet` | `346,955` | `1,987,865` (`2.0MB`) | 0 non-`vice_county` rows; Parquet-only |
| `dist/bng_entities.parquet` | `1,057` | `12,502` (`13KB`) | All 7 **Domains** with SPDX licence and bridge hint |
| `dist/osgb_grids.gpkg` | — | `238,489,600` (`238MB`) | `terrio` registration `28.878 s`; 0 `vice_county` rows |

### 5. Gotchas & Edge Cases

1. **DuckDB Non-Spatial GeoPackage Export Metadata:** `COPY (...) TO '...gpkg' (FORMAT GDAL, DRIVER 'GPKG')` writes a valid table named after the file stem with `data_type = 'features'` in `gpkg_contents` (no geometry) unless `LAYER_NAME` is passed; adding `LAYER_NAME 'bng_admin_bridge_vice_county'` keeps the table name consistent with the Parquet asset.
2. **Existing `bng_admin_bridge` Join Cache Reuse:** Because per-**Domain** bridge caches stayed valid on disk, rebuilding after the split rewrote all three Parquet outputs and refreshed `osgb_grids.gpkg` (`28.878 s`) without re-running spatial joins (`join_seconds: 0.0`).

---

## Issue #20 — Embedded Parquet/GeoParquet Metadata & GeoPackage Bridge Indexes

### 1. The Engineering Problem & Why It Matters

Downloaded in isolation, exported Parquet files carried no title, licence, attribution, or version metadata — leaving consumers and agents to guess whether a file was `CC-BY-4.0` or `GPL-3.0-only`. Inside `osgb_grids.gpkg`, the `1,464,606`-row `bng_admin_bridge` attributes table had no SQLite indexes, forcing full table scans for filters and Virtual Layer joins on `domain`, `resolution`, `bng_ref`, and `entity_code`.

### 2. Concept Primer

- **Parquet `KV_METADATA`:** Key-value footer pairs written natively by DuckDB `COPY ... TO ... (FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {...})` travel inside the file header/footer and are readable via `parquet_kv_metadata()` without downloading row data.
- **GeoParquet `1.0` vs Parquet Native `GeometryType` (`GEOPARQUET_VERSION 'BOTH'`):** DuckDB `2.0.1` supports `GEOPARQUET_VERSION` values `'NONE'`, `'V1'` (default), and `'BOTH'`. `'BOTH'` preserves the GeoParquet `1.0.0` `geo` footer for existing clients while also writing the Parquet native `GeometryType(crs=...)` logical type and per-row-group `geo_bbox` statistics used for spatial row-group pruning.
- **SQLite B-Tree Indexes:** Single-column indexes on `domain`, `resolution`, `bng_ref`, and `entity_code` let SQLite replace full table scans with `SEARCH ... USING INDEX` seeks on each column individually.

### 3. Implementation & Tradeoffs

- `pipeline_common.py` centralises `ATTRIBUTION_PREFIX`, `dataset_version()` (UTC `YYYY.0M` **CalVer** series, since `release.yml` computes `YYYY.0M.MICRO` post-build), and SQL-escaped `parquet_kv_metadata_sql()`.
- `build_grids.py` writes `KV_METADATA` (`CC-BY-4.0`) with `GEOPARQUET_VERSION 'BOTH'` across all seven **Grid Tile** layers.
- `build_bridge.py` writes `KV_METADATA` to `bng_admin_bridge.parquet` (`CC-BY-4.0`), `bng_admin_bridge_vice_county.parquet` (`GPL-3.0-only`), and `bng_entities.parquet` (`CC-BY-4.0`), and creates `idx_bng_admin_bridge_{domain,resolution,bng_ref,entity_code}` on both the `terrio` and `sqlite3` fallback registration paths.
- `verify_pipeline.py` rejects duplicate Parquet metadata keys (preventing silent `dict(...)` masking of duplicate `geo` headers), checks all four required keys, spells out `British National Grid` and `EPSG:27700` in titles, asserts exact licences, and confirms all four indexed columns via `PRAGMA index_list` / `index_info`.

### 4. Empirical Telemetry

Rebuilt locally on DuckDB `2.0.1` and Terrio `0.14.0` (`713 MiB` available RAM, `6.0 GiB` swap free):

| Metric | Value |
| --- | --- |
| `build_grids.py` (7 layers, `GEOPARQUET_VERSION 'BOTH'`, `KV_METADATA`, GPKG) | **57.00 s** (Stage 1 `60/91` in `5.27 s`; base GPKG `98.23 MB`) |
| `build_bridge.py` (all 7 **Domains** re-joined + 3 Parquets + GPKG indexes) | **264.44 s** (`terrio` + 4 indexes `22.04 s`) |
| `verify_pipeline.py` | **37 s** (`ALL VERIFICATION CHECKS PASSED.`) |
| `bng_grid_1km.parquet` row groups with `geo_bbox` stats | `4` row groups |
| `dist/osgb_grids.gpkg` freelist after indexing | `0` pages (`page_size=4096`) |

| Output | Prior Bytes | New Bytes | Delta | Codec |
| --- | ---: | ---: | ---: | --- |
| `bng_grid_100km.parquet` | `3,882` | `6,165` | `+2,283` | `ZSTD` |
| `bng_grid_50km.parquet` | `5,923` | `8,205` | `+2,282` | `ZSTD` |
| `bng_grid_20km.parquet` | `18,777` | `21,059` | `+2,282` | `ZSTD` |
| `bng_grid_10km.parquet` | `65,546` | `67,828` | `+2,282` | `ZSTD` |
| `bng_grid_5km.parquet` | `220,071` | `222,352` | `+2,281` | `ZSTD` |
| `bng_grid_2km.parquet` | `1,370,511` | `1,372,792` | `+2,281` | `ZSTD` |
| `bng_grid_1km.parquet` | `4,975,349` | `4,977,759` | `+2,410` | `ZSTD` |
| `bng_admin_bridge.parquet` | `7,765,543` | `7,766,000` | `+457` | `ZSTD` |
| `bng_admin_bridge_vice_county.parquet` | `1,987,865` | `1,988,317` | `+452` | `ZSTD` |
| `bng_entities.parquet` | `12,502` | `12,977` | `+475` | `ZSTD` |
| `osgb_grids.gpkg` | `238,489,600` | `308,658,176` | `+70,168,576` | SQLite (uncompressed) |

`EXPLAIN QUERY PLAN` on `dist/osgb_grids.gpkg` confirmed `SEARCH bng_admin_bridge USING INDEX idx_bng_admin_bridge_<col> (<col>=?)` for all four columns (`domain`, `resolution`, `bng_ref`, `entity_code`).

### 5. Gotchas & Edge Cases

1. **No Native GeoParquet `1.1.0` `covering.bbox` in DuckDB `2.0.1`:** Even with a `bbox` struct column `{xmin, ymin, xmax, ymax}`, neither `'V1'` nor `'BOTH'` emits `covering.bbox`, and passing a custom `geo` entry via `KV_METADATA` produces a duplicate `'geo'` footer key alongside DuckDB's `1.0.0` entry (documented in `docs/RUNBOOK.md`).
2. **Index Storage Cost vs Read Speed:** Four single-column SQLite indexes across `1,464,606` rows add `66.9 MiB` (`+29.4%`) to `osgb_grids.gpkg` with zero reclaimable freelist pages.
3. **Full Re-Join Triggered by Grid Rebuild:** Rebuilding `bng_grid_*.parquet` advances `max_grid_mtime`, causing `build_bridge.py` to re-join all seven **Domains** (`country` `32.25 s`, `county_unitary` `47.40 s`, `itl1` `30.35 s`, `westminster_const` `67.49 s`, `national_park` `5.19 s`, `national_landscape` `13.65 s`, `vice_county` `36.76 s`).

---

## Issue #21 — Enriched Manifests, Frictionless Data Package, `SHA256SUMS` & Release Contract

### 1. The Engineering Problem & Why It Matters

Consuming agents and automated download pipelines need a single machine-readable, verifiable contract across every **CalVer** release. Both `manifest.json` and `enrichment_snapshots.json` standardise on string `"schema_version": "1.0"`, with authoritative upstream `https://` URLs recorded for every **Domain** (including OS Boundary-Line). A Frictionless Data Package descriptor (`datapackage.json`) and coreutils-compatible `SHA256SUMS` accompany every release, release notes list all 15 assets with byte sizes, SHA-256 digests, direct download URLs, and licences, and the term key cites the ONS December 2022 `national_park` **Entity** name `Eryri` (`W18000003`).

### 2. Concept Primer

- **Frictionless Data Package v2 (`datapackage.json`):** Standard JSON descriptor enumerating remote resource URLs, media types, byte sizes, `sha256:<hex>` digests, SPDX licences, and column schemas so agents and data tools can validate and consume datasets without downloading files first.
- **Acyclic Checksum Dependency Graph:** `manifest.json` hashes built outputs and `enrichment_snapshots.json`; `datapackage.json` describes built outputs plus both manifests; `dist/SHA256SUMS` hashes all 14 other release assets (including `datapackage.json`) without referencing itself.
- **Avoiding Release-Workflow Push Loops:** `release.yml` triggers only on pushes to `main` touching `manifest.json` and never pushes back to `main`. Root `manifest.json` and `datapackage.json` target `releases/latest/download/` so they stay aligned with `Latest` **CalVer** releases without committing tag bumps after publish.

### 3. Implementation & Tradeoffs

- `pipeline_common.py` centralises `LATEST_RELEASE_TAG`, `LATEST_DOWNLOAD_URL`, `DATASET_CRS`, `DEFAULT_DATA_LICENCE`, `VICE_COUNTY_LICENCE`, and `OS_BDLINE_API` (shared by `fetch_boundaries.py` and `fetch_enrichments.py`).
- `build_grids.py` and `build_bridge.py` emit enriched `manifest.json` fields (`release_tag`, `download_url`, `crs`, `licence`) and per-output SPDX licences (`GPL-3.0-only` exclusively on `bng_admin_bridge_vice_county`).
- `fetch_enrichments.py` standardises `enrichment_snapshots.json` on string `"schema_version": "1.0"` and maps OS Boundary-Line `bdline_gb.gpkg` provenance to `OS_BDLINE_API`.
- `ci_sync.py` adds `generate_datapackage()`, `generate_sha256sums()`, `generate_metadata()`, `render_release_notes()`, the `generate-metadata` CLI subcommand, and uses `Eryri` as the `national_park` term key example (confirmed against `dist/bng_entities.parquet`). `datapackage.json` derives its `sources` list and default URL/CRS/licence settings directly from `manifest.json` and `enrichment_snapshots.json`, and `publish_calver_release()` reuses already-verified metadata files without double-hashing `osgb_grids.gpkg`.
- `.github/workflows/release.yml` and `.github/workflows/monthly-boundary-sync.yml` invoke `uv run ci_sync.py generate-metadata`; the monthly sync PR commits `datapackage.json` alongside `manifest.json`, `enrichment_snapshots.json`, and `docs/assets/*.svg`.
- `verify_pipeline.py` enforces `"1.0"` schema versions, enriched manifest fields, authoritative snapshot source URLs, required split outputs in `manifest.json`, and full byte/hash/licence/schema consistency with `datapackage.json` and `dist/SHA256SUMS`.

### 4. Empirical Telemetry

Metadata refreshed against the existing Issue #20 `dist/` build (DuckDB `2.0.1`, Terrio `0.14.2` recorded in `manifest.json`; no spatial join re-run needed because data outputs were unchanged):

| Metric | Value |
| --- | --- |
| `verify_pipeline.py` (all layers, parity, bridge, metadata, manifests, `datapackage.json`, `SHA256SUMS`) | **40 s** (`ALL VERIFICATION CHECKS PASSED.`) |
| `datapackage.json` (13 resources, 10 derived sources, Frictionless v2) | `26 KiB` (SHA-256 `963c997c...`) |
| `dist/SHA256SUMS` (14 hashed release assets) | `1.3 KiB` |
| `enrichment_snapshots.json` SHA-256 | `911f2035...` |
| `manifest.json` SHA-256 | `20fed63f...` |
| `national_park` `W18000003` name check (`dist/bng_entities.parquet`) | `Eryri` |

### 5. Gotchas & Edge Cases

1. **Frictionless Geometry Field Type:** Frictionless Data Package v2's `geopoint` type implies point coordinates rather than polygons, so the grid `geometry` field uses `"type": "any"` with `EPSG:27700` declared at the schema level.
2. **Release-Asset Flat Layout vs Repo Paths:** `dist/SHA256SUMS` records bare asset filenames (`manifest.json`, `bng_grid_1km.parquet`, `datapackage.json`) because GitHub Releases flatten all 15 uploaded assets into one directory, allowing consumers to verify downloaded releases directly with `sha256sum -c SHA256SUMS`.
3. **Honest Build Tool Version in `manifest.json`:** `manifest.json` retains `versions.terrio: "0.14.2"` to accurately describe the verified `dist/` binaries on disk while `pyproject.toml`/`uv.lock` track `0.15.0` for subsequent rebuilds.

---

## Issue #29 — Standalone `osgb_vice_counties.gpkg` (Boundaries + Bridge Table)

### 1. The Engineering Problem & Why It Matters

Desktop GIS users on **MapInfo Pro** (no native GeoParquet reader) and **ArcGIS** cannot open `bng_admin_bridge_vice_county.parquet` directly. Shipping Watsonian vice-counties inside `osgb_grids.gpkg` would attach `GPL-3.0-only` terms to the default permissive GeoPackage. Packaging a standalone `GPL-3.0-only` GeoPackage (`dist/osgb_vice_counties.gpkg`, GitHub Releases only) gives desktop GIS users both the 111 Watsonian vice-county polygons and the 346,955-row **Administrative Bridge** table in one indexed file while keeping `osgb_grids.gpkg` and `bng_admin_bridge.parquet` strictly permissive.

### 2. Concept Primer

- **Uniform `MULTIPOLYGON` Layer Promotion:** `data/cache/enrichments/vice_county.parquet` mixes 66 `POLYGON` and 45 `MULTIPOLYGON` geometries. Converting with `terrio convert --nlt PROMOTE_TO_MULTI` produces a uniform `MULTIPOLYGON` layer type in `gpkg_geometry_columns` for reliable ingestion in MapInfo Pro and ArcGIS.
- **OGC GeoPackage Metadata Extension (`gpkg_metadata`):** Storing licence (`GPL-3.0-only`), CRS (`EPSG:27700`), source URL, and BRC attribution in `gpkg_metadata` + `gpkg_metadata_reference` (alongside `gpkg_contents` descriptions) makes the standalone file self-describing even after download.
- **Intact Snapshot Hydration:** Because `release.yml` only downloads `gb_12nm_subdivided.parquet` and `boundary_sources.json` before invoking `build_bridge.py`, `ensure_intact_snapshot()` hydrates `vice_county.parquet` from `boundaries-cache` when absent locally and verifies its SHA-256 against `enrichment_snapshots.json`.

### 3. Implementation & Tradeoffs

- `build_bridge.py` extracts `_ensure_snapshot_file()` to share download/SHA-256 verification between `ensure_subdivided_snapshot()` and `ensure_intact_snapshot()`, parameterises `_create_bridge_indexes()` / `register_gpkg_attributes()` for custom index columns (`bng_ref`, `resolution`, `entity_code` on `bng_admin_bridge_vice_county`), and adds atomic `build_vice_county_gpkg()`.
- `verify_pipeline.py` adds `check_vice_county_gpkg()` checking `EPSG:27700` SRS, `MULTIPOLYGON`/`POLYGON` geometry registration, `gpkg_contents` bbox/descriptions, `gpkg_rtree_index` + row parity, `bng_admin_bridge_vice_county` row/domain parity + attribute indexes, and referenced `gpkg_metadata` containing `GPL-3.0-only` and BRC attribution, and asserts neither `vice_county` nor `bng_admin_bridge_vice_county` appears in `osgb_grids.gpkg`.
- `ci_sync.py` adds `osgb_vice_counties_gpkg` to `core_release_assets`, `datapackage.json` (`GPL-3.0-only`), `dist/SHA256SUMS`, and release notes, while keeping `charlesroper/osgb-grids-plus-vice-county` Hugging Face mirror strictly Parquet-only.
- `bng_entities.parquet` keeps `target_bridge_file = 'bng_admin_bridge_vice_county.parquet'` so existing DuckDB and agent consumers are unaffected.

### 4. Empirical Telemetry

Built via `uv run build_bridge.py && uv run ci_sync.py generate-metadata` (reusing all 7 cached per-domain bridges in `data/cache/bridge/`):

| Metric | Value |
| --- | --- |
| `dist/osgb_vice_counties.gpkg` size | `92,934,144` bytes (`88.6 MiB` / `93 MB`) |
| `dist/osgb_vice_counties.gpkg` SHA-256 | `336ff7beae56130e43f817088a0950692f827259c6e9a7d0541977f63811a9e9` |
| `vice_county` boundary polygons (`MULTIPOLYGON`, `EPSG:27700`, R-tree indexed) | `111` |
| `bng_admin_bridge_vice_county` rows (`attributes`, 3 SQLite indexes) | `346,955` |
| `osgb_vice_counties.gpkg` build time (`terrio` + indexes + metadata) | `4.65 s` (initial run `6.70 s`) |
| Full `build_bridge.py` run (cached joins + both GPKGs) | `71.85 s` |
| `dist/SHA256SUMS` entries | `15` |

### 5. Gotchas & Edge Cases

1. **Index Overhead on `bng_admin_bridge_vice_county`:** Promoting boundaries alone produces a `56.6 MB` GeoPackage; adding the 346,955-row `attributes` table and three single-column indexes (`bng_ref`, `resolution`, `entity_code`) brings the final file to `88.6 MiB` (`92,934,144` bytes).
2. **Release Asset Count Shift:** Adding `osgb_vice_counties.gpkg` increases `core_release_assets` from 13 to 14 files, `datapackage.json` resources from 13 to 14, `manifest.json` `dist/` outputs from 11 to 12, and `dist/SHA256SUMS` entries from 14 to 15.

---

## Issue #36 — GeoPackage Metadata Declarations and `osgb_grids.gpkg` Metadata

### 1. The Engineering Problem & Why It Matters

Desktop GIS users rely on the metadata embedded in a GeoPackage to identify layers, licences, and provenance after download. `terrio gpkg-validate` (Terrio `0.16.0`) rejected `dist/osgb_vice_counties.gpkg` under requirement 140 because `geopackage.set_metadata()` declared the metadata extension with a single `gpkg_extensions` row whose `table_name` was `NULL`. `dist/osgb_grids.gpkg` had no dataset metadata tables or extension declarations, empty `gpkg_contents` descriptions, and a non-descriptive `bng_admin_bridge` identifier.

### 2. Concept Primer

- **OGC GeoPackage Metadata Extension (`gpkg_metadata`):** The extension requires `gpkg_extensions` declarations for both `gpkg_metadata` and `gpkg_metadata_reference`, each with `extension_name = 'gpkg_metadata'`, `table_name` matching the metadata table, `scope = 'read-write'`, and the GeoPackage 1.2 extension definition URL.
- **Self-Describing `gpkg_contents`:** Each feature or attributes layer can carry human-readable `identifier` and `description` values for GIS layer browsers, distinct from the underlying SQLite table names.
- **Release Asset Catalogue as the Source of Truth:** Layer descriptions, licence labels, and `osgb_grids.gpkg` dataset licence metadata derive from `pipeline_common.RELEASE_ASSETS` so GeoPackage metadata stays aligned with release notes and `datapackage.json`.

### 3. Implementation & Tradeoffs

- `geopackage.py` replaces the single metadata extension row with two `gpkg_extensions` rows (`gpkg_metadata` and `gpkg_metadata_reference`) and removes stale metadata extension rows before inserting, keeping `set_metadata()` idempotent.
- `build_grids.py` sets `gpkg_contents` identifiers and catalogue-derived descriptions for the seven **Grid Tile** layers. `build_bridge.py` owns final `osgb_grids.gpkg` dataset metadata after registering `bng_admin_bridge`: `licence = 'CC-BY-4.0 + OGL-UK-3.0'`, `licence_url` = the `CC-BY-4.0` URL, combined attribution for all upstream publishers in `NOTICE`, `version`, and no `source` key because the package combines multiple upstream sources. `bng_admin_bridge` receives its own identifier and description.
- `verify_pipeline.py` adds shared `check_gpkg_dataset_metadata()` and `check_gpkg_standard_validity()` checks. It validates the metadata JSON keys, licences, title wording, attribution markers, extension declarations, required `gpkg_contents` identifiers and descriptions, and `terrio.validate_gpkg()` on both GeoPackages.
- `build_bridge.py` keeps its unchanged-bridge reuse path unchanged; fresh releases always rebuild `osgb_grids.gpkg` through `build_grids.py` before `build_bridge.py`, and `verify_pipeline.py` rejects a package missing metadata.

### 4. Empirical Telemetry

Rebuilt with `uv run build_grids.py`, `uv run build_bridge.py`, and `uv run ci_sync.py generate-metadata`, then validated with `uv run verify_pipeline.py` (DuckDB `2.0.1`, Terrio `0.16.0`):

| Metric | Value |
| --- | --- |
| `build_grids.py` (seven **Grid Tile** layers + GPKG, 75,446 boundary fragments) | `42.29 s` (`44.12 s` wall) |
| `build_bridge.py` (all seven **Domains**, attributes registration + vice-county GPKG) | `190.34 s` (`193.50 s` wall) |
| `osgb_grids.gpkg` attributes registration + metadata (`terrio`) | `13.70 s` |
| `osgb_vice_counties.gpkg` build (`terrio` + indexes + metadata) | `4.02 s` |
| `dist/osgb_grids.gpkg` final size | `308,666,368` bytes (`294.4 MiB`) |
| `dist/osgb_vice_counties.gpkg` final size | `92,934,144` bytes (`88.6 MiB`) |
| `terrio gpkg-validate dist/osgb_grids.gpkg` | `valid GeoPackage` (`56.47 s`) |
| `terrio gpkg-validate dist/osgb_vice_counties.gpkg` | `valid GeoPackage` (`4.96 s`) |
| `verify_pipeline.py` | `ALL VERIFICATION CHECKS PASSED.` |

### 5. Gotchas & Edge Cases

1. **Extension Rows Need Table Names:** `terrio gpkg-validate` requirement 140 expects `gpkg_extensions.table_name` to equal `gpkg_metadata` and `gpkg_metadata_reference` respectively, both with `extension_name = 'gpkg_metadata'`. A single row with `table_name = NULL` still fails validation.
2. **Stage 1 Registration Timing:** `build_grids.py` creates `osgb_grids.gpkg` with only the seven grid layers. Dataset metadata is written later by `build_bridge.py` in the same atomic `GeoPackageBuilder(preserve_existing=True)` pass that registers `bng_admin_bridge`, so metadata describes the final combined package and its combined `CC-BY-4.0 + OGL-UK-3.0` licence label.
3. **Validation Cost:** Full `terrio.validate_gpkg` over the 294 MiB `osgb_grids.gpkg` takes about 56 s locally, so `verify_pipeline.py` now carries that validation cost for both GeoPackages; the smaller `osgb_vice_counties.gpkg` validates in about 5 s.
4. **Optional `source` Field:** `osgb_grids.gpkg` combines multiple upstream sources, so its dataset metadata omits `source`; `osgb_vice_counties.gpkg` keeps the single source URL, and `docs/DATA_MODEL.md` marks `source` optional.

---

## Issue #51 — Streaming GeoPackage Attributes into SQLite (PR #59, `@rishikrrontala-bot`)

### 1. Engineering Problem

When Terrio cannot write an attributes table, the fallback must handle the **Administrative Bridge** without keeping every row in Python.

### 2. Concept Primer

DuckDB exposes column names and types on the query cursor before the first fetch. SQLite accepts an iterable of parameter tuples for each `executemany` call.

### 3. Implementation & Tradeoffs

The fallback reads up to 8,192 rows per fetch and converts each decimal to a float as SQLite consumes the row. One transaction covers table replacement, all inserts, registration and indexes. The DuckDB connection stays open until the copy finishes.

### 4. Empirical Telemetry

On macOS with Python 3.14 and DuckDB 2.0.1, peak Python allocations measured by `tracemalloc` fell from 36.8 MiB at `c231ec4` to 4.4 MiB. Each run forced Terrio to raise `OSError`, imported the same Parquet file into SQLite and indexed `id`. The input was `SELECT i AS id, 'ref-' || i AS ref, (i%100/4)::DECIMAL(9,2) AS amount FROM range(100000) t(i)`. Both runs produced 100,000 distinct references, an ID sum of 4,999,950,000 and an amount sum of 1,237,500.

### 5. Gotchas & Edge Cases

This measurement excludes native allocations and uses synthetic rows. Actual memory depends on row width. The regression test forces a one-row batch and checks that SQLite inserts the first row before DuckDB fetches the second.

---

## Issue #44 — Release Integrity Integration, Deterministic Rebuild & Verification

### 1. The Engineering Problem & Why It Matters

Spec #37 changed the release contract across Promotion, snapshot publication, deterministic builds, pinned release metadata and draft-then-**Latest** publishing. The final integration ticket must prove those changes work together and that repository-root metadata matches the rebuilt files. Before this rebuild, root `manifest.json` omitted the boundary source metadata digest and contained wall-clock telemetry fields (`build_seconds`, `join_seconds`, `gpkg_registration_seconds`). Repeated rebuilds therefore produced different manifest bytes and GeoPackage hashes, and **Promotion** lacked a digest for `boundary_sources.json`. A deterministic local rebuild with one explicit timestamp closes those gaps and gives the next release a passing drift gate.

### 2. Concept Primer

- **Deterministic Build Timestamp:** `build_grids.py --built-at` and `build_bridge.py --built-at` receive the same UTC timestamp. Parquet `version`, GeoPackage metadata version, layer change times, metadata reference timestamps and fallback attribute timestamps derive from it, so `YYYY.0M` stays fixed across a month boundary.
- **Boundary Cache Allowlist:** `manifest.json` `boundary_cache` now records both `sha256` for `gb_12nm_subdivided.parquet` and `boundary_sources_sha256` for `boundary_sources.json`. **Promotion** combines those digests with `enrichment_snapshots.json` to validate every staged **Release Asset** before upload.
- **Root and Pinned Metadata:** Root `datapackage.json` uses **Latest** download URLs, while the release-attached `datapackage.json` uses URLs pinned to its **CalVer** tag. Root `dist/SHA256SUMS` hashes 14 core assets plus root `datapackage.json`; release `SHA256SUMS` hashes the same core assets plus the pinned release descriptor.
- **Drift Gate:** `ci_sync.py check-release-drift` compares rebuilt `manifest.json` byte-for-byte with committed root metadata and checks every core asset hash and size before publishing can start.

### 3. Implementation & Tradeoffs

- Reused committed `manifest.json` `built_at` (`2026-12-29T00:19:33.619221+00:00`) for both build commands, keeping dataset version `2026.12`. Local bridge caches existed, but the rebuilt grid files had newer mtimes, so `build_bridge.py` reran all seven **Domain** joins and wrote both GeoPackages into an empty `dist/`.
- `build_grids.py` recorded `boundary_cache.boundary_sources_path` and `boundary_cache.boundary_sources_sha256`; `manifest.json` kept stable provenance, hashes, row counts and per-Domain cache metadata without wall-clock telemetry. `ci_sync.py generate-metadata --repo charlesroper/OSGB_Grids_Plus` regenerated root `datapackage.json` and `dist/SHA256SUMS` with **Latest** URLs.
- All seven Grid Tile Parquet files and both bridge Parquet files kept their previous hashes because the source data and `2026.12` version were unchanged. Both GeoPackage hashes changed because deterministic timestamps replaced wall-clock layer and metadata times; root metadata was updated to match those exact bytes.
- `verify_pipeline.py` now checks both boundary cache digests plus root manifest, datapackage and checksum parity. The full pytest suite covers Promotion validation and cleanup, transactional snapshot staging, pinned release metadata, draft-then-**Latest** publishing, workflow step order and drift gate behaviour.

### 4. Empirical Telemetry

Measured on the local rebuild host (Linux, Python `3.14.10`, DuckDB `2.0.1`, Terrio `0.16.0`; 3.4 GiB RAM container with 8 GiB swap):

| Metric | Value |
| --- | --- |
| Build timestamp (`--built-at`) | `2026-12-29T00:19:33.619221+00:00` (`YYYY.0M` = `2026.12`) |
| `build_grids.py` | `48.76 s` pipeline (`52 s` wall), `506,866` tiles across 7 layers |
| `build_bridge.py` | `216.95 s` pipeline (`221 s` wall); joins `176.94 s`, `osgb_grids.gpkg` registration `22.94 s`, vice-county GPKG `8.12 s` |
| Bridge rows / **Entities** | `1,464,606` permissive bridge rows; `346,955` `vice_county` rows; `1,057` entities |
| `ci_sync.py generate-metadata` | about `3 s` wall; root `datapackage.json` `26,828` B, `dist/SHA256SUMS` `1,322` B (`15` entries) |
| `verify_pipeline.py` | `106 s`; `ALL VERIFICATION CHECKS PASSED.` |
| `uv run pytest` | `218 passed` in `146.67 s` |
| `manifest.json` | `9,537` B; SHA-256 `2c2fcd5ff738248733a259d07d495d46693195b89e4760191f3684f1ba3d98e1` |
| `manifest.json` `boundary_sources_sha256` | `4584b3b38d95e8798339aabab7f3ed07b8e3d3326f5a31fca560b3fdad7d606c` |
| `datapackage.json` | `26,828` B; SHA-256 `442d673707be0bfe4170c449f9147b4eaf8bb0167766d698cfd9afd5bfd4e2d0` |
| `osgb_grids.gpkg` | `308,666,368` B; SHA-256 `4df741922aae0fbdf7c9a0bc3f518ef568c2c8aa085b7550f252879c154bbb8a` |
| `osgb_vice_counties.gpkg` | `92,934,144` B; SHA-256 `c0fac6b9a1154870b6d00eb74ea13c6998b3ec3007928a679a0dd8a2b98550c9` |

### 5. Gotchas & Edge Cases

1. **Dataset Version and Release Tag Month:** Dataset `version` and GeoPackage timestamps follow committed `built_at`, but `ci_sync.py next-calver` still chooses the release tag month from the current UTC month. A rebuild in a later month keeps the committed dataset version inside files while publishing a new month's **CalVer** tag.
2. **GeoPackage Rebuilds Change Hashes:** Deterministic GeoPackage timestamps produce different bytes from the earlier wall-clock build even when Parquet payloads are byte-identical. Regenerate root `manifest.json`, `datapackage.json` and `dist/SHA256SUMS` together, then run `verify_pipeline.py`; otherwise hash checks fail.
3. **Wall-Clock Telemetry Is Output Only:** `manifest.json` no longer records build or join durations, so repeated deterministic builds keep identical manifest bytes. Timings appear in command output and engineering notes instead.
4. **Bridge Cache Reuse Conditions:** `build_bridge.py` reuses cached per-**Domain** bridge Parquet only when its mtime is at least the grid input mtime. A fresh local rebuild refreshes grid files and reruns every join; release runners compute joins from hydrated boundary caches in a temporary directory.
5. **Pinned Checksum Boundary:** Release `SHA256SUMS` hashes the release-attached pinned `datapackage.json`, not the root **Latest** descriptor. Root `dist/SHA256SUMS` hashes root `datapackage.json`. Keep those files separate during local checks.
6. **Sequential Verification on Constrained Hosts:** `verify_pipeline.py` took `106 s` and the full test suite `146.67 s` on a 3.4 GiB container. Run rebuild, verification and tests sequentially to avoid memory contention.
