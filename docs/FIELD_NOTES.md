# Field Notes — OSGB Grids Plus

An engineering journal documenting the greenfield construction of `OSGB_Grids_Plus` with DuckDB 2, Terrio, and GitHub Actions. Each milestone entry captures the problem, core geospatial/database concepts, implementation tradeoffs, empirical telemetry, and edge cases encountered.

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
- **Columnar Coordinate Shredding & Hilbert Curves:** Setting `geometry_minimum_shredding_size = 0` tells DuckDB 2 to shred geometries into columnar coordinate arrays rather than opaque WKB blobs. Sorting outputs by `ST_Hilbert(geometry, bounds::BOX_2D)` clusters spatially adjacent tiles into contiguous Parquet row groups, dramatically improving ZSTD compression and bounding-box pushdown.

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
