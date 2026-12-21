# OSGB Grids Plus

OSGB Grids Plus provides ready-to-use **British National Grid (BNG)** (`EPSG:27700`) grid datasets for Great Britain from 100km down to 1km, plus a pre-computed **Administrative Bridge** that links each tile to official boundaries (such as counties, parliamentary constituencies, national parks and vice-counties). Built for GIS analysts, ecologists and data engineers, the datasets ship as GeoParquet and GeoPackage files and are checked monthly for upstream changes.

| National overview (`gb_overview.svg`) | Coastal **Hectad** inset (`coastal_hectad_inset.svg`) |
| --- | --- |
| [![Great Britain 12NM National Overview showing active 100km Grid Tiles and onshore countries](https://raw.githubusercontent.com/charlesroper/OSGB_Grids_Plus/main/docs/assets/gb_overview.svg)](https://raw.githubusercontent.com/charlesroper/OSGB_Grids_Plus/main/docs/assets/gb_overview.svg) | [![Coastal Hectad Inset for SS48 showing 2km DINTY Tetrads and 1km onshore/offshore Grid Tiles](https://raw.githubusercontent.com/charlesroper/OSGB_Grids_Plus/main/docs/assets/coastal_hectad_inset.svg)](https://raw.githubusercontent.com/charlesroper/OSGB_Grids_Plus/main/docs/assets/coastal_hectad_inset.svg) |

## Why use OSGB Grids Plus

Generating a national grid yourself usually leaves thousands of unwanted tiles over open sea and requires slow spatial overlays. OSGB Grids Plus solves those in advance:

- **Great Britain 12NM Extent:** Covers England, Wales and Scotland from onshore land out to the 12-nautical-mile (12NM) territorial sea limit, omitting Northern Ireland, the Republic of Ireland and the Isle of Man.
- **Canonical Grid References:** Every **Grid Tile** carries its official unspaced `bng_ref` from 100km down to 1km, including **Quadrants**, **Hectads**, **DINTY Tetrads** and **Monads**.
- **Pre-computed Administrative Bridge:** Overlap areas and **Coverage Percentages** against seven Great Britain boundary **Domains** are already calculated, so you can filter tiles by county, national park or vice-county without running spatial overlays.
- **Sliver-free geometry:** Both country flags and administrative overlaps exclude **Slivers** (point touches, shared edges or overlaps smaller than `1.0m²`).
- **Cloud-native GeoParquet and GeoPackage:** Compact, Hilbert-sorted GeoParquet files (`6.2KB` to `7.8MB`) give fast downloads and direct remote SQL queries, alongside an all-in-one GeoPackage (`osgb_grids.gpkg`) for ArcGIS and older desktop GIS tools.

## Download and preview the data

Every release on the [Releases page](https://github.com/charlesroper/OSGB_Grids_Plus/releases) provides **GeoParquet** files (recommended for size and speed) and **GeoPackage** fallbacks for desktop GIS.

- **Recommended (GeoParquet):** Download individual grid resolutions (`bng_grid_100km.parquet` to `bng_grid_1km.parquet`, `6.2KB` to `5.0MB`) from the [Latest release](https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest). Add `bng_admin_bridge.parquet` (`7.8MB`, six `OGL-UK-3.0` **Domains**), `bng_admin_bridge_vice_county.parquet` (`2.0MB`, `GPL-3.0-only`) or `bng_entities.parquet` (`13KB`, **Entity** lookup across all seven **Domains**) as needed (see [Licence and attribution](#licence-and-attribution)).
- **Desktop GIS fallback (GeoPackage):** Download `osgb_grids.gpkg` (`309MB`) for all seven grid layers and the indexed permissive `bng_admin_bridge` table (no `vice_county` rows) for ArcGIS, MapInfo Pro, older GIS tools or QGIS builds without Arrow/Parquet support. For Watsonian vice-counties on desktop GIS, download the standalone `GPL-3.0-only` GeoPackage `osgb_vice_counties.gpkg` (`93MB`, GitHub Releases only) containing the 111 `vice_county` boundary polygons and the indexed `bng_admin_bridge_vice_county` table.
- **Landing site and Hugging Face CORS mirror:** Browse live release tables and downloads on the [GitHub Pages site](https://charlesroper.github.io/OSGB_Grids_Plus/). Stream browser-ready Parquet files with CORS headers from [charlesroper/osgb-grids-plus](https://huggingface.co/datasets/charlesroper/osgb-grids-plus) (permissive Grid Tile layers, bridge and `bng_entities.parquet`) or [charlesroper/osgb-grids-plus-vice-county](https://huggingface.co/datasets/charlesroper/osgb-grids-plus-vice-county) (`GPL-3.0-only` `vice_county` bridge). Swap `/resolve/main/` in mirrored file URLs below for a bare **CalVer** tag to pin a mirror snapshot; `manifest.json` and `datapackage.json` remain anchored to canonical GitHub Releases.
- **Machine-readable metadata and checksums:** Every release includes `manifest.json`, `enrichment_snapshots.json`, `SHA256SUMS` (verify downloads with `sha256sum -c SHA256SUMS`) and the Frictionless Data Package descriptor `datapackage.json` (also committed at the repository root).
- **Intact per-Domain Boundary Snapshots (GIS polygons):** Download intact, geometry-repaired `EPSG:27700` **Boundary Snapshot** Parquet files (`<domain>.parquet` for all seven **Domains**) from the [`boundaries-cache` release](https://github.com/charlesroper/OSGB_Grids_Plus/releases/tag/boundaries-cache). `enrichment_snapshots.json` records source references, licences, attribution and SHA-256 hashes (see [DATA_MODEL.md](docs/DATA_MODEL.md) for subdivided caches and [Licence and attribution](#licence-and-attribution) for upstream terms).

### Ways to explore right away

- **DuckDB CLI, UI or Python (no download needed):** Query the `Latest` release URLs directly over HTTPS with DuckDB `httpfs` and `spatial` (see the SQL recipe below).
- **QGIS:** Drag downloaded `.parquet` files (or `osgb_grids.gpkg`) straight on to the map canvas, or open remote `.parquet` URLs through **Layer** -> **Add Layer** -> **Add Vector Layer**.
- **GeoLibre ([open 10km explorer](https://web.geolibre.app/?url=https://charlesroper.github.io/OSGB_Grids_Plus/osgb_grids_plus_10km.geolibre.json) | [raw 10km grid](https://web.geolibre.app/?data=https://huggingface.co/datasets/charlesroper/osgb-grids-plus/resolve/main/bng_grid_10km.parquet)):** Open the pre-styled 10km project (with National Parks and Peak District SQL layers) via `?url=<project-json>`, or open any mirrored `.parquet` file directly with `?data=<hf-url>` to run DuckDB-WASM SQL queries locally.
- **RustGIS ([rustgis.app](https://rustgis.app)):** Use the desktop and mobile apps for GPU-rendered `EPSG:27700` inspection and print layouts (`web.rustgis.app` currently rejects cross-origin `302` redirects from Hugging Face `/resolve/main/...` URLs).

## What is inside the data

### Grid Tile layers (`EPSG:27700`)

A **Grid Tile** is a single equal-area unit of the **British National Grid (BNG)**, named by a canonical unspaced **Grid Reference** (`bng_ref`). All seven layers share the same schema and are filtered to tiles intersecting Great Britain (`england OR wales OR scotland`).

Counts and file sizes below are representative of the build manifest (`2026.12.3`); exact values are recorded in `manifest.json`:

| File | Tile size | Naming rule | Example `bng_ref` | Tiles | Size |
| --- | --- | --- | --- | --- | --- |
| `bng_grid_100km.parquet` | 100km | Two-letter 100km prefix | `TQ` | 60 | 6.2KB |
| `bng_grid_50km.parquet` | 50km | **Quadrant** (`NW`, `NE`, `SW`, `SE` on 100km) | `TQSW` | 204 | 8.2KB |
| `bng_grid_20km.parquet` | 20km | South-west corner even-digit **Hectad** | `TQ28` | 1,106 | 21KB |
| `bng_grid_10km.parquet` | 10km | **Hectad** (two-letter prefix + two digits) | `TQ38` | 4,130 | 68KB |
| `bng_grid_5km.parquet` | 5km | **Quadrant** (`NW`, `NE`, `SW`, `SE` on **Hectad**) | `TQ38SW` | 15,971 | 222KB |
| `bng_grid_2km.parquet` | 2km | **DINTY Tetrad** (`A`–`Z` omitting `O`, south to north, then west to east) | `TQ38A` | 97,680 | 1.4MB |
| `bng_grid_1km.parquet` | 1km | **Monad** (100km prefix + two-digit easting and northing) | `TQ3080` | 387,715 | 5.0MB |

Every **Grid Tile** layer contains seven columns:

- `bng_ref` (`VARCHAR`, primary key): Unique unspaced **Grid Reference** at that resolution.
- `tile_100km` (`VARCHAR`): Parent 100km prefix (for example `TQ`).
- `tile_10km` (`VARCHAR`, nullable): Parent **Hectad** (`NULL` on `100km`, `50km` and `20km` layers).
- `england`, `wales`, `scotland` (`BOOLEAN`): `true` when the tile overlaps that country's **Great Britain 12NM Extent** by at least `1.0m²`.
- `geometry` (`GEOMETRY('EPSG:27700')`): Tile geometry in **British National Grid (BNG)**.

### Administrative Bridge and Entity lookup

The **Administrative Bridge** ships in two separate non-spatial Parquet files so the default outputs stay free of strong-copyleft `GPL-3.0-only` data (see [ADR 0003](docs/adr/0003-vice-county-bridge-split.md)):

- `bng_admin_bridge.parquet` (`1,464,606` rows, `7.8MB`): Six `OGL-UK-3.0` **Domains**. Also bundled as the `bng_admin_bridge` attributes table in `osgb_grids.gpkg` with SQLite indexes on `domain`, `resolution`, `bng_ref` and `entity_code`.
- `bng_admin_bridge_vice_county.parquet` (`346,955` rows, `2.0MB`): `GPL-3.0-only` Watsonian vice-counties (`vice_county`). For desktop GIS (MapInfo Pro, ArcGIS, QGIS), also packaged with the 111 `vice_county` boundary polygons in the standalone `osgb_vice_counties.gpkg` (`93MB`, `GPL-3.0-only`, GitHub Releases only).

Using separate bridge tables avoids duplicating tile geometries when one tile straddles multiple boundaries. **Offshore Tiles** lie inside the **Great Britain 12NM Extent** but seaward of the **Onshore Extent** (mean low water). They carry `england`, `wales` or `scotland` flags on the grid layers while having zero rows in either bridge file, because **Domains** cover onshore boundaries only.

Bridge columns (shared by both bridge Parquet files):

- `bng_ref` (`VARCHAR`): **Grid Reference** matching a **Grid Tile** at `resolution`.
- `resolution` (`VARCHAR`): Lowercase tile resolution (`'100km'`, `'50km'`, `'20km'`, `'10km'`, `'5km'`, `'2km'` or `'1km'`).
- `domain` (`VARCHAR`): Boundary family key (listed below).
- `entity_code` (`VARCHAR`): Official identifier for the **Entity** (for example `E26000006` for `Peak District`, `TLI` for `London` or `1` for Watsonian vice-county `West Cornwall`).
- `entity_name` (`VARCHAR`): Official name of the **Entity** (for example `Peak District`, `London` or `West Cornwall`).
- `intersection_area_m2` (`DOUBLE`): Overlap area between tile and boundary in square metres (`>= 1.0`).
- `coverage_pct` (`DOUBLE`): **Coverage Percentage** (`intersection_area_m2 / tile_area_m2 * 100`), which can sum to under `100%` on coastal tiles.

For fast **Entity** discovery without downloading either bridge file, `bng_entities.parquet` (`1,057` rows, `13KB`) lists every distinct **Entity** across all seven **Domains**, including factual Watsonian vice-county numbers and names. It has five columns: `domain`, `entity_code`, `entity_name`, `licence` (SPDX identifier) and `target_bridge_file` (`bng_admin_bridge.parquet` or `bng_admin_bridge_vice_county.parquet`).

Included **Domains** (representative build counts; exact figures are in `manifest.json`):

| `domain` | Description | Source | **Entities** | Bridge rows | Bridge file | Licence |
| --- | --- | --- | --- | --- | --- | --- |
| `country` | Great Britain countries (**Onshore Extent**) | Ordnance Survey Boundary-Line | 3 | 320,845 | `bng_admin_bridge.parquet` | OGL-UK-3.0 |
| `county_unitary` | **Upper-Tier Authorities** (counties, unitaries, metro districts, London boroughs) | Ordnance Survey Boundary-Line | 207 | 349,898 | `bng_admin_bridge.parquet` | OGL-UK-3.0 |
| `itl1` | **ITL1 Regions** (`TLC`–`TLM`, excluding Northern Ireland) | Office for National Statistics (ONS, January 2021) | 11 | 322,016 | `bng_admin_bridge.parquet` | OGL-UK-3.0 |
| `westminster_const` | Westminster parliamentary constituencies | Ordnance Survey Boundary-Line | 632 | 380,071 | `bng_admin_bridge.parquet` | OGL-UK-3.0 |
| `national_park` | National parks across Great Britain | Office for National Statistics (December 2022) | 15 | 34,989 | `bng_admin_bridge.parquet` | OGL-UK-3.0 |
| `national_landscape` | National Landscapes (England and Wales) and Scottish National Scenic Areas | Natural England, Natural Resources Wales and NatureScot | 78 | 56,787 | `bng_admin_bridge.parquet` | OGL-UK-3.0 |
| `vice_county` | Watsonian vice-counties | Biological Records Centre (BRC) | 111 | 346,955 | `bng_admin_bridge_vice_county.parquet` | GPL-3.0-only |

## How to use it in your work

### QGIS (GeoParquet and GeoPackage)

Modern QGIS (Windows and most Linux installers) opens spatial `.parquet` layers and both bridge Parquet files (`bng_admin_bridge.parquet` and `bng_admin_bridge_vice_county.parquet`) via GDAL's Parquet driver. If you use MapInfo Pro, ArcGIS or a QGIS build without Apache Arrow/Parquet support, download `osgb_grids.gpkg` (permissive, no `vice_county`) and, if needed, the standalone `GPL-3.0-only` `osgb_vice_counties.gpkg` (111 `vice_county` polygons plus the indexed `bng_admin_bridge_vice_county` table).

#### Load GeoParquet directly (smallest download)

1. Download a grid layer (for example `bng_grid_10km.parquet`, `68KB`) and `bng_admin_bridge.parquet` (`7.8MB`).
   For Watsonian vice-counties, download `bng_admin_bridge_vice_county.parquet` (`2.0MB`) as well.
2. Drag the `.parquet` files on to the QGIS map canvas, or open them via **Layer** -> **Add Layer** -> **Add Vector Layer**.

To stream a remote file directly over HTTPS, open **Add Vector Layer** and select **Protocol: HTTP(S), cloud, etc.** Alternatively, select **File** with `/vsicurl/https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_grid_10km.parquet`.

#### Filter tiles by boundary in QGIS

`bng_admin_bridge` has 1.46m rows across seven resolutions and six **Domains**, so a one-to-one QGIS **Layer Join** is slow and drops shared tiles. Filter with a QGIS **Virtual Layer** instead (**Layer** -> **Create Layer** -> **New Virtual Layer**):

```sql
SELECT
    g.*, b.entity_code, b.entity_name, round(b.coverage_pct, 1) AS coverage_pct
FROM bng_grid_10km AS g
JOIN bng_admin_bridge AS b
    ON g.bng_ref = b.bng_ref
WHERE
    b.resolution = '10km'
    AND b.domain = 'national_park'
    AND b.entity_name = 'Peak District'
    AND b.coverage_pct >= 10;
```

For Watsonian vice-counties, join `bng_admin_bridge_vice_county` (`346,955` rows, `GPL-3.0-only`). Filter on `b.domain = 'vice_county'` (for example `'West Cornwall'`).

If you need one local slice for QGIS (for example 1km **Monads** in the Peak District), filter with DuckDB below to write a `43KB` `.parquet` or `463KB` `.gpkg`.

### DuckDB SQL (query online and export slices)

DuckDB 2.0.0 or newer (`duckdb>=2.0.0`) is required for `geometry_minimum_shredding_size`. Run this query in the [DuckDB CLI](https://duckdb.org) or [DuckDB UI](https://duckdb.org/docs/stable/core_extensions/ui) (`duckdb -ui`) to query the `Latest` release over HTTPS. To pin a **CalVer** release, replace `/releases/latest/download/` with `/releases/download/2026.12.3/`. On macOS or Windows, [dux](https://duckdb.org/dux) is also available as a standalone DuckDB preview (no Linux build yet).

```sql
INSTALL httpfs; LOAD httpfs;
INSTALL spatial; LOAD spatial;
SET geometry_always_xy = true;
SET geometry_minimum_shredding_size = 0;

-- Preview 10km Hectads at least 10% covered by the Peak District (OGL-UK-3.0)
SELECT g.bng_ref, b.entity_name, round(b.coverage_pct, 1) AS coverage_pct
FROM
    read_parquet(
        'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_grid_10km.parquet'
    ) AS g
JOIN
    read_parquet(
        'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_admin_bridge.parquet'
    ) AS b
    ON g.bng_ref = b.bng_ref
WHERE
    b.resolution = '10km'
    AND b.domain = 'national_park'
    AND b.entity_name = 'Peak District'
    AND b.coverage_pct >= 10
ORDER BY g.bng_ref;
```

[Run in DuckDB Shell (Hugging Face CORS)](https://shell.duckdb.org/#queries=v0,SELECT-g.bng_ref%2C-b.entity_name%2C-round(b.coverage_pct%2C-1)-AS-coverage_pct-FROM-read_parquet('https%3A%2F%2Fhuggingface.co%2Fdatasets%2Fcharlesroper%2Fosgb%20grids%20plus%2Fresolve%2Fmain%2Fbng_grid_10km.parquet')-AS-g-JOIN-read_parquet('https%3A%2F%2Fhuggingface.co%2Fdatasets%2Fcharlesroper%2Fosgb%20grids%20plus%2Fresolve%2Fmain%2Fbng_admin_bridge.parquet')-AS-b-ON-g.bng_ref-%3D-b.bng_ref-WHERE-b.resolution-%3D-'10km'-AND-b.domain-%3D-'national_park'-AND-b.entity_name-%3D-'Peak-District'-AND-b.coverage_pct-%3E%3D-10-ORDER-BY-g.bng_ref~).

With `httpfs` and `spatial` loaded as above, query Watsonian vice-counties from the separate `GPL-3.0-only` bridge file:

```sql
-- Preview 10km Hectads in Watsonian vice-county West Cornwall (GPL-3.0-only)
SELECT
    g.bng_ref,
    b.entity_code,
    b.entity_name,
    round(b.coverage_pct, 1) AS coverage_pct
FROM
    read_parquet(
        'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_grid_10km.parquet'
    ) AS g
JOIN
    read_parquet(
        'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_admin_bridge_vice_county.parquet'
    ) AS b
    ON g.bng_ref = b.bng_ref
WHERE
    b.resolution = '10km'
    AND b.domain = 'vice_county'
    AND b.entity_name = 'West Cornwall'
ORDER BY g.bng_ref;
```

[Run in DuckDB Shell (Hugging Face CORS)](https://shell.duckdb.org/#queries=v0,SELECT-g.bng_ref%2C-b.entity_code%2C-b.entity_name%2C-round(b.coverage_pct%2C-1)-AS-coverage_pct-FROM-read_parquet('https%3A%2F%2Fhuggingface.co%2Fdatasets%2Fcharlesroper%2Fosgb%20grids%20plus%2Fresolve%2Fmain%2Fbng_grid_10km.parquet')-AS-g-JOIN-read_parquet('https%3A%2F%2Fhuggingface.co%2Fdatasets%2Fcharlesroper%2Fosgb%20grids%20plus%20vice%20county%2Fresolve%2Fmain%2Fbng_admin_bridge_vice_county.parquet')-AS-b-ON-g.bng_ref-%3D-b.bng_ref-WHERE-b.resolution-%3D-'10km'-AND-b.domain-%3D-'vice_county'-AND-b.entity_name-%3D-'West-Cornwall'-ORDER-BY-g.bng_ref~).

To find **Entity** codes, names, licences and bridge files across all seven **Domains** first, query `bng_entities.parquet`:

```sql
SELECT domain, entity_code, entity_name, licence, target_bridge_file
FROM
    read_parquet(
        'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_entities.parquet'
    )
WHERE entity_name ILIKE '%Cornwall%'
ORDER BY domain, entity_code;
```

[Run in DuckDB Shell (Hugging Face CORS)](https://shell.duckdb.org/#queries=v0,SELECT-domain%2C-entity_code%2C-entity_name%2C-licence%2C-target_bridge_file-FROM-read_parquet('https%3A%2F%2Fhuggingface.co%2Fdatasets%2Fcharlesroper%2Fosgb%20grids%20plus%2Fresolve%2Fmain%2Fbng_entities.parquet')-WHERE-entity_name-ILIKE-'%25Cornwall%25'-ORDER-BY-domain%2C-entity_code~).

Export a 1km slice to a local GeoParquet (`EPSG:27700`) or GeoPackage file. For a `vice_county` slice, use `bng_admin_bridge_vice_county.parquet` and filter on `domain = 'vice_county'`:

```sql
COPY (
    SELECT
        g.*,
        b.entity_code,
        b.entity_name,
        round(b.coverage_pct, 2) AS coverage_pct
    FROM
        read_parquet(
            'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_grid_1km.parquet'
        ) AS g
    JOIN
        read_parquet(
            'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_admin_bridge.parquet'
        ) AS b
        ON g.bng_ref = b.bng_ref
    WHERE
        b.resolution = '1km'
        AND b.domain = 'national_park'
        AND b.entity_name = 'Peak District'
        AND b.coverage_pct >= 10
) TO 'peak_district_1km.parquet' (FORMAT PARQUET);
-- Or replace the target line with: TO 'peak_district_1km.gpkg' (FORMAT GDAL, DRIVER 'GPKG');
-- DuckDB's GDAL GeoPackage export preserves EPSG:27700 automatically; add SRS 'EPSG:27700' if needed.
```

With `httpfs` and `spatial` loaded as above, you can also export `bng_admin_bridge_vice_county.parquet` to GeoPackage (or download the ready-made `osgb_vice_counties.gpkg` from GitHub Releases):

```sql
COPY (
    SELECT *
    FROM
        read_parquet(
            'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_admin_bridge_vice_county.parquet'
        )
) TO 'bng_admin_bridge_vice_county.gpkg' (FORMAT GDAL, DRIVER 'GPKG', LAYER_NAME 'bng_admin_bridge_vice_county');
```

### Python (`duckdb`)

Read remote or local GeoParquet files directly with `duckdb`:

```python
import duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; INSTALL spatial; LOAD spatial;")
con.execute("SET geometry_always_xy = true;")
con.execute("SET geometry_minimum_shredding_size = 0;")

rows = con.execute("""
    SELECT g.bng_ref, b.entity_name, round(b.coverage_pct, 1) AS coverage_pct
    FROM
        read_parquet(
            'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_grid_10km.parquet'
        ) AS g
    JOIN
        read_parquet(
            'https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/bng_admin_bridge.parquet'
        ) AS b
        ON g.bng_ref = b.bng_ref
    WHERE
        b.resolution = '10km'
        AND b.domain = 'county_unitary'
        AND b.entity_name = 'Cornwall'
    ORDER BY g.bng_ref
""").fetchall()
```

For Watsonian vice-counties, use `bng_admin_bridge_vice_county.parquet` (`GPL-3.0-only`). Filter on `b.domain = 'vice_county'` (for example `'West Cornwall'` or `'East Cornwall'`).

If you use GeoPandas (`geopandas >= 1.0`), `geopandas.read_parquet("bng_grid_10km.parquet")` loads any downloaded grid layer directly with `EPSG:27700` preserved.

## How it was made and released

1. **Mathematical grid generation:** Vectorised DuckDB SQL macros build tiles across the 0–700km east by 0–1,300km north **British National Grid (BNG)** domain (`EPSG:27700`) and compute each canonical `bng_ref`.
2. **Maritime pruning and country flags:** Tiles are tested against a subdivided **Great Britain 12NM Extent** boundary. Only tiles with at least `1.0m²` overlap are kept, setting `england`, `wales` and `scotland` flags while discarding geometric **Slivers**.
3. **Subdivided Administrative Bridge:** Upstream boundaries for all seven **Domains** are repaired, converted to `EPSG:27700` and subdivided (`ST_Subdivide`) into immutable **Boundary Snapshots**. Area-weighted intersections at `>= 1.0m²` populate `bng_admin_bridge.parquet` (six `OGL-UK-3.0` **Domains**) and `bng_admin_bridge_vice_county.parquet` (`vice_county`), while distinct **Entities** across all seven **Domains** populate `bng_entities.parquet`.
4. **Spatial sorting and self-describing Parquet metadata:** Exported grid layers are Hilbert-sorted (`ST_Hilbert`) for spatial locality and written with `GEOPARQUET_VERSION 'BOTH'` (GeoParquet `1.0` `EPSG:27700` PROJJSON metadata plus native Parquet `GeometryType` and row-group bounding-box stats). Every exported Parquet file also embeds `title`, `licence`, `attribution` and `version` in Parquet `KV_METADATA`.
5. **Verification and monthly CalVer releases:** Automated workflows check upstream boundaries monthly and rebuild `Latest` bare **CalVer** releases (`YYYY.0M.MICRO`, such as `2026.12.0`) from cached **Boundary Snapshots** on `boundaries-cache`. Every release passes `verify_pipeline.py`, ships `manifest.json`, `enrichment_snapshots.json`, `datapackage.json` and `SHA256SUMS`, and reports data diffs compared with the previous `Latest` release while pipeline history stays in [CHANGELOG.md](CHANGELOG.md).

Further reading:

- **Specifications and decisions:** [GLOSSARY.md](GLOSSARY.md), [DATA_MODEL.md](docs/DATA_MODEL.md), [FIELD_NOTES.md](docs/FIELD_NOTES.md) and [docs/adr/](docs/adr/).
- **Project history and discovery:** [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), [llms.txt](llms.txt) and [CITATION.cff](CITATION.cff).

## Licence and attribution

OSGB Grids Plus uses a three-layer licensing model:

- **Pipeline code** (scripts, workflows and tests) is licensed under the [MIT Licence](LICENSE) © 2026 Charles Roper.
- **Compiled and derived datasets** produced by the project are licensed under [CC-BY-4.0](LICENSES/CC-BY-4.0.txt).
- **Upstream boundary data** retains its upstream licence: `OGL-UK-3.0` for crown, ONS and devolved administration sources, and `GPL-3.0-only` for Watsonian vice-county boundaries. Full licence texts (`CC-BY-4.0`, `OGL-UK-3.0` and `GPL-3.0-only`) are in [`LICENSES/`](LICENSES/), and required attribution statements are in [`NOTICE`](NOTICE).

The `GPL-3.0-only` `vice_county` data ships exclusively in the standalone assets `bng_admin_bridge_vice_county.parquet` and `osgb_vice_counties.gpkg` (see [ADR 0003](docs/adr/0003-vice-county-bridge-split.md)). Both `bng_admin_bridge.parquet` and `osgb_grids.gpkg` contain only `OGL-UK-3.0` upstream boundary data alongside `CC-BY-4.0` derived attributes. Users who redistribute `bng_admin_bridge_vice_county.parquet` or `osgb_vice_counties.gpkg` must comply with `GPL-3.0-only`.

Third-party enrichment **Domains** carry their upstream licence and attribution per entry in [enrichments.toml](enrichments.toml) and `enrichment_snapshots.json`.

Contains public sector information licensed under the Open Government Licence v3.0 (`OGL-UK-3.0`).

- Contains OS data © Crown copyright and database right 2026.
- Contains Office for National Statistics (ONS) data © Crown copyright and database right 2026.
- Contains Marine Management Organisation (MMO) data © Crown copyright and database right 2026.
- Contains Welsh National Marine Plan data © Crown copyright and database right 2026.
- Contains Marine Scotland data © Crown copyright and database right 2026.
- Contains Natural England data © Crown copyright and database right 2026.
- Contains Natural Resources Wales (NRW) data © Crown copyright and database right 2026.
- Contains NatureScot data © Crown copyright and database right 2026.
- Watsonian vice-county boundaries maintained by the Biological Records Centre (BRC) from National Biodiversity Network (NBN) shapefiles ([`BiologicalRecordsCentre/vice-counties`](https://github.com/BiologicalRecordsCentre/vice-counties)) under `GPL-3.0-only`.

## Build locally

Install Python 3.14 and [`uv`](https://docs.astral.sh/uv/) before you build locally. From the repository root:

1. Install project and test dependencies:

   ```bash
   uv sync --dev
   ```

   If you also run Hugging Face mirror sync commands, add `--group publish`.

2. Fetch baseline Great Britain boundaries into `data/cache/`:

   ```bash
   uv run fetch_boundaries.py
   ```

3. Generate the seven **Grid Tile** layers in `dist/`:

   ```bash
   uv run build_grids.py
   ```

   To keep the unfiltered 700km × 1,300km extent instead of the **Great Britain 12NM Extent**, run `uv run build_grids.py --full-extent`.

4. Fetch enrichment boundaries:

   ```bash
   uv run fetch_enrichments.py
   ```

5. Build `dist/bng_admin_bridge.parquet`, `dist/bng_admin_bridge_vice_county.parquet`, `dist/bng_entities.parquet`, `dist/osgb_grids.gpkg` and `dist/osgb_vice_counties.gpkg`:

   ```bash
   uv run build_bridge.py
   ```

6. Generate `datapackage.json` and `dist/SHA256SUMS`:

   ```bash
   uv run ci_sync.py generate-metadata
   ```

7. Verify the built datasets:

   ```bash
   uv run verify_pipeline.py
   ```

8. Run the test suite:

   ```bash
   uv run pytest
   ```

- To regenerate the preview maps in `docs/assets/`, run `uv run build_cartography.py`.
- To render the static landing site into `_site/`, run `uv run build_site.py`.
