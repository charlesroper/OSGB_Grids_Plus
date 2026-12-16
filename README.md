# OSGB Grids Plus

Mathematically generated British National Grid (`EPSG:27700`) grid datasets and automated geospatial pipeline covering Great Britain out to the 12 Nautical Mile (12NM) territorial sea limit, powered by **DuckDB 2** and **Terrio**.

## Grid Resolutions

All seven layers share an identical schema (`bng_ref`, `tile_100km`, `tile_10km`, `england`, `wales`, `scotland`, `geometry`) in `EPSG:27700`, Hilbert-sorted and filtered to tiles intersecting Great Britain (`england OR wales OR scotland`):

| Layer | Tile Size | Reference Format |
| --- | --- | --- |
| `bng_grid_100km` | 100 km | 2-letter square (e.g. `TQ`) |
| `bng_grid_50km` | 50 km | Quadrant (e.g. `TQSW`) |
| `bng_grid_20km` | 20 km | SW-corner even-digit hectad (e.g. `TQ28`) |
| `bng_grid_10km` | 10 km | Hectad (e.g. `TQ38`) |
| `bng_grid_5km` | 5 km | Quadrant (e.g. `TQ38SW`) |
| `bng_grid_2km` | 2 km | DINTY tetrad, `A`–`Z` omitting `O` (e.g. `TQ38A`) |
| `bng_grid_1km` | 1 km | Monad (e.g. `TQ3080`) |

## Quick Start

```bash
uv sync
uv run fetch_boundaries.py
uv run build_grids.py            # GB 12NM extent (default)
uv run build_grids.py --full-extent  # Optional: unfiltered 700km x 1,300km BNG rectangle
uv run build_cartography.py      # Optional: render <100 KB SVG overview & coastal inset
uv run verify_pipeline.py
```

Outputs are written to `dist/*.parquet` (GeoParquet with `EPSG:27700` PROJJSON metadata) and `dist/osgb_grids.gpkg` (multi-layer GeoPackage).

## Cartography (`docs/assets/`)

Generated directly from DuckDB `ST_AsSVG` and `ST_SimplifyPreserveTopology` with zero extra Python dependencies:

| National Overview (`gb_overview.svg`) | Coastal Hectad Inset (`coastal_hectad_inset.svg`) |
| --- | --- |
| ![Great Britain 12NM National Overview showing active 100 km grid tiles and onshore countries](docs/assets/gb_overview.svg) | ![Coastal Hectad Inset for SS48 showing 2 km DINTY tetrads and 1 km onshore/offshore tiles](docs/assets/coastal_hectad_inset.svg) |

## How dataset releases are versioned

Dataset releases use bare Calendar Versioning (**CalVer**) in `YYYY.0M.MICRO` format with no `v` prefix (eg `2026.12.0`).

- **Monthly updates (`YYYY.0M`):** A new year-month release is published when monthly UK boundary checks merge into `main`.
- **Same-month updates (`MICRO`):** Extra releases in the same UTC month increment the final number (`2026.12.1`, `2026.12.2`).
- **What each release includes:** Every `Latest` release attaches all seven GeoParquet grid layers (`dist/bng_grid_*.parquet`), the administrative bridge (`dist/bng_admin_bridge.parquet`), the multi-layer GeoPackage (`dist/osgb_grids.gpkg`), `manifest.json` and `enrichment_snapshots.json`.
- **Internal cache tag (`boundaries-cache`):** Stays non-latest and stores pre-processed UK boundary files used to rebuild datasets without calling external agency servers.

## Licence & Attribution

The core BNG grid datasets, pipeline code, and Crown/ONS enrichments are released under the **UK Open Government Licence v3.0 (OGL v3.0)**. Third-party enrichment **Domains** carry their upstream licence and attribution per entry in `enrichments.toml` and `enrichment_snapshots.json` (for example, BRC/NBN Watsonian Vice-Counties under `GPL-3.0`).

- Contains OS data © Crown copyright and database right 2026.
- Contains Office for National Statistics (ONS) data © Crown copyright and database right 2026.
- Contains UK Hydrographic Office / JNCC / devolved administration maritime boundary data © Crown copyright and database right 2026.
- Watsonian Vice-County boundaries maintained by the Biological Records Centre (BRC) from NBN shapefiles (`GPL-3.0`).
