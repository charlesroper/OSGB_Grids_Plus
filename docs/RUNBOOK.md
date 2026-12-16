# Operations Runbook — OSGB Grids Plus

Operational gotchas, verified commands, and authoritative UK geospatial endpoints for running and extending the pipeline.

## DuckDB 2 Spatial Gotchas

1. **Repair invalid MultiPolygons before `ST_Dump`, then dump before `ST_Subdivide`:**
   Run `CASE WHEN ST_IsValid(geom) THEN geom ELSE ST_MakeValid(geom) END` *before* `(unnest(ST_Dump(geom))).geom` so invalid MultiPolygons with overlapping enclave rings (e.g. ArcGIS GeoJSON exports for Eryri or Kent Downs) have their holes carved out instead of splitting into double-counted `200%` parts. Valid MultiPolygons bypass `ST_MakeValid` and still unpack across CPU cores before `ST_Subdivide(geom, 256)`.
2. **Unpack `ST_Subdivide` output:**
   In DuckDB 2, `ST_Subdivide(geom, 256)` returns a single `GEOMETRYCOLLECTION` per row. Always unpack with `(unnest(ST_Dump(ST_Subdivide(geom, 256)))).geom` and filter `ST_Area(geom) > 0`.
3. **Never place `ST_Union_Agg` inside a `HAVING` clause:**
   SQL evaluates every aggregate in `HAVING` before short-circuiting `OR` predicates, forcing DuckDB to re-union thousands of subdivided fragments per coarse tile. Use `SUM(CASE WHEN ST_Contains(b.geom, tile.geometry) THEN tile_area ELSE ST_Area(ST_Intersection(tile.geometry, b.geom)) END) >= 1.0`.
4. **Local container memory ceiling (~2.6 GiB):**
   Never run unsubdivided GB coastline joins finer than `100km` locally (`50km`+ OOMs when replicating multi-million-vertex polygons across candidate tiles). Use `flush=True` on long-running CLI progress lines.
5. **`ST_AsSVG` precision & `ST_ReducePrecision`:**
   `ST_AsSVG(geom, relative, precision)` requires all 3 arguments and does **not** truncate IEEE-754 float tails after `ST_Scale`. Always call `ST_ReducePrecision` *before* `ST_Scale` when exporting compact SVGs.

## GeoPackage Non-Spatial `attributes` Tables

- Register `bng_admin_bridge` natively with Terrio while preserving existing spatial `features` layers:
  ```bash
  terrio convert dist/bng_admin_bridge.parquet dist/osgb_grids.gpkg --nln bng_admin_bridge --nlt NONE --overwrite
  ```
- This sets `gpkg_contents.data_type = 'attributes'` and is idempotent on re-run.

## HTTP Transfers & Large GitHub Release Uploads

- **Silent `curl`:** Always use `curl -fsSL` (suppresses progress-bar `\r` floods while preserving errors).
- **Large release assets (`> LARGE_ASSET_THRESHOLD_BYTES` in `fetch_enrichments.py`):** `gh release create` / `gh release upload` can hit `HTTP 408` timeouts or stall over HTTP/2 on large files (e.g. `gb_12nm_subdivided.parquet`, 70 MB). Create the release with small metadata files first, then upload large assets over HTTP/1.1:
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
   # All registered Domains, publishing verified dual Boundary Snapshots + index to boundaries-cache
   uv run fetch_enrichments.py --publish

   # Re-fetch selected Domains only (e.g. recovering after an upstream agency outage)
   uv run fetch_enrichments.py --domain itl1 --domain national_park --force --publish

   # CI / automation failure summary output
   FAILURE_SUMMARY_JSON=enrichment_failures.json uv run fetch_enrichments.py --publish
   ```
   - Builds dual `EPSG:27700` GeoParquets per **Domain** inside temporary staging (`<domain>.parquet` intact + `<domain>_subdivided.parquet` `<= 256` vertices/fragment), repairs invalid MultiPolygons via `ST_MakeValid` *before* `ST_Dump`, checks `EPSG:27700` CRS and BNG bounds, and atomically replaces snapshots and `enrichment_snapshots.json` only after validation passes.
   - A failing upstream agency never overwrites prior snapshots or index entries (`0`-exit only when every requested **Domain** succeeds; partial failures exit `1` and emit `FAILURE_SUMMARY_JSON`).
   - Assets `<= LARGE_ASSET_THRESHOLD_BYTES` (see `fetch_enrichments.py`) upload via `gh release upload boundaries-cache ... --clobber`; larger assets skip upload when the remote asset `digest` already matches SHA-256, otherwise delete the stale asset ID and stream via `curl --http1.1 -fsSL` with retries and Bearer tokens redacted from error messages.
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
   - Validates `EPSG:27700` CRS, `<= 256` vertices/fragment, and SHA-256 parity between on-disk **Boundary Snapshots** and `enrichment_snapshots.json` across all 7 configured **Domains**, plus all 7 core grid layers, GeoPackage row parity, bridge schema/FK/offshore invariants, and `manifest.json` output & index hashes.

## UK Open-Data Endpoint Discovery Recipe

When onboarding a new UK ArcGIS FeatureServer/MapServer or WFS source to `enrichments.toml`:

1. **Inspect service capabilities (`?f=pjson`):** Check `extent.spatialReference.wkid`, field names/types (`fields[]`), and `maxRecordCount` before writing config. Only use sources licensed compatibly (UK OGL v3.0).
2. **Check statutory feature count (`?where=1=1&returnCountOnly=true&f=json`):** Cross-check returned counts against published UK statutory totals before indexing geometries (e.g. `administrative:nsareas` on `ogc.nature.scot` returns 5 NatureScot Operational Areas rather than all 40 Scottish National Scenic Areas on `ScotGov/ProtectedSites/MapServer/3`).
3. **Request native BNG coordinates (`outSR=27700`):** Fetch ArcGIS REST services directly in `EPSG:27700` (`f=geojson`) via 2-step ObjectID chunking (`returnIdsOnly=true`, then `objectIds=...`) so `featureserver` and `composite` **Domains** resume cleanly per chunk without hitting server payload caps.
4. **Prevent cross-border duplication and integer ID collisions:** Check cross-border extents visually/quantitatively (e.g. Natural England covers all of Wye Valley across the Wales border, so NRW requires `where = "AONB_NAME NOT LIKE 'WYE VALLEY%'"`) and namespace integer codes on `composite` sub-sources with `code_prefix` (`ENL-`, `WNL-`, `SNSA-`).

## Visual SVG Inspection

After regenerating `docs/assets/*.svg` via `uv run build_cartography.py`, rasterise to scratch PNGs with `sharp-img` (`libvips` + `librsvg`) and inspect directly via `read_file` to catch label overlaps or clipping (use `npx --yes sharp-cli` if `sharp-img` is not on `PATH`; avoid `magick` here because its internal `MSVG` renderer lacks `librsvg` and misparses CSS-only fills and `<g transform>`):

```bash
sharp-img docs/assets/gb_overview.svg /tmp/gb_overview.png --lossless
sharp-img docs/assets/coastal_hectad_inset.svg /tmp/coastal_hectad_inset.png --lossless
```
