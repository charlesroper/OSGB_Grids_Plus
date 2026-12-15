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

## GeoPackage Non-Spatial `attributes` Tables

- Register `bng_admin_bridge` natively with Terrio while preserving existing spatial `features` layers:
  ```bash
  terrio convert dist/bng_admin_bridge.parquet dist/osgb_grids.gpkg --nln bng_admin_bridge --nlt NONE --overwrite
  ```
- This sets `gpkg_contents.data_type = 'attributes'` and is idempotent on re-run.

## HTTP Transfers & Large GitHub Release Uploads

- **Silent `curl`:** Always use `curl -fsSL` (suppresses progress-bar `\r` floods while preserving errors).
- **Release assets >50 MB:** `gh release create` can hit `HTTP 408` timeouts over HTTP/2 on large files (e.g. `gb_12nm_subdivided.parquet`, 70 MB). Create the release with small metadata files first, then upload large assets over HTTP/1.1:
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
| `vice_county` (Watsonian Vice-Counties) | Static BRC / NBN GitHub mirrors (fixed 112 polygons) | OGL v3.0 |
| `national_park` (15 GB National Parks) | ONS Open Geography Portal FeatureServer (`National_Parks_December_2022_Boundaries_GB_BFC_V4/FeatureServer/0/query`, `NPARK22CD`/`NPARK22NM`, `outSR=27700`) | OGL v3.0 |
| `national_landscape` (34 England + 4 Wales-only AONBs + 40 Scottish NSAs) | Composite `[[enrichments.sources]]`: Natural England `Areas_of_Outstanding_Natural_Beauty_England/FeatureServer/0` (`ENL-`), NRW `Area_of_Outstanding_Natural_Beauty/FeatureServer/0` filtered `AONB_NAME NOT LIKE 'WYE VALLEY%'` (`WNL-`), Scottish Government `ScotGov/ProtectedSites/MapServer/3` (`SNSA-`) | OGL v3.0 |
