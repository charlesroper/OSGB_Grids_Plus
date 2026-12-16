# Decoupled Boundary Snapshots on GitHub Releases

Upstream UK geospatial agencies (ArcGIS REST services, OS Boundary-Line) routinely experience SSL expirations, schema drift, throttling, and invalid MultiPolygon exports. We decouple upstream extraction from the core build by introducing a standalone `fetch_enrichments.py` stage that fetches, validates, repairs (`ST_MakeValid` before `ST_Dump`), and subdivides every **Domain** into immutable `EPSG:27700` **Boundary Snapshots** hosted as assets on this repository's `boundaries-cache` GitHub Release. Every **Domain** publishes both a normalised intact GeoParquet (`<domain>.parquet` with `(entity_code, entity_name, geometry)`) and a subdivided GeoParquet (`<domain>_subdivided.parquet`), indexed by `enrichment_snapshots.json` (timestamps, source URLs, licence & attribution, entity counts, and SHA-256 hashes). `build_bridge.py` consumes only verified local or `boundaries-cache` snapshots and never contacts live upstream servers.

## Considered Options

- **Live fetching during `build_bridge.py`:** Rejected because a single upstream outage or expired certificate blocks releases and breaks reproducibility.
- **Git LFS for boundary Parquets:** Rejected because GitHub's public-repo LFS free tier is capped at 1 GiB storage and 1 GiB/month bandwidth (hard-blocking downloads when exceeded), whereas GitHub Release assets allow 2 GiB/file with unlimited free storage and bandwidth on public repos.
- **Separate boundary-data repository:** Deferred to avoid cross-repo release coordination while `OSGB_Grids_Plus` is the sole consumer; because `build_bridge.py` only reads a snapshot URL + SHA-256 index, extracting a standalone repo later is a base-URL change.
- **Subdivided-only cache:** Rejected in favour of publishing both intact repaired `<domain>.parquet` and `<domain>_subdivided.parquet` so external GIS users can inspect clean polygons while builds skip repeated subdivision.

## Consequences

- `fetch_enrichments.py` isolates failures per **Domain**: if one upstream endpoint breaks, its last-known-good **Boundary Snapshot** remains intact on `boundaries-cache` and the core build still succeeds while alerting via `pipeline-alert`.
- All **Domains** stored on `boundaries-cache` must carry open/redistributable licences compatible with attribution tracking (Crown/ONS sources under `OGL v3.0`, BRC/NBN Vice-Counties under `GPL-3.0`), with per-**Domain** `licence` and `attribution` recorded in `enrichments.toml` and `enrichment_snapshots.json`.
- Assets exceeding `LARGE_ASSET_THRESHOLD_BYTES` (defined in `fetch_enrichments.py`) must be uploaded over HTTP/1.1 (`curl --http1.1`) as documented in `docs/RUNBOOK.md`.
