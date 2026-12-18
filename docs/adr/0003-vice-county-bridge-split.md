# Separate `vice_county` Bridge Asset and `bng_entities` Lookup

Previously, the shared **Administrative Bridge** (`bng_admin_bridge.parquet` and the `bng_admin_bridge` table inside `osgb_grids.gpkg`) bundled 346,955 `GPL-3.0-only` Watsonian vice-county (`vice_county`) rows alongside 1,464,606 permissive `OGL-UK-3.0` rows. That forced any downstream user redistributing either combined file to comply with strong copyleft terms even when they never queried ecological vice-counties. We now isolate `vice_county` rows into a standalone, Parquet-only asset (`bng_admin_bridge_vice_county.parquet`) published alongside the permissive bridge assets on the same GitHub Release, and emit a compact `bng_entities.parquet` lookup table listing all 1,057 distinct `(domain, entity_code, entity_name)` entries with their SPDX licence identifier and target bridge filename.

Note: this decision reflects standard open-data publishing practice rather than formal legal advice.

## Considered Options

- **Keep `vice_county` bundled in `bng_admin_bridge.parquet` and `osgb_grids.gpkg` with a warning:** Rejected because copyleft obligations attach to the redistributed combined file, not just to the subset of rows a consumer reads; a warning still burdens permissive users with `GPL-3.0-only` compliance.
- **Drop `vice_county` from OSGB Grids Plus entirely:** Rejected because Watsonian vice-counties are a core reference unit for UK biological recording schemes, and keeping them in a separate release asset avoids penalising ecologists.
- **Ship a second standalone GeoPackage (`osgb_grids_vice_county.gpkg`):** Rejected to keep release assets compact and avoid maintaining duplicate GeoPackage packaging for one **Domain**. GeoPackage consumers who need `vice_county` can export the Parquet file with a one-line DuckDB command.
- **Exclude `vice_county` from `bng_entities.parquet`:** Rejected because `bng_entities.parquet` stores only factual catalogue metadata (111 Watsonian vice-county numbers, names, licence identifiers and target bridge filenames) rather than derived polygon intersections, and including all seven **Domains** gives agents a single entry point to discover valid **Entities** and learn which bridge file carries them.

## Consequences

- **Permissive default outputs:** `bng_admin_bridge.parquet` (`1,464,606` rows) and `osgb_grids.gpkg` contain zero `vice_county` rows and carry only `OGL-UK-3.0` upstream boundary data alongside `CC-BY-4.0` derived attributes.
- **Mere aggregation on GitHub Releases:** Shipping `bng_admin_bridge_vice_county.parquet` (`346,955` rows, `GPL-3.0-only`) as a separate, independently downloadable file on the same GitHub Release separates it cleanly from the permissive files. Redistributing `bng_admin_bridge_vice_county.parquet` itself, or combining it with other data into a single redistributed file, remains governed by `GPL-3.0-only` (full text in `LICENSES/GPL-3.0-only.txt` and attribution in `NOTICE`).
- **Parquet-only trade-off:** Users who need `vice_county` rows in GeoPackage format must run DuckDB once to convert `bng_admin_bridge_vice_county.parquet` (or join it to a grid layer). Both `README.md` and `docs/DATA_MODEL.md` provide the tested one-line command.
- **Single discovery table:** Consuming agents and scripts can scan `bng_entities.parquet` (`1,057` rows, `13KB`) instead of downloading multi-megabyte bridge files, then follow `target_bridge_file` (`bng_admin_bridge.parquet` or `bng_admin_bridge_vice_county.parquet`) and inspect `licence` (`OGL-UK-3.0` or `GPL-3.0-only`) before loading rows.
- **Verification guardrails:** `verify_pipeline.py` and `tests/test_bridge.py` assert zero `vice_county` leakage into `bng_admin_bridge.parquet` and `osgb_grids.gpkg`, verify that `bng_admin_bridge_vice_county` is absent from `gpkg_contents`, and check that `bng_entities.parquet` matches the snapshot entity totals and licence hints.
