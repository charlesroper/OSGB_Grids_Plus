#!/usr/bin/env -S uv run
"""Build the Star Schema administrative bridges, `bng_entities` lookup, and GPKG attributes table."""

from __future__ import annotations

import argparse
import contextlib
import json
import sqlite3
import subprocess
import tempfile
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from boundary_snapshots import (
    DEFAULT_RELEASE_BASE_URL,
    BoundarySnapshotStore,
    Enrichment,
)
from pipeline_common import (
    ATTRIBUTION_PREFIX,
    BRIDGE_INDEX_COLUMNS,
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_REPO,
    GRID_RESOLUTIONS,
    LATEST_DOWNLOAD_URL,
    LATEST_RELEASE_TAG,
    LICENCE_DEFS,
    VICE_COUNTY_BRIDGE_INDEX_COLUMNS,
    VICE_COUNTY_DOMAIN,
    VICE_COUNTY_LICENCE,
    WorkspacePaths,
    dataset_version,
    open_duckdb,
    parquet_kv_metadata_sql,
    sha256_file,
    spdx_licence,
    target_bridge_file,
)

VICE_COUNTY_GPKG_BRIDGE_TABLE = "bng_admin_bridge_vice_county"
PRIMARY_BRIDGE_TITLE = (
    "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) "
    "Administrative Bridge (OGL-UK-3.0 Domains)"
)
PRIMARY_BRIDGE_ATTRIBUTION = (
    f"{ATTRIBUTION_PREFIX} Contains Ordnance Survey, Office for National Statistics (ONS), "
    "Natural England, Natural Resources Wales (NRW), and NatureScot data "
    "© Crown copyright and database right 2026, licensed under OGL-UK-3.0."
)
VICE_COUNTY_BRIDGE_TITLE = (
    "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) "
    "Watsonian Vice-Counties Administrative Bridge"
)
VICE_COUNTY_GPKG_TITLE = (
    "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) "
    "Watsonian Vice-Counties Boundaries & Administrative Bridge"
)
VICE_COUNTY_BRIDGE_ATTRIBUTION = (
    f"{ATTRIBUTION_PREFIX} Watsonian vice-county boundaries maintained by the "
    "Biological Records Centre (BRC) from NBN shapefiles "
    "(https://github.com/BiologicalRecordsCentre/vice-counties), licensed under GPL-3.0-only."
)
ENTITIES_TITLE = "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) Entity Lookup"
ENTITIES_ATTRIBUTION = (
    f"{ATTRIBUTION_PREFIX} Contains public sector information licensed under OGL-UK-3.0 "
    "(Ordnance Survey, ONS, Natural England, NRW, NatureScot) and factual Watsonian vice-county "
    "identifiers derived from BRC/NBN data "
    "(https://github.com/BiologicalRecordsCentre/vice-counties)."
)

RESOLUTIONS: list[tuple[str, int]] = [(spec.label, spec.size_m) for spec in GRID_RESOLUTIONS]


def _copy_parquet_atomic(
    con: duckdb.DuckDBPyConnection,
    select_sql: str,
    output_path: Path,
    *,
    kv_sql: str = "",
) -> None:
    """Write a sorted ZSTD Parquet output via a temporary file to preserve prior caches on failure."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_pq = output_path.with_suffix(".tmp.parquet")
    kv_option = f", {kv_sql}" if kv_sql else ""
    try:
        con.execute(
            f"COPY ({select_sql}) TO '{tmp_pq}' (FORMAT PARQUET, COMPRESSION ZSTD{kv_option})"
        )
        tmp_pq.replace(output_path)
    except Exception:
        tmp_pq.unlink(missing_ok=True)
        raise


def _write_bridge_subset(
    con: duckdb.DuckDBPyConnection,
    domain_pqs: list[Path],
    output_path: Path,
    *,
    kv_sql: str,
) -> None:
    if domain_pqs:
        sources_sql = ", ".join(f"'{p}'" for p in domain_pqs)
        select_sql = f"""
            SELECT
                bng_ref,
                resolution,
                domain,
                entity_code,
                entity_name,
                intersection_area_m2,
                coverage_pct
            FROM read_parquet([{sources_sql}])
            ORDER BY domain, resolution, bng_ref, entity_code
        """
    else:
        select_sql = """
            SELECT
                CAST(NULL AS VARCHAR) AS bng_ref,
                CAST(NULL AS VARCHAR) AS resolution,
                CAST(NULL AS VARCHAR) AS domain,
                CAST(NULL AS VARCHAR) AS entity_code,
                CAST(NULL AS VARCHAR) AS entity_name,
                CAST(NULL AS DOUBLE) AS intersection_area_m2,
                CAST(NULL AS DOUBLE) AS coverage_pct
            WHERE FALSE
        """
    _copy_parquet_atomic(con, select_sql, output_path, kv_sql=kv_sql)


def _write_entities_lookup(
    con: duckdb.DuckDBPyConnection,
    enrichments: list[Enrichment],
    output_path: Path,
    *,
    kv_sql: str,
) -> None:
    con.execute("""
        CREATE OR REPLACE TEMP TABLE entities_lookup_source (
            domain VARCHAR,
            entity_code VARCHAR,
            entity_name VARCHAR,
            licence VARCHAR,
            target_bridge_file VARCHAR
        )
    """)
    for enrichment in enrichments:
        con.execute(
            f"""
            INSERT INTO entities_lookup_source
            SELECT DISTINCT
                CAST(? AS VARCHAR) AS domain,
                CAST(entity_code AS VARCHAR) AS entity_code,
                CAST(entity_name AS VARCHAR) AS entity_name,
                CAST(? AS VARCHAR) AS licence,
                CAST(? AS VARCHAR) AS target_bridge_file
            FROM read_parquet('{enrichment.cache_parquet}')
            """,
            [
                enrichment.domain,
                spdx_licence(enrichment.licence),
                target_bridge_file(enrichment.domain),
            ],
        )
    _copy_parquet_atomic(
        con,
        """
        SELECT domain, entity_code, entity_name, licence, target_bridge_file
        FROM entities_lookup_source
        ORDER BY domain, entity_code, entity_name
        """,
        output_path,
        kv_sql=kv_sql,
    )


def validate_domain_bridge_invariants(
    con: duckdb.DuckDBPyConnection, domain: str, source_sql: str
) -> int:
    """Assert non-sliver area >= 1.0 m^2 and coverage_pct <= 100.0001 before caching."""
    row = con.execute(
        f"SELECT COUNT(*), MAX(coverage_pct), MIN(intersection_area_m2) FROM {source_sql}"
    ).fetchone()
    assert row is not None
    count, max_cov, min_area = row
    if count > 0:
        if max_cov is None or max_cov > 100.0001:
            raise ValueError(
                f"{domain}: join invariant violated: MAX(coverage_pct)={max_cov} > 100.0001"
            )
        if min_area is None or min_area < 1.0:
            raise ValueError(
                f"{domain}: join invariant violated: MIN(intersection_area_m2)={min_area} < 1.0"
            )
    return int(count)


def _join_domain_bridge(
    con: duckdb.DuckDBPyConnection,
    enrichment: Enrichment,
    grid_paths: list[tuple[str, int, Path]],
    domain_bridge_pq: Path,
) -> tuple[int, float]:
    con.execute("""
        CREATE OR REPLACE TEMP TABLE domain_bridge_rows (
            bng_ref VARCHAR,
            resolution VARCHAR,
            domain VARCHAR,
            entity_code VARCHAR,
            entity_name VARCHAR,
            intersection_area_m2 DOUBLE,
            coverage_pct DOUBLE
        )
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE active_domain_geoms AS
        SELECT entity_code, entity_name, geom
        FROM read_parquet('{enrichment.cache_parquet}')
    """)

    t_join = time.perf_counter()
    print(
        f"  Joining {enrichment.domain} across {len(grid_paths)} resolutions...",
        flush=True,
    )
    for res_label, size, grid_pq in grid_paths:
        tile_area = float(size * size)
        con.execute(
            f"""
            INSERT INTO domain_bridge_rows
            WITH agg AS (
                SELECT
                    t.bng_ref,
                    b.entity_code,
                    b.entity_name,
                    -- shortcut: assumes source polygons sharing an entity_code are mutually disjoint; upgrade with per-entity ST_Union before subdivision if overlapping source parts are introduced
                    SUM(
                        CASE
                            WHEN ST_Contains(b.geom, t.geometry) THEN {tile_area}::DOUBLE
                            ELSE ST_Area(ST_Intersection(t.geometry, b.geom))
                        END
                    ) AS intersection_area_m2
                FROM read_parquet('{grid_pq}') t
                JOIN active_domain_geoms b ON ST_Intersects(t.geometry, b.geom)
                GROUP BY t.bng_ref, b.entity_code, b.entity_name
            )
            SELECT
                bng_ref,
                ? AS resolution,
                ? AS domain,
                entity_code,
                entity_name,
                intersection_area_m2,
                intersection_area_m2 / {tile_area}::DOUBLE * 100.0 AS coverage_pct
            FROM agg
            WHERE intersection_area_m2 >= 1.0
            """,
            [res_label, enrichment.domain],
        )

    row_count = validate_domain_bridge_invariants(con, enrichment.domain, "domain_bridge_rows")
    _copy_parquet_atomic(
        con,
        """
        SELECT
            bng_ref,
            resolution,
            domain,
            entity_code,
            entity_name,
            intersection_area_m2,
            coverage_pct
        FROM domain_bridge_rows
        ORDER BY resolution, bng_ref, entity_code
        """,
        domain_bridge_pq,
    )
    return row_count, time.perf_counter() - t_join


def build_bridge_parquet(
    con: duckdb.DuckDBPyConnection,
    enrichments: list[Enrichment],
    *,
    workspace: WorkspacePaths,
    store: BoundarySnapshotStore,
    vice_county_output_path: Path | None = None,
    entities_output_path: Path | None = None,
    resolutions: list[tuple[str, int]] = RESOLUTIONS,
    bridge_cache_dir: Path | None = None,
    domains: list[str] | set[str] | None = None,
    snapshot_index: dict[str, Any] | None = None,
    force: bool = False,
) -> dict:
    output_path = workspace.bridge_parquet
    selected_domains = set(domains) if domains else None
    if selected_domains is not None:
        unknown = sorted(selected_domains - {e.domain for e in enrichments})
        if unknown:
            raise ValueError(f"Unknown domain(s): {unknown}")

    grid_paths: list[tuple[str, int, Path]] = []
    for res_label, size in resolutions:
        grid_pq = workspace.dist_dir / f"bng_grid_{res_label}.parquet"
        if not grid_pq.exists():
            raise FileNotFoundError(f"Missing grid layer: {grid_pq}")
        grid_paths.append((res_label, size, grid_pq))

    # Hydrate and SHA-256 verify every snapshot up front so mismatches fail before any join runs.
    cache_metas: dict[str, dict[str, Any]] = {}
    resolved_enrichments: list[Enrichment] = []
    for enrichment in enrichments:
        cache_meta = store.ensure_subdivided_snapshot(
            con,
            enrichment,
            snapshot_index=snapshot_index,
        )
        cache_metas[enrichment.domain] = cache_meta
        cache_path = Path(cache_meta["cache_parquet"])
        resolved_enrichments.append(
            enrichment
            if cache_path == enrichment.cache_parquet
            else replace(enrichment, cache_parquet=cache_path)
        )
    enrichments = resolved_enrichments

    max_grid_mtime = max(p.stat().st_mtime for _, _, p in grid_paths)
    domain_telemetry: dict[str, dict] = {}
    primary_pqs: list[Path] = []
    vice_county_pqs: list[Path] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        cache_dir = bridge_cache_dir if bridge_cache_dir is not None else Path(tmpdir)
        for enrichment in enrichments:
            cache_meta = cache_metas[enrichment.domain]
            domain_bridge_pq = cache_dir / f"{enrichment.domain}.parquet"
            input_mtime = max(enrichment.cache_parquet.stat().st_mtime, max_grid_mtime)
            should_force = force and (
                selected_domains is None or enrichment.domain in selected_domains
            )

            if (
                bridge_cache_dir is not None
                and not should_force
                and domain_bridge_pq.exists()
                and domain_bridge_pq.stat().st_mtime >= input_mtime
            ):
                domain_rows = validate_domain_bridge_invariants(
                    con, enrichment.domain, f"read_parquet('{domain_bridge_pq}')"
                )
                join_elapsed = 0.0
                print(
                    f"  Using cached bridge for {enrichment.domain} ({domain_rows:,} rows)",
                    flush=True,
                )
            else:
                domain_rows, join_elapsed = _join_domain_bridge(
                    con, enrichment, grid_paths, domain_bridge_pq
                )

            if enrichment.domain == VICE_COUNTY_DOMAIN:
                vice_county_pqs.append(domain_bridge_pq)
            else:
                primary_pqs.append(domain_bridge_pq)
            domain_telemetry[enrichment.domain] = {
                **cache_meta,
                "bridge_rows": domain_rows,
                "join_seconds": round(join_elapsed, 3),
            }

        version = dataset_version()
        _write_bridge_subset(
            con,
            primary_pqs,
            output_path,
            kv_sql=parquet_kv_metadata_sql(
                title=PRIMARY_BRIDGE_TITLE,
                licence="CC-BY-4.0",
                attribution=PRIMARY_BRIDGE_ATTRIBUTION,
                version=version,
            ),
        )
        if vice_county_output_path is not None:
            _write_bridge_subset(
                con,
                vice_county_pqs,
                vice_county_output_path,
                kv_sql=parquet_kv_metadata_sql(
                    title=VICE_COUNTY_BRIDGE_TITLE,
                    licence="GPL-3.0-only",
                    attribution=VICE_COUNTY_BRIDGE_ATTRIBUTION,
                    version=version,
                ),
            )
        if entities_output_path is not None:
            _write_entities_lookup(
                con,
                enrichments,
                entities_output_path,
                kv_sql=parquet_kv_metadata_sql(
                    title=ENTITIES_TITLE,
                    licence="CC-BY-4.0",
                    attribution=ENTITIES_ATTRIBUTION,
                    version=version,
                ),
            )

    def _parquet_rows(path: Path) -> int:
        row = con.execute(f"SELECT COUNT(*) FROM read_parquet('{path}')").fetchone()
        assert row is not None
        return int(row[0])

    return {
        "total_rows": _parquet_rows(output_path),
        "vice_county_rows": _parquet_rows(vice_county_output_path)
        if vice_county_output_path is not None
        else 0,
        "entities_rows": _parquet_rows(entities_output_path)
        if entities_output_path is not None
        else 0,
        "domains": domain_telemetry,
    }


def _create_bridge_indexes(
    gcon: sqlite3.Connection,
    table_name: str,
    index_columns: tuple[str, ...] = BRIDGE_INDEX_COLUMNS,
) -> None:
    for col in index_columns:
        gcon.execute(
            f'CREATE INDEX IF NOT EXISTS "idx_{table_name}_{col}" ON "{table_name}" ("{col}")'
        )


def register_gpkg_attributes(
    parquet_path: Path,
    gpkg_path: Path,
    table_name: str = "bng_admin_bridge",
    *,
    index_columns: tuple[str, ...] = BRIDGE_INDEX_COLUMNS,
) -> str:
    """Register a non-spatial Parquet table in a GeoPackage as an OGC attributes table."""
    if not gpkg_path.exists():
        raise FileNotFoundError(f"Missing GeoPackage: {gpkg_path}")

    try:
        subprocess.run(
            [
                "terrio",
                "convert",
                str(parquet_path),
                str(gpkg_path),
                "--nln",
                table_name,
                "--nlt",
                "NONE",
                "--overwrite",
            ],
            check=True,
        )
        with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
            row = gcon.execute(
                "SELECT data_type FROM gpkg_contents WHERE table_name = ?",
                [table_name],
            ).fetchone()
            if row and row[0] == "attributes":
                _create_bridge_indexes(gcon, table_name, index_columns)
                gcon.commit()
                return "terrio"
    except subprocess.CalledProcessError, FileNotFoundError:
        pass

    # Fallback: register OGC attributes table directly via stdlib sqlite3
    with contextlib.closing(open_duckdb()) as con:
        rows = con.execute(f"""
            SELECT
                bng_ref, resolution, domain, entity_code, entity_name,
                CAST(intersection_area_m2 AS DOUBLE),
                CAST(coverage_pct AS DOUBLE)
            FROM read_parquet('{parquet_path}')
        """).fetchall()

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute(f'DROP TABLE IF EXISTS "{table_name}"')
        gcon.execute(f"""
            CREATE TABLE "{table_name}" (
                fid INTEGER PRIMARY KEY AUTOINCREMENT,
                bng_ref TEXT,
                resolution TEXT,
                domain TEXT,
                entity_code TEXT,
                entity_name TEXT,
                intersection_area_m2 REAL,
                coverage_pct REAL
            )
        """)
        gcon.executemany(
            f"""
            INSERT INTO "{table_name}" (
                bng_ref, resolution, domain, entity_code, entity_name,
                intersection_area_m2, coverage_pct
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        gcon.execute(
            """
            INSERT OR REPLACE INTO gpkg_contents (
                table_name, data_type, identifier, description, last_change,
                min_x, min_y, max_x, max_y, srs_id
            ) VALUES (?, 'attributes', ?, '', ?, NULL, NULL, NULL, NULL, 0)
            """,
            (table_name, table_name, now_iso),
        )
        _create_bridge_indexes(gcon, table_name, index_columns)
        gcon.commit()
    return "sqlite3"


def build_vice_county_gpkg(
    boundaries_parquet: Path,
    bridge_parquet: Path,
    gpkg_path: Path,
    *,
    source_url: str | None = None,
) -> tuple[str, int]:
    """Build the standalone GPL-3.0-only osgb_vice_counties.gpkg atomically."""
    if not boundaries_parquet.exists():
        raise FileNotFoundError(f"Missing vice_county boundaries: {boundaries_parquet}")
    if not bridge_parquet.exists():
        raise FileNotFoundError(f"Missing vice_county bridge: {bridge_parquet}")

    gpkg_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_gpkg = gpkg_path.with_suffix(".tmp.gpkg")
    tmp_gpkg.unlink(missing_ok=True)
    try:
        # PROMOTE_TO_MULTI gives a uniform MULTIPOLYGON layer type for MapInfo/ArcGIS compatibility.
        subprocess.run(
            [
                "terrio",
                "convert",
                str(boundaries_parquet),
                str(tmp_gpkg),
                "--nln",
                VICE_COUNTY_DOMAIN,
                "--nlt",
                "PROMOTE_TO_MULTI",
            ],
            check=True,
        )
        method = register_gpkg_attributes(
            bridge_parquet,
            tmp_gpkg,
            table_name=VICE_COUNTY_GPKG_BRIDGE_TABLE,
            index_columns=VICE_COUNTY_BRIDGE_INDEX_COLUMNS,
        )

        licence_url = LICENCE_DEFS[VICE_COUNTY_LICENCE]["path"]
        source_note = f" ({source_url})" if source_url else ""
        metadata_payload: dict[str, str] = {
            "title": VICE_COUNTY_GPKG_TITLE,
            "crs": DATASET_CRS,
            "licence": VICE_COUNTY_LICENCE,
            "licence_url": licence_url,
            "attribution": VICE_COUNTY_BRIDGE_ATTRIBUTION,
            "version": dataset_version(),
        }
        if source_url:
            metadata_payload["source"] = source_url
        metadata_doc = json.dumps(metadata_payload, indent=2)
        with contextlib.closing(sqlite3.connect(tmp_gpkg)) as gcon:
            gcon.execute(
                "UPDATE gpkg_contents SET identifier = ?, description = ? WHERE table_name = ?",
                (
                    "Watsonian Vice-Counties (EPSG:27700)",
                    (
                        "Watsonian vice-county boundary polygons in British National Grid "
                        f"(EPSG:27700, OSGB36). Source: Biological Records Centre (BRC)"
                        f"{source_note}. Licence: {VICE_COUNTY_LICENCE}."
                    ),
                    VICE_COUNTY_DOMAIN,
                ),
            )
            gcon.execute(
                "UPDATE gpkg_contents SET identifier = ?, description = ? WHERE table_name = ?",
                (
                    "Watsonian Vice-Counties Administrative Bridge",
                    (
                        "Non-spatial Administrative Bridge linking British National Grid "
                        "(EPSG:27700, OSGB36) Grid Tiles (100km to 1km) to Watsonian vice-counties; "
                        "join on bng_ref to osgb_grids.gpkg. Source: Biological Records Centre (BRC)"
                        f"{source_note}. Licence: {VICE_COUNTY_LICENCE}."
                    ),
                    VICE_COUNTY_GPKG_BRIDGE_TABLE,
                ),
            )
            gcon.execute("""
                CREATE TABLE IF NOT EXISTS gpkg_metadata (
                    id INTEGER CONSTRAINT m_pk PRIMARY KEY ASC NOT NULL,
                    md_scope TEXT NOT NULL DEFAULT 'dataset',
                    md_standard_uri TEXT NOT NULL,
                    mime_type TEXT NOT NULL DEFAULT 'text/xml',
                    metadata TEXT NOT NULL DEFAULT ''
                )
            """)
            gcon.execute("""
                CREATE TABLE IF NOT EXISTS gpkg_metadata_reference (
                    reference_scope TEXT NOT NULL,
                    table_name TEXT,
                    column_name TEXT,
                    row_id_value INTEGER,
                    timestamp DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    md_file_id INTEGER NOT NULL,
                    md_parent_id INTEGER,
                    CONSTRAINT crmr_mfi_fk FOREIGN KEY (md_file_id) REFERENCES gpkg_metadata(id),
                    CONSTRAINT crmr_mpi_fk FOREIGN KEY (md_parent_id) REFERENCES gpkg_metadata(id)
                )
            """)
            gcon.execute(
                """
                INSERT OR REPLACE INTO gpkg_extensions (
                    table_name, column_name, extension_name, definition, scope
                ) VALUES (NULL, NULL, 'gpkg_metadata',
                          'http://www.geopackage.org/spec120/#extension_metadata', 'read-write')
                """
            )
            gcon.execute("DELETE FROM gpkg_metadata_reference")
            gcon.execute("DELETE FROM gpkg_metadata")
            gcon.execute(
                """
                INSERT INTO gpkg_metadata (id, md_scope, md_standard_uri, mime_type, metadata)
                VALUES (1, 'dataset', ?, 'application/json', ?)
                """,
                (f"https://github.com/{DEFAULT_REPO}", metadata_doc),
            )
            gcon.execute(
                """
                INSERT INTO gpkg_metadata_reference (
                    reference_scope, table_name, column_name, row_id_value, md_file_id, md_parent_id
                ) VALUES ('geopackage', NULL, NULL, NULL, 1, NULL)
                """
            )
            boundary_rows = int(
                gcon.execute(f'SELECT COUNT(*) FROM "{VICE_COUNTY_DOMAIN}"').fetchone()[0]
            )
            gcon.commit()
        tmp_gpkg.replace(gpkg_path)
    except Exception:
        tmp_gpkg.unlink(missing_ok=True)
        raise
    return method, boundary_rows


def update_manifest(
    telemetry: dict,
    gpkg_method: str,
    gpkg_seconds: float,
    *,
    workspace: WorkspacePaths,
    registry_path: Path | None = None,
    snapshots_index_path: Path | None = None,
    vice_gpkg_method: str | None = None,
    vice_gpkg_seconds: float | None = None,
    vice_boundary_rows: int | None = None,
) -> None:
    manifest_path = workspace.manifest_path
    if not manifest_path.exists():
        return
    registry_path = registry_path if registry_path is not None else workspace.enrichments_path
    snapshots_index_path = (
        snapshots_index_path if snapshots_index_path is not None else workspace.snapshots_index_path
    )
    manifest = json.loads(manifest_path.read_text())
    manifest["schema_version"] = "1.0"
    manifest.setdefault("release_tag", LATEST_RELEASE_TAG)
    manifest.setdefault("download_url", LATEST_DOWNLOAD_URL)
    manifest.setdefault("crs", DATASET_CRS)
    manifest.setdefault("licence", DEFAULT_DATA_LICENCE)
    manifest["built_at"] = datetime.now(timezone.utc).isoformat()
    prev_domains = manifest.get("enrichments", {}).get("domains", {})
    merged_domains: dict[str, Any] = {}
    for domain_name, meta in telemetry["domains"].items():
        entry_meta = dict(meta)
        prev_meta = prev_domains.get(domain_name, {})
        if (
            entry_meta.get("join_seconds") == 0.0
            and prev_meta.get("cache_sha256") == entry_meta.get("cache_sha256")
            and isinstance(prev_meta.get("join_seconds"), (int, float))
            and prev_meta["join_seconds"] > 0.0
        ):
            entry_meta["join_seconds"] = prev_meta["join_seconds"]
        merged_domains[domain_name] = entry_meta
    enrichments_meta: dict[str, Any] = {
        "registry": str(registry_path),
        "registry_sha256": sha256_file(registry_path),
        "domains": merged_domains,
    }
    if snapshots_index_path.exists():
        enrichments_meta["snapshot_index"] = str(snapshots_index_path)
        enrichments_meta["snapshot_index_sha256"] = sha256_file(snapshots_index_path)
    manifest["enrichments"] = enrichments_meta
    manifest.setdefault("outputs", {})["bng_admin_bridge"] = {
        "path": str(workspace.bridge_parquet),
        "rows": telemetry["total_rows"],
        "size_bytes": workspace.bridge_parquet.stat().st_size,
        "sha256": sha256_file(workspace.bridge_parquet),
        "licence": DEFAULT_DATA_LICENCE,
        "gpkg_registration_method": gpkg_method,
        "gpkg_registration_seconds": round(gpkg_seconds, 3),
    }
    if workspace.vice_county_bridge_parquet.exists():
        manifest["outputs"]["bng_admin_bridge_vice_county"] = {
            "path": str(workspace.vice_county_bridge_parquet),
            "rows": telemetry["vice_county_rows"],
            "size_bytes": workspace.vice_county_bridge_parquet.stat().st_size,
            "sha256": sha256_file(workspace.vice_county_bridge_parquet),
            "licence": VICE_COUNTY_LICENCE,
        }
    if workspace.entities_parquet.exists():
        manifest["outputs"]["bng_entities"] = {
            "path": str(workspace.entities_parquet),
            "rows": telemetry["entities_rows"],
            "size_bytes": workspace.entities_parquet.stat().st_size,
            "sha256": sha256_file(workspace.entities_parquet),
            "licence": DEFAULT_DATA_LICENCE,
        }
    if workspace.gpkg_path.exists():
        manifest["outputs"]["osgb_grids_gpkg"] = {
            "path": str(workspace.gpkg_path),
            "size_bytes": workspace.gpkg_path.stat().st_size,
            "sha256": sha256_file(workspace.gpkg_path),
            "licence": DEFAULT_DATA_LICENCE,
        }
    if workspace.vice_county_gpkg_path.exists():
        vc_entry: dict[str, Any] = {
            "path": str(workspace.vice_county_gpkg_path),
            "bridge_rows": telemetry["vice_county_rows"],
            "size_bytes": workspace.vice_county_gpkg_path.stat().st_size,
            "sha256": sha256_file(workspace.vice_county_gpkg_path),
            "licence": VICE_COUNTY_LICENCE,
        }
        if vice_boundary_rows is not None:
            vc_entry["boundary_rows"] = vice_boundary_rows
        if vice_gpkg_method is not None:
            vc_entry["gpkg_registration_method"] = vice_gpkg_method
        if vice_gpkg_seconds is not None:
            vc_entry["gpkg_build_seconds"] = round(vice_gpkg_seconds, 3)
        manifest["outputs"]["osgb_vice_counties_gpkg"] = vc_entry
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")


def main(argv: list[str] | None = None, *, workspace: WorkspacePaths | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build Star Schema administrative bridge Parquet and register GPKG attributes table."
    )
    parser.add_argument("--registry", type=Path, default=None, help="Path to enrichments.toml")
    parser.add_argument(
        "--snapshots-index",
        type=Path,
        default=None,
        help="Path to checked-in Boundary Snapshot SHA-256 index JSON.",
    )
    parser.add_argument(
        "--release-base-url",
        default=DEFAULT_RELEASE_BASE_URL,
        help="Release download base URL for hydrating missing Boundary Snapshots.",
    )
    parser.add_argument(
        "--domain",
        action="append",
        dest="domains",
        default=None,
        help="Repeatable Domain name to target when --force is set (reuses cached bridge outputs for others).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force rebuild of Star Schema bridge joins (all Domains, or only --domain targets).",
    )
    args = parser.parse_args(argv)
    workspace = workspace if workspace is not None else WorkspacePaths()
    registry_path = args.registry if args.registry is not None else workspace.enrichments_path
    snapshots_index_path = (
        args.snapshots_index if args.snapshots_index is not None else workspace.snapshots_index_path
    )
    store = BoundarySnapshotStore(workspace, release_base_url=args.release_base_url)

    t_total = time.perf_counter()
    enrichments = store.load_enrichments(registry_path)
    snapshot_index = store.load_index(snapshots_index_path)
    with contextlib.closing(open_duckdb()) as con:
        telemetry = build_bridge_parquet(
            con,
            enrichments,
            workspace=workspace,
            store=store,
            vice_county_output_path=workspace.vice_county_bridge_parquet,
            entities_output_path=workspace.entities_parquet,
            bridge_cache_dir=workspace.bridge_cache_dir,
            domains=args.domains,
            snapshot_index=snapshot_index,
            force=args.force,
        )

    for domain, meta in telemetry["domains"].items():
        hydrate_note = f"hydrate={meta['hydrate_seconds']:.2f}s" if meta["hydrated"] else "local"
        print(
            f"  domain={domain:<18} {meta['bridge_rows']:>8,} rows | "
            f"{meta['fragments']:>6,} frags (max {meta['max_vertices']} verts) | "
            f"{hydrate_note} | join={meta['join_seconds']:.2f}s"
        )

    t_gpkg = time.perf_counter()
    prev_manifest = (
        json.loads(workspace.manifest_path.read_text()) if workspace.manifest_path.exists() else {}
    )
    prev_bridge_sha = prev_manifest.get("outputs", {}).get("bng_admin_bridge", {}).get("sha256")
    current_bridge_sha = sha256_file(workspace.bridge_parquet)
    has_gpkg_bridge = False
    if workspace.gpkg_path.exists():
        with contextlib.closing(sqlite3.connect(workspace.gpkg_path)) as gcon:
            has_gpkg_bridge = (
                gcon.execute(
                    "SELECT 1 FROM gpkg_contents WHERE table_name = 'bng_admin_bridge' "
                    "AND data_type = 'attributes'"
                ).fetchone()
                is not None
            )
    if not args.force and has_gpkg_bridge and prev_bridge_sha == current_bridge_sha:
        method = (
            prev_manifest.get("outputs", {})
            .get("bng_admin_bridge", {})
            .get("gpkg_registration_method", "terrio")
        )
        gpkg_elapsed = float(
            prev_manifest.get("outputs", {})
            .get("bng_admin_bridge", {})
            .get("gpkg_registration_seconds", 0.0)
        )
        print(f"  Reusing unchanged bng_admin_bridge in {workspace.gpkg_path}", flush=True)
    else:
        method = register_gpkg_attributes(workspace.bridge_parquet, workspace.gpkg_path)
        gpkg_elapsed = time.perf_counter() - t_gpkg

    vice_gpkg_method: str | None = None
    vice_gpkg_elapsed: float | None = None
    vice_boundary_rows: int | None = None
    vice_enrichment = next((e for e in enrichments if e.domain == VICE_COUNTY_DOMAIN), None)
    if vice_enrichment is not None:
        t_vice_gpkg = time.perf_counter()
        vice_intact_pq = store.ensure_intact_snapshot(
            vice_enrichment,
            snapshot_index=snapshot_index,
        )
        vice_sources = (
            snapshot_index.get("domains", {}).get(VICE_COUNTY_DOMAIN, {}).get("sources", [])
        )
        vice_source_url = (
            str(vice_sources[0]["source"])
            if vice_sources and isinstance(vice_sources[0], dict) and vice_sources[0].get("source")
            else None
        )
        vice_gpkg_method, vice_boundary_rows = build_vice_county_gpkg(
            vice_intact_pq,
            workspace.vice_county_bridge_parquet,
            workspace.vice_county_gpkg_path,
            source_url=vice_source_url,
        )
        vice_gpkg_elapsed = time.perf_counter() - t_vice_gpkg
        vice_gpkg_mb = workspace.vice_county_gpkg_path.stat().st_size / (1024 * 1024)
        print(
            f"Wrote {workspace.vice_county_gpkg_path} ({vice_boundary_rows:,} polygons, "
            f"{telemetry['vice_county_rows']:,} bridge rows, {vice_gpkg_mb:.2f} MB) "
            f"via {vice_gpkg_method} ({vice_gpkg_elapsed:.2f}s)",
            flush=True,
        )

    size_mb = workspace.bridge_parquet.stat().st_size / (1024 * 1024)
    vice_size_mb = workspace.vice_county_bridge_parquet.stat().st_size / (1024 * 1024)
    entities_size_mb = workspace.entities_parquet.stat().st_size / (1024 * 1024)
    print(
        f"Wrote {workspace.bridge_parquet} ({telemetry['total_rows']:,} rows, {size_mb:.2f} MB) | "
        f"{workspace.vice_county_bridge_parquet} ({telemetry['vice_county_rows']:,} rows, "
        f"{vice_size_mb:.2f} MB) | {workspace.entities_parquet} ({telemetry['entities_rows']:,} rows, "
        f"{entities_size_mb:.2f} MB) | "
        f"registered in {workspace.gpkg_path} via {method} ({gpkg_elapsed:.2f}s) | "
        f"total={time.perf_counter() - t_total:.2f}s"
    )

    update_manifest(
        telemetry,
        method,
        gpkg_elapsed,
        workspace=workspace,
        registry_path=registry_path,
        snapshots_index_path=snapshots_index_path,
        vice_gpkg_method=vice_gpkg_method,
        vice_gpkg_seconds=vice_gpkg_elapsed,
        vice_boundary_rows=vice_boundary_rows,
    )
    print(f"Updated {workspace.manifest_path}")


if __name__ == "__main__":
    main()
