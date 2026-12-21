#!/usr/bin/env -S uv run
"""Build the Star Schema administrative bridges, `bng_entities` lookup, and GPKG attributes table."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import sqlite3
import subprocess
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from fetch_enrichments import (
    ENRICHMENTS_PATH,
    SNAPSHOTS_INDEX_PATH,
    Enrichment,
    load_enrichments,
)
from pipeline_common import (
    ATTRIBUTION_PREFIX,
    BRIDGE_ASSET_NAME,
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_REPO,
    LATEST_DOWNLOAD_URL,
    LATEST_RELEASE_TAG,
    LICENCE_DEFS,
    RELEASE_TAG,
    VICE_COUNTY_BRIDGE_ASSET_NAME,
    VICE_COUNTY_DOMAIN,
    VICE_COUNTY_GPKG_ASSET_NAME,
    VICE_COUNTY_LICENCE,
    dataset_version,
    open_duckdb,
    parquet_kv_metadata_sql,
    sha256_file,
    spdx_licence,
    target_bridge_file,
)

DIST_DIR = Path("dist")
BRIDGE_CACHE_DIR = Path("data/cache/bridge")
BRIDGE_PARQUET = DIST_DIR / BRIDGE_ASSET_NAME
VICE_COUNTY_BRIDGE_PARQUET = DIST_DIR / VICE_COUNTY_BRIDGE_ASSET_NAME
ENTITIES_PARQUET = DIST_DIR / "bng_entities.parquet"
GPKG_PATH = DIST_DIR / "osgb_grids.gpkg"
VICE_COUNTY_GPKG_PATH = DIST_DIR / VICE_COUNTY_GPKG_ASSET_NAME
MANIFEST_PATH = Path("manifest.json")
DEFAULT_RELEASE_BASE_URL = f"https://github.com/{DEFAULT_REPO}/releases/download/{RELEASE_TAG}"
BRIDGE_INDEX_COLUMNS = ("domain", "resolution", "bng_ref", "entity_code")
VICE_COUNTY_GPKG_BRIDGE_TABLE = "bng_admin_bridge_vice_county"
VICE_COUNTY_GPKG_INDEX_COLUMNS = ("bng_ref", "resolution", "entity_code")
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

RESOLUTIONS: list[tuple[str, int]] = [
    ("100km", 100_000),
    ("50km", 50_000),
    ("20km", 20_000),
    ("10km", 10_000),
    ("5km", 5_000),
    ("2km", 2_000),
    ("1km", 1_000),
]


def load_snapshot_index(path: Path = SNAPSHOTS_INDEX_PATH) -> dict[str, Any]:
    """Load and validate the checked-in Boundary Snapshot index JSON."""
    if not path.exists():
        raise FileNotFoundError(f"Missing snapshot index: {path} (run fetch_enrichments.py first)")
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or not isinstance(data.get("domains"), dict):
        raise ValueError(f"Invalid snapshot index format in {path}: expected 'domains' object")
    return data


def _ensure_snapshot_file(
    path: Path,
    *,
    expected_sha: str,
    filename: str,
    domain: str,
    release_base_url: str,
) -> tuple[str, bool, float]:
    """Verify a local snapshot file against expected_sha or hydrate it from release_base_url."""
    hydrated = False
    hydrate_seconds = 0.0
    if not path.exists():
        t0 = time.perf_counter()
        url = f"{release_base_url.rstrip('/')}/{filename}"
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = path.with_suffix(".tmp.parquet")
        print(f"  Hydrating {domain} snapshot ({filename}) from {url}...", flush=True)
        h = hashlib.sha256()
        try:
            with (
                urllib.request.urlopen(url, timeout=300) as resp,
                tmp_path.open("wb") as dst,
            ):
                while chunk := resp.read(1 << 20):
                    h.update(chunk)
                    dst.write(chunk)
            actual_sha = h.hexdigest()
            if actual_sha != expected_sha:
                raise ValueError(
                    f"SHA-256 mismatch for hydrated {domain} ({filename}): "
                    f"expected {expected_sha}, got {actual_sha}"
                )
            tmp_path.replace(path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise
        hydrated = True
        hydrate_seconds = round(time.perf_counter() - t0, 3)
    else:
        actual_sha = sha256_file(path)
        if actual_sha != expected_sha:
            raise ValueError(
                f"SHA-256 mismatch for local {domain} ({path}): "
                f"expected {expected_sha}, got {actual_sha}"
            )
    return actual_sha, hydrated, hydrate_seconds


def ensure_intact_snapshot(
    enrichment: Enrichment,
    *,
    snapshot_index: dict[str, Any] | None = None,
    release_base_url: str = DEFAULT_RELEASE_BASE_URL,
) -> Path:
    """Verify a local intact Boundary Snapshot or hydrate it from boundaries-cache."""
    default_path = enrichment.cache_parquet.with_name(f"{enrichment.domain}.parquet")
    if snapshot_index is None:
        if not default_path.exists():
            raise FileNotFoundError(
                f"Missing intact Boundary Snapshot: {default_path} "
                "(provide snapshot_index to hydrate)"
            )
        return default_path

    entry = snapshot_index.get("domains", {}).get(enrichment.domain)
    if not isinstance(entry, dict) or not isinstance(entry.get("intact"), dict):
        raise ValueError(f"Domain {enrichment.domain!r} missing intact entry in snapshot index")
    intact_meta = entry["intact"]
    expected_sha = intact_meta.get("sha256")
    if not isinstance(expected_sha, str) or not expected_sha:
        raise ValueError(f"Domain {enrichment.domain!r} snapshot entry missing intact.sha256")
    filename = intact_meta.get("filename") or default_path.name
    intact_path = Path(intact_meta["path"]) if intact_meta.get("path") else default_path
    _ensure_snapshot_file(
        intact_path,
        expected_sha=expected_sha,
        filename=filename,
        domain=enrichment.domain,
        release_base_url=release_base_url,
    )
    return intact_path


def ensure_subdivided_snapshot(
    con: duckdb.DuckDBPyConnection,
    enrichment: Enrichment,
    *,
    snapshot_index: dict[str, Any] | None = None,
    release_base_url: str = DEFAULT_RELEASE_BASE_URL,
) -> dict[str, Any]:
    """Verify a local subdivided Boundary Snapshot or hydrate it from boundaries-cache."""
    fragments: int | None = None
    max_vertices: int | None = None
    hydrated = False
    hydrate_seconds = 0.0

    if snapshot_index is not None:
        entry = snapshot_index.get("domains", {}).get(enrichment.domain)
        if not isinstance(entry, dict) or not isinstance(entry.get("subdivided"), dict):
            raise ValueError(f"Domain {enrichment.domain!r} missing from snapshot index")
        sub_meta = entry["subdivided"]
        expected_sha = sub_meta.get("sha256")
        if not isinstance(expected_sha, str) or not expected_sha:
            raise ValueError(
                f"Domain {enrichment.domain!r} snapshot entry missing subdivided.sha256"
            )
        filename = sub_meta.get("filename") or enrichment.cache_parquet.name
        actual_sha, hydrated, hydrate_seconds = _ensure_snapshot_file(
            enrichment.cache_parquet,
            expected_sha=expected_sha,
            filename=filename,
            domain=enrichment.domain,
            release_base_url=release_base_url,
        )

        fragments = entry.get("fragments")
        max_vertices = entry.get("max_vertices")
    else:
        if not enrichment.cache_parquet.exists():
            raise FileNotFoundError(
                f"Missing subdivided Boundary Snapshot: {enrichment.cache_parquet} "
                "(provide snapshot_index to hydrate)"
            )
        actual_sha = sha256_file(enrichment.cache_parquet)

    if fragments is None or max_vertices is None:
        stats = con.execute(
            f"""
            SELECT COUNT(*), COALESCE(MAX(ST_NPoints(geom)), 0)
            FROM read_parquet('{enrichment.cache_parquet}')
            """
        ).fetchone()
        assert stats is not None
        fragments, max_vertices = stats

    return {
        "domain": enrichment.domain,
        "cache_parquet": str(enrichment.cache_parquet),
        "cache_sha256": actual_sha,
        "fragments": int(fragments),
        "max_vertices": int(max_vertices),
        "hydrated": hydrated,
        "hydrate_seconds": hydrate_seconds,
    }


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
    grids_dir: Path,
    output_path: Path,
    vice_county_output_path: Path | None = None,
    entities_output_path: Path | None = None,
    resolutions: list[tuple[str, int]] = RESOLUTIONS,
    bridge_cache_dir: Path | None = None,
    domains: list[str] | set[str] | None = None,
    snapshot_index: dict[str, Any] | None = None,
    release_base_url: str = DEFAULT_RELEASE_BASE_URL,
    force: bool = False,
) -> dict:
    selected_domains = set(domains) if domains else None
    if selected_domains is not None:
        unknown = sorted(selected_domains - {e.domain for e in enrichments})
        if unknown:
            raise ValueError(f"Unknown domain(s): {unknown}")

    grid_paths: list[tuple[str, int, Path]] = []
    for res_label, size in resolutions:
        grid_pq = grids_dir / f"bng_grid_{res_label}.parquet"
        if not grid_pq.exists():
            raise FileNotFoundError(f"Missing grid layer: {grid_pq}")
        grid_paths.append((res_label, size, grid_pq))

    # Hydrate and SHA-256 verify every snapshot up front so mismatches fail before any join runs.
    cache_metas: dict[str, dict[str, Any]] = {}
    for enrichment in enrichments:
        cache_metas[enrichment.domain] = ensure_subdivided_snapshot(
            con,
            enrichment,
            snapshot_index=snapshot_index,
            release_base_url=release_base_url,
        )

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
            index_columns=VICE_COUNTY_GPKG_INDEX_COLUMNS,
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
    registry_path: Path = ENRICHMENTS_PATH,
    snapshots_index_path: Path = SNAPSHOTS_INDEX_PATH,
    *,
    vice_gpkg_method: str | None = None,
    vice_gpkg_seconds: float | None = None,
    vice_boundary_rows: int | None = None,
) -> None:
    if not MANIFEST_PATH.exists():
        return
    manifest = json.loads(MANIFEST_PATH.read_text())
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
        "path": str(BRIDGE_PARQUET),
        "rows": telemetry["total_rows"],
        "size_bytes": BRIDGE_PARQUET.stat().st_size,
        "sha256": sha256_file(BRIDGE_PARQUET),
        "licence": DEFAULT_DATA_LICENCE,
        "gpkg_registration_method": gpkg_method,
        "gpkg_registration_seconds": round(gpkg_seconds, 3),
    }
    if VICE_COUNTY_BRIDGE_PARQUET.exists():
        manifest["outputs"]["bng_admin_bridge_vice_county"] = {
            "path": str(VICE_COUNTY_BRIDGE_PARQUET),
            "rows": telemetry["vice_county_rows"],
            "size_bytes": VICE_COUNTY_BRIDGE_PARQUET.stat().st_size,
            "sha256": sha256_file(VICE_COUNTY_BRIDGE_PARQUET),
            "licence": VICE_COUNTY_LICENCE,
        }
    if ENTITIES_PARQUET.exists():
        manifest["outputs"]["bng_entities"] = {
            "path": str(ENTITIES_PARQUET),
            "rows": telemetry["entities_rows"],
            "size_bytes": ENTITIES_PARQUET.stat().st_size,
            "sha256": sha256_file(ENTITIES_PARQUET),
            "licence": DEFAULT_DATA_LICENCE,
        }
    if GPKG_PATH.exists():
        manifest["outputs"]["osgb_grids_gpkg"] = {
            "path": str(GPKG_PATH),
            "size_bytes": GPKG_PATH.stat().st_size,
            "sha256": sha256_file(GPKG_PATH),
            "licence": DEFAULT_DATA_LICENCE,
        }
    if VICE_COUNTY_GPKG_PATH.exists():
        vc_entry: dict[str, Any] = {
            "path": str(VICE_COUNTY_GPKG_PATH),
            "bridge_rows": telemetry["vice_county_rows"],
            "size_bytes": VICE_COUNTY_GPKG_PATH.stat().st_size,
            "sha256": sha256_file(VICE_COUNTY_GPKG_PATH),
            "licence": VICE_COUNTY_LICENCE,
        }
        if vice_boundary_rows is not None:
            vc_entry["boundary_rows"] = vice_boundary_rows
        if vice_gpkg_method is not None:
            vc_entry["gpkg_registration_method"] = vice_gpkg_method
        if vice_gpkg_seconds is not None:
            vc_entry["gpkg_build_seconds"] = round(vice_gpkg_seconds, 3)
        manifest["outputs"]["osgb_vice_counties_gpkg"] = vc_entry
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build Star Schema administrative bridge Parquet and register GPKG attributes table."
    )
    parser.add_argument(
        "--registry", type=Path, default=ENRICHMENTS_PATH, help="Path to enrichments.toml"
    )
    parser.add_argument(
        "--snapshots-index",
        type=Path,
        default=SNAPSHOTS_INDEX_PATH,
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
    args = parser.parse_args()

    t_total = time.perf_counter()
    enrichments = load_enrichments(args.registry)
    snapshot_index = load_snapshot_index(args.snapshots_index)
    with contextlib.closing(open_duckdb()) as con:
        telemetry = build_bridge_parquet(
            con,
            enrichments,
            grids_dir=DIST_DIR,
            output_path=BRIDGE_PARQUET,
            vice_county_output_path=VICE_COUNTY_BRIDGE_PARQUET,
            entities_output_path=ENTITIES_PARQUET,
            bridge_cache_dir=BRIDGE_CACHE_DIR,
            domains=args.domains,
            snapshot_index=snapshot_index,
            release_base_url=args.release_base_url,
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
    prev_manifest = json.loads(MANIFEST_PATH.read_text()) if MANIFEST_PATH.exists() else {}
    prev_bridge_sha = prev_manifest.get("outputs", {}).get("bng_admin_bridge", {}).get("sha256")
    current_bridge_sha = sha256_file(BRIDGE_PARQUET)
    has_gpkg_bridge = False
    if GPKG_PATH.exists():
        with contextlib.closing(sqlite3.connect(GPKG_PATH)) as gcon:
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
        print(f"  Reusing unchanged bng_admin_bridge in {GPKG_PATH}", flush=True)
    else:
        method = register_gpkg_attributes(BRIDGE_PARQUET, GPKG_PATH)
        gpkg_elapsed = time.perf_counter() - t_gpkg

    vice_gpkg_method: str | None = None
    vice_gpkg_elapsed: float | None = None
    vice_boundary_rows: int | None = None
    vice_enrichment = next((e for e in enrichments if e.domain == VICE_COUNTY_DOMAIN), None)
    if vice_enrichment is not None:
        t_vice_gpkg = time.perf_counter()
        vice_intact_pq = ensure_intact_snapshot(
            vice_enrichment,
            snapshot_index=snapshot_index,
            release_base_url=args.release_base_url,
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
            VICE_COUNTY_BRIDGE_PARQUET,
            VICE_COUNTY_GPKG_PATH,
            source_url=vice_source_url,
        )
        vice_gpkg_elapsed = time.perf_counter() - t_vice_gpkg
        vice_gpkg_mb = VICE_COUNTY_GPKG_PATH.stat().st_size / (1024 * 1024)
        print(
            f"Wrote {VICE_COUNTY_GPKG_PATH} ({vice_boundary_rows:,} polygons, "
            f"{telemetry['vice_county_rows']:,} bridge rows, {vice_gpkg_mb:.2f} MB) "
            f"via {vice_gpkg_method} ({vice_gpkg_elapsed:.2f}s)",
            flush=True,
        )

    size_mb = BRIDGE_PARQUET.stat().st_size / (1024 * 1024)
    vice_size_mb = VICE_COUNTY_BRIDGE_PARQUET.stat().st_size / (1024 * 1024)
    entities_size_mb = ENTITIES_PARQUET.stat().st_size / (1024 * 1024)
    print(
        f"Wrote {BRIDGE_PARQUET} ({telemetry['total_rows']:,} rows, {size_mb:.2f} MB) | "
        f"{VICE_COUNTY_BRIDGE_PARQUET} ({telemetry['vice_county_rows']:,} rows, "
        f"{vice_size_mb:.2f} MB) | {ENTITIES_PARQUET} ({telemetry['entities_rows']:,} rows, "
        f"{entities_size_mb:.2f} MB) | "
        f"registered in {GPKG_PATH} via {method} ({gpkg_elapsed:.2f}s) | "
        f"total={time.perf_counter() - t_total:.2f}s"
    )

    update_manifest(
        telemetry,
        method,
        gpkg_elapsed,
        registry_path=args.registry,
        snapshots_index_path=args.snapshots_index,
        vice_gpkg_method=vice_gpkg_method,
        vice_gpkg_seconds=vice_gpkg_elapsed,
        vice_boundary_rows=vice_boundary_rows,
    )
    print(f"Updated {MANIFEST_PATH}")


if __name__ == "__main__":
    main()
