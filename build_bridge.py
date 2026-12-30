#!/usr/bin/env -S uv run
"""Build the Star Schema administrative bridges, `bng_entities` lookup, and GPKG attributes table."""

from __future__ import annotations

import argparse
import contextlib
import json
import tempfile
import time
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from boundary_snapshots import (
    DEFAULT_RELEASE_BASE_URL,
    BoundarySnapshotStore,
    Enrichment,
)
from geopackage import GeoPackageBuilder, has_attributes_table
from pipeline_common import (
    ATTRIBUTION_PREFIX,
    BRIDGE_ASSET_NAME,
    BRIDGE_INDEX_COLUMNS,
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    GRID_GPKG_ASSET_NAME,
    GRID_RESOLUTIONS,
    LATEST_DOWNLOAD_URL,
    LATEST_RELEASE_TAG,
    LICENCE_DEFS,
    RELEASE_ASSETS_BY_NAME,
    UPSTREAM_PUBLISHERS,
    VICE_COUNTY_BRIDGE_INDEX_COLUMNS,
    VICE_COUNTY_DOMAIN,
    VICE_COUNTY_LICENCE,
    WorkspacePaths,
    dataset_version,
    open_duckdb,
    parquet_kv_metadata_sql,
    parse_utc_timestamp,
    sha256_file,
    spdx_licence,
    target_bridge_file,
    upstream_attribution,
)

VICE_COUNTY_GPKG_BRIDGE_TABLE = "bng_admin_bridge_vice_county"
PRIMARY_BRIDGE_TITLE = (
    "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) "
    "Administrative Bridge (OGL-UK-3.0 Domains)"
)
PRIMARY_BRIDGE_PUBLISHERS = tuple(
    UPSTREAM_PUBLISHERS[key] for key in ("os", "ons", "natural_england", "nrw", "naturescot")
)
GRID_GPKG_TITLE = f"OSGB Grids Plus: British National Grid ({DATASET_CRS}, OSGB36) Grid Tiles & Administrative Bridge"
GRID_GPKG_PUBLISHERS = tuple(UPSTREAM_PUBLISHERS.values())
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
    built_at: datetime | str | None = None,
) -> dict:
    built_at = parse_utc_timestamp(built_at)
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

        version = dataset_version(built_at)
        _write_bridge_subset(
            con,
            primary_pqs,
            output_path,
            kv_sql=parquet_kv_metadata_sql(
                title=PRIMARY_BRIDGE_TITLE,
                licence="CC-BY-4.0",
                attribution=upstream_attribution(PRIMARY_BRIDGE_PUBLISHERS, built_at=built_at),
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


def _grid_gpkg_metadata_payload(built_at: datetime) -> dict[str, str]:
    asset = RELEASE_ASSETS_BY_NAME[GRID_GPKG_ASSET_NAME]
    return {
        "title": GRID_GPKG_TITLE,
        "crs": DATASET_CRS,
        "licence": asset.licence_label,
        "licence_url": LICENCE_DEFS[DEFAULT_DATA_LICENCE]["path"],
        "attribution": upstream_attribution(GRID_GPKG_PUBLISHERS, built_at=built_at),
        "version": dataset_version(built_at),
    }


def build_vice_county_gpkg(
    boundaries_parquet: Path,
    bridge_parquet: Path,
    gpkg_path: Path,
    *,
    source_url: str | None = None,
    built_at: datetime | str | None = None,
) -> tuple[str, int]:
    """Build the standalone GPL-3.0-only osgb_vice_counties.gpkg atomically."""
    if not boundaries_parquet.exists():
        raise FileNotFoundError(f"Missing vice_county boundaries: {boundaries_parquet}")
    if not bridge_parquet.exists():
        raise FileNotFoundError(f"Missing vice_county bridge: {bridge_parquet}")
    built_at = parse_utc_timestamp(built_at)

    licence_url = LICENCE_DEFS[VICE_COUNTY_LICENCE]["path"]
    source_note = f" ({source_url})" if source_url else ""
    metadata_payload: dict[str, str] = {
        "title": VICE_COUNTY_GPKG_TITLE,
        "crs": DATASET_CRS,
        "licence": VICE_COUNTY_LICENCE,
        "licence_url": licence_url,
        "attribution": VICE_COUNTY_BRIDGE_ATTRIBUTION,
        "version": dataset_version(built_at),
    }
    if source_url:
        metadata_payload["source"] = source_url

    with GeoPackageBuilder(gpkg_path, built_at=built_at) as pkg:
        # PROMOTE_TO_MULTI gives a uniform MULTIPOLYGON layer type for MapInfo/ArcGIS compatibility.
        pkg.add_layer(
            boundaries_parquet,
            VICE_COUNTY_DOMAIN,
            geometry_type="PROMOTE_TO_MULTI",
        )
        method = pkg.add_attributes(
            bridge_parquet,
            VICE_COUNTY_GPKG_BRIDGE_TABLE,
            index_columns=VICE_COUNTY_BRIDGE_INDEX_COLUMNS,
        )
        pkg.set_contents(
            VICE_COUNTY_DOMAIN,
            identifier="Watsonian Vice-Counties (EPSG:27700)",
            description=(
                "Watsonian vice-county boundary polygons in British National Grid "
                f"(EPSG:27700, OSGB36). Source: Biological Records Centre (BRC)"
                f"{source_note}. Licence: {VICE_COUNTY_LICENCE}."
            ),
        )
        pkg.set_contents(
            VICE_COUNTY_GPKG_BRIDGE_TABLE,
            identifier="Watsonian Vice-Counties Administrative Bridge",
            description=(
                "Non-spatial Administrative Bridge linking British National Grid "
                "(EPSG:27700, OSGB36) Grid Tiles (100km to 1km) to Watsonian vice-counties; "
                "join on bng_ref to osgb_grids.gpkg. Source: Biological Records Centre (BRC)"
                f"{source_note}. Licence: {VICE_COUNTY_LICENCE}."
            ),
        )
        pkg.set_metadata(metadata_payload)
        boundary_rows = pkg.row_count(VICE_COUNTY_DOMAIN)

    return method, boundary_rows


def update_manifest(
    telemetry: dict,
    gpkg_method: str,
    *,
    workspace: WorkspacePaths,
    registry_path: Path | None = None,
    snapshots_index_path: Path | None = None,
    vice_gpkg_method: str | None = None,
    vice_boundary_rows: int | None = None,
    built_at: datetime | str | None = None,
) -> None:
    manifest_path = workspace.manifest_path
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing manifest: {manifest_path} (run build_grids.py first)")
    built_at_instant = parse_utc_timestamp(built_at)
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
    manifest["built_at"] = built_at if isinstance(built_at, str) else built_at_instant.isoformat()
    merged_domains: dict[str, Any] = {}
    for domain_name, meta in telemetry["domains"].items():
        merged_domains[domain_name] = {
            key: value
            for key, value in meta.items()
            if key not in {"hydrated", "hydrate_seconds", "join_seconds"}
        }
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
    parser.add_argument(
        "--built-at",
        default=None,
        help="Explicit UTC build timestamp in ISO 8601 (default: current UTC time).",
    )
    args = parser.parse_args(argv)
    workspace = workspace if workspace is not None else WorkspacePaths()
    built_at = parse_utc_timestamp(args.built_at)
    built_at_text = args.built_at if args.built_at is not None else built_at.isoformat()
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
            built_at=built_at,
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
    has_gpkg_bridge = workspace.gpkg_path.exists() and has_attributes_table(
        workspace.gpkg_path, "bng_admin_bridge"
    )
    if (
        not args.force
        and has_gpkg_bridge
        and prev_bridge_sha == current_bridge_sha
        and prev_manifest.get("built_at") == built_at_text
    ):
        # shortcut: reuse skips metadata refresh for pre-#36 packages, upgrade if incremental metadata-only rewrite is needed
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
        with GeoPackageBuilder(
            workspace.gpkg_path, preserve_existing=True, built_at=built_at
        ) as pkg:
            method = pkg.add_attributes(
                workspace.bridge_parquet,
                "bng_admin_bridge",
                index_columns=BRIDGE_INDEX_COLUMNS,
            )
            bridge_asset = RELEASE_ASSETS_BY_NAME[BRIDGE_ASSET_NAME]
            pkg.set_contents(
                "bng_admin_bridge",
                identifier=bridge_asset.gpkg_layer_identifier.format(crs=DATASET_CRS),
                description=(
                    f"British National Grid ({DATASET_CRS}, OSGB36) "
                    f"{bridge_asset.description.format(crs=DATASET_CRS)} "
                    f"Licence: {bridge_asset.licence_label}."
                ),
            )
            pkg.set_metadata(_grid_gpkg_metadata_payload(built_at))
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
            built_at=built_at,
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
        workspace=workspace,
        registry_path=registry_path,
        snapshots_index_path=snapshots_index_path,
        vice_gpkg_method=vice_gpkg_method,
        vice_boundary_rows=vice_boundary_rows,
        built_at=built_at_text,
    )
    print(f"Updated {workspace.manifest_path}")


if __name__ == "__main__":
    main()
