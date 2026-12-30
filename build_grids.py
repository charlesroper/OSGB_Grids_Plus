#!/usr/bin/env -S uv run
"""Generate all 7 British National Grid (EPSG:27700) core layers via DuckDB SQL Macros and package with Terrio."""

from __future__ import annotations

import argparse
import contextlib
import json
import time
from datetime import datetime

import duckdb
import terrio

from geopackage import GeoPackageBuilder
from pipeline_common import (
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    GRID_RESOLUTIONS,
    LATEST_DOWNLOAD_URL,
    LATEST_RELEASE_TAG,
    RELEASE_ASSETS_BY_NAME,
    UPSTREAM_PUBLISHERS,
    WorkspacePaths,
    atomic_write_text,
    copy_parquet_atomic,
    dataset_version,
    format_utc_timestamp,
    parquet_kv_metadata_sql,
    parse_utc_timestamp,
    sha256_file,
    upstream_attribution,
)
from pipeline_common import open_duckdb as _open_duckdb

GRID_ATTRIBUTION_PUBLISHERS = tuple(
    UPSTREAM_PUBLISHERS[key] for key in ("os", "mmo", "wnmp", "marine_scotland")
)

LAYERS: list[tuple[str, int, str]] = [
    (spec.layer_name, spec.size_m, spec.sql_macro) for spec in GRID_RESOLUTIONS
]

BNG_MACROS_SQL = """
CREATE OR REPLACE MACRO bng_100km(x, y) AS (
    'ABCDEFGHJKLMNOPQRSTUVWXYZ'[
        (4 - (((y // 100000) + 5) // 5)) * 5 + (((x // 100000) + 10) // 5) + 1
    ]
    || 'ABCDEFGHJKLMNOPQRSTUVWXYZ'[
        (4 - ((y // 100000) % 5)) * 5 + ((x // 100000) % 5) + 1
    ]
);

CREATE OR REPLACE MACRO bng_50km(x, y) AS (
    bng_100km(x, y)
    || CASE WHEN (y % 100000) >= 50000 THEN 'N' ELSE 'S' END
    || CASE WHEN (x % 100000) >= 50000 THEN 'E' ELSE 'W' END
);

CREATE OR REPLACE MACRO bng_10km(x, y) AS (
    bng_100km(x, y)
    || ((x % 100000) // 10000)::VARCHAR
    || ((y % 100000) // 10000)::VARCHAR
);

-- 20km SW-corner even-digit hectad (e.g. TQ28 for TQ28/TQ29/TQ38/TQ39)
CREATE OR REPLACE MACRO bng_20km(x, y) AS (
    bng_10km((x // 20000) * 20000, (y // 20000) * 20000)
);

CREATE OR REPLACE MACRO bng_5km(x, y) AS (
    bng_10km(x, y)
    || CASE WHEN (y % 10000) >= 5000 THEN 'N' ELSE 'S' END
    || CASE WHEN (x % 10000) >= 5000 THEN 'E' ELSE 'W' END
);

-- DINTY tetrad: A-Z omitting O, South-to-North then West-to-East
CREATE OR REPLACE MACRO bng_2km(x, y) AS (
    bng_10km(x, y)
    || 'ABCDEFGHIJKLMNPQRSTUVWXYZ'[
        (((x % 10000) // 2000) * 5) + ((y % 10000) // 2000) + 1
    ]
);

CREATE OR REPLACE MACRO bng_1km(x, y) AS (
    bng_100km(x, y)
    || lpad(((x % 100000) // 1000)::VARCHAR, 2, '0')
    || lpad(((y % 100000) // 1000)::VARCHAR, 2, '0')
);
"""


def open_duckdb() -> duckdb.DuckDBPyConnection:
    con = _open_duckdb()
    con.execute(BNG_MACROS_SQL)
    return con


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate all 7 British National Grid (EPSG:27700) core layers."
    )
    parser.add_argument(
        "--full-extent",
        action="store_true",
        help="Emit the unfiltered 700km x 1300km BNG rectangle instead of pruning to GB 12NM.",
    )
    parser.add_argument(
        "--built-at",
        default=None,
        help="Explicit UTC build timestamp in ISO 8601 (default: current UTC time).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None, *, workspace: WorkspacePaths | None = None) -> None:
    args = parse_args(argv)
    workspace = workspace if workspace is not None else WorkspacePaths()
    if not workspace.boundary_cache.exists():
        raise FileNotFoundError(
            f"Missing subdivided boundary cache at {workspace.boundary_cache}. Run fetch_boundaries.py first."
        )
    if not workspace.raw_meta_path.exists():
        raise FileNotFoundError(
            f"Missing boundary source metadata at {workspace.raw_meta_path}. Run fetch_boundaries.py first."
        )
    built_at = parse_utc_timestamp(args.built_at)
    built_at_text = (
        format_utc_timestamp(args.built_at) if args.built_at is not None else built_at.isoformat()
    )

    workspace.dist_dir.mkdir(parents=True, exist_ok=True)

    t_total = time.perf_counter()
    with contextlib.closing(open_duckdb()) as con:
        _run_build(
            con,
            workspace,
            full_extent=args.full_extent,
            t_total=t_total,
            built_at=built_at,
            built_at_text=built_at_text,
        )


def _run_build(
    con: duckdb.DuckDBPyConnection,
    workspace: WorkspacePaths,
    *,
    full_extent: bool,
    t_total: float,
    built_at: datetime,
    built_at_text: str | None = None,
) -> None:
    join_kind = "LEFT JOIN" if full_extent else "JOIN"

    con.execute(f"""
        CREATE TABLE boundaries AS
        SELECT country, geom FROM read_parquet('{workspace.boundary_cache}')
    """)
    b_row = con.execute("SELECT COUNT(*) FROM boundaries").fetchone()
    assert b_row is not None
    b_rows = b_row[0]
    print(f"Loaded {b_rows:,} subdivided boundary fragments from {workspace.boundary_cache}")

    # Stage 1: active 100km squares intersecting GB 12NM (>= 1.0 m^2), or all 91 in --full-extent
    t0 = time.perf_counter()
    con.execute(f"""
        CREATE TABLE active_100km AS
        WITH tiles AS (
            SELECT
                x, y,
                bng_100km(x, y) AS bng_ref,
                ST_MakeEnvelope(x, y, x + 100000, y + 100000) AS geometry
            FROM generate_series(0, 600000, 100000) AS gx(x)
            CROSS JOIN generate_series(0, 1200000, 100000) AS gy(y)
        ),
        hits AS (
            SELECT
                t.bng_ref,
                b.country
            FROM tiles t
            JOIN boundaries b ON ST_Intersects(t.geometry, b.geom)
            GROUP BY t.bng_ref, b.country
            HAVING SUM(ST_Area(ST_Intersection(t.geometry, b.geom))) >= 1.0
        )
        SELECT
            t.x, t.y, t.bng_ref,
            t.bng_ref AS tile_100km,
            CAST(NULL AS VARCHAR) AS tile_10km,
            COALESCE(bool_or(h.country = 'england'), FALSE) AS england,
            COALESCE(bool_or(h.country = 'wales'), FALSE) AS wales,
            COALESCE(bool_or(h.country = 'scotland'), FALSE) AS scotland,
            t.geometry
        FROM tiles t
        {join_kind} hits h ON t.bng_ref = h.bng_ref
        GROUP BY t.x, t.y, t.bng_ref, t.geometry
    """)
    active_row = con.execute("SELECT COUNT(*) FROM active_100km").fetchone()
    assert active_row is not None
    n_active_100km = active_row[0]
    stage1_label = "Full extent" if full_extent else "Stage 1 pruning"
    print(
        f"{stage1_label}: {n_active_100km}/91 active 100km Grid Tiles ({time.perf_counter() - t0:.2f}s)"
    )

    outputs_meta: dict[str, dict] = {}
    bng_bounds = "ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000))"
    version = dataset_version(built_at)
    grid_attribution = upstream_attribution(GRID_ATTRIBUTION_PUBLISHERS, built_at=built_at)

    with GeoPackageBuilder(workspace.gpkg_path, built_at=built_at) as gpkg:
        for layer_name, size, macro_name in LAYERS:
            t_layer = time.perf_counter()
            parquet_path = workspace.dist_dir / f"{layer_name}.parquet"

            if size == 100_000:
                select_sql = f"""
                    SELECT
                        bng_ref,
                        tile_100km,
                        tile_10km,
                        england,
                        wales,
                        scotland,
                        ST_SetCRS(geometry, 'EPSG:27700') AS geometry
                    FROM active_100km
                    ORDER BY ST_Hilbert(geometry, {bng_bounds})
                """
            else:
                tile_10km_expr = "CAST(NULL AS VARCHAR)" if size > 10_000 else "bng_10km(c.x, c.y)"
                select_sql = f"""
                    WITH candidates AS (
                        SELECT
                            a.x + dx AS x,
                            a.y + dy AS y,
                            {macro_name}(a.x + dx, a.y + dy) AS bng_ref,
                            a.bng_ref AS tile_100km,
                            ST_MakeEnvelope(a.x + dx, a.y + dy, a.x + dx + {size}, a.y + dy + {size}) AS geometry
                        FROM active_100km a
                        CROSS JOIN generate_series(0, {100_000 - size}, {size}) AS gdx(dx)
                        CROSS JOIN generate_series(0, {100_000 - size}, {size}) AS gdy(dy)
                    ),
                    hits AS (
                        SELECT
                            c.bng_ref,
                            b.country
                        FROM candidates c
                        JOIN boundaries b ON ST_Intersects(c.geometry, b.geom)
                        GROUP BY c.bng_ref, b.country
                        -- shortcut: onshore + 12nm fragments are not dissolved before subdivision; could double-count 0.5-1.0 m^2 intertidal slivers, upgrade with per-country ST_Union if sub-metre intertidal precision is ever required
                        HAVING SUM(
                            CASE
                                WHEN ST_Contains(b.geom, c.geometry) THEN {size * size}::DOUBLE
                                ELSE ST_Area(ST_Intersection(c.geometry, b.geom))
                            END
                        ) >= 1.0
                    ),
                    flagged AS (
                        SELECT
                            c.x, c.y, c.bng_ref, c.tile_100km,
                            {tile_10km_expr} AS tile_10km,
                            COALESCE(bool_or(h.country = 'england'), FALSE) AS england,
                            COALESCE(bool_or(h.country = 'wales'), FALSE) AS wales,
                            COALESCE(bool_or(h.country = 'scotland'), FALSE) AS scotland,
                            c.geometry
                        FROM candidates c
                        {join_kind} hits h ON c.bng_ref = h.bng_ref
                        GROUP BY c.x, c.y, c.bng_ref, c.tile_100km, c.geometry
                    )
                    SELECT
                        bng_ref,
                        tile_100km,
                        tile_10km,
                        england,
                        wales,
                        scotland,
                        ST_SetCRS(geometry, 'EPSG:27700') AS geometry
                    FROM flagged
                    ORDER BY ST_Hilbert(geometry, {bng_bounds})
                """

            res_label = layer_name.removeprefix("bng_grid_")
            asset = RELEASE_ASSETS_BY_NAME[f"{layer_name}.parquet"]
            kv_sql = parquet_kv_metadata_sql(
                title=f"OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) {res_label} Grid Tiles",
                licence="CC-BY-4.0",
                attribution=grid_attribution,
                version=version,
            )
            # GEOPARQUET_VERSION 'BOTH' preserves GeoParquet 1.0 'geo' metadata and adds native Parquet GeometryType/geo_bbox stats.
            copy_parquet_atomic(
                con,
                select_sql,
                parquet_path,
                extra_options=f"GEOPARQUET_VERSION 'BOTH', {kv_sql}",
            )

            count_row = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{parquet_path}')"
            ).fetchone()
            assert count_row is not None
            row_count = count_row[0]
            elapsed = time.perf_counter() - t_layer
            size_mb = parquet_path.stat().st_size / (1024 * 1024)
            print(
                f"  {layer_name:<16} {row_count:>8,} tiles | {size_mb:>6.2f} MB | {elapsed:>5.2f}s"
            )

            gpkg.add_layer(parquet_path, layer_name)
            gpkg.set_contents(
                layer_name,
                identifier=asset.gpkg_layer_identifier.format(crs=DATASET_CRS),
                description=(
                    f"{asset.description.format(crs=DATASET_CRS)} Licence: {asset.licence_label}."
                ),
            )

            outputs_meta[layer_name] = {
                "path": str(parquet_path),
                "rows": row_count,
                "size_bytes": parquet_path.stat().st_size,
                "sha256": sha256_file(parquet_path),
                "licence": DEFAULT_DATA_LICENCE,
            }

    gpkg_size_mb = workspace.gpkg_path.stat().st_size / (1024 * 1024)
    total_elapsed = time.perf_counter() - t_total
    print(
        f"Packaged {workspace.gpkg_path} ({gpkg_size_mb:.2f} MB) | total pipeline: {total_elapsed:.2f}s"
    )

    upstream_meta = json.loads(workspace.raw_meta_path.read_text())
    manifest = {
        "schema_version": "1.0",
        "extent": "full" if full_extent else "gb_12nm",
        "release_tag": LATEST_RELEASE_TAG,
        "download_url": LATEST_DOWNLOAD_URL,
        "crs": DATASET_CRS,
        "licence": DEFAULT_DATA_LICENCE,
        "built_at": built_at_text if built_at_text is not None else built_at.isoformat(),
        "versions": {
            "duckdb": duckdb.__version__,
            "terrio": getattr(terrio, "__version__", "unknown"),
        },
        "boundary_cache": {
            "path": str(workspace.boundary_cache),
            "subdivided_fragments": b_rows,
            "size_bytes": workspace.boundary_cache.stat().st_size,
            "sha256": sha256_file(workspace.boundary_cache),
            "boundary_sources_path": str(workspace.raw_meta_path),
            "boundary_sources_sha256": sha256_file(workspace.raw_meta_path),
        },
        "upstream_sources": upstream_meta,
        "outputs": {
            **outputs_meta,
            "osgb_grids_gpkg": {
                "path": str(workspace.gpkg_path),
                "size_bytes": workspace.gpkg_path.stat().st_size,
                "sha256": sha256_file(workspace.gpkg_path),
                "licence": DEFAULT_DATA_LICENCE,
            },
        },
    }
    atomic_write_text(workspace.manifest_path, json.dumps(manifest, indent=2) + "\n")
    print(f"Wrote {workspace.manifest_path}")


if __name__ == "__main__":
    main()
