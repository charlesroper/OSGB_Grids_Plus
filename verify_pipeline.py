#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=2.0.0",
#     "osbng",
# ]
# ///
"""Verification gate for OSGB Grids Plus: osbng parity, DINTY/20km unit tests, GeoParquet CRS, and schema invariants."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import sys
from pathlib import Path

import duckdb
import osbng

BOUNDARY_CACHE = Path("data/cache/gb_12nm_subdivided.parquet")
DIST_DIR = Path("dist")
GPKG_PATH = DIST_DIR / "osgb_grids.gpkg"

LAYERS: list[tuple[str, int, str | None]] = [
    ("bng_grid_100km", 100_000, "100km"),
    ("bng_grid_50km", 50_000, "50km"),
    ("bng_grid_20km", 20_000, None),
    ("bng_grid_10km", 10_000, "10km"),
    ("bng_grid_5km", 5_000, "5km"),
    ("bng_grid_2km", 2_000, None),
    ("bng_grid_1km", 1_000, "1km"),
]

EXPECTED_COLUMNS = [
    "bng_ref",
    "tile_100km",
    "tile_10km",
    "england",
    "wales",
    "scotland",
    "geometry",
]


def open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET geometry_always_xy = true;")
    con.execute("SET geometry_minimum_shredding_size = 0;")
    return con


def check_geoparquet_crs(con: duckdb.DuckDBPyConnection, path: Path) -> None:
    rows = con.execute(f"""
        SELECT decode(value) FROM parquet_kv_metadata('{path}')
        WHERE decode(key) = 'geo'
    """).fetchall()
    assert rows, f"{path}: missing GeoParquet 'geo' metadata footer"
    geo = json.loads(rows[0][0])
    geom_col = geo["columns"][geo["primary_column"]]
    crs = geom_col.get("crs")
    assert isinstance(crs, dict), (
        f"{path}: GeoParquet 'geo' metadata has no PROJJSON CRS (defaulted to OGC:CRS84)"
    )
    assert crs.get("id") == {"authority": "EPSG", "code": 27700}, (
        f"{path}: expected EPSG:27700 PROJJSON id, got {crs.get('id')}"
    )


def check_dinty_and_20km_unit_tests(con: duckdb.DuckDBPyConnection) -> None:
    # 2km DINTY known vectors
    dinty_checks = [
        ("TQ38A", 530_000, 180_000),
        ("TQ38D", 530_000, 186_000),
        ("TQ38I", 532_000, 186_000),
        ("TQ38N", 534_000, 186_000),
        ("TQ38T", 536_000, 186_000),
        ("TQ38Y", 538_000, 186_000),
        ("TQ38Z", 538_000, 188_000),
    ]
    p2 = DIST_DIR / "bng_grid_2km.parquet"
    for ref, ex, ny in dinty_checks:
        row = con.execute(
            f"""
            SELECT ST_XMin(geometry), ST_YMin(geometry), ST_XMax(geometry), ST_YMax(geometry)
            FROM read_parquet('{p2}') WHERE bng_ref = ?
        """,
            [ref],
        ).fetchone()
        assert row == (ex, ny, ex + 2000, ny + 2000), f"DINTY mismatch for {ref}: got {row}"

    # Verify letter 'O' never appears as the DINTY tetrad suffix
    o_count = con.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{p2}') WHERE right(bng_ref, 1) = 'O'
    """).fetchone()[0]
    assert o_count == 0, f"Found {o_count} invalid DINTY refs ending in 'O'"

    # 20km SW-corner even-digit hectad checks
    p20 = DIST_DIR / "bng_grid_20km.parquet"
    row20 = con.execute(f"""
        SELECT ST_XMin(geometry), ST_YMin(geometry), ST_XMax(geometry), ST_YMax(geometry)
        FROM read_parquet('{p20}') WHERE bng_ref = 'TQ28'
    """).fetchone()
    assert row20 == (520_000, 180_000, 540_000, 200_000), f"20km mismatch for TQ28: got {row20}"

    odd_20km = con.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{p20}')
        WHERE CAST(substr(bng_ref, 3, 1) AS INT) % 2 != 0
           OR CAST(substr(bng_ref, 4, 1) AS INT) % 2 != 0
    """).fetchone()[0]
    assert odd_20km == 0, f"Found {odd_20km} 20km refs with odd hectad digits"


def check_osbng_parity(
    con: duckdb.DuckDBPyConnection, layer_name: str, size: int, res_str: str
) -> int:
    path = DIST_DIR / f"{layer_name}.parquet"
    rows = con.execute(f"""
        SELECT bng_ref, CAST(ST_XMin(geometry) AS BIGINT), CAST(ST_YMin(geometry) AS BIGINT)
        FROM read_parquet('{path}')
    """).fetchall()
    for bng_ref, x, y in rows:
        expected = osbng.xy_to_bng(x + size // 2, y + size // 2, res_str).bng_ref_compact
        assert bng_ref == expected, (
            f"{layer_name}: parity mismatch at ({x}, {y}): got {bng_ref}, osbng={expected}"
        )
    return len(rows)


def main() -> None:
    con = open_duckdb()

    # 0. Subdivided boundary cache checks (CRS + ST_Subdivide(256) cap)
    if BOUNDARY_CACHE.exists():
        check_geoparquet_crs(con, BOUNDARY_CACHE)
        max_pts = con.execute(
            f"SELECT MAX(ST_NPoints(geom)) FROM read_parquet('{BOUNDARY_CACHE}')"
        ).fetchone()[0]
        assert max_pts <= 256, f"{BOUNDARY_CACHE}: fragment exceeds 256 vertices ({max_pts})"
        print(f"  [PASS] {BOUNDARY_CACHE}: EPSG:27700 | max {max_pts} vertices/fragment")

    for layer_name, size, osbng_res in LAYERS:
        path = DIST_DIR / f"{layer_name}.parquet"
        assert path.exists(), f"Missing {path}"

        # 1. GeoParquet CRS check
        check_geoparquet_crs(con, path)

        # 2. Schema uniformity
        cols = [
            r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()
        ]
        assert cols == EXPECTED_COLUMNS, f"{layer_name}: schema {cols} != {EXPECTED_COLUMNS}"

        # 3. Null guards, uniqueness, and GB filter invariant
        stats = con.execute(f"""
            SELECT
                COUNT(*) AS total,
                COUNT(DISTINCT bng_ref) AS distinct_refs,
                COUNT(*) FILTER (WHERE bng_ref IS NULL OR tile_100km IS NULL
                                    OR england IS NULL OR wales IS NULL OR scotland IS NULL
                                    OR geometry IS NULL) AS bad_nulls,
                COUNT(*) FILTER (WHERE NOT (england OR wales OR scotland)) AS ocean_leaks,
                COUNT(*) FILTER (WHERE tile_10km IS NOT NULL) AS non_null_10km,
                COUNT(*) FILTER (WHERE tile_10km IS NULL) AS null_10km,
                COUNT(*) FILTER (WHERE CAST(ST_Area(geometry) AS BIGINT) != {size * size}) AS bad_area
            FROM read_parquet('{path}')
        """).fetchone()
        total, distinct_refs, bad_nulls, ocean_leaks, non_null_10km, null_10km, bad_area = stats
        assert total > 0, f"{layer_name}: empty layer"
        assert total == distinct_refs, (
            f"{layer_name}: duplicate bng_ref ({total} != {distinct_refs})"
        )
        assert bad_nulls == 0, f"{layer_name}: {bad_nulls} unexpected NULLs"
        assert ocean_leaks == 0, f"{layer_name}: {ocean_leaks} tiles with no GB country flag"
        assert bad_area == 0, f"{layer_name}: {bad_area} tiles with wrong area"
        if size > 10_000:
            assert non_null_10km == 0, f"{layer_name}: tile_10km must be NULL coarser than 10km"
        else:
            assert null_10km == 0, f"{layer_name}: tile_10km must be populated at {size}m"

        # 4. 100% mathematical parity against OS osbng
        if osbng_res is not None:
            checked = check_osbng_parity(con, layer_name, size, osbng_res)
            print(
                f"  [PASS] {layer_name:<16} {checked:>8,} tiles | 100% osbng parity | EPSG:27700 | schema OK"
            )
        else:
            print(f"  [PASS] {layer_name:<16} {total:>8,} tiles | EPSG:27700 | schema OK")

    # 5. DINTY 2km & 20km explicit unit tests
    check_dinty_and_20km_unit_tests(con)
    print("  [PASS] 2km DINTY & 20km unit tests")

    # 6. Isle of Man exclusion spot-check (Douglas SC3875 is in Isle of Man, must NOT be in 1km grid)
    iom = con.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{DIST_DIR / "bng_grid_1km.parquet"}')
        WHERE bng_ref IN ('SC3875', 'SC3775', 'SC3876')
    """).fetchone()[0]
    assert iom == 0, f"Isle of Man tiles leaked into 1km grid: {iom}"
    print("  [PASS] Isle of Man exclusion spot-check")

    # 7. GeoPackage multi-layer & CRS verification
    assert GPKG_PATH.exists(), f"Missing {GPKG_PATH}"
    with contextlib.closing(sqlite3.connect(GPKG_PATH)) as gcon:
        gpkg_layers = {
            row[0]: (row[1], row[2])
            for row in gcon.execute(
                "SELECT table_name, data_type, srs_id FROM gpkg_contents"
            ).fetchall()
        }
        for layer_name, _, _ in LAYERS:
            assert layer_name in gpkg_layers, f"{GPKG_PATH}: missing layer {layer_name}"
            dtype, srs_id = gpkg_layers[layer_name]
            assert dtype == "features", f"{layer_name}: unexpected gpkg_contents.data_type={dtype}"
            assert srs_id == 27700, f"{layer_name}: unexpected gpkg_contents.srs_id={srs_id}"
            g_count = gcon.execute(f'SELECT COUNT(*) FROM "{layer_name}"').fetchone()[0]
            p_count = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{DIST_DIR / (layer_name + '.parquet')}')"
            ).fetchone()[0]
            assert g_count == p_count, (
                f"{layer_name}: GPKG rows ({g_count}) != Parquet rows ({p_count})"
            )
    print(f"  [PASS] {GPKG_PATH}: all 7 layers verified (EPSG:27700, exact row parity)")
    print("ALL VERIFICATION CHECKS PASSED.")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
