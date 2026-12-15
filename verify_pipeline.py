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
import hashlib
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import duckdb
import osbng

BOUNDARY_CACHE = Path("data/cache/gb_12nm_subdivided.parquet")
ENRICHMENT_CACHE_DIR = Path("data/cache/enrichments")
DIST_DIR = Path("dist")
BRIDGE_PARQUET = DIST_DIR / "bng_admin_bridge.parquet"
GPKG_PATH = DIST_DIR / "osgb_grids.gpkg"
MANIFEST_PATH = Path("manifest.json")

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

EXPECTED_BRIDGE_COLUMNS = [
    "bng_ref",
    "resolution",
    "domain",
    "entity_code",
    "entity_name",
    "intersection_area_m2",
    "coverage_pct",
]

RESOLUTION_AREAS: dict[str, float] = {
    layer_name.removeprefix("bng_grid_"): float(size * size) for layer_name, size, _ in LAYERS
}


def _one(
    con: duckdb.DuckDBPyConnection, sql: str, params: list[Any] | None = None
) -> tuple[Any, ...]:
    row = (con.execute(sql, params) if params is not None else con.execute(sql)).fetchone()
    assert row is not None, f"Query returned no rows: {sql}"
    return row


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def check_manifest_hashes() -> None:
    if not MANIFEST_PATH.exists():
        return
    manifest = json.loads(MANIFEST_PATH.read_text())
    for name, entry in manifest.get("outputs", {}).items():
        path = Path(entry["path"])
        assert path.exists(), f"manifest.json output missing on disk: {path}"
        actual = _sha256_file(path)
        assert actual == entry["sha256"], (
            f"manifest.json SHA-256 mismatch for {name} ({path}): "
            f"manifest={entry['sha256']} != disk={actual}"
        )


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
    o_count = _one(
        con,
        f"SELECT COUNT(*) FROM read_parquet('{p2}') WHERE right(bng_ref, 1) = 'O'",
    )[0]
    assert o_count == 0, f"Found {o_count} invalid DINTY refs ending in 'O'"

    # 20km SW-corner even-digit hectad checks
    p20 = DIST_DIR / "bng_grid_20km.parquet"
    row20 = con.execute(f"""
        SELECT ST_XMin(geometry), ST_YMin(geometry), ST_XMax(geometry), ST_YMax(geometry)
        FROM read_parquet('{p20}') WHERE bng_ref = 'TQ28'
    """).fetchone()
    assert row20 == (520_000, 180_000, 540_000, 200_000), f"20km mismatch for TQ28: got {row20}"

    odd_20km = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{p20}')
        WHERE CAST(substr(bng_ref, 3, 1) AS INT) % 2 != 0
           OR CAST(substr(bng_ref, 4, 1) AS INT) % 2 != 0
    """,
    )[0]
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
    with contextlib.closing(open_duckdb()) as con:
        _run_checks(con)


def _run_checks(con: duckdb.DuckDBPyConnection) -> None:
    # 0. Subdivided boundary cache checks (CRS + ST_Subdivide(256) cap)
    if BOUNDARY_CACHE.exists():
        check_geoparquet_crs(con, BOUNDARY_CACHE)
        max_pts = _one(
            con,
            f"SELECT MAX(ST_NPoints(geom)) FROM read_parquet('{BOUNDARY_CACHE}')",
        )[0]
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
        stats = _one(
            con,
            f"""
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
        """,
        )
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
    iom = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{DIST_DIR / "bng_grid_1km.parquet"}')
        WHERE bng_ref IN ('SC3875', 'SC3775', 'SC3876')
    """,
    )[0]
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
            p_count = _one(
                con,
                f"SELECT COUNT(*) FROM read_parquet('{DIST_DIR / (layer_name + '.parquet')}')",
            )[0]
            assert g_count == p_count, (
                f"{layer_name}: GPKG rows ({g_count}) != Parquet rows ({p_count})"
            )
    print(f"  [PASS] {GPKG_PATH}: all 7 layers verified (EPSG:27700, exact row parity)")

    # 8. Star Schema bridge verification (Parquet + enrichment caches + GPKG attributes table)
    if ENRICHMENT_CACHE_DIR.exists():
        for cache_pq in sorted(ENRICHMENT_CACHE_DIR.glob("*_subdivided.parquet")):
            check_geoparquet_crs(con, cache_pq)
            max_pts = _one(
                con,
                f"SELECT MAX(ST_NPoints(geom)) FROM read_parquet('{cache_pq}')",
            )[0]
            assert max_pts <= 256, f"{cache_pq}: fragment exceeds 256 vertices ({max_pts})"
            print(f"  [PASS] {cache_pq}: EPSG:27700 | max {max_pts} vertices/fragment")

    assert BRIDGE_PARQUET.exists(), f"Missing {BRIDGE_PARQUET}"
    bridge_cols = [
        r[0]
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{BRIDGE_PARQUET}')").fetchall()
    ]
    assert bridge_cols == EXPECTED_BRIDGE_COLUMNS, (
        f"{BRIDGE_PARQUET}: schema {bridge_cols} != {EXPECTED_BRIDGE_COLUMNS}"
    )

    area_case = (
        "CASE resolution "
        + " ".join(f"WHEN '{res}' THEN {area}::DOUBLE" for res, area in RESOLUTION_AREAS.items())
        + " END"
    )
    valid_res_sql = ", ".join(f"'{r}'" for r in RESOLUTION_AREAS)
    b_stats = _one(
        con,
        f"""
        SELECT
            COUNT(*) AS total,
            COUNT(DISTINCT (bng_ref, resolution, domain, entity_code)) AS distinct_keys,
            COUNT(*) FILTER (
                WHERE bng_ref IS NULL OR resolution IS NULL OR domain IS NULL
                   OR entity_code IS NULL OR entity_name IS NULL
                   OR intersection_area_m2 IS NULL OR coverage_pct IS NULL
            ) AS bad_nulls,
            COUNT(*) FILTER (WHERE resolution NOT IN ({valid_res_sql})) AS bad_res,
            COUNT(*) FILTER (WHERE intersection_area_m2 < 1.0) AS slivers,
            COUNT(*) FILTER (
                WHERE coverage_pct <= 0 OR coverage_pct > 100.0001
                   OR ABS(coverage_pct - (intersection_area_m2 / ({area_case}) * 100.0)) > 1e-6
            ) AS bad_cov
        FROM read_parquet('{BRIDGE_PARQUET}')
    """,
    )
    b_total, b_distinct, b_nulls, b_bad_res, b_slivers, b_bad_cov = b_stats
    assert b_total > 0, f"{BRIDGE_PARQUET}: empty bridge table"
    assert b_total == b_distinct, (
        f"{BRIDGE_PARQUET}: duplicate (bng_ref, resolution, domain, entity_code) keys "
        f"({b_total} != {b_distinct})"
    )
    assert b_nulls == 0, f"{BRIDGE_PARQUET}: {b_nulls} unexpected NULLs"
    assert b_bad_res == 0, f"{BRIDGE_PARQUET}: {b_bad_res} invalid resolution strings"
    assert b_slivers == 0, f"{BRIDGE_PARQUET}: {b_slivers} sliver rows (< 1.0 m^2)"
    assert b_bad_cov == 0, f"{BRIDGE_PARQUET}: {b_bad_cov} invalid coverage_pct values"

    # Referential integrity: every (bng_ref, resolution) exists in its core grid layer
    for res_label in RESOLUTION_AREAS:
        grid_pq = DIST_DIR / f"bng_grid_{res_label}.parquet"
        orphans = _one(
            con,
            f"""
            SELECT COUNT(*) FROM read_parquet('{BRIDGE_PARQUET}') b
            LEFT JOIN read_parquet('{grid_pq}') g ON b.bng_ref = g.bng_ref
            WHERE b.resolution = ? AND g.bng_ref IS NULL
            """,
            [res_label],
        )[0]
        assert orphans == 0, (
            f"{BRIDGE_PARQUET}: {orphans} orphan bng_ref rows at resolution={res_label}"
        )

    # Offshore invariant: 1km core grid includes offshore 0-12NM tiles with zero onshore country rows
    offshore_1km = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{DIST_DIR / "bng_grid_1km.parquet"}') g
        LEFT JOIN (
            SELECT DISTINCT bng_ref FROM read_parquet('{BRIDGE_PARQUET}')
            WHERE resolution = '1km' AND domain = 'country'
        ) b ON g.bng_ref = b.bng_ref
        WHERE b.bng_ref IS NULL
    """,
    )[0]
    assert offshore_1km > 0, "Expected offshore 1km tiles with zero onshore country bridge rows"

    # Domain coverage & spot-check invariants
    for domain_name in ("country", "county_unitary", "itl1", "westminster_const"):
        res_cnt = _one(
            con,
            f"""
            SELECT COUNT(DISTINCT resolution) FROM read_parquet('{BRIDGE_PARQUET}')
            WHERE domain = ?
            """,
            [domain_name],
        )[0]
        assert res_cnt == len(RESOLUTION_AREAS), (
            f"{BRIDGE_PARQUET}: domain={domain_name} present in {res_cnt}/{len(RESOLUTION_AREAS)} resolutions"
        )

    itl1_stats = _one(
        con,
        f"""
        SELECT
            COUNT(DISTINCT entity_code),
            COUNT(*) FILTER (WHERE entity_code = 'TLN')
        FROM read_parquet('{BRIDGE_PARQUET}')
        WHERE domain = 'itl1'
        """,
    )
    assert itl1_stats == (11, 0), f"{BRIDGE_PARQUET}: itl1 stats {itl1_stats} != (11, 0)"
    tq38_itl1 = con.execute(
        f"""
        SELECT entity_code, entity_name FROM read_parquet('{BRIDGE_PARQUET}')
        WHERE domain = 'itl1' AND resolution = '10km' AND bng_ref = 'TQ38'
        """
    ).fetchall()
    assert ("TLI", "London") in tq38_itl1, (
        f"{BRIDGE_PARQUET}: TQ38 10km missing TLI London ({tq38_itl1})"
    )

    ctyua_stats = _one(
        con,
        f"""
        SELECT
            COUNT(DISTINCT entity_code),
            COUNT(*) FILTER (WHERE entity_code = 'E61000001' OR entity_code LIKE 'E07%')
        FROM read_parquet('{BRIDGE_PARQUET}')
        WHERE domain = 'county_unitary'
        """,
    )
    assert ctyua_stats == (207, 0), (
        f"{BRIDGE_PARQUET}: county_unitary stats {ctyua_stats} != (207, 0)"
    )
    tq38_ctyua = {
        r[0]
        for r in con.execute(
            f"""
            SELECT entity_code FROM read_parquet('{BRIDGE_PARQUET}')
            WHERE domain = 'county_unitary' AND resolution = '10km' AND bng_ref = 'TQ38'
            """
        ).fetchall()
    }
    assert "E09000001" in tq38_ctyua, (
        f"{BRIDGE_PARQUET}: TQ38 10km missing E09000001 City of London ({tq38_ctyua})"
    )

    wmc_stats = _one(
        con,
        f"""
        SELECT
            COUNT(DISTINCT entity_code),
            COUNT(*) FILTER (WHERE entity_code LIKE 'N%')
        FROM read_parquet('{BRIDGE_PARQUET}')
        WHERE domain = 'westminster_const'
        """,
    )
    assert wmc_stats == (632, 0), (
        f"{BRIDGE_PARQUET}: westminster_const stats {wmc_stats} != (632, 0)"
    )
    tq38_wmc = {
        r[0]
        for r in con.execute(
            f"""
            SELECT entity_code FROM read_parquet('{BRIDGE_PARQUET}')
            WHERE domain = 'westminster_const' AND resolution = '10km' AND bng_ref = 'TQ38'
            """
        ).fetchall()
    }
    assert "E14001172" in tq38_wmc, (
        f"{BRIDGE_PARQUET}: TQ38 10km missing E14001172 Cities of London and Westminster ({tq38_wmc})"
    )

    with contextlib.closing(sqlite3.connect(GPKG_PATH)) as gcon:
        row = gcon.execute(
            "SELECT data_type FROM gpkg_contents WHERE table_name = 'bng_admin_bridge'"
        ).fetchone()
        assert row and row[0] == "attributes", (
            f"{GPKG_PATH}: bng_admin_bridge missing or not data_type='attributes' ({row})"
        )
        g_bridge_count = gcon.execute('SELECT COUNT(*) FROM "bng_admin_bridge"').fetchone()[0]
        assert g_bridge_count == b_total, (
            f"bng_admin_bridge: GPKG rows ({g_bridge_count}) != Parquet rows ({b_total})"
        )
    print(
        f"  [PASS] {BRIDGE_PARQUET}: {b_total:,} rows | schema/sliver/coverage/FK OK | "
        f"{offshore_1km:,} offshore 1km tiles | GPKG attributes parity OK"
    )
    check_manifest_hashes()
    print("  [PASS] manifest.json: all output SHA-256 hashes verified")
    print("ALL VERIFICATION CHECKS PASSED.")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
