#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=2.0.0",
# ]
# ///
"""Benchmark raw (unsubdivided) vs. ST_Subdivide(256) spatial join throughput in DuckDB 2."""

from __future__ import annotations

import argparse
import contextlib
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb

DIST_DIR = Path("dist")
DEFAULT_RAW = Path("data/raw/country_region.parquet")
DEFAULT_SUBDIVIDED = Path("data/cache/enrichments/country_subdivided.parquet")
RESOLUTION_SIZES: dict[str, int] = {
    "100km": 100_000,
    "50km": 50_000,
    "20km": 20_000,
    "10km": 10_000,
    "5km": 5_000,
    "2km": 2_000,
    "1km": 1_000,
}


@dataclass(frozen=True)
class BenchmarkResult:
    raw_rows: int | None
    subdivided_rows: int
    raw_seconds: float | None
    subdivided_seconds: float
    speedup: float | None
    raw_status: str = "ok"


def open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET geometry_always_xy = true;")
    con.execute("SET geometry_minimum_shredding_size = 0;")
    return con


def _time_bridge_join(
    con: duckdb.DuckDBPyConnection,
    *,
    boundary_path: Path,
    grid_path: Path,
    tile_area_m2: float,
    geom_col: str,
    code_col: str,
    where: str | None = None,
) -> tuple[int, float]:
    where_sql = f"WHERE {where}" if where else ""
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE bench_boundaries AS
        SELECT CAST("{code_col}" AS VARCHAR) AS entity_code, "{geom_col}" AS geom
        FROM read_parquet('{boundary_path}')
        {where_sql}
    """)
    t0 = time.perf_counter()
    count_row = con.execute(f"""
        WITH agg AS (
            SELECT
                t.bng_ref,
                b.entity_code,
                SUM(
                    CASE
                        WHEN ST_Contains(b.geom, t.geometry) THEN {tile_area_m2}::DOUBLE
                        ELSE ST_Area(ST_Intersection(t.geometry, b.geom))
                    END
                ) AS intersection_area_m2
            FROM read_parquet('{grid_path}') t
            JOIN bench_boundaries b ON ST_Intersects(t.geometry, b.geom)
            GROUP BY t.bng_ref, b.entity_code
        )
        SELECT COUNT(*) FROM agg WHERE intersection_area_m2 >= 1.0
    """).fetchone()
    assert count_row is not None
    elapsed = time.perf_counter() - t0
    con.execute("DROP TABLE IF EXISTS bench_boundaries")
    return int(count_row[0]), elapsed


def run_benchmark(
    con: duckdb.DuckDBPyConnection,
    *,
    raw_path: Path,
    subdivided_path: Path,
    grid_path: Path,
    tile_area_m2: float,
    raw_geom_col: str = "geometry",
    raw_code_col: str = "Census_Code",
    raw_where: str | None = None,
    subdivided_geom_col: str = "geom",
    subdivided_code_col: str = "entity_code",
    skip_raw: bool = False,
) -> BenchmarkResult:
    sub_rows, sub_seconds = _time_bridge_join(
        con,
        boundary_path=subdivided_path,
        grid_path=grid_path,
        tile_area_m2=tile_area_m2,
        geom_col=subdivided_geom_col,
        code_col=subdivided_code_col,
    )
    if skip_raw:
        return BenchmarkResult(
            raw_rows=None,
            subdivided_rows=sub_rows,
            raw_seconds=None,
            subdivided_seconds=sub_seconds,
            speedup=None,
            raw_status="skipped",
        )

    try:
        raw_rows, raw_seconds = _time_bridge_join(
            con,
            boundary_path=raw_path,
            grid_path=grid_path,
            tile_area_m2=tile_area_m2,
            geom_col=raw_geom_col,
            code_col=raw_code_col,
            where=raw_where,
        )
    except duckdb.OutOfMemoryException:
        con.execute("DROP TABLE IF EXISTS bench_boundaries")
        return BenchmarkResult(
            raw_rows=None,
            subdivided_rows=sub_rows,
            raw_seconds=None,
            subdivided_seconds=sub_seconds,
            speedup=None,
            raw_status="oom",
        )

    assert raw_rows == sub_rows, (
        f"Raw vs subdivided row parity mismatch on {grid_path.name}: raw={raw_rows} != sub={sub_rows}"
    )
    speedup = raw_seconds / sub_seconds if sub_seconds > 0 else float("inf")
    return BenchmarkResult(
        raw_rows=raw_rows,
        subdivided_rows=sub_rows,
        raw_seconds=raw_seconds,
        subdivided_seconds=sub_seconds,
        speedup=speedup,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Benchmark raw vs. ST_Subdivide(256) spatial join throughput."
    )
    parser.add_argument("--raw", type=Path, default=DEFAULT_RAW, help="Raw boundary GeoParquet")
    parser.add_argument(
        "--subdivided",
        type=Path,
        default=DEFAULT_SUBDIVIDED,
        help="Subdivided boundary GeoParquet",
    )
    parser.add_argument(
        "--code-col",
        default="Census_Code",
        help="Entity code column name in the raw Parquet (default: Census_Code).",
    )
    parser.add_argument(
        "--where",
        default="lower(Name) IN ('england', 'wales', 'scotland')",
        help="Optional SQL WHERE filter applied to the raw Parquet.",
    )
    parser.add_argument(
        "--resolutions",
        nargs="+",
        default=["100km", "50km", "20km", "10km", "5km", "2km", "1km"],
        choices=list(RESOLUTION_SIZES),
        help="Grid resolutions to benchmark (default: all 7 resolutions).",
    )
    args = parser.parse_args()

    for p in (args.raw, args.subdivided):
        if not p.exists():
            raise FileNotFoundError(f"Missing benchmark input: {p}")

    where_sql = f"WHERE {args.where}" if args.where else ""
    with contextlib.closing(open_duckdb()) as con:
        raw_stats = con.execute(f"""
            SELECT COUNT(*), SUM(ST_NPoints(geometry)), MAX(ST_NPoints(geometry))
            FROM read_parquet('{args.raw}')
            {where_sql}
        """).fetchone()
        assert raw_stats is not None
        raw_frags, raw_verts, raw_max = raw_stats
        sub_stats = con.execute(f"""
            SELECT COUNT(*), SUM(ST_NPoints(geom)), MAX(ST_NPoints(geom))
            FROM read_parquet('{args.subdivided}')
        """).fetchone()
        assert sub_stats is not None
        sub_frags, sub_verts, sub_max = sub_stats
        print(
            f"Raw:        {raw_frags:,} polygons | {raw_verts:,} vertices (max {raw_max:,}/poly)\n"
            f"Subdivided: {sub_frags:,} fragments | {sub_verts:,} vertices (max {sub_max:,}/frag)\n",
            flush=True,
        )
        print(
            "| Resolution | Grid Tiles | Bridge Rows | Raw (s) | Subdivided (s) | Speedup |",
            flush=True,
        )
        print("| --- | ---: | ---: | ---: | ---: | ---: |", flush=True)

        raw_oom_seen = False
        for res in args.resolutions:
            size = RESOLUTION_SIZES[res]
            grid_pq = DIST_DIR / f"bng_grid_{res}.parquet"
            tiles_row = con.execute(f"SELECT COUNT(*) FROM read_parquet('{grid_pq}')").fetchone()
            assert tiles_row is not None
            n_tiles = tiles_row[0]
            result = run_benchmark(
                con,
                raw_path=args.raw,
                subdivided_path=args.subdivided,
                grid_path=grid_pq,
                tile_area_m2=float(size * size),
                raw_code_col=args.code_col,
                raw_where=args.where or None,
                skip_raw=raw_oom_seen,
            )
            if result.raw_status == "oom":
                raw_oom_seen = True
                raw_label, speedup_label = "OOM", "—"
            elif result.raw_status == "skipped":
                raw_label, speedup_label = "skipped (OOM)", "—"
            else:
                assert result.raw_seconds is not None and result.speedup is not None
                raw_label = f"{result.raw_seconds:.2f} s"
                speedup_label = f"**{result.speedup:.1f}×**"

            print(
                f"| `{res}` | {n_tiles:,} | {result.subdivided_rows:,} | "
                f"{raw_label} | {result.subdivided_seconds:.2f} s | {speedup_label} |",
                flush=True,
            )


if __name__ == "__main__":
    main()
