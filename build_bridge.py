#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=2.0.0",
#     "terrio",
# ]
# ///
"""Build the Star Schema administrative bridge (`dist/bng_admin_bridge.parquet` and GPKG attributes table)."""

from __future__ import annotations

import argparse
import contextlib
import json
import sqlite3
import subprocess
import tempfile
import time
import urllib.request  # noqa: F401 - shortcut: keep urllib.request bound for tests/test_bridge.py urlopen monkeypatch, remove in #13
from datetime import datetime, timezone
from pathlib import Path

import duckdb

# shortcut: transitional re-exports for tests/test_bridge.py, remove in #13
from fetch_enrichments import (
    CompositeSource as CompositeSource,
)
from fetch_enrichments import (
    Enrichment,
    build_domain_snapshots,
    load_enrichments,
    open_duckdb,
    sha256_file,
)
from fetch_enrichments import (
    ensure_raw_parquet as ensure_raw_parquet,
)

ENRICHMENTS_PATH = Path("enrichments.toml")
DIST_DIR = Path("dist")
BRIDGE_CACHE_DIR = Path("data/cache/bridge")
BRIDGE_PARQUET = DIST_DIR / "bng_admin_bridge.parquet"
GPKG_PATH = DIST_DIR / "osgb_grids.gpkg"
MANIFEST_PATH = Path("manifest.json")

RESOLUTIONS: list[tuple[str, int]] = [
    ("100km", 100_000),
    ("50km", 50_000),
    ("20km", 20_000),
    ("10km", 10_000),
    ("5km", 5_000),
    ("2km", 2_000),
    ("1km", 1_000),
]


def ensure_subdivided_cache(
    con: duckdb.DuckDBPyConnection, enrichment: Enrichment, force: bool = False
) -> dict:
    t0 = time.perf_counter()
    raw_pq = (
        Path(enrichment.source) if enrichment.source_type == "parquet" else enrichment.raw_parquet
    )
    # shortcut: avoid clobbering raw_pq when tests/test_bridge.py puts raw and cache in the same dir, remove in #13
    if raw_pq.resolve() == enrichment.intact_parquet.resolve():
        with tempfile.TemporaryDirectory() as tmpdir:
            snap = build_domain_snapshots(
                con,
                enrichment,
                force=force,
                intact_path=Path(tmpdir) / f"{enrichment.domain}.parquet",
            )
    else:
        snap = build_domain_snapshots(con, enrichment, force=force)
    elapsed = time.perf_counter() - t0
    return {
        "domain": enrichment.domain,
        "raw_parquet": str(raw_pq),
        "raw_sha256": sha256_file(raw_pq),
        "cache_parquet": str(enrichment.cache_parquet),
        "cache_sha256": snap["subdivided"]["sha256"],
        "fragments": snap["fragments"],
        "max_vertices": snap["max_vertices"],
        "subdivide_seconds": round(elapsed, 3),
    }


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

    domain_bridge_pq.parent.mkdir(parents=True, exist_ok=True)
    tmp_pq = domain_bridge_pq.with_suffix(".tmp.parquet")
    con.execute(f"""
        COPY (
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
        )
        TO '{tmp_pq}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    tmp_pq.replace(domain_bridge_pq)

    row = con.execute(f"SELECT COUNT(*) FROM read_parquet('{domain_bridge_pq}')").fetchone()
    assert row is not None
    return row[0], time.perf_counter() - t_join


def build_bridge_parquet(
    con: duckdb.DuckDBPyConnection,
    enrichments: list[Enrichment],
    *,
    grids_dir: Path,
    output_path: Path,
    resolutions: list[tuple[str, int]] = RESOLUTIONS,
    bridge_cache_dir: Path | None = None,
    force: bool = False,
) -> dict:
    grid_paths: list[tuple[str, int, Path]] = []
    for res_label, size in resolutions:
        grid_pq = grids_dir / f"bng_grid_{res_label}.parquet"
        if not grid_pq.exists():
            raise FileNotFoundError(f"Missing grid layer: {grid_pq}")
        grid_paths.append((res_label, size, grid_pq))

    max_grid_mtime = max(p.stat().st_mtime for _, _, p in grid_paths)
    domain_telemetry: dict[str, dict] = {}
    domain_pqs: list[Path] = []

    with tempfile.TemporaryDirectory() as tmpdir:
        cache_dir = bridge_cache_dir if bridge_cache_dir is not None else Path(tmpdir)
        for enrichment in enrichments:
            cache_meta = ensure_subdivided_cache(con, enrichment, force=force)
            domain_bridge_pq = cache_dir / f"{enrichment.domain}.parquet"
            input_mtime = max(enrichment.cache_parquet.stat().st_mtime, max_grid_mtime)

            if (
                bridge_cache_dir is not None
                and not force
                and domain_bridge_pq.exists()
                and domain_bridge_pq.stat().st_mtime >= input_mtime
            ):
                row = con.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{domain_bridge_pq}')"
                ).fetchone()
                assert row is not None
                domain_rows = row[0]
                join_elapsed = 0.0
                print(
                    f"  Using cached bridge for {enrichment.domain} ({domain_rows:,} rows)",
                    flush=True,
                )
            else:
                domain_rows, join_elapsed = _join_domain_bridge(
                    con, enrichment, grid_paths, domain_bridge_pq
                )

            domain_pqs.append(domain_bridge_pq)
            domain_telemetry[enrichment.domain] = {
                **cache_meta,
                "bridge_rows": domain_rows,
                "join_seconds": round(join_elapsed, 3),
            }

        output_path.parent.mkdir(parents=True, exist_ok=True)
        sources_sql = ", ".join(f"'{p}'" for p in domain_pqs)
        con.execute(f"""
            COPY (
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
            )
            TO '{output_path}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)

    total_row = con.execute(f"SELECT COUNT(*) FROM read_parquet('{output_path}')").fetchone()
    assert total_row is not None
    total_rows = total_row[0]
    return {"total_rows": total_rows, "domains": domain_telemetry}


def register_gpkg_attributes(
    parquet_path: Path, gpkg_path: Path, table_name: str = "bng_admin_bridge"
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
                return "terrio"
    except (subprocess.CalledProcessError, FileNotFoundError):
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
        gcon.commit()
    return "sqlite3"


def update_manifest(
    telemetry: dict, gpkg_method: str, gpkg_seconds: float, registry_path: Path = ENRICHMENTS_PATH
) -> None:
    if not MANIFEST_PATH.exists():
        return
    manifest = json.loads(MANIFEST_PATH.read_text())
    manifest["built_at"] = datetime.now(timezone.utc).isoformat()
    manifest["enrichments"] = {
        "registry": str(registry_path),
        "registry_sha256": sha256_file(registry_path),
        "domains": telemetry["domains"],
    }
    manifest.setdefault("outputs", {})["bng_admin_bridge"] = {
        "path": str(BRIDGE_PARQUET),
        "rows": telemetry["total_rows"],
        "size_bytes": BRIDGE_PARQUET.stat().st_size,
        "sha256": sha256_file(BRIDGE_PARQUET),
        "gpkg_registration_method": gpkg_method,
        "gpkg_registration_seconds": round(gpkg_seconds, 3),
    }
    if GPKG_PATH.exists():
        manifest["outputs"]["osgb_grids_gpkg"] = {
            "path": str(GPKG_PATH),
            "size_bytes": GPKG_PATH.stat().st_size,
            "sha256": sha256_file(GPKG_PATH),
        }
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build Star Schema administrative bridge Parquet and register GPKG attributes table."
    )
    parser.add_argument(
        "--registry", type=Path, default=ENRICHMENTS_PATH, help="Path to enrichments.toml"
    )
    parser.add_argument(
        "--force", action="store_true", help="Re-convert raw sources and rebuild subdivided caches."
    )
    args = parser.parse_args()

    t_total = time.perf_counter()
    enrichments = load_enrichments(args.registry)
    with contextlib.closing(open_duckdb()) as con:
        telemetry = build_bridge_parquet(
            con,
            enrichments,
            grids_dir=DIST_DIR,
            output_path=BRIDGE_PARQUET,
            bridge_cache_dir=BRIDGE_CACHE_DIR,
            force=args.force,
        )

    for domain, meta in telemetry["domains"].items():
        print(
            f"  domain={domain:<16} {meta['bridge_rows']:>8,} rows | "
            f"{meta['fragments']:>6,} frags (max {meta['max_vertices']} verts) | "
            f"subdivide={meta['subdivide_seconds']:.2f}s | join={meta['join_seconds']:.2f}s"
        )

    t_gpkg = time.perf_counter()
    method = register_gpkg_attributes(BRIDGE_PARQUET, GPKG_PATH)
    gpkg_elapsed = time.perf_counter() - t_gpkg
    size_mb = BRIDGE_PARQUET.stat().st_size / (1024 * 1024)
    print(
        f"Wrote {BRIDGE_PARQUET} ({telemetry['total_rows']:,} rows, {size_mb:.2f} MB) | "
        f"registered in {GPKG_PATH} via {method} ({gpkg_elapsed:.2f}s) | "
        f"total={time.perf_counter() - t_total:.2f}s"
    )

    update_manifest(telemetry, method, gpkg_elapsed, registry_path=args.registry)
    print(f"Updated {MANIFEST_PATH}")


if __name__ == "__main__":
    main()
