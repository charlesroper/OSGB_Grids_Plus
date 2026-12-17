#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=2.0.0",
#     "terrio",
# ]
# ///
"""Fetch GB onshore (OS Boundary-Line) + 0-12NM devolved marine boundaries and build the subdivided GeoParquet cache."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import time
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import TypedDict

from fetch_enrichments import DEFAULT_REPO, RELEASE_TAG, publish_release_assets

RAW_DIR = Path("data/raw")
MARINE_DIR = RAW_DIR / "marine"
CACHE_DIR = Path("data/cache")
CACHE_PARQUET = CACHE_DIR / "gb_12nm_subdivided.parquet"
META_JSON = CACHE_DIR / "boundary_sources.json"

OS_BDLINE_API = (
    "https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage"
)


class MarineSource(TypedDict):
    name: str
    query_url: str
    where: str
    chunked: bool


MARINE_SOURCES: dict[str, MarineSource] = {
    "england": {
        "name": "MMO Marine Plan Areas (England Inshore 0-12NM)",
        "query_url": "https://services.arcgis.com/JJzESW51TqeY9uat/arcgis/rest/services/MMO_Marine_Plan_Areas/FeatureServer/0/query",
        "where": "regionref LIKE '%_i'",
        "chunked": False,
    },
    "wales": {
        "name": "Welsh National Marine Plan Areas (Wales Inshore 0-12NM)",
        "query_url": "https://services.arcgis.com/JJzESW51TqeY9uat/arcgis/rest/services/Welsh_National_Marine_Plan_Areas/FeatureServer/0/query",
        "where": "name = 'Inshore Region'",
        "chunked": False,
    },
    "scotland": {
        "name": "Marine Scotland — Scottish Marine Regions (0-12NM, S41)",
        "query_url": "https://services5.arcgis.com/lxSAUdLBzqpQJnUP/arcgis/rest/services/Scottish_Marine_Regions/FeatureServer/1/query",
        "where": "entitycode = 'S41'",
        "chunked": True,
    },
}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def fetch_os_boundary_line(force: bool) -> dict:
    with urllib.request.urlopen(OS_BDLINE_API, timeout=30) as r:
        meta = json.loads(r.read())[0]

    zip_path = RAW_DIR / meta["fileName"]
    gpkg_path = RAW_DIR / "bdline_gb.gpkg"
    country_pq = RAW_DIR / "country_region.parquet"

    if force or not zip_path.exists():
        print(f"Downloading {meta['fileName']} ({meta['size'] / 1e6:.1f} MB)...")
        subprocess.run(["curl", "-fsSL", "-o", str(zip_path), meta["url"]], check=True)

    if force or not gpkg_path.exists():
        print(f"Extracting Data/bdline_gb.gpkg from {zip_path.name}...")
        with zipfile.ZipFile(zip_path) as zf:
            with zf.open("Data/bdline_gb.gpkg") as src, gpkg_path.open("wb") as dst:
                while chunk := src.read(1 << 20):
                    dst.write(chunk)

    if force or not country_pq.exists():
        t0 = time.perf_counter()
        subprocess.run(
            ["terrio", "convert", str(gpkg_path), str(country_pq), "-l", "country_region"],
            check=True,
        )
        print(
            f"Converted country_region -> {country_pq} via Terrio ({time.perf_counter() - t0:.2f}s)"
        )

    return {
        "api_url": OS_BDLINE_API,
        "download_url": meta["url"],
        "file_name": meta["fileName"],
        "upstream_md5": meta["md5"],
        "size_bytes": meta["size"],
        "country_region_sha256": sha256_file(country_pq),
    }


def _fetch_and_convert(
    query_url: str, params: dict[str, str], gj_path: Path, pq_path: Path, label: str, force: bool
) -> str:
    if force or not gj_path.exists():
        print(f"  Fetching {label}...")
        with urllib.request.urlopen(
            f"{query_url}?{urllib.parse.urlencode(params)}", timeout=120
        ) as r:
            gj_path.write_bytes(r.read())
    if force or not pq_path.exists():
        subprocess.run(
            ["terrio", "convert", str(gj_path), str(pq_path), "--a-srs", "EPSG:27700"],
            check=True,
        )
    return sha256_file(pq_path)


def fetch_marine_sources(force: bool) -> tuple[list[tuple[str, Path]], dict]:
    MARINE_DIR.mkdir(parents=True, exist_ok=True)
    parquet_inputs: list[tuple[str, Path]] = []
    meta_out: dict[str, dict] = {}

    for country, cfg in MARINE_SOURCES.items():
        if not cfg["chunked"]:
            gj_path = MARINE_DIR / f"{country}_12nm.geojson"
            pq_path = MARINE_DIR / f"{country}_12nm.parquet"
            pq_hash = _fetch_and_convert(
                cfg["query_url"],
                {"where": cfg["where"], "outFields": "*", "outSR": "27700", "f": "geojson"},
                gj_path,
                pq_path,
                cfg["name"],
                force,
            )
            parquet_inputs.append((country, pq_path))
            meta_out[country] = {
                "name": cfg["name"],
                "query_url": cfg["query_url"],
                "where": cfg["where"],
                "parquet_sha256": pq_hash,
            }
        else:
            chunk_dir = MARINE_DIR / f"{country}_chunks"
            chunk_dir.mkdir(parents=True, exist_ok=True)
            ids_params = urllib.parse.urlencode(
                {"where": cfg["where"], "returnIdsOnly": "true", "f": "json"}
            )
            with urllib.request.urlopen(f"{cfg['query_url']}?{ids_params}", timeout=30) as r:
                oids = sorted(json.loads(r.read())["objectIds"])

            chunk_hashes: dict[str, str] = {}
            for oid in oids:
                gj_path = chunk_dir / f"{country}_{oid}.geojson"
                pq_path = chunk_dir / f"{country}_{oid}.parquet"
                chunk_hashes[str(oid)] = _fetch_and_convert(
                    cfg["query_url"],
                    {
                        "objectIds": str(oid),
                        "outFields": "FID,name,instancecd",
                        "outSR": "27700",
                        "f": "geojson",
                    },
                    gj_path,
                    pq_path,
                    f"{country} ObjectID {oid}",
                    force,
                )
                parquet_inputs.append((country, pq_path))

            meta_out[country] = {
                "name": cfg["name"],
                "query_url": cfg["query_url"],
                "where": cfg["where"],
                "object_ids": oids,
                "chunk_parquet_sha256": chunk_hashes,
            }

    return parquet_inputs, meta_out


def build_subdivided_cache(marine_parquets: list[tuple[str, Path]]) -> dict:
    import duckdb

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET geometry_always_xy = true;")
    con.execute("SET geometry_minimum_shredding_size = 0;")

    t0 = time.perf_counter()

    # Load onshore GB countries (OS Boundary-Line) + 0-12NM devolved inshore polygons
    unions = [
        f"""
        SELECT lower(Name) AS country, geometry AS geom
        FROM read_parquet('{RAW_DIR / "country_region.parquet"}')
        WHERE lower(Name) IN ('england', 'wales', 'scotland')
        """
    ]
    for country, pq in marine_parquets:
        unions.append(f"SELECT '{country}' AS country, geometry AS geom FROM read_parquet('{pq}')")

    con.execute("CREATE TABLE raw_boundaries AS " + "\nUNION ALL\n".join(unions))

    raw_stats = con.execute("""
        SELECT
            COUNT(*) AS raw_rows,
            SUM(ST_NPoints(geom)) AS raw_vertices,
            COUNT(*) FILTER (WHERE NOT ST_IsValid(geom)) AS invalid_geoms
        FROM raw_boundaries
    """).fetchone()
    assert raw_stats is not None
    raw_rows, raw_vertices, invalid_geoms = raw_stats
    print(
        f"Raw boundaries: {raw_rows:,} rows | {raw_vertices:,} vertices | {invalid_geoms} invalid geoms"
    )

    # Dump MultiPolygons to individual Polygons first so ST_MakeValid and ST_Subdivide parallelize across cores
    t_sub = time.perf_counter()
    con.execute(f"""
        COPY (
            WITH dumped AS (
                SELECT
                    country,
                    (unnest(ST_Dump(geom))).geom AS geom
                FROM raw_boundaries
            ),
            repaired AS (
                SELECT
                    country,
                    CASE WHEN ST_IsValid(geom) THEN geom ELSE ST_MakeValid(geom) END AS geom
                FROM dumped
            ),
            subdivided AS (
                SELECT
                    country,
                    (unnest(ST_Dump(ST_Subdivide(geom, 256)))).geom AS geom
                FROM repaired
            ),
            areal AS (
                SELECT country, geom
                FROM subdivided
                WHERE ST_Area(geom) > 0
            )
            SELECT
                country,
                ST_SetCRS(geom, 'EPSG:27700') AS geom
            FROM areal
            ORDER BY ST_Hilbert(geom, ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000)))
        )
        TO '{CACHE_PARQUET}'
        (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    sub_elapsed = time.perf_counter() - t_sub

    sub_stats = con.execute(f"""
        SELECT
            COUNT(*) AS fragments,
            SUM(ST_NPoints(geom)) AS vertices,
            MAX(ST_NPoints(geom)) AS max_vertices
        FROM read_parquet('{CACHE_PARQUET}')
    """).fetchone()
    assert sub_stats is not None
    fragments, sub_vertices, max_vertices = sub_stats
    total_elapsed = time.perf_counter() - t0
    size_mb = CACHE_PARQUET.stat().st_size / (1024 * 1024)
    print(
        f"Subdivided cache: {fragments:,} fragments | {sub_vertices:,} vertices (max {max_vertices}/frag) "
        f"| {size_mb:.2f} MB | subdivide={sub_elapsed:.2f}s | total={total_elapsed:.2f}s"
    )

    return {
        "raw_rows": raw_rows,
        "raw_vertices": raw_vertices,
        "invalid_geoms_repaired": invalid_geoms,
        "subdivided_fragments": fragments,
        "subdivided_vertices": sub_vertices,
        "max_vertices_per_fragment": max_vertices,
        "subdivide_seconds": round(sub_elapsed, 3),
        "cache_size_bytes": CACHE_PARQUET.stat().st_size,
        "cache_sha256": sha256_file(CACHE_PARQUET),
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch GB 12NM boundaries and build subdivided GeoParquet cache."
    )
    parser.add_argument(
        "--force", action="store_true", help="Re-download and reconvert all raw boundary files."
    )
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Publish subdivided boundary cache and source metadata to GitHub Release.",
    )
    parser.add_argument(
        "--release-tag",
        default=RELEASE_TAG,
        help=f"GitHub Release tag for publishing (default: {RELEASE_TAG}).",
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO,
        help=f"GitHub repository slug owner/name (default: {DEFAULT_REPO}).",
    )
    args = parser.parse_args(argv)

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    os_meta = fetch_os_boundary_line(force=args.force)
    marine_parquets, marine_meta = fetch_marine_sources(force=args.force)
    cache_telemetry = build_subdivided_cache(marine_parquets)

    META_JSON.write_text(
        json.dumps(
            {
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "os_boundary_line": os_meta,
                "marine_12nm": marine_meta,
                "subdivision_telemetry": cache_telemetry,
            },
            indent=2,
        )
        + "\n"
    )
    print(f"Wrote {META_JSON}")
    if args.publish:
        publish_release_assets(
            [CACHE_PARQUET, META_JSON],
            release_tag=args.release_tag,
            repo=args.repo,
            create_if_missing=(args.release_tag != RELEASE_TAG),
        )


if __name__ == "__main__":
    main()
