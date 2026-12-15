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
import hashlib
import json
import sqlite3
import subprocess
import tempfile
import time
import tomllib
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb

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

BNG_BOUNDS_SQL = "ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000))"

VALID_SOURCE_TYPES = frozenset({"gpkg", "parquet", "featureserver", "composite"})
BASE_REQUIRED_FIELDS = ("domain", "name", "source_type", "cache_parquet")
SOURCE_REQUIRED_FIELDS = ("source", "code_column", "name_column")


@dataclass(frozen=True)
class CompositeSource:
    source: str
    code_column: str
    name_column: str
    where: str | None = None
    code_prefix: str = ""


@dataclass(frozen=True)
class Enrichment:
    domain: str
    name: str
    source_type: str
    source: str
    raw_parquet: Path
    cache_parquet: Path
    code_column: str
    name_column: str
    layer: str | None = None
    layers: tuple[str, ...] = ()
    where: str | None = None
    licence: str = "OGL v3.0"
    sources: tuple[CompositeSource, ...] = ()

    @property
    def gpkg_layers(self) -> tuple[str, ...]:
        if self.layers:
            return self.layers
        return (self.layer,) if self.layer else ()


def load_enrichments(path: Path) -> list[Enrichment]:
    data = tomllib.loads(path.read_text())
    raw_entries = data.get("enrichments", [])
    if not isinstance(raw_entries, list) or not raw_entries:
        raise ValueError(f"{path}: expected non-empty [[enrichments]] list")

    entries: list[Enrichment] = []
    seen_domains: set[str] = set()
    for idx, item in enumerate(raw_entries):
        missing = [k for k in BASE_REQUIRED_FIELDS if k not in item]
        if missing:
            raise ValueError(f"{path}: enrichment[{idx}] missing required fields: {missing}")

        source_type = item["source_type"]
        if source_type not in VALID_SOURCE_TYPES:
            raise ValueError(
                f"{path}: enrichment[{idx}] unsupported source_type={source_type!r} "
                f"(expected one of {sorted(VALID_SOURCE_TYPES)})"
            )
        if source_type != "composite":
            missing_single = [k for k in SOURCE_REQUIRED_FIELDS if k not in item]
            if missing_single:
                raise ValueError(
                    f"{path}: enrichment[{idx}] missing required fields: {missing_single}"
                )
        if source_type in ("gpkg", "featureserver", "composite") and not item.get("raw_parquet"):
            raise ValueError(
                f"{path}: enrichment[{idx}] source_type={source_type!r} requires 'raw_parquet'"
            )

        layers: tuple[str, ...] = ()
        sources: tuple[CompositeSource, ...] = ()
        if source_type == "gpkg":
            has_layer = bool(item.get("layer"))
            raw_layers = item.get("layers")
            has_layers = isinstance(raw_layers, list) and len(raw_layers) > 0 and all(raw_layers)
            if has_layer == has_layers:
                raise ValueError(
                    f"{path}: enrichment[{idx}] source_type='gpkg' requires exactly one of 'layer' or 'layers'"
                )
            layers = tuple(raw_layers) if has_layers else ()
        elif source_type == "featureserver":
            if not str(item["source"]).startswith(("http://", "https://")):
                raise ValueError(
                    f"{path}: enrichment[{idx}] source_type='featureserver' requires an http(s):// URL"
                )
        elif source_type == "composite":
            if item.get("where"):
                raise ValueError(
                    f"{path}: enrichment[{idx}] source_type='composite' does not support top-level 'where'; "
                    "set 'where' on each [[enrichments.sources]] entry"
                )
            raw_sources = item.get("sources")
            if not isinstance(raw_sources, list) or not raw_sources:
                raise ValueError(
                    f"{path}: enrichment[{idx}] source_type='composite' requires non-empty 'sources'"
                )
            parsed_sources: list[CompositeSource] = []
            for sub_idx, sub in enumerate(raw_sources):
                missing_sub = [k for k in SOURCE_REQUIRED_FIELDS if k not in sub]
                if missing_sub:
                    raise ValueError(
                        f"{path}: enrichment[{idx}].sources[{sub_idx}] missing required fields: {missing_sub}"
                    )
                sub_url = str(sub["source"])
                if not sub_url.startswith(("http://", "https://")):
                    raise ValueError(
                        f"{path}: enrichment[{idx}].sources[{sub_idx}] requires an http(s):// URL"
                    )
                parsed_sources.append(
                    CompositeSource(
                        source=sub_url,
                        code_column=sub["code_column"],
                        name_column=sub["name_column"],
                        where=sub.get("where"),
                        code_prefix=sub.get("code_prefix", ""),
                    )
                )
            sources = tuple(parsed_sources)

        domain = item["domain"]
        if domain in seen_domains:
            raise ValueError(f"{path}: duplicate domain {domain!r}")
        seen_domains.add(domain)

        source_str = str(item.get("source", ""))
        entries.append(
            Enrichment(
                domain=domain,
                name=item["name"],
                source_type=source_type,
                source=source_str,
                raw_parquet=Path(item["raw_parquet"])
                if "raw_parquet" in item
                else Path(source_str),
                cache_parquet=Path(item["cache_parquet"]),
                code_column="entity_code" if source_type == "composite" else item["code_column"],
                name_column="entity_name" if source_type == "composite" else item["name_column"],
                layer=item.get("layer"),
                layers=layers,
                where=item.get("where"),
                licence=item.get("licence", "OGL v3.0"),
                sources=sources,
            )
        )
    return entries


def open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute("SET geometry_always_xy = true;")
    con.execute("SET geometry_minimum_shredding_size = 0;")
    return con


def _union_parquets(parquets: list[Path], output_path: Path) -> None:
    paths_sql = ", ".join(f"'{p}'" for p in parquets)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(open_duckdb()) as con:
        con.execute(f"""
            COPY (
                SELECT * REPLACE (ST_SetCRS(geometry, 'EPSG:27700') AS geometry)
                FROM read_parquet([{paths_sql}], union_by_name=true)
            )
            TO '{output_path}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)


def _fetch_featureserver_chunks(
    label: str,
    url: str,
    code_column: str,
    name_column: str,
    where: str | None,
    chunk_dir: Path,
    force: bool = False,
) -> list[Path]:
    chunk_dir.mkdir(parents=True, exist_ok=True)
    where_clause = where or "1=1"
    ids_params = urllib.parse.urlencode(
        {"where": where_clause, "returnIdsOnly": "true", "f": "json"}
    )
    with urllib.request.urlopen(f"{url}?{ids_params}", timeout=30) as r:
        oids = sorted(json.loads(r.read()).get("objectIds") or [])
    if not oids:
        raise RuntimeError(
            f"{label}: FeatureServer returned no objectIds for where={where_clause!r}"
        )

    out_fields = f"{code_column},{name_column}"
    chunk_pqs: list[Path] = []
    for idx, oid in enumerate(oids, start=1):
        gj_path = chunk_dir / f"{label}_{oid}.geojson"
        pq_path = chunk_dir / f"{label}_{oid}.parquet"
        if force or not gj_path.exists():
            print(f"  Fetching {label} ObjectID {oid} ({idx}/{len(oids)})...", flush=True)
            params = urllib.parse.urlencode(
                {
                    "objectIds": str(oid),
                    "outFields": out_fields,
                    "outSR": "27700",
                    "f": "geojson",
                }
            )
            with urllib.request.urlopen(f"{url}?{params}", timeout=120) as r:
                gj_path.write_bytes(r.read())
        if force or not pq_path.exists():
            subprocess.run(
                ["terrio", "convert", str(gj_path), str(pq_path), "--a-srs", "EPSG:27700"],
                check=True,
            )
        chunk_pqs.append(pq_path)
    return chunk_pqs


def ensure_raw_parquet(enrichment: Enrichment, force: bool = False) -> Path:
    if enrichment.source_type == "parquet":
        src_path = Path(enrichment.source)
        if not src_path.exists():
            raise FileNotFoundError(f"Missing raw Parquet: {src_path}")
        return src_path

    if enrichment.source_type == "gpkg":
        if force or not enrichment.raw_parquet.exists():
            src_path = Path(enrichment.source)
            if not src_path.exists():
                raise FileNotFoundError(f"Missing source GeoPackage: {src_path}")
            enrichment.raw_parquet.parent.mkdir(parents=True, exist_ok=True)
            layers = enrichment.gpkg_layers
            if len(layers) == 1:
                subprocess.run(
                    [
                        "terrio",
                        "convert",
                        str(src_path),
                        str(enrichment.raw_parquet),
                        "-l",
                        layers[0],
                    ],
                    check=True,
                )
            else:
                with tempfile.TemporaryDirectory() as tmpdir:
                    layer_pqs: list[Path] = []
                    for layer in layers:
                        layer_pq = Path(tmpdir) / f"{layer}.parquet"
                        subprocess.run(
                            ["terrio", "convert", str(src_path), str(layer_pq), "-l", layer],
                            check=True,
                        )
                        layer_pqs.append(layer_pq)
                    _union_parquets(layer_pqs, enrichment.raw_parquet)
        return enrichment.raw_parquet

    if enrichment.source_type == "composite":
        if force or not enrichment.raw_parquet.exists():
            base_chunk_dir = enrichment.raw_parquet.parent / f"{enrichment.domain}_chunks"
            with tempfile.TemporaryDirectory() as tmpdir:
                norm_pqs: list[Path] = []
                with contextlib.closing(open_duckdb()) as con:
                    for src_idx, sub in enumerate(enrichment.sources):
                        chunk_pqs = _fetch_featureserver_chunks(
                            f"{enrichment.domain}_src{src_idx}",
                            sub.source,
                            sub.code_column,
                            sub.name_column,
                            sub.where,
                            base_chunk_dir / f"src_{src_idx}",
                            force=force,
                        )
                        paths_sql = ", ".join(f"'{p}'" for p in chunk_pqs)
                        norm_pq = Path(tmpdir) / f"norm_{src_idx}.parquet"
                        con.execute(
                            f"""
                            COPY (
                                SELECT
                                    ? || TRIM(CAST("{sub.code_column}" AS VARCHAR)) AS entity_code,
                                    TRIM(CAST("{sub.name_column}" AS VARCHAR)) AS entity_name,
                                    ST_SetCRS(geometry, 'EPSG:27700') AS geometry
                                FROM read_parquet([{paths_sql}], union_by_name=true)
                            )
                            TO '{norm_pq}'
                            (FORMAT PARQUET, COMPRESSION ZSTD)
                            """,
                            [sub.code_prefix],
                        )
                        norm_pqs.append(norm_pq)
                _union_parquets(norm_pqs, enrichment.raw_parquet)
        return enrichment.raw_parquet

    if force or not enrichment.raw_parquet.exists():
        chunk_dir = enrichment.raw_parquet.parent / f"{enrichment.domain}_chunks"
        chunk_pqs = _fetch_featureserver_chunks(
            enrichment.domain,
            enrichment.source,
            enrichment.code_column,
            enrichment.name_column,
            enrichment.where,
            chunk_dir,
            force=force,
        )
        _union_parquets(chunk_pqs, enrichment.raw_parquet)
    return enrichment.raw_parquet


def ensure_subdivided_cache(
    con: duckdb.DuckDBPyConnection, enrichment: Enrichment, force: bool = False
) -> dict:
    raw_pq = ensure_raw_parquet(enrichment, force=force)
    cache_pq = enrichment.cache_parquet

    t0 = time.perf_counter()
    if force or not cache_pq.exists():
        print(f"  Subdividing {enrichment.domain}...", flush=True)
        cache_pq.parent.mkdir(parents=True, exist_ok=True)
        where_sql = (
            f"WHERE {enrichment.where}"
            if enrichment.where and enrichment.source_type not in ("featureserver", "composite")
            else ""
        )
        con.execute(f"""
            COPY (
                WITH src AS (
                    SELECT
                        CAST("{enrichment.code_column}" AS VARCHAR) AS entity_code,
                        CAST("{enrichment.name_column}" AS VARCHAR) AS entity_name,
                        geometry AS geom
                    FROM read_parquet('{raw_pq}')
                    {where_sql}
                ),
                repaired AS (
                    SELECT
                        entity_code,
                        entity_name,
                        -- Repair invalid MultiPolygons before ST_Dump so overlapping enclave rings become holes instead of double-counted parts
                        CASE WHEN ST_IsValid(geom) THEN geom ELSE ST_MakeValid(geom) END AS geom
                    FROM src
                ),
                dumped AS (
                    SELECT
                        entity_code,
                        entity_name,
                        (unnest(ST_Dump(geom))).geom AS geom
                    FROM repaired
                ),
                subdivided AS (
                    SELECT
                        entity_code,
                        entity_name,
                        (unnest(ST_Dump(ST_Subdivide(geom, 256)))).geom AS geom
                    FROM dumped
                ),
                areal AS (
                    SELECT entity_code, entity_name, geom
                    FROM subdivided
                    WHERE ST_Area(geom) > 0
                )
                SELECT
                    entity_code,
                    entity_name,
                    ST_SetCRS(geom, 'EPSG:27700') AS geom
                FROM areal
                ORDER BY ST_Hilbert(geom, {BNG_BOUNDS_SQL})
            )
            TO '{cache_pq}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)

    elapsed = time.perf_counter() - t0
    stats_row = con.execute(
        f"SELECT COUNT(*), MAX(ST_NPoints(geom)) FROM read_parquet('{cache_pq}')"
    ).fetchone()
    assert stats_row is not None
    fragments, max_verts = stats_row
    return {
        "domain": enrichment.domain,
        "raw_parquet": str(raw_pq),
        "raw_sha256": sha256_file(raw_pq),
        "cache_parquet": str(cache_pq),
        "cache_sha256": sha256_file(cache_pq),
        "fragments": fragments,
        "max_vertices": max_verts,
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


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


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
