#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=2.0.0",
#     "terrio",
# ]
# ///
"""Fetch, repair, and subdivide registered enrichment Domains into dual EPSG:27700 Boundary Snapshots."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import subprocess
import tempfile
import tomllib
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

ENRICHMENTS_PATH = Path("enrichments.toml")
SNAPSHOTS_INDEX_PATH = Path("enrichment_snapshots.json")
BNG_BOUNDS_SQL = "ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000))"
DEFAULT_OGL_ATTRIBUTION = (
    "Contains public sector information licensed under the Open Government Licence v3.0."
)

VALID_SOURCE_TYPES = frozenset({"gpkg", "parquet", "featureserver", "composite"})
BASE_REQUIRED_FIELDS = ("domain", "name", "source_type", "cache_parquet")
SOURCE_REQUIRED_FIELDS = ("source", "code_column", "name_column")

BASE_ALLOWED_KEYS = frozenset(
    {"domain", "name", "source_type", "cache_parquet", "licence", "attribution"}
)
ALLOWED_KEYS_BY_SOURCE_TYPE: dict[str, frozenset[str]] = {
    "gpkg": BASE_ALLOWED_KEYS
    | {"source", "raw_parquet", "code_column", "name_column", "layer", "layers", "where"},
    "featureserver": BASE_ALLOWED_KEYS
    | {"source", "raw_parquet", "code_column", "name_column", "where"},
    "parquet": BASE_ALLOWED_KEYS | {"source", "raw_parquet", "code_column", "name_column", "where"},
    "composite": BASE_ALLOWED_KEYS | {"raw_parquet", "sources"},
}
ALLOWED_COMPOSITE_SOURCE_KEYS = frozenset(
    {"source", "code_column", "name_column", "where", "code_prefix"}
)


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
    attribution: str = DEFAULT_OGL_ATTRIBUTION
    sources: tuple[CompositeSource, ...] = ()

    @property
    def gpkg_layers(self) -> tuple[str, ...]:
        if self.layers:
            return self.layers
        return (self.layer,) if self.layer else ()

    @property
    def intact_parquet(self) -> Path:
        return self.cache_parquet.parent / f"{self.domain}.parquet"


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
        if source_type == "composite" and item.get("where"):
            raise ValueError(
                f"{path}: enrichment[{idx}] source_type='composite' does not support top-level 'where'; "
                "set 'where' on each [[enrichments.sources]] entry"
            )
        unknown_keys = sorted(set(item) - ALLOWED_KEYS_BY_SOURCE_TYPE[source_type])
        if unknown_keys:
            raise ValueError(
                f"{path}: enrichment[{idx}] source_type={source_type!r} "
                f"has unsupported keys: {unknown_keys}"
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
            raw_sources = item.get("sources")
            if not isinstance(raw_sources, list) or not raw_sources:
                raise ValueError(
                    f"{path}: enrichment[{idx}] source_type='composite' requires non-empty 'sources'"
                )
            parsed_sources: list[CompositeSource] = []
            for sub_idx, sub in enumerate(raw_sources):
                if not isinstance(sub, dict):
                    raise ValueError(
                        f"{path}: enrichment[{idx}].sources[{sub_idx}] must be a table"
                    )
                unknown_sub = sorted(set(sub) - ALLOWED_COMPOSITE_SOURCE_KEYS)
                if unknown_sub:
                    raise ValueError(
                        f"{path}: enrichment[{idx}].sources[{sub_idx}] "
                        f"has unsupported keys: {unknown_sub}"
                    )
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
                attribution=item.get("attribution", DEFAULT_OGL_ATTRIBUTION),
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


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _union_parquets(parquets: list[Path], output_path: Path) -> None:
    paths_sql = ", ".join(f"'{p}'" for p in parquets)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(".tmp.parquet")
    with contextlib.closing(open_duckdb()) as con:
        con.execute(f"""
            COPY (
                SELECT * REPLACE (ST_SetCRS(geometry, 'EPSG:27700') AS geometry)
                FROM read_parquet([{paths_sql}], union_by_name=true)
            )
            TO '{tmp_path}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
    tmp_path.replace(output_path)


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
                tmp_raw = enrichment.raw_parquet.with_suffix(".tmp.parquet")
                subprocess.run(
                    [
                        "terrio",
                        "convert",
                        str(src_path),
                        str(tmp_raw),
                        "-l",
                        layers[0],
                    ],
                    check=True,
                )
                tmp_raw.replace(enrichment.raw_parquet)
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


def _describe_sources(enrichment: Enrichment) -> list[dict[str, Any]]:
    if enrichment.source_type == "gpkg":
        entry: dict[str, Any] = {
            "source": enrichment.source,
            "layers": list(enrichment.gpkg_layers),
        }
        if enrichment.where:
            entry["where"] = enrichment.where
        return [entry]
    if enrichment.source_type == "composite":
        sources_out: list[dict[str, Any]] = []
        for sub in enrichment.sources:
            sub_entry: dict[str, Any] = {"source": sub.source}
            if sub.where:
                sub_entry["where"] = sub.where
            if sub.code_prefix:
                sub_entry["code_prefix"] = sub.code_prefix
            sources_out.append(sub_entry)
        return sources_out
    entry = {"source": enrichment.source}
    if enrichment.where:
        entry["where"] = enrichment.where
    return [entry]


def build_domain_snapshots(
    con: duckdb.DuckDBPyConnection,
    enrichment: Enrichment,
    force: bool = False,
    *,
    intact_path: Path | None = None,
) -> dict[str, Any]:
    raw_pq = ensure_raw_parquet(enrichment, force=force)
    intact_pq = intact_path if intact_path is not None else enrichment.intact_parquet
    cache_pq = enrichment.cache_parquet

    rebuilt_intact = False
    if force or not intact_pq.exists():
        print(f"  Normalising and repairing {enrichment.domain}...", flush=True)
        intact_pq.parent.mkdir(parents=True, exist_ok=True)
        tmp_intact = intact_pq.with_suffix(".tmp.parquet")
        where_sql = (
            f"WHERE {enrichment.where}"
            if enrichment.where and enrichment.source_type not in ("featureserver", "composite")
            else ""
        )
        con.execute(f"""
            COPY (
                WITH src AS (
                    SELECT
                        TRIM(CAST("{enrichment.code_column}" AS VARCHAR)) AS entity_code,
                        TRIM(CAST("{enrichment.name_column}" AS VARCHAR)) AS entity_name,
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
                )
                SELECT
                    entity_code,
                    entity_name,
                    ST_SetCRS(geom, 'EPSG:27700') AS geometry
                FROM repaired
                WHERE ST_Area(geom) > 0
                ORDER BY entity_code, entity_name
            )
            TO '{tmp_intact}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        tmp_intact.replace(intact_pq)
        rebuilt_intact = True

    if force or rebuilt_intact or not cache_pq.exists():
        print(f"  Subdividing {enrichment.domain}...", flush=True)
        cache_pq.parent.mkdir(parents=True, exist_ok=True)
        tmp_sub = cache_pq.with_suffix(".tmp.parquet")
        con.execute(f"""
            COPY (
                WITH dumped AS (
                    SELECT
                        entity_code,
                        entity_name,
                        (unnest(ST_Dump(geometry))).geom AS geom
                    FROM read_parquet('{intact_pq}')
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
            TO '{tmp_sub}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """)
        tmp_sub.replace(cache_pq)

    entity_row = con.execute(
        f"SELECT COUNT(DISTINCT entity_code) FROM read_parquet('{intact_pq}')"
    ).fetchone()
    assert entity_row is not None
    entity_count = entity_row[0]

    stats_row = con.execute(
        f"SELECT COUNT(*), MAX(ST_NPoints(geom)) FROM read_parquet('{cache_pq}')"
    ).fetchone()
    assert stats_row is not None
    fragments, max_verts = stats_row

    return {
        "name": enrichment.name,
        "source_type": enrichment.source_type,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "sources": _describe_sources(enrichment),
        "licence": enrichment.licence,
        "attribution": enrichment.attribution,
        "entity_count": entity_count,
        "fragments": fragments,
        "max_vertices": max_verts,
        "intact": {
            "filename": intact_pq.name,
            "path": str(intact_pq),
            "size_bytes": intact_pq.stat().st_size,
            "sha256": sha256_file(intact_pq),
        },
        "subdivided": {
            "filename": cache_pq.name,
            "path": str(cache_pq),
            "size_bytes": cache_pq.stat().st_size,
            "sha256": sha256_file(cache_pq),
        },
    }


def select_enrichments(
    enrichments: list[Enrichment], domains: list[str] | None
) -> list[Enrichment]:
    if not domains:
        return list(enrichments)
    valid = {e.domain for e in enrichments}
    unknown = sorted(set(domains) - valid)
    if unknown:
        raise ValueError(f"Unknown domain(s) {unknown}; expected subset of {sorted(valid)}")
    selected = set(domains)
    return [e for e in enrichments if e.domain in selected]


def load_snapshot_index(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"schema_version": 1, "updated_at": None, "domains": {}}
    return json.loads(path.read_text())


def save_snapshot_index(path: Path, index: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(index, indent=2) + "\n")
    tmp_path.replace(path)


def ingest_enrichments(
    enrichments: list[Enrichment],
    *,
    snapshots_index_path: Path = SNAPSHOTS_INDEX_PATH,
    domains: list[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    selected = select_enrichments(enrichments, domains)
    index = load_snapshot_index(snapshots_index_path)
    domains_map = index.setdefault("domains", {})

    with contextlib.closing(open_duckdb()) as con:
        for enrichment in selected:
            domains_map[enrichment.domain] = build_domain_snapshots(con, enrichment, force=force)

    index["updated_at"] = datetime.now(timezone.utc).isoformat()
    save_snapshot_index(snapshots_index_path, index)
    return index


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch, repair, and subdivide registered enrichment Domains into dual EPSG:27700 Boundary Snapshots."
    )
    parser.add_argument(
        "--registry", type=Path, default=ENRICHMENTS_PATH, help="Path to enrichments.toml"
    )
    parser.add_argument(
        "--snapshots-index",
        type=Path,
        default=SNAPSHOTS_INDEX_PATH,
        help="Path to enrichment_snapshots.json",
    )
    parser.add_argument(
        "--domain",
        action="append",
        dest="domains",
        help="Target specific enrichment Domain(s) (repeatable).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force re-fetch/re-conversion and rebuild dual Boundary Snapshots.",
    )
    args = parser.parse_args(argv)

    enrichments = load_enrichments(args.registry)
    index = ingest_enrichments(
        enrichments,
        snapshots_index_path=args.snapshots_index,
        domains=args.domains,
        force=args.force,
    )
    targeted = args.domains or [e.domain for e in enrichments]
    for domain in targeted:
        meta = index["domains"][domain]
        print(
            f"  domain={domain:<18} {meta['entity_count']:>4} entities | "
            f"{meta['fragments']:>6,} frags (max {meta['max_vertices']} verts) | "
            f"intact={meta['intact']['size_bytes'] / (1024 * 1024):.2f} MB | "
            f"subdivided={meta['subdivided']['size_bytes'] / (1024 * 1024):.2f} MB"
        )
    print(f"Updated {args.snapshots_index}")


if __name__ == "__main__":
    main()
