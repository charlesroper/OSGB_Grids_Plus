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
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import duckdb

ENRICHMENTS_PATH = Path("enrichments.toml")
SNAPSHOTS_INDEX_PATH = Path("enrichment_snapshots.json")
BNG_BOUNDS_SQL = "ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000))"
DEFAULT_OGL_ATTRIBUTION = (
    "Contains public sector information licensed under the Open Government Licence v3.0."
)
RELEASE_TAG = "boundaries-cache"
DEFAULT_REPO = "charlesroper/OSGB_Grids_Plus"
LARGE_ASSET_THRESHOLD_BYTES = 25 * 1024 * 1024
SHAPEFILE_SIDECAR_EXTS = (".shp", ".shx", ".dbf", ".prj")

VALID_SOURCE_TYPES = frozenset({"gpkg", "parquet", "featureserver", "composite", "shapefile"})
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
    "shapefile": BASE_ALLOWED_KEYS
    | {"source", "raw_parquet", "code_column", "name_column", "where"},
    "parquet": BASE_ALLOWED_KEYS | {"source", "code_column", "name_column", "where"},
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
        if source_type in ("gpkg", "featureserver", "composite", "shapefile") and not item.get(
            "raw_parquet"
        ):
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
        elif source_type == "shapefile":
            if not str(item["source"]).lower().endswith(".shp"):
                raise ValueError(
                    f"{path}: enrichment[{idx}] source_type='shapefile' requires a .shp path or URL"
                )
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
    import duckdb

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


def _atomic_replace(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if src.parent.resolve() == dst.parent.resolve():
        src.replace(dst)
        return
    tmp_dst = dst.with_suffix(".tmp.parquet")
    shutil.copy2(src, tmp_dst)
    tmp_dst.replace(dst)
    src.unlink()


def _validate_epsg_27700_crs(con: duckdb.DuckDBPyConnection, path: Path) -> None:
    geo_row = con.execute(
        f"SELECT decode(value) FROM parquet_kv_metadata('{path}') WHERE decode(key) = 'geo'"
    ).fetchone()
    if geo_row is None:
        raise ValueError(f"{path}: missing GeoParquet 'geo' metadata")
    geo_meta = json.loads(geo_row[0])
    primary = geo_meta.get("primary_column")
    crs = geo_meta.get("columns", {}).get(primary, {}).get("crs", {})
    if crs.get("id") != {"authority": "EPSG", "code": 27700}:
        raise ValueError(f"{path}: expected EPSG:27700 CRS metadata, got {crs.get('id')!r}")


def validate_domain_snapshots(
    con: duckdb.DuckDBPyConnection, intact_pq: Path, sub_pq: Path
) -> tuple[int, int, int]:
    for label, pq_path in (("intact", intact_pq), ("subdivided", sub_pq)):
        if not pq_path.exists() or pq_path.stat().st_size <= 0:
            raise ValueError(f"{pq_path}: {label} snapshot is missing or empty")
        _validate_epsg_27700_crs(con, pq_path)

    intact_row = con.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT entity_code) FROM read_parquet('{intact_pq}')"
    ).fetchone()
    assert intact_row is not None
    total_intact, entity_count = intact_row
    if total_intact <= 0 or entity_count <= 0:
        raise ValueError(f"{intact_pq}: intact snapshot is empty ({entity_count} entities)")

    stats_row = con.execute(
        f"SELECT COUNT(*), MAX(ST_NPoints(geom)) FROM read_parquet('{sub_pq}')"
    ).fetchone()
    assert stats_row is not None
    fragments, max_verts = stats_row
    if fragments <= 0 or max_verts is None:
        raise ValueError(f"{sub_pq}: subdivided snapshot is empty (0 fragments)")
    if max_verts > 256:
        raise ValueError(f"{sub_pq}: max_vertices={max_verts} exceeds 256 limit")
    return entity_count, fragments, max_verts


def _write_parquet(con: duckdb.DuckDBPyConnection, select_sql: str, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(".tmp.parquet")
    con.execute(f"COPY ({select_sql}) TO '{tmp_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    tmp_path.replace(output_path)


def _union_parquets(
    parquets: list[Path],
    output_path: Path,
    con: duckdb.DuckDBPyConnection | None = None,
) -> None:
    paths_sql = ", ".join(f"'{p}'" for p in parquets)
    with contextlib.ExitStack() as stack:
        active_con = (
            con if con is not None else stack.enter_context(contextlib.closing(open_duckdb()))
        )
        _write_parquet(
            active_con,
            f"""
            SELECT * REPLACE (ST_SetCRS(geometry, 'EPSG:27700') AS geometry)
            FROM read_parquet([{paths_sql}], union_by_name=true)
            """,
            output_path,
        )


def _atomic_terrio_convert(src_path: Path, output_path: Path, **convert_kwargs: Any) -> None:
    import terrio

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_raw = output_path.with_suffix(".tmp.parquet")
    try:
        terrio.convert(str(src_path), str(tmp_raw), **convert_kwargs)
        tmp_raw.replace(output_path)
    except Exception:
        tmp_raw.unlink(missing_ok=True)
        raise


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
    if force or any(not (chunk_dir / f"{label}_{oid}.parquet").exists() for oid in oids):
        import terrio

        convert = terrio.convert
    else:
        convert = None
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
            assert convert is not None
            convert(str(gj_path), str(pq_path), a_srs="EPSG:27700")
        chunk_pqs.append(pq_path)
    return chunk_pqs


def ensure_raw_parquet(
    enrichment: Enrichment,
    force: bool = False,
    con: duckdb.DuckDBPyConnection | None = None,
) -> Path:
    if enrichment.source_type == "parquet":
        src_path = Path(enrichment.source)
        if not src_path.exists():
            raise FileNotFoundError(f"Missing raw Parquet: {src_path}")
        return src_path

    if not force and enrichment.raw_parquet.exists():
        return enrichment.raw_parquet

    if enrichment.source_type == "gpkg":
        src_path = Path(enrichment.source)
        if not src_path.exists():
            raise FileNotFoundError(f"Missing source GeoPackage: {src_path}")
        layers = enrichment.gpkg_layers
        if len(layers) == 1:
            _atomic_terrio_convert(src_path, enrichment.raw_parquet, layers=[layers[0]])
        else:
            import terrio

            with tempfile.TemporaryDirectory() as tmpdir:
                layer_pqs: list[Path] = []
                for layer in layers:
                    layer_pq = Path(tmpdir) / f"{layer}.parquet"
                    terrio.convert(str(src_path), str(layer_pq), layers=[layer])
                    layer_pqs.append(layer_pq)
                _union_parquets(layer_pqs, enrichment.raw_parquet, con=con)
        return enrichment.raw_parquet

    if enrichment.source_type == "shapefile":
        with contextlib.ExitStack() as stack:
            if enrichment.source.startswith(("http://", "https://")):
                tmpdir = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                base_url = enrichment.source[:-4]
                local_shp = tmpdir / f"{enrichment.domain}.shp"
                for ext in SHAPEFILE_SIDECAR_EXTS:
                    sidecar_url = f"{base_url}{ext}"
                    sidecar_path = local_shp.with_suffix(ext)
                    print(f"  Downloading {sidecar_url}...", flush=True)
                    with (
                        urllib.request.urlopen(sidecar_url, timeout=120) as resp,
                        sidecar_path.open("wb") as dst,
                    ):
                        while chunk := resp.read(1 << 20):
                            dst.write(chunk)
            else:
                local_shp = Path(enrichment.source)
                if not local_shp.exists():
                    raise FileNotFoundError(f"Missing source Shapefile: {local_shp}")
            _atomic_terrio_convert(local_shp, enrichment.raw_parquet, a_srs="EPSG:27700")
        return enrichment.raw_parquet

    if enrichment.source_type == "composite":
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            chunk_root = (
                tmp_path / "chunks"
                if force
                else enrichment.raw_parquet.parent / f"{enrichment.domain}_chunks"
            )
            norm_pqs: list[Path] = []
            with contextlib.ExitStack() as stack:
                active_con = (
                    con
                    if con is not None
                    else stack.enter_context(contextlib.closing(open_duckdb()))
                )
                for src_idx, sub in enumerate(enrichment.sources):
                    chunk_pqs = _fetch_featureserver_chunks(
                        f"{enrichment.domain}_src{src_idx}",
                        sub.source,
                        sub.code_column,
                        sub.name_column,
                        sub.where,
                        chunk_root / f"src_{src_idx}",
                        force=force,
                    )
                    paths_sql = ", ".join(f"'{p}'" for p in chunk_pqs)
                    norm_pq = tmp_path / f"norm_{src_idx}.parquet"
                    active_con.execute(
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
                _union_parquets(norm_pqs, enrichment.raw_parquet, con=active_con)
        return enrichment.raw_parquet

    with contextlib.ExitStack() as stack:
        chunk_dir = (
            Path(stack.enter_context(tempfile.TemporaryDirectory())) / "chunks"
            if force
            else enrichment.raw_parquet.parent / f"{enrichment.domain}_chunks"
        )
        chunk_pqs = _fetch_featureserver_chunks(
            enrichment.domain,
            enrichment.source,
            enrichment.code_column,
            enrichment.name_column,
            enrichment.where,
            chunk_dir,
            force=force,
        )
        _union_parquets(chunk_pqs, enrichment.raw_parquet, con=con)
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
    existing_fetched_at: str | None = None,
) -> dict[str, Any]:
    raw_pq = ensure_raw_parquet(enrichment, force=force, con=con)
    intact_pq = intact_path if intact_path is not None else enrichment.intact_parquet
    cache_pq = enrichment.cache_parquet
    cache_pq.parent.mkdir(parents=True, exist_ok=True)

    needs_intact = force or not intact_pq.exists()
    needs_sub = force or needs_intact or not cache_pq.exists()

    stage_prefix = f"stage_{enrichment.domain}_"
    for stale_dir in cache_pq.parent.glob(f"{stage_prefix}*"):
        if stale_dir.is_dir():
            shutil.rmtree(stale_dir, ignore_errors=True)

    with tempfile.TemporaryDirectory(dir=cache_pq.parent, prefix=stage_prefix) as stage_dir:
        stage_root = Path(stage_dir)
        staged_intact = stage_root / intact_pq.name
        staged_sub = stage_root / cache_pq.name
        candidate_intact = staged_intact if needs_intact else intact_pq
        candidate_sub = staged_sub if needs_sub else cache_pq

        if needs_intact:
            print(f"  Normalising and repairing {enrichment.domain}...", flush=True)
            where_sql = (
                f"WHERE {enrichment.where}"
                if enrichment.where and enrichment.source_type not in ("featureserver", "composite")
                else ""
            )
            _write_parquet(
                con,
                f"""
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
                """,
                staged_intact,
            )
            intact_count = con.execute(
                f"SELECT COUNT(DISTINCT entity_code) FROM read_parquet('{staged_intact}')"
            ).fetchone()
            assert intact_count is not None
            if intact_count[0] <= 0:
                raise ValueError(f"{enrichment.domain}: intact snapshot is empty (0 entities)")

        if needs_sub:
            print(f"  Subdividing {enrichment.domain}...", flush=True)
            _write_parquet(
                con,
                f"""
                WITH dumped AS (
                    SELECT
                        entity_code,
                        entity_name,
                        (unnest(ST_Dump(geometry))).geom AS geom
                    FROM read_parquet('{candidate_intact}')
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
                """,
                staged_sub,
            )

        entity_count, fragments, max_verts = validate_domain_snapshots(
            con, candidate_intact, candidate_sub
        )
        if needs_intact:
            _atomic_replace(staged_intact, intact_pq)
        if needs_sub:
            _atomic_replace(staged_sub, cache_pq)

    fetched_at = (
        datetime.now(timezone.utc).isoformat()
        if (needs_intact or needs_sub or existing_fetched_at is None)
        else existing_fetched_at
    )
    return {
        "name": enrichment.name,
        "source_type": enrichment.source_type,
        "fetched_at": fetched_at,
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


@dataclass(frozen=True)
class DomainFailure:
    domain: str
    stage: str
    error: str


@dataclass(frozen=True)
class IngestionReport:
    index: dict[str, Any]
    succeeded: list[str]
    failed: list[DomainFailure]


def ensure_release_exists(
    release_tag: str,
    *,
    repo: str = DEFAULT_REPO,
    prerelease: bool = False,
) -> None:
    """Create the target GitHub Release if it does not already exist."""
    view_res = subprocess.run(
        ["gh", "release", "view", release_tag, "--repo", repo],
        check=False,
        capture_output=True,
        text=True,
    )
    if view_res.returncode == 0:
        return
    cmd = [
        "gh",
        "release",
        "create",
        release_tag,
        "--repo",
        repo,
        "--latest=false",
        "--title",
        release_tag,
        "--notes",
        "Automated staging cache for open monthly boundary sync PRs.",
    ]
    if prerelease:
        cmd.append("--prerelease")
    subprocess.run(cmd, check=True)


def publish_release_assets(
    paths: list[Path],
    *,
    release_tag: str = RELEASE_TAG,
    repo: str = DEFAULT_REPO,
    large_asset_threshold: int | None = None,
    create_if_missing: bool = False,
) -> None:
    if not paths:
        return
    if create_if_missing:
        ensure_release_exists(
            release_tag,
            repo=repo,
            prerelease=(release_tag != RELEASE_TAG),
        )
    threshold = (
        LARGE_ASSET_THRESHOLD_BYTES if large_asset_threshold is None else large_asset_threshold
    )
    has_large = any(p.stat().st_size > threshold for p in paths)

    release_id: int | None = None
    existing_assets: dict[str, tuple[int, str | None]] = {}
    token: str | None = None
    if has_large:
        rel_res = subprocess.run(
            ["gh", "api", f"repos/{repo}/releases/tags/{release_tag}"],
            check=True,
            capture_output=True,
            text=True,
        )
        release_data = json.loads(rel_res.stdout)
        release_id = int(release_data["id"])
        existing_assets = {
            asset["name"]: (int(asset["id"]), asset.get("digest"))
            for asset in release_data.get("assets", [])
        }
        tok_res = subprocess.run(
            ["gh", "auth", "token"],
            check=True,
            capture_output=True,
            text=True,
        )
        token = tok_res.stdout.strip()

    for path in paths:
        if path.stat().st_size <= threshold:
            print(f"  Uploading {path.name} to {release_tag} via gh release upload...", flush=True)
            subprocess.run(
                ["gh", "release", "upload", release_tag, str(path), "--repo", repo, "--clobber"],
                check=True,
            )
            continue

        assert release_id is not None and token is not None
        if path.name in existing_assets:
            asset_id, remote_digest = existing_assets[path.name]
            if remote_digest == f"sha256:{sha256_file(path)}":
                print(
                    f"  {path.name} already up-to-date on {release_tag} (SHA-256 match); skipping upload.",
                    flush=True,
                )
                continue
            subprocess.run(
                [
                    "gh",
                    "api",
                    "-X",
                    "DELETE",
                    f"repos/{repo}/releases/assets/{asset_id}",
                ],
                check=True,
                capture_output=True,
                text=True,
            )
        content_type = "application/json" if path.suffix == ".json" else "application/octet-stream"
        upload_url = (
            f"https://uploads.github.com/repos/{repo}/releases/{release_id}/assets"
            f"?name={urllib.parse.quote(path.name)}"
        )
        size_mb = path.stat().st_size / (1024 * 1024)
        print(
            f"  Uploading {path.name} ({size_mb:.1f} MB) to {release_tag} via HTTP/1.1...",
            flush=True,
        )
        t0 = time.perf_counter()
        try:
            subprocess.run(
                [
                    "curl",
                    "--http1.1",
                    "-fsSL",
                    "--retry",
                    "3",
                    "--retry-delay",
                    "5",
                    "--speed-time",
                    "60",
                    "--speed-limit",
                    "1024",
                    "-X",
                    "POST",
                    "-H",
                    f"Authorization: Bearer {token}",
                    "-H",
                    f"Content-Type: {content_type}",
                    "--data-binary",
                    f"@{path}",
                    upload_url,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
        except subprocess.CalledProcessError as exc:
            stderr = (exc.stderr or "").strip()
            raise RuntimeError(
                f"HTTP/1.1 upload failed for {path.name} (exit {exc.returncode}): {stderr}"
            ) from None
        print(f"  Uploaded {path.name} in {time.perf_counter() - t0:.1f}s", flush=True)


def run_ingestion(
    enrichments: list[Enrichment],
    *,
    snapshots_index_path: Path = SNAPSHOTS_INDEX_PATH,
    domains: list[str] | None = None,
    force: bool = False,
    publish: bool = False,
    release_tag: str = RELEASE_TAG,
    repo: str = DEFAULT_REPO,
    large_asset_threshold: int | None = None,
) -> IngestionReport:
    selected = select_enrichments(enrichments, domains)
    index = load_snapshot_index(snapshots_index_path)
    domains_map = index.setdefault("domains", {})
    succeeded: list[str] = []
    failed: list[DomainFailure] = []

    with contextlib.closing(open_duckdb()) as con:
        for enrichment in selected:
            stage = "ingest"
            try:
                existing_fetched_at = domains_map.get(enrichment.domain, {}).get("fetched_at")
                meta = build_domain_snapshots(
                    con, enrichment, force=force, existing_fetched_at=existing_fetched_at
                )
                if publish:
                    stage = "publish"
                    publish_release_assets(
                        [enrichment.intact_parquet, enrichment.cache_parquet],
                        release_tag=release_tag,
                        repo=repo,
                        large_asset_threshold=large_asset_threshold,
                        create_if_missing=(release_tag != RELEASE_TAG),
                    )
                domains_map[enrichment.domain] = meta
                succeeded.append(enrichment.domain)
            except Exception as exc:
                failed.append(
                    DomainFailure(
                        domain=enrichment.domain,
                        stage=stage,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )

    if succeeded:
        index["updated_at"] = datetime.now(timezone.utc).isoformat()
        save_snapshot_index(snapshots_index_path, index)
        if publish:
            try:
                publish_release_assets(
                    [snapshots_index_path],
                    release_tag=release_tag,
                    repo=repo,
                    large_asset_threshold=large_asset_threshold,
                    create_if_missing=(release_tag != RELEASE_TAG),
                )
            except Exception as exc:
                failed.append(
                    DomainFailure(
                        domain="__index__",
                        stage="publish",
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )

    return IngestionReport(index=index, succeeded=succeeded, failed=failed)


def ingest_enrichments(
    enrichments: list[Enrichment],
    *,
    snapshots_index_path: Path = SNAPSHOTS_INDEX_PATH,
    domains: list[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    return run_ingestion(
        enrichments,
        snapshots_index_path=snapshots_index_path,
        domains=domains,
        force=force,
    ).index


def main(argv: list[str] | None = None) -> int:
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
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Publish verified Boundary Snapshots and snapshot index to GitHub Release.",
    )
    parser.add_argument(
        "--release-tag",
        default=RELEASE_TAG,
        help=f"GitHub Release tag for snapshot publishing (default: {RELEASE_TAG}).",
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO,
        help=f"GitHub repository slug owner/name (default: {DEFAULT_REPO}).",
    )
    args = parser.parse_args(argv)

    enrichments = load_enrichments(args.registry)
    selected = select_enrichments(enrichments, args.domains)
    report = run_ingestion(
        enrichments,
        snapshots_index_path=args.snapshots_index,
        domains=args.domains,
        force=args.force,
        publish=args.publish,
        release_tag=args.release_tag,
        repo=args.repo,
    )
    for domain in report.succeeded:
        meta = report.index["domains"][domain]
        print(
            f"  domain={domain:<18} {meta['entity_count']:>4} entities | "
            f"{meta['fragments']:>6,} frags (max {meta['max_vertices']} verts) | "
            f"intact={meta['intact']['size_bytes'] / (1024 * 1024):.2f} MB | "
            f"subdivided={meta['subdivided']['size_bytes'] / (1024 * 1024):.2f} MB"
        )
    if report.succeeded:
        print(f"Updated {args.snapshots_index}")

    if report.failed:
        failed_domains = [f for f in report.failed if f.domain != "__index__"]
        print(
            f"FAILED DOMAINS ({len(failed_domains)}/{len(selected)}):",
            file=sys.stderr,
        )
        for failure in report.failed:
            print(
                f"  - {failure.domain} [{failure.stage}]: {failure.error}",
                file=sys.stderr,
            )
        summary_payload = {
            "succeeded": report.succeeded,
            "failed": [asdict(f) for f in report.failed],
        }
        print(f"FAILURE_SUMMARY_JSON={json.dumps(summary_payload)}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
