#!/usr/bin/env -S uv run
"""Fetch, repair, and subdivide registered enrichment Domains into dual EPSG:27700 Boundary Snapshots."""

from __future__ import annotations

import argparse
import contextlib
import json
import shutil
import sys
import tempfile
import urllib.parse
import urllib.request
from collections.abc import Generator
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from boundary_snapshots import BoundarySnapshotStore, Enrichment
from github_adapter import GitHubAdapter, GitHubCLIAdapter
from pipeline_common import (
    DEFAULT_REPO,
    OS_BDLINE_API,
    RELEASE_TAG,
    WorkspacePaths,
    open_duckdb,
    sha256_file,
)

if TYPE_CHECKING:
    import duckdb

BNG_BOUNDS_SQL = "ST_Extent(ST_MakeEnvelope(0, 0, 700000, 1300000))"
SHAPEFILE_SIDECAR_EXTS = (".shp", ".shx", ".dbf", ".prj")


def _atomic_replace(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if src.parent.resolve() == dst.parent.resolve():
        src.replace(dst)
        return
    tmp_dst = dst.with_suffix(".tmp.parquet")
    shutil.copy2(src, tmp_dst)
    tmp_dst.replace(dst)
    src.unlink()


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
        source_ref = (
            OS_BDLINE_API if Path(enrichment.source).name == "bdline_gb.gpkg" else enrichment.source
        )
        entry: dict[str, Any] = {
            "source": source_ref,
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


@contextlib.contextmanager
def _domain_stage_dir(enrichment: Enrichment) -> Generator[Path]:
    cache_pq = enrichment.cache_parquet
    cache_pq.parent.mkdir(parents=True, exist_ok=True)
    stage_prefix = f"stage_{enrichment.domain}_"
    for stale_dir in cache_pq.parent.glob(f"{stage_prefix}*"):
        if stale_dir.is_dir():
            shutil.rmtree(stale_dir, ignore_errors=True)
    with tempfile.TemporaryDirectory(dir=cache_pq.parent, prefix=stage_prefix) as stage_dir:
        yield Path(stage_dir)


@dataclass(frozen=True)
class StagedDomain:
    meta: dict[str, Any]
    intact_candidate: Path
    sub_candidate: Path
    intact_target: Path
    sub_target: Path
    needs_intact: bool
    needs_sub: bool


def _stage_domain_snapshots(
    con: duckdb.DuckDBPyConnection,
    enrichment: Enrichment,
    force: bool,
    *,
    store: BoundarySnapshotStore,
    stage_root: Path,
    intact_path: Path | None = None,
    existing_fetched_at: str | None = None,
) -> StagedDomain:
    raw_pq = ensure_raw_parquet(enrichment, force=force, con=con)
    intact_pq = intact_path if intact_path is not None else enrichment.intact_parquet
    cache_pq = enrichment.cache_parquet
    needs_intact = force or not intact_pq.exists()
    needs_sub = force or needs_intact or not cache_pq.exists()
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

    entity_count, fragments, max_verts = store.validate_domain_snapshots(
        con, candidate_intact, candidate_sub
    )
    fetched_at = (
        datetime.now(timezone.utc).isoformat()
        if (needs_intact or needs_sub or existing_fetched_at is None)
        else existing_fetched_at
    )
    meta = {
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
            "size_bytes": candidate_intact.stat().st_size,
            "sha256": sha256_file(candidate_intact),
        },
        "subdivided": {
            "filename": cache_pq.name,
            "path": str(cache_pq),
            "size_bytes": candidate_sub.stat().st_size,
            "sha256": sha256_file(candidate_sub),
        },
    }
    return StagedDomain(
        meta=meta,
        intact_candidate=candidate_intact,
        sub_candidate=candidate_sub,
        intact_target=intact_pq,
        sub_target=cache_pq,
        needs_intact=needs_intact,
        needs_sub=needs_sub,
    )


def _commit_staged_domain(
    staged: StagedDomain,
    *,
    store: BoundarySnapshotStore,
    index_path: Path | None = None,
    index: dict[str, Any] | None = None,
) -> None:
    replacements: list[tuple[Path, Path]] = []
    if staged.needs_intact:
        replacements.append((staged.intact_candidate, staged.intact_target))
    if staged.needs_sub:
        replacements.append((staged.sub_candidate, staged.sub_target))
    targets = [dst for _, dst in replacements]
    if index is not None:
        if index_path is None:
            raise ValueError("index_path is required when saving the snapshot index")
        targets.append(index_path)
    with tempfile.TemporaryDirectory(prefix="domain_commit_backup_") as backup_root:
        backup_dir = Path(backup_root)
        backups: list[tuple[Path, Path | None]] = []
        for backup_idx, target in enumerate(targets):
            if target.exists():
                backup = backup_dir / f"{backup_idx}_{target.name}"
                shutil.copy2(target, backup)
                backups.append((target, backup))
            else:
                backups.append((target, None))
        try:
            for src, dst in replacements:
                _atomic_replace(src, dst)
            if index is not None and index_path is not None:
                store.save_index(index, index_path)
        except Exception as exc:
            restore_errors: list[str] = []
            for target, backup in reversed(backups):
                try:
                    if backup is not None:
                        target.parent.mkdir(parents=True, exist_ok=True)
                        restore_tmp = target.with_name(f".{target.name}.restore.tmp")
                        shutil.copy2(backup, restore_tmp)
                        restore_tmp.replace(target)
                    else:
                        target.unlink(missing_ok=True)
                except Exception as restore_exc:
                    restore_errors.append(f"{target}: {type(restore_exc).__name__}: {restore_exc}")
            if restore_errors:
                raise RuntimeError(
                    f"{type(exc).__name__}: {exc}; local rollback failed: "
                    + "; ".join(restore_errors)
                ) from exc
            raise


def _index_with_domain(
    index: dict[str, Any], domain: str, meta: dict[str, Any], updated_at: str
) -> dict[str, Any]:
    return {
        **index,
        "schema_version": "1.0",
        "updated_at": updated_at,
        "domains": {**index.get("domains", {}), domain: meta},
    }


def _rollback_uploaded_release_assets(
    github: GitHubAdapter, release_tag: str, uploaded: list[str]
) -> None:
    errors: list[str] = []
    for name in reversed(uploaded):
        try:
            github.delete_release_asset(release_tag, name)
        except Exception as exc:
            errors.append(f"{name}: {type(exc).__name__}: {exc}")
    if errors:
        raise RuntimeError("remote rollback failed: " + "; ".join(errors))


def build_domain_snapshots(
    con: duckdb.DuckDBPyConnection,
    enrichment: Enrichment,
    force: bool = False,
    *,
    store: BoundarySnapshotStore,
    intact_path: Path | None = None,
    existing_fetched_at: str | None = None,
) -> dict[str, Any]:
    with _domain_stage_dir(enrichment) as stage_root:
        staged = _stage_domain_snapshots(
            con,
            enrichment,
            force,
            store=store,
            stage_root=stage_root,
            intact_path=intact_path,
            existing_fetched_at=existing_fetched_at,
        )
        _commit_staged_domain(staged, store=store)
    return staged.meta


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


def run_ingestion(
    enrichments: list[Enrichment],
    *,
    snapshots_index_path: Path | None = None,
    store: BoundarySnapshotStore | None = None,
    domains: list[str] | None = None,
    force: bool = False,
    publish: bool = False,
    release_tag: str = RELEASE_TAG,
    repo: str = DEFAULT_REPO,
    large_asset_threshold: int | None = None,
    adapter: GitHubAdapter | None = None,
) -> IngestionReport:
    store = store if store is not None else BoundarySnapshotStore(WorkspacePaths())
    index_path = (
        snapshots_index_path
        if snapshots_index_path is not None
        else store.workspace.snapshots_index_path
    )
    selected = select_enrichments(enrichments, domains)
    index = store.load_index(index_path, create=True)
    domains_map = index.setdefault("domains", {})
    github = adapter if adapter is not None else GitHubCLIAdapter(repo=repo)
    succeeded: list[str] = []
    failed: list[DomainFailure] = []

    with contextlib.closing(open_duckdb()) as con:
        for enrichment in selected:
            stage = "ingest"
            try:
                existing_fetched_at = domains_map.get(enrichment.domain, {}).get("fetched_at")
                if publish:
                    with _domain_stage_dir(enrichment) as stage_root:
                        staged = _stage_domain_snapshots(
                            con,
                            enrichment,
                            force,
                            store=store,
                            stage_root=stage_root,
                            existing_fetched_at=existing_fetched_at,
                        )
                        updated_at = datetime.now(timezone.utc).isoformat()
                        updated_index = _index_with_domain(
                            index, enrichment.domain, staged.meta, updated_at
                        )
                        staged_index = stage_root / index_path.name
                        store.save_index(updated_index, staged_index)
                        uploaded: list[str] = []
                        stage = "publish"
                        try:
                            github.upload_release_assets(
                                [
                                    staged.intact_candidate,
                                    staged.sub_candidate,
                                    staged_index,
                                ],
                                release_tag=release_tag,
                                large_asset_threshold=large_asset_threshold,
                                create_if_missing=(release_tag != RELEASE_TAG),
                                on_uploaded=uploaded.append,
                            )
                            _commit_staged_domain(
                                staged,
                                store=store,
                                index_path=index_path,
                                index=updated_index,
                            )
                        except Exception as exc:
                            try:
                                _rollback_uploaded_release_assets(github, release_tag, uploaded)
                            except Exception as rollback_exc:
                                raise RuntimeError(
                                    f"{type(exc).__name__}: {exc}; {rollback_exc}"
                                ) from exc
                            raise
                        index = updated_index
                        domains_map = index["domains"]
                else:
                    meta = build_domain_snapshots(
                        con,
                        enrichment,
                        force=force,
                        store=store,
                        existing_fetched_at=existing_fetched_at,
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

    if succeeded and not publish:
        index["schema_version"] = "1.0"
        index["updated_at"] = datetime.now(timezone.utc).isoformat()
        store.save_index(index, index_path)

    return IngestionReport(index=index, succeeded=succeeded, failed=failed)


def ingest_enrichments(
    enrichments: list[Enrichment],
    *,
    snapshots_index_path: Path | None = None,
    store: BoundarySnapshotStore | None = None,
    domains: list[str] | None = None,
    force: bool = False,
) -> dict[str, Any]:
    return run_ingestion(
        enrichments,
        snapshots_index_path=snapshots_index_path,
        store=store,
        domains=domains,
        force=force,
    ).index


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fetch, repair, and subdivide registered enrichment Domains into dual EPSG:27700 Boundary Snapshots."
    )
    parser.add_argument("--registry", type=Path, default=None, help="Path to enrichments.toml")
    parser.add_argument(
        "--snapshots-index",
        type=Path,
        default=None,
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

    store = BoundarySnapshotStore(WorkspacePaths())
    registry_path = args.registry if args.registry is not None else store.workspace.enrichments_path
    index_path = (
        args.snapshots_index
        if args.snapshots_index is not None
        else store.workspace.snapshots_index_path
    )
    enrichments = store.load_enrichments(registry_path)
    selected = select_enrichments(enrichments, args.domains)
    report = run_ingestion(
        enrichments,
        snapshots_index_path=index_path,
        store=store,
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
        print(f"Updated {index_path}")

    if report.failed:
        print(
            f"FAILED DOMAINS ({len(report.failed)}/{len(selected)}):",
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
