"""Boundary Snapshot registry, index, hydration, and validation store."""

from __future__ import annotations

import json
import time
import tomllib
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

from pipeline_common import (
    DEFAULT_REPO,
    OS_BDLINE_API,
    RELEASE_TAG,
    WorkspacePaths,
    atomic_output_path,
    atomic_write_text,
    sha256_file,
)

if TYPE_CHECKING:
    import duckdb

DEFAULT_OGL_ATTRIBUTION = (
    "Contains public sector information licensed under the Open Government Licence v3.0."
)
DEFAULT_RELEASE_BASE_URL = f"https://github.com/{DEFAULT_REPO}/releases/download/{RELEASE_TAG}"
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

Downloader = Callable[[str, Path], None]


def _download_url(url: str, dest: Path) -> None:
    with urllib.request.urlopen(url, timeout=300) as resp, dest.open("wb") as dst:
        while chunk := resp.read(1 << 20):
            dst.write(chunk)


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

    @property
    def is_os_boundary_line(self) -> bool:
        return self.source_type == "gpkg" and Path(self.source).name == "bdline_gb.gpkg"

    def describe_sources(self) -> list[dict[str, Any]]:
        if self.source_type == "gpkg":
            source_ref = OS_BDLINE_API if self.is_os_boundary_line else self.source
            entry: dict[str, Any] = {
                "source": source_ref,
                "layers": list(self.gpkg_layers),
            }
            if self.where:
                entry["where"] = self.where
            return [entry]
        if self.source_type == "composite":
            sources_out: list[dict[str, Any]] = []
            for sub in self.sources:
                sub_entry: dict[str, Any] = {"source": sub.source}
                if sub.where:
                    sub_entry["where"] = sub.where
                if sub.code_prefix:
                    sub_entry["code_prefix"] = sub.code_prefix
                sources_out.append(sub_entry)
            return sources_out
        entry = {"source": self.source}
        if self.where:
            entry["where"] = self.where
        return [entry]


def _resolve_local_path(workspace: WorkspacePaths, raw: str | Path) -> Path:
    path = Path(raw)
    if str(raw).startswith(("http://", "https://")):
        return path
    return workspace.resolve_path(path)


@dataclass(frozen=True)
class BoundarySnapshotStore:
    """Owns the Boundary Snapshot contract for one workspace."""

    workspace: WorkspacePaths = field(default_factory=WorkspacePaths)
    release_base_url: str = DEFAULT_RELEASE_BASE_URL
    downloader: Downloader = _download_url

    def load_enrichments(self, path: Path | None = None) -> list[Enrichment]:
        registry_path = (
            self.workspace.resolve_path(path)
            if path is not None
            else self.workspace.enrichments_path
        )
        data = tomllib.loads(registry_path.read_text())
        raw_entries = data.get("enrichments", [])
        if not isinstance(raw_entries, list) or not raw_entries:
            raise ValueError(f"{registry_path}: expected non-empty [[enrichments]] list")

        entries: list[Enrichment] = []
        seen_domains: set[str] = set()
        for idx, item in enumerate(raw_entries):
            missing = [k for k in BASE_REQUIRED_FIELDS if k not in item]
            if missing:
                raise ValueError(
                    f"{registry_path}: enrichment[{idx}] missing required fields: {missing}"
                )

            source_type = item["source_type"]
            if source_type not in VALID_SOURCE_TYPES:
                raise ValueError(
                    f"{registry_path}: enrichment[{idx}] unsupported source_type={source_type!r} "
                    f"(expected one of {sorted(VALID_SOURCE_TYPES)})"
                )
            if source_type == "composite" and item.get("where"):
                raise ValueError(
                    f"{registry_path}: enrichment[{idx}] source_type='composite' does not support "
                    "top-level 'where'; set 'where' on each [[enrichments.sources]] entry"
                )
            unknown_keys = sorted(set(item) - ALLOWED_KEYS_BY_SOURCE_TYPE[source_type])
            if unknown_keys:
                raise ValueError(
                    f"{registry_path}: enrichment[{idx}] source_type={source_type!r} "
                    f"has unsupported keys: {unknown_keys}"
                )
            if source_type != "composite":
                missing_single = [k for k in SOURCE_REQUIRED_FIELDS if k not in item]
                if missing_single:
                    raise ValueError(
                        f"{registry_path}: enrichment[{idx}] missing required fields: {missing_single}"
                    )
            if source_type in ("gpkg", "featureserver", "composite", "shapefile") and not item.get(
                "raw_parquet"
            ):
                raise ValueError(
                    f"{registry_path}: enrichment[{idx}] source_type={source_type!r} "
                    "requires 'raw_parquet'"
                )

            layers: tuple[str, ...] = ()
            sources: tuple[CompositeSource, ...] = ()
            if source_type == "gpkg":
                has_layer = bool(item.get("layer"))
                raw_layers = item.get("layers")
                has_layers = (
                    isinstance(raw_layers, list) and len(raw_layers) > 0 and all(raw_layers)
                )
                if has_layer == has_layers:
                    raise ValueError(
                        f"{registry_path}: enrichment[{idx}] source_type='gpkg' requires exactly "
                        "one of 'layer' or 'layers'"
                    )
                layers = tuple(raw_layers) if has_layers else ()
            elif source_type == "shapefile":
                if not str(item["source"]).lower().endswith(".shp"):
                    raise ValueError(
                        f"{registry_path}: enrichment[{idx}] source_type='shapefile' requires a "
                        ".shp path or URL"
                    )
            elif source_type == "featureserver":
                if not str(item["source"]).startswith(("http://", "https://")):
                    raise ValueError(
                        f"{registry_path}: enrichment[{idx}] source_type='featureserver' requires "
                        "an http(s):// URL"
                    )
            elif source_type == "composite":
                raw_sources = item.get("sources")
                if not isinstance(raw_sources, list) or not raw_sources:
                    raise ValueError(
                        f"{registry_path}: enrichment[{idx}] source_type='composite' requires "
                        "non-empty 'sources'"
                    )
                parsed_sources: list[CompositeSource] = []
                for sub_idx, sub in enumerate(raw_sources):
                    if not isinstance(sub, dict):
                        raise ValueError(
                            f"{registry_path}: enrichment[{idx}].sources[{sub_idx}] must be a table"
                        )
                    unknown_sub = sorted(set(sub) - ALLOWED_COMPOSITE_SOURCE_KEYS)
                    if unknown_sub:
                        raise ValueError(
                            f"{registry_path}: enrichment[{idx}].sources[{sub_idx}] "
                            f"has unsupported keys: {unknown_sub}"
                        )
                    missing_sub = [k for k in SOURCE_REQUIRED_FIELDS if k not in sub]
                    if missing_sub:
                        raise ValueError(
                            f"{registry_path}: enrichment[{idx}].sources[{sub_idx}] missing "
                            f"required fields: {missing_sub}"
                        )
                    sub_url = str(sub["source"])
                    if not sub_url.startswith(("http://", "https://")):
                        raise ValueError(
                            f"{registry_path}: enrichment[{idx}].sources[{sub_idx}] requires an "
                            "http(s):// URL"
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
                raise ValueError(f"{registry_path}: duplicate domain {domain!r}")
            seen_domains.add(domain)

            source_str = str(item.get("source", ""))
            raw_parquet_raw = item["raw_parquet"] if "raw_parquet" in item else source_str
            entries.append(
                Enrichment(
                    domain=domain,
                    name=item["name"],
                    source_type=source_type,
                    source=source_str,
                    raw_parquet=_resolve_local_path(self.workspace, raw_parquet_raw),
                    cache_parquet=_resolve_local_path(self.workspace, Path(item["cache_parquet"])),
                    code_column="entity_code"
                    if source_type == "composite"
                    else item["code_column"],
                    name_column="entity_name"
                    if source_type == "composite"
                    else item["name_column"],
                    layer=item.get("layer"),
                    layers=layers,
                    where=item.get("where"),
                    licence=item.get("licence", "OGL v3.0"),
                    attribution=item.get("attribution", DEFAULT_OGL_ATTRIBUTION),
                    sources=sources,
                )
            )
        return entries

    def load_index(self, path: Path | None = None, *, create: bool = False) -> dict[str, Any]:
        index_path = (
            self.workspace.resolve_path(path)
            if path is not None
            else self.workspace.snapshots_index_path
        )
        if not index_path.exists():
            if create:
                return {"schema_version": "1.0", "updated_at": None, "domains": {}}
            raise FileNotFoundError(
                f"Missing snapshot index: {index_path} (run fetch_enrichments.py first)"
            )
        try:
            data = json.loads(index_path.read_text())
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid snapshot index format in {index_path}: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"Invalid snapshot index format in {index_path}: expected JSON object")
        version = data.get("schema_version")
        if version != "1.0":
            raise ValueError(f"{index_path}: schema_version={version!r}; expected '1.0'")
        if not isinstance(data.get("domains"), dict):
            raise ValueError(
                f"Invalid snapshot index format in {index_path}: expected 'domains' object"
            )
        return data

    def save_index(self, index: dict[str, Any], path: Path | None = None) -> None:
        index_path = (
            self.workspace.resolve_path(path)
            if path is not None
            else self.workspace.snapshots_index_path
        )
        atomic_write_text(index_path, json.dumps(index, indent=2) + "\n")

    def domain_entry(self, index: dict[str, Any], domain: str) -> dict[str, Any]:
        entry = index.get("domains", {}).get(domain)
        if not isinstance(entry, dict):
            raise ValueError(f"Domain {domain!r} missing from snapshot index")
        return entry

    def intact_meta(self, index: dict[str, Any], domain: str) -> dict[str, Any]:
        entry = self.domain_entry(index, domain)
        meta = entry.get("intact")
        if not isinstance(meta, dict):
            raise ValueError(f"Domain {domain!r} missing intact entry in snapshot index")
        return meta

    def subdivided_meta(self, index: dict[str, Any], domain: str) -> dict[str, Any]:
        entry = self.domain_entry(index, domain)
        meta = entry.get("subdivided")
        if not isinstance(meta, dict):
            raise ValueError(f"Domain {domain!r} missing from snapshot index")
        return meta

    def snapshot_sha256(self, meta: dict[str, Any], *, domain: str, kind: str) -> str:
        expected_sha = meta.get("sha256")
        if not isinstance(expected_sha, str) or not expected_sha:
            raise ValueError(f"Domain {domain!r} snapshot entry missing {kind}.sha256")
        return expected_sha

    def snapshot_path(
        self,
        meta: dict[str, Any],
        *,
        domain: str,
        kind: str,
        default: Path | None = None,
    ) -> Path:
        raw_path = meta.get("path")
        if isinstance(raw_path, str) and raw_path:
            return self.workspace.resolve_path(Path(raw_path))
        if default is not None:
            return default
        raise ValueError(f"Domain {domain!r} snapshot entry missing {kind}.path")

    def _ensure_snapshot_file(
        self,
        path: Path,
        *,
        expected_sha: str,
        filename: str,
        domain: str,
    ) -> tuple[str, bool, float]:
        hydrated = False
        hydrate_seconds = 0.0
        if not path.exists():
            t0 = time.perf_counter()
            url = f"{self.release_base_url.rstrip('/')}/{filename}"
            print(f"  Hydrating {domain} snapshot ({filename}) from {url}...", flush=True)
            with atomic_output_path(path) as tmp_path:
                self.downloader(url, tmp_path)
                actual_sha = sha256_file(tmp_path)
                if actual_sha != expected_sha:
                    raise ValueError(
                        f"SHA-256 mismatch for hydrated {domain} ({filename}): "
                        f"expected {expected_sha}, got {actual_sha}"
                    )
            hydrated = True
            hydrate_seconds = round(time.perf_counter() - t0, 3)
        else:
            actual_sha = sha256_file(path)
            if actual_sha != expected_sha:
                raise ValueError(
                    f"SHA-256 mismatch for local {domain} ({path}): "
                    f"expected {expected_sha}, got {actual_sha}"
                )
        return actual_sha, hydrated, hydrate_seconds

    def ensure_intact_snapshot(
        self,
        enrichment: Enrichment,
        *,
        snapshot_index: dict[str, Any] | None = None,
    ) -> Path:
        default_path = enrichment.intact_parquet
        if snapshot_index is None:
            if not default_path.exists():
                raise FileNotFoundError(
                    f"Missing intact Boundary Snapshot: {default_path} "
                    "(provide snapshot_index to hydrate)"
                )
            return default_path

        intact_meta = self.intact_meta(snapshot_index, enrichment.domain)
        expected_sha = self.snapshot_sha256(intact_meta, domain=enrichment.domain, kind="intact")
        filename = intact_meta.get("filename") or default_path.name
        intact_path = self.snapshot_path(
            intact_meta,
            domain=enrichment.domain,
            kind="intact",
            default=default_path,
        )
        self._ensure_snapshot_file(
            intact_path,
            expected_sha=expected_sha,
            filename=filename,
            domain=enrichment.domain,
        )
        return intact_path

    def hydrate_intact_snapshots(
        self,
        *,
        registry_path: Path | None = None,
        snapshots_index_path: Path | None = None,
    ) -> list[Path]:
        index = self.load_index(snapshots_index_path)
        return [
            self.ensure_intact_snapshot(enrichment, snapshot_index=index)
            for enrichment in self.load_enrichments(registry_path)
        ]

    def ensure_subdivided_snapshot(
        self,
        con: duckdb.DuckDBPyConnection,
        enrichment: Enrichment,
        *,
        snapshot_index: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        fragments: int | None = None
        max_vertices: int | None = None
        hydrated = False
        hydrate_seconds = 0.0

        sub_path = enrichment.cache_parquet
        if snapshot_index is not None:
            entry = self.domain_entry(snapshot_index, enrichment.domain)
            sub_meta = self.subdivided_meta(snapshot_index, enrichment.domain)
            expected_sha = self.snapshot_sha256(
                sub_meta, domain=enrichment.domain, kind="subdivided"
            )
            filename = sub_meta.get("filename") or enrichment.cache_parquet.name
            sub_path = self.snapshot_path(
                sub_meta,
                domain=enrichment.domain,
                kind="subdivided",
                default=enrichment.cache_parquet,
            )
            actual_sha, hydrated, hydrate_seconds = self._ensure_snapshot_file(
                sub_path,
                expected_sha=expected_sha,
                filename=filename,
                domain=enrichment.domain,
            )
            fragments = entry.get("fragments")
            max_vertices = entry.get("max_vertices")
        else:
            if not sub_path.exists():
                raise FileNotFoundError(
                    f"Missing subdivided Boundary Snapshot: {sub_path} "
                    "(provide snapshot_index to hydrate)"
                )
            actual_sha = sha256_file(sub_path)

        if fragments is None or max_vertices is None:
            stats = con.execute(
                f"""
                SELECT COUNT(*), COALESCE(MAX(ST_NPoints(geom)), 0)
                FROM read_parquet('{sub_path}')
                """
            ).fetchone()
            assert stats is not None
            fragments, max_vertices = stats

        return {
            "domain": enrichment.domain,
            "cache_parquet": str(sub_path),
            "cache_sha256": actual_sha,
            "fragments": int(fragments),
            "max_vertices": int(max_vertices),
            "hydrated": hydrated,
            "hydrate_seconds": hydrate_seconds,
        }

    def validate_geoparquet_crs(self, con: duckdb.DuckDBPyConnection, path: Path) -> None:
        rows = con.execute(
            f"""
            SELECT decode(value) FROM parquet_kv_metadata('{path}')
            WHERE decode(key) = 'geo'
            """
        ).fetchall()
        if not rows:
            raise ValueError(f"{path}: missing GeoParquet 'geo' metadata footer")
        geo = json.loads(rows[0][0])
        geom_col = geo.get("columns", {}).get(geo.get("primary_column"), {})
        crs = geom_col.get("crs")
        if not isinstance(crs, dict):
            raise ValueError(
                f"{path}: GeoParquet 'geo' metadata has no PROJJSON CRS (defaulted to OGC:CRS84)"
            )
        if crs.get("id") != {"authority": "EPSG", "code": 27700}:
            raise ValueError(
                f"{path}: expected EPSG:27700 CRS metadata/PROJJSON id, got {crs.get('id')!r}"
            )

    def _check_max_vertices(self, path: Path, max_vertices: Any) -> int:
        if max_vertices > 256:
            raise ValueError(f"{path}: max_vertices={max_vertices} exceeds 256 limit")
        return int(max_vertices)

    def _validate_subdivided_stats(
        self, con: duckdb.DuckDBPyConnection, path: Path
    ) -> tuple[int, int]:
        if not path.exists() or path.stat().st_size <= 0:
            raise ValueError(f"Missing subdivided Boundary Snapshot: {path}")
        self.validate_geoparquet_crs(con, path)
        row = con.execute(
            f"SELECT COUNT(*), MAX(ST_NPoints(geom)) FROM read_parquet('{path}')"
        ).fetchone()
        assert row is not None
        fragments, max_vertices = row
        if fragments <= 0 or max_vertices is None:
            raise ValueError(f"{path}: subdivided snapshot is empty (0 fragments)")
        return int(fragments), self._check_max_vertices(path, max_vertices)

    def validate_subdivided_snapshot(self, con: duckdb.DuckDBPyConnection, path: Path) -> int:
        _fragments, max_vertices = self._validate_subdivided_stats(con, path)
        return max_vertices

    def validate_intact_snapshot(self, con: duckdb.DuckDBPyConnection, path: Path) -> int:
        if not path.exists() or path.stat().st_size <= 0:
            raise ValueError(f"{path}: intact snapshot is missing or empty")
        self.validate_geoparquet_crs(con, path)
        row = con.execute(
            f"SELECT COUNT(*), COUNT(DISTINCT entity_code) FROM read_parquet('{path}')"
        ).fetchone()
        assert row is not None
        total_intact, entity_count = row
        if total_intact <= 0 or entity_count <= 0:
            raise ValueError(f"{path}: intact snapshot is empty ({entity_count} entities)")
        return int(entity_count)

    def validate_domain_snapshots(
        self,
        con: duckdb.DuckDBPyConnection,
        intact_pq: Path,
        sub_pq: Path,
    ) -> tuple[int, int, int]:
        entity_count = self.validate_intact_snapshot(con, intact_pq)
        fragments, max_vertices = self._validate_subdivided_stats(con, sub_pq)
        return entity_count, fragments, max_vertices
