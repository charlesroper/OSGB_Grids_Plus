"""Shared manifest and snapshot fixtures for CI helper tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from ci_helpers import release_packaging
from pipeline_common import GRID_LAYER_ORDER, RELEASE_ASSETS, sha256_file


def make_manifest(
    *,
    boundary_sha: str = "11111111aaaa",
    fragments: int = 75000,
    tile_100_rows: int = 60,
    bridge_country_rows: int = 320000,
    grid_100_sha: str = "22222222bbbb",
) -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "extent": "gb_12nm",
        "built_at": "2026-12-16T01:00:00+00:00",
        "boundary_cache": {
            "path": "data/cache/gb_12nm_subdivided.parquet",
            "subdivided_fragments": fragments,
            "sha256": boundary_sha,
            "boundary_sources_path": "data/cache/boundary_sources.json",
            "boundary_sources_sha256": "abcd1234ffff",
        },
        "outputs": {
            "bng_grid_100km": {
                "path": "dist/bng_grid_100km.parquet",
                "rows": tile_100_rows,
                "sha256": grid_100_sha,
            },
            "bng_grid_50km": {
                "path": "dist/bng_grid_50km.parquet",
                "rows": 204,
                "sha256": "33333333cccc",
            },
            "bng_grid_20km": {
                "path": "dist/bng_grid_20km.parquet",
                "rows": 1106,
                "sha256": "44444444dddd",
            },
            "bng_grid_10km": {
                "path": "dist/bng_grid_10km.parquet",
                "rows": 4130,
                "sha256": "55555555eeee",
            },
            "bng_grid_5km": {
                "path": "dist/bng_grid_5km.parquet",
                "rows": 15971,
                "sha256": "66666666ffff",
            },
            "bng_grid_2km": {
                "path": "dist/bng_grid_2km.parquet",
                "rows": 97680,
                "sha256": "777777770000",
            },
            "bng_grid_1km": {
                "path": "dist/bng_grid_1km.parquet",
                "rows": 387715,
                "sha256": "888888881111",
            },
            "bng_admin_bridge": {
                "path": "dist/bng_admin_bridge.parquet",
                "rows": bridge_country_rows,
                "sha256": "999999992222",
            },
            "osgb_grids_gpkg": {
                "path": "dist/osgb_grids.gpkg",
                "size_bytes": 1000,
                "sha256": "aaaa11112222",
            },
        },
        "enrichments": {
            "domains": {
                "country": {"bridge_rows": bridge_country_rows},
                "national_park": {"bridge_rows": 35000},
            }
        },
    }


def make_snapshots(*, park_entities: int = 15, park_sha: str = "aaaa00001111") -> dict[str, Any]:
    return {
        "schema_version": "1.0",
        "domains": {
            "country": {
                "name": "GB Countries",
                "entity_count": 3,
                "sources": [{"source": "https://example.test/country"}],
                "subdivided": {"sha256": "cccc00001111"},
            },
            "national_park": {
                "name": "National Parks",
                "entity_count": park_entities,
                "sources": [{"source": "https://example.test/parks"}],
                "subdivided": {"sha256": park_sha},
            },
            "national_landscape": {
                "name": "National Landscapes",
                "entity_count": 78,
                "sources": [
                    {"source": "https://example.test/england_aonb"},
                    {"source": "https://example.test/wales_aonb"},
                    {"source": "https://example.test/scotland_nsa"},
                ],
                "subdivided": {"sha256": "dddd00001111"},
            },
        },
    }


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def setup_promotion_metadata(tmp_path: Path) -> tuple[Path, Path, dict[str, bytes]]:
    """Write checked-out main metadata and return (manifest, snapshots, expected asset bytes)."""
    contents = {
        "gb_12nm_subdivided.parquet": b"subdivided-boundaries",
        "boundary_sources.json": b"boundary-sources-metadata",
        "country.parquet": b"country-intact",
        "country_subdivided.parquet": b"country-subdivided",
        "national_park.parquet": b"national-park-intact",
        "national_park_subdivided.parquet": b"national-park-subdivided",
    }
    manifest = make_manifest()
    manifest["boundary_cache"]["sha256"] = _sha256_bytes(contents["gb_12nm_subdivided.parquet"])
    manifest["boundary_cache"]["boundary_sources_sha256"] = _sha256_bytes(
        contents["boundary_sources.json"]
    )
    domains: dict[str, Any] = {}
    for domain in ("country", "national_park"):
        intact_name = f"{domain}.parquet"
        subdivided_name = f"{domain}_subdivided.parquet"
        domains[domain] = {
            "name": domain,
            "entity_count": 3,
            "sources": [{"source": f"https://example.test/{domain}"}],
            "intact": {
                "filename": intact_name,
                "path": f"data/cache/enrichments/{intact_name}",
                "sha256": _sha256_bytes(contents[intact_name]),
            },
            "subdivided": {
                "filename": subdivided_name,
                "path": f"data/cache/enrichments/{subdivided_name}",
                "sha256": _sha256_bytes(contents[subdivided_name]),
            },
        }
    snapshots = {
        "schema_version": "1.0",
        "updated_at": "2026-12-16T00:00:00+00:00",
        "domains": domains,
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(snapshots))
    contents[snapshots_path.name] = snapshots_path.read_bytes()
    return manifest_path, snapshots_path, contents


def forbid_side_effects(monkeypatch: pytest.MonkeyPatch) -> None:
    def _forbid(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("side effect invoked during dry-run")

    monkeypatch.setattr(release_packaging, "GitHubCLIAdapter", _forbid)
    monkeypatch.setattr(release_packaging, "generate_metadata", _forbid)


def setup_drift_fixture(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path]:
    """Build a self-consistent rebuilt workspace plus committed root metadata copies."""
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for spec in RELEASE_ASSETS:
        if spec.location == "dist":
            (dist_dir / spec.filename).write_bytes(f"asset-bytes:{spec.filename}".encode())
    manifest = make_manifest()
    manifest["outputs"] = {}
    for spec in RELEASE_ASSETS:
        if spec.location != "dist":
            continue
        path = dist_dir / spec.filename
        manifest["outputs"][spec.key] = {
            "path": f"dist/{spec.filename}",
            "size_bytes": path.stat().st_size,
            "sha256": sha256_file(path),
            "licence": "GPL-3.0-only" if spec.licences == ("GPL-3.0-only",) else "CC-BY-4.0",
        }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(make_snapshots(), indent=2) + "\n")
    committed_dir = tmp_path / "committed"
    committed_dir.mkdir()
    committed_manifest_path = committed_dir / "manifest.json"
    committed_manifest_path.write_bytes(manifest_path.read_bytes())
    datapackage_path = tmp_path / "datapackage.json"
    release_packaging.generate_metadata(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=datapackage_path,
        sha256sums_path=dist_dir / "SHA256SUMS",
        repo="owner/repo",
    )
    committed_datapackage_path = committed_dir / "datapackage.json"
    committed_datapackage_path.write_bytes(datapackage_path.read_bytes())
    return (
        dist_dir,
        manifest_path,
        snapshots_path,
        committed_manifest_path,
        committed_datapackage_path,
    )


def setup_release_fixture(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path]:
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for layer in GRID_LAYER_ORDER:
        (dist_dir / f"{layer}.parquet").write_bytes(b"g")
    for extra in (
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ):
        (dist_dir / extra).write_bytes(b"x")
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(make_manifest(tile_100_rows=61)))
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text(json.dumps(make_snapshots(park_entities=16, park_sha="bbbb99998888")))
    dp_path = tmp_path / "datapackage.json"
    sums_path = dist_dir / "SHA256SUMS"
    release_packaging.generate_metadata(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        datapackage_path=dp_path,
        sha256sums_path=sums_path,
        repo="owner/repo",
    )
    return dist_dir, manifest_path, snapshots_path, dp_path, sums_path
