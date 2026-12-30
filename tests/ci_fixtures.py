"""Shared manifest and snapshot fixtures for CI helper tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from ci_helpers import release_packaging
from pipeline_common import GRID_LAYER_ORDER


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


def forbid_side_effects(monkeypatch: pytest.MonkeyPatch) -> None:
    def _forbid(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("side effect invoked during dry-run")

    monkeypatch.setattr(release_packaging, "GitHubCLIAdapter", _forbid)
    monkeypatch.setattr(release_packaging, "generate_metadata", _forbid)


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
