"""Tests for build_grids.py CLI and --full-extent flag."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from pathlib import Path

import pytest

import build_grids
import verify_pipeline
from boundary_snapshots import BoundarySnapshotStore
from pipeline_common import WorkspacePaths


@pytest.fixture
def synthetic_grid_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> WorkspacePaths:
    """Create a minimal synthetic EPSG:27700 boundary cache in TQ and isolate outputs."""
    workspace = WorkspacePaths(tmp_path)
    cache_path = workspace.boundary_cache
    cache_path.parent.mkdir(parents=True, exist_ok=True)

    con = build_grids.open_duckdb()
    try:
        con.execute(f"""
            COPY (
                SELECT
                    'england' AS country,
                    ST_SetCRS(ST_MakeEnvelope(520000, 170000, 540000, 190000), 'EPSG:27700') AS geom
            ) TO '{cache_path}' (FORMAT PARQUET)
        """)
    finally:
        con.close()

    monkeypatch.setattr(
        build_grids,
        "LAYERS",
        [
            ("bng_grid_100km", 100_000, "bng_100km"),
            ("bng_grid_50km", 50_000, "bng_50km"),
        ],
    )
    return workspace


def _assert_crs_and_schema(con, parquet_path: Path) -> None:
    BoundarySnapshotStore(WorkspacePaths()).validate_geoparquet_crs(con, parquet_path)
    cols = [
        r[0]
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    ]
    assert cols == verify_pipeline.EXPECTED_COLUMNS


def _read_kv_metadata(con, parquet_path: Path) -> list[tuple[str, str]]:
    return con.execute(
        f"SELECT decode(key), decode(value) FROM parquet_kv_metadata('{parquet_path}')"
    ).fetchall()


def test_build_grids_default_filters_to_gb_12nm_extent(
    synthetic_grid_env: WorkspacePaths,
) -> None:
    workspace = synthetic_grid_env
    build_grids.main([], workspace=workspace)

    dist_dir = workspace.dist_dir
    manifest = json.loads(workspace.manifest_path.read_text())
    assert manifest["schema_version"] == "1.0"
    assert manifest["extent"] == "gb_12nm"
    assert manifest["release_tag"] == "latest"
    assert (
        manifest["download_url"]
        == "https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/"
    )
    assert manifest["crs"] == "EPSG:27700"
    assert manifest["licence"] == "CC-BY-4.0"
    assert manifest["outputs"]["bng_grid_100km"]["licence"] == "CC-BY-4.0"
    assert manifest["outputs"]["osgb_grids_gpkg"]["licence"] == "CC-BY-4.0"

    con = build_grids.open_duckdb()
    try:
        p100 = dist_dir / "bng_grid_100km.parquet"
        p50 = dist_dir / "bng_grid_50km.parquet"
        _assert_crs_and_schema(con, p100)
        _assert_crs_and_schema(con, p50)

        for res, path in (("100km", p100), ("50km", p50)):
            kv_pairs = _read_kv_metadata(con, path)
            geo_entries = [v for k, v in kv_pairs if k == "geo"]
            assert len(geo_entries) == 1
            kv = dict(kv_pairs)
            assert kv["title"] == (
                f"OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) {res} Grid Tiles"
            )
            assert kv["licence"] == "CC-BY-4.0"
            assert "Ordnance Survey" in kv["attribution"]
            assert "OGL-UK-3.0" in kv["attribution"]
            assert kv["version"]
            # GEOPARQUET_VERSION 'BOTH' writes native Parquet GeometryType + geo_bbox stats
            lt_row = con.execute(
                f"SELECT logical_type FROM parquet_schema('{path}') WHERE name = 'geometry'"
            ).fetchone()
            assert lt_row is not None and lt_row[0].startswith("GeometryType(")
            bbox_row = con.execute(
                f"SELECT geo_bbox FROM parquet_metadata('{path}') WHERE path_in_schema = 'geometry'"
            ).fetchone()
            assert bbox_row is not None and bbox_row[0] is not None
            geo_bbox = bbox_row[0]
            assert geo_bbox["xmin"] < geo_bbox["xmax"]
            assert geo_bbox["ymin"] < geo_bbox["ymax"]

        rows_100 = con.execute(
            f"SELECT bng_ref, england, wales, scotland FROM read_parquet('{p100}')"
        ).fetchall()
        assert rows_100 == [("TQ", True, False, False)]

        rows_50 = con.execute(
            f"SELECT bng_ref, england, wales, scotland FROM read_parquet('{p50}') ORDER BY bng_ref"
        ).fetchall()
        assert rows_50 == [("TQNW", True, False, False)]
    finally:
        con.close()

    with contextlib.closing(sqlite3.connect(workspace.gpkg_path)) as gcon:
        contents = {
            row[0]: row[1:]
            for row in gcon.execute(
                "SELECT table_name, identifier, description FROM gpkg_contents"
            ).fetchall()
        }
    assert contents == {
        "bng_grid_100km": (
            "British National Grid (EPSG:27700, OSGB36) 100km Grid Tiles",
            "British National Grid (EPSG:27700, OSGB36) 100km Grid Tiles across the "
            "Great Britain 12NM extent. Licence: CC-BY-4.0 + OGL-UK-3.0.",
        ),
        "bng_grid_50km": (
            "British National Grid (EPSG:27700, OSGB36) 50km Grid Tiles",
            "British National Grid (EPSG:27700, OSGB36) 50km Grid Tiles across the "
            "Great Britain 12NM extent. Licence: CC-BY-4.0 + OGL-UK-3.0.",
        ),
    }


def test_build_grids_full_extent_emits_unfiltered_bng_rectangle(
    synthetic_grid_env: WorkspacePaths,
) -> None:
    workspace = synthetic_grid_env
    build_grids.main(["--full-extent"], workspace=workspace)

    dist_dir = workspace.dist_dir
    manifest = json.loads(workspace.manifest_path.read_text())
    assert manifest["extent"] == "full"

    con = build_grids.open_duckdb()
    try:
        p100 = dist_dir / "bng_grid_100km.parquet"
        p50 = dist_dir / "bng_grid_50km.parquet"
        _assert_crs_and_schema(con, p100)
        _assert_crs_and_schema(con, p50)

        count_100 = con.execute(f"SELECT COUNT(*) FROM read_parquet('{p100}')").fetchone()
        assert count_100 == (91,)
        count_50 = con.execute(f"SELECT COUNT(*) FROM read_parquet('{p50}')").fetchone()
        assert count_50 == (364,)

        tq = con.execute(
            f"SELECT england, wales, scotland FROM read_parquet('{p100}') WHERE bng_ref = 'TQ'"
        ).fetchone()
        assert tq == (True, False, False)

        ocean = con.execute(
            f"SELECT england, wales, scotland FROM read_parquet('{p100}') WHERE bng_ref IN ('SV', 'HP')"
        ).fetchall()
        assert ocean == [(False, False, False), (False, False, False)]
    finally:
        con.close()
