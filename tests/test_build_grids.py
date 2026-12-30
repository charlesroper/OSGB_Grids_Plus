"""Tests for build_grids.py CLI and --full-extent flag."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

import build_grids
import verify_pipeline
from boundary_snapshots import BoundarySnapshotStore
from pipeline_common import WorkspacePaths, sha256_file


@pytest.fixture
def synthetic_grid_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> WorkspacePaths:
    """Create a minimal synthetic EPSG:27700 boundary cache in TQ and isolate outputs."""
    workspace = WorkspacePaths(tmp_path)
    cache_path = workspace.boundary_cache
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    workspace.raw_meta_path.write_text(
        json.dumps(
            {
                "os_boundary_line": {"api_url": "https://example.test/os"},
                "marine_12nm": {
                    "england": {"name": "England 12NM", "query_url": "https://example.test/england"}
                },
            }
        )
        + "\n"
    )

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
    before = datetime.now(timezone.utc)
    build_grids.main([], workspace=workspace)
    after = datetime.now(timezone.utc)

    dist_dir = workspace.dist_dir
    manifest = json.loads(workspace.manifest_path.read_text())
    assert before <= datetime.fromisoformat(manifest["built_at"]) <= after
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
            built_year = datetime.fromisoformat(manifest["built_at"]).year
            assert f"© Crown copyright and database right {built_year}," in kv["attribution"]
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


def test_build_grids_uses_explicit_timestamp_digest_and_is_deterministic(
    synthetic_grid_env: WorkspacePaths,
) -> None:
    workspace = synthetic_grid_env
    built_at = "2026-11-30T23:45:00+00:00"

    build_grids.main(["--built-at", built_at], workspace=workspace)
    manifest = json.loads(workspace.manifest_path.read_text())
    assert manifest["built_at"] == built_at
    assert manifest["boundary_cache"]["boundary_sources_path"] == str(workspace.raw_meta_path)
    assert manifest["boundary_cache"]["boundary_sources_sha256"] == sha256_file(
        workspace.raw_meta_path
    )
    for layer_meta in manifest["outputs"].values():
        assert "build_seconds" not in layer_meta
        assert "gpkg_append_seconds" not in layer_meta

    con = build_grids.open_duckdb()
    try:
        for layer in ("bng_grid_100km", "bng_grid_50km"):
            kv = dict(_read_kv_metadata(con, workspace.dist_dir / f"{layer}.parquet"))
            assert kv["version"] == "2026.11"
    finally:
        con.close()

    expected_ts = "2026-11-30T23:45:00.000Z"
    with contextlib.closing(sqlite3.connect(workspace.gpkg_path)) as gcon:
        contents_times = {
            row[0] for row in gcon.execute("SELECT last_change FROM gpkg_contents").fetchall()
        }
    assert contents_times == {expected_ts}

    first_manifest = workspace.manifest_path.read_bytes()
    first_gpkg = workspace.gpkg_path.read_bytes()
    build_grids.main(["--built-at", built_at], workspace=workspace)
    assert workspace.manifest_path.read_bytes() == first_manifest
    assert workspace.gpkg_path.read_bytes() == first_gpkg


def test_build_grids_derives_attribution_year_from_built_at(
    synthetic_grid_env: WorkspacePaths,
) -> None:
    workspace = synthetic_grid_env
    built_at = "2027-03-15T12:00:00+00:00"

    build_grids.main(["--built-at", built_at], workspace=workspace)
    con = build_grids.open_duckdb()
    try:
        for layer in ("bng_grid_100km", "bng_grid_50km"):
            kv = dict(_read_kv_metadata(con, workspace.dist_dir / f"{layer}.parquet"))
            assert kv["version"] == "2027.03"
            assert (
                "© Crown copyright and database right 2027, licensed under OGL-UK-3.0."
                in (kv["attribution"])
            )
            assert "2026" not in kv["attribution"]
    finally:
        con.close()

    first_pq = (workspace.dist_dir / "bng_grid_100km.parquet").read_bytes()
    first_gpkg = workspace.gpkg_path.read_bytes()
    build_grids.main(["--built-at", built_at], workspace=workspace)
    assert (workspace.dist_dir / "bng_grid_100km.parquet").read_bytes() == first_pq
    assert workspace.gpkg_path.read_bytes() == first_gpkg


def test_build_grids_preserves_z_and_offset_built_at_spelling(
    synthetic_grid_env: WorkspacePaths,
) -> None:
    workspace = synthetic_grid_env
    z_timestamp = "2026-11-30T23:45:00Z"
    build_grids.main(["--built-at", z_timestamp], workspace=workspace)
    manifest_bytes = workspace.manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes)
    assert manifest["built_at"] == z_timestamp
    con = build_grids.open_duckdb()
    try:
        kv = dict(_read_kv_metadata(con, workspace.dist_dir / "bng_grid_100km.parquet"))
    finally:
        con.close()
    assert kv["version"] == "2026.11"

    build_grids.main(["--built-at", z_timestamp], workspace=workspace)
    assert workspace.manifest_path.read_bytes() == manifest_bytes

    offset_timestamp = "2026-12-01T00:45:00+01:00"
    build_grids.main(["--built-at", offset_timestamp], workspace=workspace)
    manifest = json.loads(workspace.manifest_path.read_text())
    assert manifest["built_at"] == offset_timestamp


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


def test_build_grids_failed_parquet_write_preserves_prior_output(
    synthetic_grid_env: WorkspacePaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace = synthetic_grid_env
    build_grids.main(["--built-at", "2026-11-30T23:45:00Z"], workspace=workspace)

    p50 = workspace.dist_dir / "bng_grid_50km.parquet"
    prior_p50 = p50.read_bytes()
    prior_gpkg = workspace.gpkg_path.read_bytes()
    prior_manifest = workspace.manifest_path.read_bytes()

    real_open = build_grids.open_duckdb

    class _Failing50kmCon:
        def __init__(self) -> None:
            self._con = real_open()
            self._copy_calls = 0

        def execute(self, sql: str, *args, **kwargs):
            if "COPY (" in sql:
                self._copy_calls += 1
                target = Path(sql.split("TO '", 1)[1].split("'", 1)[0])
                if self._copy_calls == 2:
                    assert target != p50
                    target.write_bytes(b"PARTIAL-50KM")
                    raise RuntimeError("simulated grid parquet write failure")
            return self._con.execute(sql, *args, **kwargs)

        def close(self) -> None:
            self._con.close()

    monkeypatch.setattr(build_grids, "open_duckdb", _Failing50kmCon)

    with pytest.raises(RuntimeError, match="simulated grid parquet write failure"):
        build_grids.main(["--built-at", "2027-01-01T00:00:00Z"], workspace=workspace)

    assert p50.read_bytes() == prior_p50
    assert workspace.gpkg_path.read_bytes() == prior_gpkg
    assert workspace.manifest_path.read_bytes() == prior_manifest
    assert [p for p in workspace.base_dir.rglob("*") if ".tmp" in p.name] == []


def test_build_grids_failed_manifest_write_preserves_prior_manifest(
    synthetic_grid_env: WorkspacePaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace = synthetic_grid_env
    build_grids.main(["--built-at", "2026-11-30T23:45:00Z"], workspace=workspace)
    prior_manifest = workspace.manifest_path.read_bytes()

    real_replace = Path.replace

    def _fail_manifest_replace(self: Path, target: Path) -> Path:
        if target == workspace.manifest_path:
            raise OSError("simulated manifest replace failure")
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", _fail_manifest_replace)

    with pytest.raises(OSError, match="simulated manifest replace failure"):
        build_grids.main(["--built-at", "2027-01-01T00:00:00Z"], workspace=workspace)

    assert workspace.manifest_path.read_bytes() == prior_manifest
    assert [p for p in workspace.base_dir.rglob("*") if ".tmp" in p.name] == []
