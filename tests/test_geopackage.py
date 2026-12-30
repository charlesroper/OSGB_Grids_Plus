"""Tests for the shared atomic GeoPackage packaging builder."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest
import terrio

import geopackage
import verify_pipeline
from geopackage import GeoPackageBuilder, has_attributes_table, table_row_count
from pipeline_common import BRIDGE_INDEX_COLUMNS, DEFAULT_REPO, open_duckdb


@pytest.fixture(scope="module")
def con():
    conn = open_duckdb()
    yield conn
    conn.close()


def _write_grid_layer(con, path: Path) -> None:
    con.execute(f"""
        COPY (
            SELECT 'TQ38' AS bng_ref,
                   ST_SetCRS(ST_MakeEnvelope(530000, 180000, 540000, 190000), 'EPSG:27700') AS geometry
        ) TO '{path}' (FORMAT PARQUET)
    """)


def _write_boundary_layer(con, path: Path) -> None:
    con.execute(f"""
        COPY (
            SELECT '1' AS entity_code, 'West Cornwall' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(130000, 20000, 180000, 50000), 'EPSG:27700') AS geometry
        ) TO '{path}' (FORMAT PARQUET)
    """)


def _write_bridge_parquet(con, path: Path) -> None:
    con.execute(f"""
        COPY (
            SELECT 'TQ38' AS bng_ref, '10km' AS resolution, 'country' AS domain,
                   'E92000001' AS entity_code, 'England' AS entity_name,
                   100000000.0 AS intersection_area_m2, 100.0 AS coverage_pct
            UNION ALL
            SELECT 'SO08' AS bng_ref, '10km' AS resolution, 'country' AS domain,
                   'W92000004' AS entity_code, 'Wales' AS entity_name,
                   45000000.0 AS intersection_area_m2, 45.0 AS coverage_pct
        ) TO '{path}' (FORMAT PARQUET)
    """)


def _assert_gpkg_bridge_registered(gpkg_path: Path) -> None:
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        contents = dict(gcon.execute("SELECT table_name, data_type FROM gpkg_contents").fetchall())
        assert contents["bng_grid_10km"] == "features"
        assert contents["bng_admin_bridge"] == "attributes"
        assert gcon.execute("SELECT COUNT(*) FROM bng_grid_10km").fetchone()[0] == 1
        rows = gcon.execute(
            "SELECT bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct "
            "FROM bng_admin_bridge ORDER BY bng_ref"
        ).fetchall()
        assert rows == [
            ("SO08", "10km", "country", "W92000004", "Wales", 45_000_000.0, 45.0),
            ("TQ38", "10km", "country", "E92000001", "England", 100_000_000.0, 100.0),
        ]
        verify_pipeline.check_gpkg_bridge_indexes(gcon)


def test_builder_uses_explicit_timestamp_for_deterministic_bytes(con, tmp_path: Path):
    grid_pq = tmp_path / "grid.parquet"
    bridge_pq = tmp_path / "bridge.parquet"
    _write_grid_layer(con, grid_pq)
    _write_bridge_parquet(con, bridge_pq)
    built_at = datetime(2026, 11, 30, 23, 45, tzinfo=timezone.utc)
    expected_ts = "2026-11-30T23:45:00.000Z"

    def _build(filename: str) -> Path:
        gpkg_path = tmp_path / filename
        with GeoPackageBuilder(gpkg_path, built_at=built_at) as pkg:
            pkg.add_layer(grid_pq, "bng_grid_10km")
            pkg.add_attributes(
                bridge_pq,
                "bng_admin_bridge",
                index_columns=BRIDGE_INDEX_COLUMNS,
            )
            pkg.set_metadata({"title": "Test GeoPackage", "version": "2026.11"})
        return gpkg_path

    first = _build("first.gpkg")
    second = _build("second.gpkg")
    assert first.read_bytes() == second.read_bytes()
    with contextlib.closing(sqlite3.connect(first)) as gcon:
        contents_times = {
            row[0] for row in gcon.execute("SELECT last_change FROM gpkg_contents").fetchall()
        }
        ref_time = gcon.execute("SELECT timestamp FROM gpkg_metadata_reference").fetchone()[0]
    assert contents_times == {expected_ts}
    assert ref_time == expected_ts
    assert terrio.validate_gpkg(first)["valid"]


def test_builder_appends_layers_and_replaces_atomically(con, tmp_path: Path):
    layer1 = tmp_path / "grid1.parquet"
    layer2 = tmp_path / "grid2.parquet"
    _write_grid_layer(con, layer1)
    _write_grid_layer(con, layer2)
    gpkg_path = tmp_path / "out.gpkg"

    with GeoPackageBuilder(gpkg_path) as pkg:
        pkg.add_layer(layer1, "bng_grid_10km")
        pkg.add_layer(layer2, "bng_grid_5km")

    assert not gpkg_path.with_suffix(".tmp.gpkg").exists()
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        contents = dict(gcon.execute("SELECT table_name, data_type FROM gpkg_contents").fetchall())
        assert contents == {"bng_grid_10km": "features", "bng_grid_5km": "features"}
        assert gcon.execute("SELECT COUNT(*) FROM bng_grid_10km").fetchone()[0] == 1
        assert gcon.execute("SELECT COUNT(*) FROM bng_grid_5km").fetchone()[0] == 1

    original = gpkg_path.read_bytes()
    with pytest.raises(RuntimeError, match="boom"):
        with GeoPackageBuilder(gpkg_path) as pkg:
            pkg.add_layer(layer1, "bng_grid_10km")
            raise RuntimeError("boom")
    assert gpkg_path.read_bytes() == original
    assert not gpkg_path.with_suffix(".tmp.gpkg").exists()


def test_builder_preserve_existing_updates_copy(con, tmp_path: Path):
    grid_pq = tmp_path / "grid.parquet"
    bridge_pq = tmp_path / "bridge.parquet"
    _write_grid_layer(con, grid_pq)
    _write_bridge_parquet(con, bridge_pq)
    gpkg_path = tmp_path / "test.gpkg"

    with GeoPackageBuilder(gpkg_path) as pkg:
        pkg.add_layer(grid_pq, "bng_grid_10km")

    for _ in range(2):
        with GeoPackageBuilder(gpkg_path, preserve_existing=True) as pkg:
            method = pkg.add_attributes(
                bridge_pq,
                "bng_admin_bridge",
                index_columns=BRIDGE_INDEX_COLUMNS,
            )
        assert method == "terrio"
        _assert_gpkg_bridge_registered(gpkg_path)

    assert has_attributes_table(gpkg_path, "bng_admin_bridge")
    assert not has_attributes_table(gpkg_path, "bng_grid_10km")
    assert table_row_count(gpkg_path, "bng_grid_10km") == 1
    assert table_row_count(gpkg_path, "bng_admin_bridge") == 2

    original = gpkg_path.read_bytes()
    with pytest.raises(RuntimeError, match="boom"):
        with GeoPackageBuilder(gpkg_path, preserve_existing=True) as pkg:
            pkg.set_metadata({"title": "broken"})
            raise RuntimeError("boom")
    assert gpkg_path.read_bytes() == original
    assert not gpkg_path.with_suffix(".tmp.gpkg").exists()

    with pytest.raises(FileNotFoundError):
        with GeoPackageBuilder(tmp_path / "missing.gpkg", preserve_existing=True):
            pass


def test_add_attributes_sqlite3_fallback(con, tmp_path: Path, monkeypatch):
    grid_pq = tmp_path / "grid.parquet"
    bridge_pq = tmp_path / "bridge.parquet"
    _write_grid_layer(con, grid_pq)
    _write_bridge_parquet(con, bridge_pq)
    gpkg_path = tmp_path / "test.gpkg"

    with GeoPackageBuilder(gpkg_path) as pkg:
        pkg.add_layer(grid_pq, "bng_grid_10km")

    def _fail_terrio(*args, **kwargs):
        raise terrio.InvalidArgumentError("terrio failed")

    monkeypatch.setattr(geopackage.terrio, "convert", _fail_terrio)

    # Force one row per batch and observe real reads and writes. Fetching
    # every batch before the first insert would still retain the whole table.
    events = []
    fetchmany = type(con).fetchmany
    connect = sqlite3.connect

    def read_batch(cursor, size):
        assert size == 1
        rows = fetchmany(cursor, size)
        if rows:
            events.append("read")
        return rows

    def trace(sql):
        if sql.startswith(("BEGIN", "COMMIT")):
            events.append(sql.split()[0])
        elif sql.startswith('INSERT INTO "bng_admin_bridge"'):
            events.append("insert")

    def traced_connect(path):
        db = connect(path)
        db.set_trace_callback(trace)
        return db

    monkeypatch.setattr(geopackage, "_ATTRIBUTE_BATCH_SIZE", 1, raising=False)
    monkeypatch.setattr(type(con), "fetchmany", read_batch)
    monkeypatch.setattr(sqlite3, "connect", traced_connect)

    built_at = datetime(2026, 11, 30, 23, 45, tzinfo=timezone.utc)
    with GeoPackageBuilder(gpkg_path, preserve_existing=True, built_at=built_at) as pkg:
        method = pkg.add_attributes(
            bridge_pq,
            "bng_admin_bridge",
            index_columns=BRIDGE_INDEX_COLUMNS,
        )
    assert method == "sqlite3"
    assert events == ["BEGIN", "read", "insert", "read", "insert", "COMMIT"]
    with contextlib.closing(connect(gpkg_path)) as db:
        columns = db.execute("PRAGMA table_info(bng_admin_bridge)")
        assert [(row[1], row[2]) for row in columns] == [
            ("fid", "INTEGER"),
            ("bng_ref", "TEXT"),
            ("resolution", "TEXT"),
            ("domain", "TEXT"),
            ("entity_code", "TEXT"),
            ("entity_name", "TEXT"),
            ("intersection_area_m2", "REAL"),
            ("coverage_pct", "REAL"),
        ]
    _assert_gpkg_bridge_registered(gpkg_path)
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        last_change = gcon.execute(
            "SELECT last_change FROM gpkg_contents WHERE table_name = 'bng_admin_bridge'"
        ).fetchone()[0]
    assert last_change == "2026-11-30T23:45:00.000Z"


def test_add_attributes_sqlite3_fallback_when_terrio_marks_features(
    con, tmp_path: Path, monkeypatch
):
    grid_pq = tmp_path / "grid.parquet"
    bridge_pq = tmp_path / "bridge.parquet"
    _write_grid_layer(con, grid_pq)
    _write_bridge_parquet(con, bridge_pq)
    gpkg_path = tmp_path / "test.gpkg"

    with GeoPackageBuilder(gpkg_path) as pkg:
        pkg.add_layer(grid_pq, "bng_grid_10km")

    real_convert = terrio.convert

    def _wrong_data_type(src, dst, **kwargs):
        real_convert(src, dst, **kwargs)
        with contextlib.closing(sqlite3.connect(dst)) as gcon:
            gcon.execute(
                "UPDATE gpkg_contents SET data_type = 'features' WHERE table_name = ?",
                [kwargs["nln"]],
            )
            gcon.commit()

    monkeypatch.setattr(geopackage.terrio, "convert", _wrong_data_type)

    with GeoPackageBuilder(gpkg_path, preserve_existing=True) as pkg:
        method = pkg.add_attributes(
            bridge_pq,
            "bng_admin_bridge",
            index_columns=BRIDGE_INDEX_COLUMNS,
        )
    assert method == "sqlite3"
    _assert_gpkg_bridge_registered(gpkg_path)


def test_set_contents_metadata_and_read_helpers(con, tmp_path: Path):
    boundaries_pq = tmp_path / "vice_county.parquet"
    bridge_pq = tmp_path / "bridge.parquet"
    _write_boundary_layer(con, boundaries_pq)
    _write_bridge_parquet(con, bridge_pq)
    gpkg_path = tmp_path / "vice_county.gpkg"

    with GeoPackageBuilder(gpkg_path) as pkg:
        pkg.add_layer(boundaries_pq, "vice_county", geometry_type="PROMOTE_TO_MULTI")
        method = pkg.add_attributes(
            bridge_pq,
            "bng_admin_bridge_vice_county",
            index_columns=("bng_ref", "resolution", "entity_code"),
        )
        assert pkg.row_count("vice_county") == 1
        assert pkg.row_count("bng_admin_bridge_vice_county") == 2
        pkg.set_contents("vice_county", identifier="VC id", description="VC desc")
        pkg.set_contents(
            "bng_admin_bridge_vice_county",
            identifier="Bridge id",
            description="Bridge desc",
        )
        pkg.set_metadata(
            {
                "title": "Test GeoPackage",
                "licence": "GPL-3.0-only",
                "source": "https://example.test/vice_county.shp",
            }
        )

    assert method in ("terrio", "sqlite3")
    assert has_attributes_table(gpkg_path, "bng_admin_bridge_vice_county")
    assert not has_attributes_table(gpkg_path, "vice_county")
    assert table_row_count(gpkg_path, "vice_county") == 1
    assert table_row_count(gpkg_path, "bng_admin_bridge_vice_county") == 2

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        contents = {
            row[0]: row[1:]
            for row in gcon.execute(
                "SELECT table_name, identifier, description FROM gpkg_contents"
            ).fetchall()
        }
        assert contents["vice_county"] == ("VC id", "VC desc")
        assert contents["bng_admin_bridge_vice_county"] == ("Bridge id", "Bridge desc")

        md_rows = gcon.execute(
            """
            SELECT r.reference_scope, m.md_scope, m.md_standard_uri, m.mime_type, m.metadata
            FROM gpkg_metadata_reference r
            JOIN gpkg_metadata m ON r.md_file_id = m.id
            """
        ).fetchall()
        assert len(md_rows) == 1
        scope, md_scope, standard_uri, mime_type, raw_md = md_rows[0]
        assert scope == "geopackage"
        assert md_scope == "dataset"
        assert standard_uri == f"https://github.com/{DEFAULT_REPO}"
        assert mime_type == "application/json"
        assert json.loads(raw_md) == {
            "title": "Test GeoPackage",
            "licence": "GPL-3.0-only",
            "source": "https://example.test/vice_county.shp",
        }

        ext = gcon.execute(
            "SELECT table_name, definition, scope FROM gpkg_extensions "
            "WHERE extension_name = 'gpkg_metadata' ORDER BY table_name"
        ).fetchall()
        assert ext == [
            (
                "gpkg_metadata",
                "http://www.geopackage.org/spec120/#extension_metadata",
                "read-write",
            ),
            (
                "gpkg_metadata_reference",
                "http://www.geopackage.org/spec120/#extension_metadata",
                "read-write",
            ),
        ]
    assert terrio.validate_gpkg(gpkg_path)["valid"]
