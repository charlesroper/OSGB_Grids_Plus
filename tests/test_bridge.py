"""Unit and integration tests for the Star Schema bridge engine and subdivide benchmark."""

from __future__ import annotations

import contextlib
import sqlite3
import subprocess
from pathlib import Path

import pytest

import benchmark_subdivide
import build_bridge


def test_load_enrichments_parses_valid_registry(tmp_path: Path):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        """
[[enrichments]]
domain = "country"
name = "GB Countries (Onshore)"
source_type = "gpkg"
source = "data/raw/bdline_gb.gpkg"
layer = "country_region"
raw_parquet = "data/raw/country_region.parquet"
cache_parquet = "data/cache/enrichments/country_subdivided.parquet"
code_column = "Census_Code"
name_column = "Name"
where = "lower(Name) IN ('england', 'wales', 'scotland')"
licence = "OGL v3.0"
""".strip()
        + "\n"
    )

    entries = build_bridge.load_enrichments(toml_path)
    assert len(entries) == 1
    entry = entries[0]
    assert entry.domain == "country"
    assert entry.source_type == "gpkg"
    assert entry.layer == "country_region"
    assert entry.code_column == "Census_Code"
    assert entry.name_column == "Name"
    assert entry.where == "lower(Name) IN ('england', 'wales', 'scotland')"


@pytest.mark.parametrize(
    ("body", "match"),
    [
        (
            '[[enrichments]]\ndomain = "x"\n',
            "missing required",
        ),
        (
            """
[[enrichments]]
domain = "bad"
name = "Bad"
source_type = "shapefile"
source = "a.shp"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "unsupported source_type",
        ),
        (
            """
[[enrichments]]
domain = "dup"
name = "One"
source_type = "parquet"
source = "a.parquet"
raw_parquet = "a.parquet"
cache_parquet = "c1.parquet"
code_column = "code"
name_column = "name"

[[enrichments]]
domain = "dup"
name = "Two"
source_type = "parquet"
source = "b.parquet"
raw_parquet = "b.parquet"
cache_parquet = "c2.parquet"
code_column = "code"
name_column = "name"
""",
            "duplicate domain",
        ),
    ],
)
def test_load_enrichments_rejects_invalid_configs(tmp_path: Path, body: str, match: str):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(body.strip() + "\n")
    with pytest.raises(ValueError, match=match):
        build_bridge.load_enrichments(toml_path)


def test_build_domain_bridge_sliver_filter_coverage_and_offshore(tmp_path: Path):
    con = build_bridge.open_duckdb()
    try:
        grids_dir = tmp_path / "dist"
        grids_dir.mkdir()
        raw_pq = tmp_path / "raw_entities.parquet"
        cache_pq = tmp_path / "cache_entities.parquet"

        # Two adjacent polygons:
        #   ENT_A: x in [0, 1600], y in [0, 1000], plus a 0.5 m^2 sliver jutting into [0, 1] x [1000, 1000.5]
        #   ENT_B: x in [1600, 2000], y in [0, 1000]
        con.execute(f"""
            COPY (
                SELECT 'A01' AS code, 'Alpha' AS label,
                       ST_SetCRS(
                           ST_Union(
                               ST_MakeEnvelope(0, 0, 1600, 1000),
                               ST_MakeEnvelope(0, 1000, 1, 1000.5)
                           ),
                           'EPSG:27700'
                       ) AS geometry
                UNION ALL
                SELECT 'B02' AS code, 'Beta' AS label,
                       ST_SetCRS(ST_MakeEnvelope(1600, 0, 2000, 1000), 'EPSG:27700') AS geometry
            ) TO '{raw_pq}' (FORMAT PARQUET)
        """)

        # 5 synthetic 1km tiles (area = 1,000,000 m^2 each):
        #   T_INTERIOR:   [0, 1000] x [0, 1000]     -> 100% ENT_A
        #   T_SPLIT:      [1000, 2000] x [0, 1000]  -> 60% ENT_A, 40% ENT_B
        #   T_SLIVER:     [0, 1000] x [1000, 2000]  -> 0.5 m^2 overlap with ENT_A (excluded)
        #   T_EDGE_TOUCH: [2000, 3000] x [0, 1000]  -> 1D edge touch with ENT_B (excluded)
        #   T_OFFSHORE:   [5000, 6000] x [0, 1000]  -> disjoint offshore tile (0 rows)
        grid_1km = grids_dir / "bng_grid_1km.parquet"
        con.execute(f"""
            COPY (
                SELECT 'T_INTERIOR' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T_SPLIT' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(1000, 0, 2000, 1000), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T_SLIVER' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 1000, 1000, 2000), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T_EDGE_TOUCH' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(2000, 0, 3000, 1000), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T_OFFSHORE' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(5000, 0, 6000, 1000), 'EPSG:27700') AS geometry
            ) TO '{grid_1km}' (FORMAT PARQUET)
        """)

        enrichment = build_bridge.Enrichment(
            domain="test_admin",
            name="Test Admin",
            source_type="parquet",
            source=raw_pq,
            raw_parquet=raw_pq,
            cache_parquet=cache_pq,
            code_column="code",
            name_column="label",
        )

        out_pq = tmp_path / "bridge.parquet"
        build_bridge.build_bridge_parquet(
            con,
            [enrichment],
            grids_dir=grids_dir,
            output_path=out_pq,
            resolutions=[("1km", 1_000)],
        )

        assert cache_pq.exists()
        cols = [
            r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{out_pq}')").fetchall()
        ]
        assert cols == [
            "bng_ref",
            "resolution",
            "domain",
            "entity_code",
            "entity_name",
            "intersection_area_m2",
            "coverage_pct",
        ]

        rows = con.execute(f"""
            SELECT bng_ref, resolution, domain, entity_code, entity_name,
                   ROUND(intersection_area_m2, 3), ROUND(coverage_pct, 3)
            FROM read_parquet('{out_pq}')
            ORDER BY bng_ref, entity_code
        """).fetchall()
        assert rows == [
            ("T_INTERIOR", "1km", "test_admin", "A01", "Alpha", 1_000_000.0, 100.0),
            ("T_SPLIT", "1km", "test_admin", "A01", "Alpha", 600_000.0, 60.0),
            ("T_SPLIT", "1km", "test_admin", "B02", "Beta", 400_000.0, 40.0),
        ]
    finally:
        con.close()


def _make_sample_gpkg_and_bridge(tmp_path: Path) -> tuple[Path, Path]:
    con = build_bridge.open_duckdb()
    try:
        grid_pq = tmp_path / "grid.parquet"
        bridge_pq = tmp_path / "bridge.parquet"
        gpkg_path = tmp_path / "test.gpkg"

        con.execute(f"""
            COPY (
                SELECT 'TQ38' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(530000, 180000, 540000, 190000), 'EPSG:27700') AS geometry
            ) TO '{grid_pq}' (FORMAT PARQUET)
        """)
        subprocess.run(
            ["terrio", "convert", str(grid_pq), str(gpkg_path), "--nln", "bng_grid_10km"],
            check=True,
        )
        con.execute(f"""
            COPY (
                SELECT 'TQ38' AS bng_ref, '10km' AS resolution, 'country' AS domain,
                       'E92000001' AS entity_code, 'England' AS entity_name,
                       100000000.0 AS intersection_area_m2, 100.0 AS coverage_pct
                UNION ALL
                SELECT 'SO08' AS bng_ref, '10km' AS resolution, 'country' AS domain,
                       'W92000004' AS entity_code, 'Wales' AS entity_name,
                       45000000.0 AS intersection_area_m2, 45.0 AS coverage_pct
            ) TO '{bridge_pq}' (FORMAT PARQUET)
        """)
        return gpkg_path, bridge_pq
    finally:
        con.close()


def test_register_gpkg_attributes_terrio_and_idempotency(tmp_path: Path):
    gpkg_path, bridge_pq = _make_sample_gpkg_and_bridge(tmp_path)

    method1 = build_bridge.register_gpkg_attributes(bridge_pq, gpkg_path)
    method2 = build_bridge.register_gpkg_attributes(bridge_pq, gpkg_path)
    assert method1 == "terrio"
    assert method2 == "terrio"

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


def test_register_gpkg_attributes_sqlite3_fallback(tmp_path: Path, monkeypatch):
    gpkg_path, bridge_pq = _make_sample_gpkg_and_bridge(tmp_path)

    def _fail_terrio(*args, **kwargs):
        raise subprocess.CalledProcessError(1, ["terrio"])

    monkeypatch.setattr(build_bridge.subprocess, "run", _fail_terrio)

    method = build_bridge.register_gpkg_attributes(bridge_pq, gpkg_path)
    assert method == "sqlite3"

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        contents = dict(gcon.execute("SELECT table_name, data_type FROM gpkg_contents").fetchall())
        assert contents["bng_grid_10km"] == "features"
        assert contents["bng_admin_bridge"] == "attributes"
        rows = gcon.execute(
            "SELECT bng_ref, resolution, domain, entity_code, entity_name, intersection_area_m2, coverage_pct "
            "FROM bng_admin_bridge ORDER BY bng_ref"
        ).fetchall()
        assert rows == [
            ("SO08", "10km", "country", "W92000004", "Wales", 45_000_000.0, 45.0),
            ("TQ38", "10km", "country", "E92000001", "England", 100_000_000.0, 100.0),
        ]


def test_benchmark_subdivide_verifies_parity_and_computes_speedup(tmp_path: Path):
    con = build_bridge.open_duckdb()
    try:
        raw_pq = tmp_path / "raw.parquet"
        sub_pq = tmp_path / "sub.parquet"
        grid_pq = tmp_path / "grid.parquet"

        con.execute(f"""
            COPY (
                SELECT 'E92000001' AS Census_Code, 'England' AS Name,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 2000, 2000), 'EPSG:27700') AS geometry
            ) TO '{raw_pq}' (FORMAT PARQUET)
        """)
        con.execute(f"""
            COPY (
                SELECT 'E92000001' AS entity_code, 'England' AS entity_name,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 2000), 'EPSG:27700') AS geom
                UNION ALL
                SELECT 'E92000001' AS entity_code, 'England' AS entity_name,
                       ST_SetCRS(ST_MakeEnvelope(1000, 0, 2000, 2000), 'EPSG:27700') AS geom
            ) TO '{sub_pq}' (FORMAT PARQUET)
        """)
        con.execute(f"""
            COPY (
                SELECT 'T1' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T2' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(500, 500, 1500, 1500), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T3' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(5000, 5000, 6000, 6000), 'EPSG:27700') AS geometry
            ) TO '{grid_pq}' (FORMAT PARQUET)
        """)

        result = benchmark_subdivide.run_benchmark(
            con,
            raw_path=raw_pq,
            subdivided_path=sub_pq,
            grid_path=grid_pq,
            tile_area_m2=1_000_000.0,
        )
        assert result.raw_rows == 2
        assert result.subdivided_rows == 2
        assert result.raw_seconds > 0
        assert result.subdivided_seconds > 0
        assert result.speedup > 0
    finally:
        con.close()
