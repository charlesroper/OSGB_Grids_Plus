"""Unit and integration tests for the Star Schema bridge engine and subdivide benchmark."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import subprocess
import urllib.parse
from pathlib import Path

import pytest

import benchmark_subdivide
import build_bridge


def test_real_enrichments_toml_is_valid():
    repo_toml = Path(__file__).resolve().parent.parent / "enrichments.toml"
    entries = build_bridge.load_enrichments(repo_toml)
    assert {
        "country",
        "county_unitary",
        "itl1",
        "westminster_const",
        "national_park",
        "national_landscape",
    } <= {e.domain for e in entries}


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


def test_load_enrichments_parses_multilayer_gpkg_and_featureserver(tmp_path: Path):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        """
[[enrichments]]
domain = "county_unitary"
name = "Counties and Unitary Authorities"
source_type = "gpkg"
source = "data/raw/bdline_gb.gpkg"
layers = ["county", "district_borough_unitary"]
raw_parquet = "data/raw/county_unitary.parquet"
cache_parquet = "data/cache/enrichments/county_unitary_subdivided.parquet"
code_column = "Census_Code"
name_column = "Name"
where = "Area_Code IN ('CTY', 'UTA', 'MTD', 'LBO')"

[[enrichments]]
domain = "itl1"
name = "ITL1 Regions"
source_type = "featureserver"
source = "https://services1.arcgis.com/example/FeatureServer/0/query"
raw_parquet = "data/raw/itl1.parquet"
cache_parquet = "data/cache/enrichments/itl1_subdivided.parquet"
code_column = "ITL121CD"
name_column = "ITL121NM"
where = "ITL121CD <> 'TLN'"
""".strip()
        + "\n"
    )

    entries = build_bridge.load_enrichments(toml_path)
    assert len(entries) == 2

    ctyua, itl1 = entries
    assert ctyua.gpkg_layers == ("county", "district_borough_unitary")
    assert ctyua.source == "data/raw/bdline_gb.gpkg"

    assert itl1.source_type == "featureserver"
    assert itl1.source == "https://services1.arcgis.com/example/FeatureServer/0/query"
    assert itl1.raw_parquet == Path("data/raw/itl1.parquet")


def test_load_enrichments_parses_composite_sources(tmp_path: Path):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        """
[[enrichments]]
domain = "national_landscape"
name = "National Landscapes & Scottish NSAs"
source_type = "composite"
raw_parquet = "data/raw/national_landscape.parquet"
cache_parquet = "data/cache/enrichments/national_landscape_subdivided.parquet"
licence = "OGL v3.0"

[[enrichments.sources]]
source = "https://services.arcgis.com/example/England_AONB/FeatureServer/0/query"
code_column = "CODE"
name_column = "NAME"
code_prefix = "ENL-"

[[enrichments.sources]]
source = "https://services.arcgis.com/example/Wales_AONB/FeatureServer/0/query"
code_column = "ISIS_ID"
name_column = "AONB_NAME"
where = "AONB_NAME NOT LIKE 'WYE VALLEY%'"
code_prefix = "WNL-"
""".strip()
        + "\n"
    )

    entries = build_bridge.load_enrichments(toml_path)
    assert len(entries) == 1
    entry = entries[0]
    assert entry.domain == "national_landscape"
    assert entry.source_type == "composite"
    assert entry.code_column == "entity_code"
    assert entry.name_column == "entity_name"
    assert len(entry.sources) == 2
    assert entry.sources[0].code_prefix == "ENL-"
    assert entry.sources[0].where is None
    assert entry.sources[1].code_column == "ISIS_ID"
    assert entry.sources[1].where == "AONB_NAME NOT LIKE 'WYE VALLEY%'"
    assert entry.sources[1].code_prefix == "WNL-"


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
        (
            """
[[enrichments]]
domain = "gpkg_no_layer"
name = "Missing layer"
source_type = "gpkg"
source = "a.gpkg"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "requires exactly one of 'layer' or 'layers'",
        ),
        (
            """
[[enrichments]]
domain = "gpkg_both_layers"
name = "Both layer and layers"
source_type = "gpkg"
source = "a.gpkg"
layer = "l1"
layers = ["l1", "l2"]
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "requires exactly one of 'layer' or 'layers'",
        ),
        (
            """
[[enrichments]]
domain = "fs_no_raw"
name = "Missing raw_parquet"
source_type = "featureserver"
source = "https://services1.arcgis.com/example/FeatureServer/0/query"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "requires 'raw_parquet'",
        ),
        (
            """
[[enrichments]]
domain = "fs_bad_url"
name = "Bad URL"
source_type = "featureserver"
source = "data/raw/local.json"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            r"http\(s\)://",
        ),
        (
            """
[[enrichments]]
domain = "comp_no_sources"
name = "Empty Composite"
source_type = "composite"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
""",
            "requires non-empty 'sources'",
        ),
        (
            """
[[enrichments]]
domain = "comp_bad_sub"
name = "Bad Sub-source"
source_type = "composite"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"

[[enrichments.sources]]
source = "local.json"
code_column = "CODE"
name_column = "NAME"
""",
            r"http\(s\)://",
        ),
        (
            """
[[enrichments]]
domain = "comp_missing_col"
name = "Missing Sub-source Field"
source_type = "composite"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"

[[enrichments.sources]]
source = "https://services.arcgis.com/example/FeatureServer/0/query"
code_column = "CODE"
""",
            "missing required fields",
        ),
        (
            """
[[enrichments]]
domain = "comp_top_where"
name = "Top-level Where"
source_type = "composite"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
where = "CODE = '1'"

[[enrichments.sources]]
source = "https://services.arcgis.com/example/FeatureServer/0/query"
code_column = "CODE"
name_column = "NAME"
""",
            "does not support top-level 'where'",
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
            source=str(raw_pq),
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


def test_build_bridge_parquet_reuses_per_domain_cache(tmp_path: Path):
    con = build_bridge.open_duckdb()
    try:
        grids_dir = tmp_path / "dist"
        grids_dir.mkdir()
        bridge_cache = tmp_path / "bridge_cache"
        raw_a = tmp_path / "raw_a.parquet"
        raw_b = tmp_path / "raw_b.parquet"
        grid_1km = grids_dir / "bng_grid_1km.parquet"

        con.execute(f"""
            COPY (
                SELECT 'A01' AS code, 'Alpha' AS label,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
            ) TO '{raw_a}' (FORMAT PARQUET)
        """)
        con.execute(f"""
            COPY (
                SELECT 'B01' AS code, 'Beta' AS label,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
            ) TO '{raw_b}' (FORMAT PARQUET)
        """)
        con.execute(f"""
            COPY (
                SELECT 'T1' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
            ) TO '{grid_1km}' (FORMAT PARQUET)
        """)

        dom_a = build_bridge.Enrichment(
            domain="dom_a",
            name="Domain A",
            source_type="parquet",
            source=str(raw_a),
            raw_parquet=raw_a,
            cache_parquet=tmp_path / "cache_a.parquet",
            code_column="code",
            name_column="label",
        )
        dom_b = build_bridge.Enrichment(
            domain="dom_b",
            name="Domain B",
            source_type="parquet",
            source=str(raw_b),
            raw_parquet=raw_b,
            cache_parquet=tmp_path / "cache_b.parquet",
            code_column="code",
            name_column="label",
        )

        out_pq = tmp_path / "bridge.parquet"
        t1 = build_bridge.build_bridge_parquet(
            con,
            [dom_a],
            grids_dir=grids_dir,
            output_path=out_pq,
            resolutions=[("1km", 1_000)],
            bridge_cache_dir=bridge_cache,
        )
        assert t1["total_rows"] == 1
        cached_a = bridge_cache / "dom_a.parquet"
        assert cached_a.exists()
        mtime_a = cached_a.stat().st_mtime_ns

        # Adding dom_b reuses dom_a's cached bridge rows without re-joining
        t2 = build_bridge.build_bridge_parquet(
            con,
            [dom_a, dom_b],
            grids_dir=grids_dir,
            output_path=out_pq,
            resolutions=[("1km", 1_000)],
            bridge_cache_dir=bridge_cache,
        )
        assert t2["total_rows"] == 2
        assert t2["domains"]["dom_a"]["join_seconds"] == 0.0
        assert cached_a.stat().st_mtime_ns == mtime_a

        # force=True rebuilds the cached per-domain parquet
        t3 = build_bridge.build_bridge_parquet(
            con,
            [dom_a, dom_b],
            grids_dir=grids_dir,
            output_path=out_pq,
            resolutions=[("1km", 1_000)],
            bridge_cache_dir=bridge_cache,
            force=True,
        )
        assert t3["total_rows"] == 2
        assert cached_a.stat().st_mtime_ns > mtime_a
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


def test_register_gpkg_attributes_terrio_and_idempotency(tmp_path: Path):
    gpkg_path, bridge_pq = _make_sample_gpkg_and_bridge(tmp_path)

    method1 = build_bridge.register_gpkg_attributes(bridge_pq, gpkg_path)
    method2 = build_bridge.register_gpkg_attributes(bridge_pq, gpkg_path)
    assert method1 == "terrio"
    assert method2 == "terrio"
    _assert_gpkg_bridge_registered(gpkg_path)


def test_register_gpkg_attributes_sqlite3_fallback(tmp_path: Path, monkeypatch):
    gpkg_path, bridge_pq = _make_sample_gpkg_and_bridge(tmp_path)

    def _fail_terrio(*args, **kwargs):
        raise subprocess.CalledProcessError(1, ["terrio"])

    monkeypatch.setattr(build_bridge.subprocess, "run", _fail_terrio)

    method = build_bridge.register_gpkg_attributes(bridge_pq, gpkg_path)
    assert method == "sqlite3"
    _assert_gpkg_bridge_registered(gpkg_path)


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
        assert result.raw_seconds is not None and result.raw_seconds > 0
        assert result.subdivided_seconds > 0
        assert result.speedup is not None and result.speedup > 0
    finally:
        con.close()


def _assert_epsg_27700_crs(con: build_bridge.duckdb.DuckDBPyConnection, path: Path) -> None:
    geo_row = con.execute(
        f"SELECT decode(value) FROM parquet_kv_metadata('{path}') WHERE decode(key) = 'geo'"
    ).fetchone()
    assert geo_row is not None
    geo_meta = json.loads(geo_row[0])
    crs = geo_meta["columns"][geo_meta["primary_column"]]["crs"]
    assert crs["id"] == {"authority": "EPSG", "code": 27700}


def test_ensure_raw_parquet_multilayer_gpkg(tmp_path: Path):
    con = build_bridge.open_duckdb()
    try:
        gpkg_path = tmp_path / "multi.gpkg"
        pq_a = tmp_path / "a.parquet"
        pq_b = tmp_path / "b.parquet"
        raw_pq = tmp_path / "combined.parquet"

        con.execute(f"""
            COPY (
                SELECT 'E10000003' AS Census_Code, 'Cambridgeshire' AS Name,
                       ST_SetCRS(ST_MakeEnvelope(530000, 250000, 540000, 260000), 'EPSG:27700') AS geometry
            ) TO '{pq_a}' (FORMAT PARQUET)
        """)
        con.execute(f"""
            COPY (
                SELECT 'E09000001' AS Census_Code, 'City of London' AS Name,
                       ST_SetCRS(ST_MakeEnvelope(531000, 180000, 533000, 182000), 'EPSG:27700') AS geometry
            ) TO '{pq_b}' (FORMAT PARQUET)
        """)
        subprocess.run(
            ["terrio", "convert", str(pq_a), str(gpkg_path), "--nln", "layer_a"], check=True
        )
        subprocess.run(
            ["terrio", "convert", str(pq_b), str(gpkg_path), "--append", "--nln", "layer_b"],
            check=True,
        )

        enrichment = build_bridge.Enrichment(
            domain="multi_test",
            name="Multi Test",
            source_type="gpkg",
            source=str(gpkg_path),
            layers=("layer_a", "layer_b"),
            raw_parquet=raw_pq,
            cache_parquet=tmp_path / "cache.parquet",
            code_column="Census_Code",
            name_column="Name",
        )
        out = build_bridge.ensure_raw_parquet(enrichment)
        assert out == raw_pq
        assert raw_pq.exists()

        rows = con.execute(
            f"SELECT Census_Code, Name FROM read_parquet('{raw_pq}') ORDER BY Census_Code"
        ).fetchall()
        assert rows == [("E09000001", "City of London"), ("E10000003", "Cambridgeshire")]
        _assert_epsg_27700_crs(con, raw_pq)
    finally:
        con.close()


class _FakeResponse:
    def __init__(self, payload: bytes):
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def test_ensure_raw_parquet_featureserver_chunked(tmp_path: Path, monkeypatch):
    seen_urls: list[str] = []

    geojson_by_oid = {
        "1": {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"ITL121CD": "TLC", "ITL121NM": "North East (England)"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [400000, 550000],
                                [410000, 550000],
                                [410000, 560000],
                                [400000, 560000],
                                [400000, 550000],
                            ]
                        ],
                    },
                }
            ],
        },
        "2": {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"ITL121CD": "TLI", "ITL121NM": "London"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [520000, 175000],
                                [540000, 175000],
                                [540000, 190000],
                                [520000, 190000],
                                [520000, 175000],
                            ]
                        ],
                    },
                }
            ],
        },
    }

    def _fake_urlopen(url: str, timeout: int = 30):
        seen_urls.append(url)
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        if qs.get("returnIdsOnly") == ["true"]:
            return _FakeResponse(json.dumps({"objectIds": [2, 1]}).encode())
        assert qs.get("outSR") == ["27700"]
        assert qs.get("outFields") == ["ITL121CD,ITL121NM"]
        oid = qs["objectIds"][0]
        return _FakeResponse(json.dumps(geojson_by_oid[oid]).encode())

    monkeypatch.setattr(build_bridge.urllib.request, "urlopen", _fake_urlopen)

    raw_pq = tmp_path / "itl1.parquet"
    cache_pq = tmp_path / "itl1_subdivided.parquet"
    enrichment = build_bridge.Enrichment(
        domain="itl1",
        name="ITL1 Regions",
        source_type="featureserver",
        source="https://services1.arcgis.com/example/FeatureServer/0/query",
        raw_parquet=raw_pq,
        cache_parquet=cache_pq,
        code_column="ITL121CD",
        name_column="ITL121NM",
        where="status = 'active'",
    )
    out = build_bridge.ensure_raw_parquet(enrichment)
    assert out == raw_pq
    assert raw_pq.exists()
    assert len(seen_urls) == 3

    con = build_bridge.open_duckdb()
    try:
        rows = con.execute(
            f"SELECT ITL121CD, ITL121NM FROM read_parquet('{raw_pq}') ORDER BY ITL121CD"
        ).fetchall()
        assert rows == [("TLC", "North East (England)"), ("TLI", "London")]
        _assert_epsg_27700_crs(con, raw_pq)
        cache_meta = build_bridge.ensure_subdivided_cache(con, enrichment)
        assert cache_meta["fragments"] == 2
        _assert_epsg_27700_crs(con, cache_pq)
    finally:
        con.close()


def test_ensure_raw_parquet_composite_featureserver_normalises_and_prefixes(
    tmp_path: Path, monkeypatch
):
    seen_wheres: list[tuple[str, str]] = []

    england_url = "https://services.arcgis.com/example/England_AONB/FeatureServer/0/query"
    scotland_url = "https://maps.gov.scot/example/ProtectedSites/MapServer/3/query"

    geojson_by_source = {
        england_url: {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"CODE": "1", "NAME": "Arnside & Silverdale"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [345000, 475000],
                                [350000, 475000],
                                [350000, 480000],
                                [345000, 480000],
                                [345000, 475000],
                            ]
                        ],
                    },
                }
            ],
        },
        scotland_url: {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"nsacode": 1, "nsaname": "Shetland"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [430000, 1140000],
                                [440000, 1140000],
                                [440000, 1150000],
                                [430000, 1150000],
                                [430000, 1140000],
                            ]
                        ],
                    },
                }
            ],
        },
    }

    def _fake_urlopen(url: str, timeout: int = 30):
        base, _, query = url.partition("?")
        qs = urllib.parse.parse_qs(query)
        if qs.get("returnIdsOnly") == ["true"]:
            seen_wheres.append((base, qs["where"][0]))
            return _FakeResponse(json.dumps({"objectIds": [1]}).encode())
        assert qs.get("outSR") == ["27700"]
        return _FakeResponse(json.dumps(geojson_by_source[base]).encode())

    monkeypatch.setattr(build_bridge.urllib.request, "urlopen", _fake_urlopen)

    raw_pq = tmp_path / "national_landscape.parquet"
    cache_pq = tmp_path / "national_landscape_subdivided.parquet"
    enrichment = build_bridge.Enrichment(
        domain="national_landscape",
        name="National Landscapes & Scottish NSAs",
        source_type="composite",
        source="",
        raw_parquet=raw_pq,
        cache_parquet=cache_pq,
        code_column="entity_code",
        name_column="entity_name",
        sources=(
            build_bridge.CompositeSource(
                source=england_url,
                code_column="CODE",
                name_column="NAME",
                code_prefix="ENL-",
            ),
            build_bridge.CompositeSource(
                source=scotland_url,
                code_column="nsacode",
                name_column="nsaname",
                where="nsacode > 0",
                code_prefix="SNSA-",
            ),
        ),
    )

    out = build_bridge.ensure_raw_parquet(enrichment)
    assert out == raw_pq
    assert raw_pq.exists()
    assert seen_wheres == [(england_url, "1=1"), (scotland_url, "nsacode > 0")]

    con = build_bridge.open_duckdb()
    try:
        rows = con.execute(
            f"SELECT entity_code, entity_name FROM read_parquet('{raw_pq}') ORDER BY entity_code"
        ).fetchall()
        assert rows == [("ENL-1", "Arnside & Silverdale"), ("SNSA-1", "Shetland")]
        _assert_epsg_27700_crs(con, raw_pq)
        cache_meta = build_bridge.ensure_subdivided_cache(con, enrichment)
        assert cache_meta["fragments"] == 2
        _assert_epsg_27700_crs(con, cache_pq)
    finally:
        con.close()


def test_ensure_subdivided_cache_repairs_invalid_multipolygon_before_dump(tmp_path: Path):
    """Invalid MultiPolygons with overlapping enclave rings must not double-count coverage."""
    con = build_bridge.open_duckdb()
    try:
        grids_dir = tmp_path / "dist"
        grids_dir.mkdir()
        raw_pq = tmp_path / "invalid_mp.parquet"
        cache_pq = tmp_path / "invalid_mp_subdivided.parquet"

        # Invalid MultiPolygon: outer 2km x 2km square + overlapping 1km x 1km part
        # (like ArcGIS GeoJSON exports for Eryri / Kent Downs).
        con.execute(f"""
            COPY (
                SELECT 'E1' AS code, 'Overlap Park' AS label,
                       ST_SetCRS(
                           ST_GeomFromText(
                               'MULTIPOLYGON (((0 0, 2000 0, 2000 2000, 0 2000, 0 0)), ((0 0, 1000 0, 1000 1000, 0 1000, 0 0)))'
                           ),
                           'EPSG:27700'
                       ) AS geometry
            ) TO '{raw_pq}' (FORMAT PARQUET)
        """)
        grid_1km = grids_dir / "bng_grid_1km.parquet"
        con.execute(f"""
            COPY (
                SELECT 'T_OVERLAP' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
                UNION ALL
                SELECT 'T_SOLID' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(1000, 1000, 2000, 2000), 'EPSG:27700') AS geometry
            ) TO '{grid_1km}' (FORMAT PARQUET)
        """)

        enrichment = build_bridge.Enrichment(
            domain="overlap_test",
            name="Overlap Test",
            source_type="parquet",
            source=str(raw_pq),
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

        rows = con.execute(
            f"SELECT bng_ref, ROUND(coverage_pct, 3) FROM read_parquet('{out_pq}') ORDER BY bng_ref"
        ).fetchall()
        assert rows == [("T_OVERLAP", 100.0), ("T_SOLID", 100.0)]
    finally:
        con.close()
