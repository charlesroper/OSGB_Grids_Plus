"""Seam 1 unit and integration tests for standalone enrichment ingestion (`fetch_enrichments.py`)."""

from __future__ import annotations

import hashlib
import io
import json
import math
import subprocess
import urllib.error
import urllib.parse
from pathlib import Path

import pytest
import terrio

import fetch_enrichments


@pytest.fixture(scope="module")
def con():
    conn = fetch_enrichments.open_duckdb()
    yield conn
    conn.close()


def _assert_epsg_27700_crs(con, path: Path) -> None:
    geo_row = con.execute(
        f"SELECT decode(value) FROM parquet_kv_metadata('{path}') WHERE decode(key) = 'geo'"
    ).fetchone()
    assert geo_row is not None
    geo_meta = json.loads(geo_row[0])
    crs = geo_meta["columns"][geo_meta["primary_column"]]["crs"]
    assert crs["id"] == {"authority": "EPSG", "code": 27700}


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_real_enrichments_toml_passes_strict_validation():
    repo_toml = Path(__file__).resolve().parent.parent / "enrichments.toml"
    entries = fetch_enrichments.load_enrichments(repo_toml)
    assert [e.domain for e in entries] == [
        "country",
        "county_unitary",
        "itl1",
        "westminster_const",
        "national_park",
        "national_landscape",
        "vice_county",
    ]
    for entry in entries:
        if entry.licence == "OGL v3.0":
            assert entry.attribution == fetch_enrichments.DEFAULT_OGL_ATTRIBUTION
        else:
            assert entry.attribution
        assert entry.intact_parquet == entry.cache_parquet.parent / f"{entry.domain}.parquet"


def test_load_enrichments_parses_custom_attribution(tmp_path: Path):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        """
[[enrichments]]
domain = "custom"
name = "Custom Domain"
source_type = "parquet"
source = "data/raw/custom.parquet"
cache_parquet = "data/cache/enrichments/custom_subdivided.parquet"
code_column = "code"
name_column = "name"
licence = "OGL v3.0"
attribution = "Contains Ordnance Survey data (c) Crown copyright."
""".strip()
        + "\n"
    )
    entries = fetch_enrichments.load_enrichments(toml_path)
    assert len(entries) == 1
    assert entries[0].attribution == "Contains Ordnance Survey data (c) Crown copyright."
    assert entries[0].intact_parquet == Path("data/cache/enrichments/custom.parquet")


def test_load_enrichments_parses_shapefile_entry(tmp_path: Path):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        """
[[enrichments]]
domain = "vice_county"
name = "Watsonian Vice-Counties (BRC / NBN MLWM)"
source_type = "shapefile"
source = "https://raw.githubusercontent.com/BiologicalRecordsCentre/vice-counties/7f5da04052ea5179e8b24bec896eebe7dd368db3/MLWM/County_Coastal_Terrestrial_region.shp"
raw_parquet = "data/raw/vice_county.parquet"
cache_parquet = "data/cache/enrichments/vice_county_subdivided.parquet"
code_column = "VCNUMBER"
name_column = "VCNAME"
where = "VCNUMBER <> 71"
licence = "GPL-3.0"
attribution = "Watsonian Vice-County boundaries maintained by BRC (GPL-3.0)."
""".strip()
        + "\n"
    )
    entries = fetch_enrichments.load_enrichments(toml_path)
    assert len(entries) == 1
    vc = entries[0]
    assert vc.domain == "vice_county"
    assert vc.source_type == "shapefile"
    assert vc.source.endswith(".shp")
    assert vc.raw_parquet == Path("data/raw/vice_county.parquet")
    assert vc.cache_parquet == Path("data/cache/enrichments/vice_county_subdivided.parquet")
    assert vc.code_column == "VCNUMBER"
    assert vc.name_column == "VCNAME"
    assert vc.where == "VCNUMBER <> 71"
    assert vc.licence == "GPL-3.0"
    assert vc.attribution == "Watsonian Vice-County boundaries maintained by BRC (GPL-3.0)."


@pytest.mark.parametrize(
    ("body", "match"),
    [
        (
            """
[[enrichments]]
domain = "bad_gpkg_key"
name = "Bad GPKG Key"
source_type = "gpkg"
source = "a.gpkg"
layer = "l1"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
code_prefix = "BAD-"
""",
            "unsupported keys: \\['code_prefix'\\]",
        ),
        (
            """
[[enrichments]]
domain = "bad_fs_layer"
name = "FeatureServer With Layer"
source_type = "featureserver"
source = "https://services1.arcgis.com/example/FeatureServer/0/query"
layer = "should_not_exist"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "unsupported keys: \\['layer'\\]",
        ),
        (
            """
[[enrichments]]
domain = "bad_pq_layers"
name = "Parquet With Layers"
source_type = "parquet"
source = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
layers = ["l1"]
""",
            "unsupported keys: \\['layers'\\]",
        ),
        (
            """
[[enrichments]]
domain = "bad_comp_source"
name = "Composite With Top Source"
source_type = "composite"
source = "https://example.com"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"

[[enrichments.sources]]
source = "https://services.arcgis.com/example/FeatureServer/0/query"
code_column = "CODE"
name_column = "NAME"
""",
            "unsupported keys: \\['source'\\]",
        ),
        (
            """
[[enrichments]]
domain = "bad_sub_key"
name = "Composite Sub-source Unsupported Key"
source_type = "composite"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"

[[enrichments.sources]]
source = "https://services.arcgis.com/example/FeatureServer/0/query"
code_column = "CODE"
name_column = "NAME"
licence = "OGL v3.0"
""",
            "sources\\[0\\] has unsupported keys: \\['licence'\\]",
        ),
        (
            """
[[enrichments]]
domain = "bad_shp_key"
name = "Shapefile With Layer"
source_type = "shapefile"
source = "https://example.com/layer.shp"
layer = "should_not_exist"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "unsupported keys: \\['layer'\\]",
        ),
        (
            """
[[enrichments]]
domain = "bad_shp_ext"
name = "Shapefile Without .shp"
source_type = "shapefile"
source = "https://example.com/layer.geojson"
raw_parquet = "a.parquet"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "source_type='shapefile' requires a \\.shp path or URL",
        ),
        (
            """
[[enrichments]]
domain = "bad_shp_raw"
name = "Shapefile Without raw_parquet"
source_type = "shapefile"
source = "https://example.com/layer.shp"
cache_parquet = "c.parquet"
code_column = "code"
name_column = "name"
""",
            "source_type='shapefile' requires 'raw_parquet'",
        ),
    ],
)
def test_load_enrichments_rejects_unsupported_or_mismatched_keys(
    tmp_path: Path, body: str, match: str
):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(body.strip() + "\n")
    with pytest.raises(ValueError, match=match):
        fetch_enrichments.load_enrichments(toml_path)


def test_ingest_single_and_multilayer_gpkg_builds_dual_snapshots_and_index(con, tmp_path: Path):
    gpkg_path = tmp_path / "bdline.gpkg"
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"

    # Build a >256-vertex polygon (360-vertex circle) for layer_single to exercise subdivision
    pts = ", ".join(
        f"{400000 + 5000 * math.cos(2 * math.pi * i / 360):.2f} "
        f"{300000 + 5000 * math.sin(2 * math.pi * i / 360):.2f}"
        for i in range(360)
    )
    first_pt = f"{400000 + 5000:.2f} {300000:.2f}"
    single_wkt = f"POLYGON (({pts}, {first_pt}))"

    pq_single = tmp_path / "src_single.parquet"
    pq_layer_a = tmp_path / "src_a.parquet"
    pq_layer_b = tmp_path / "src_b.parquet"

    con.execute(
        f"""
        COPY (
            SELECT 'E92000001' AS Census_Code, 'England' AS Name,
                   ST_SetCRS(ST_GeomFromText('{single_wkt}'), 'EPSG:27700') AS geometry
            UNION ALL
            SELECT 'X99999999' AS Census_Code, 'ExcludeMe' AS Name,
                   ST_SetCRS(ST_MakeEnvelope(100000, 100000, 110000, 110000), 'EPSG:27700') AS geometry
        ) TO '{pq_single}' (FORMAT PARQUET)
        """
    )
    con.execute(f"""
        COPY (
            SELECT 'E10000003' AS Census_Code, 'Cambridgeshire' AS Name, 'CTY' AS Area_Code,
                   ST_SetCRS(ST_MakeEnvelope(530000, 250000, 540000, 260000), 'EPSG:27700') AS geometry
            UNION ALL
            SELECT 'E07000008' AS Census_Code, 'Cambridge' AS Name, 'DIS' AS Area_Code,
                   ST_SetCRS(ST_MakeEnvelope(540000, 250000, 550000, 260000), 'EPSG:27700') AS geometry
        ) TO '{pq_layer_a}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'E09000001' AS Census_Code, 'City of London' AS Name, 'LBO' AS Area_Code,
                   ST_SetCRS(ST_MakeEnvelope(531000, 180000, 533000, 182000), 'EPSG:27700') AS geometry
        ) TO '{pq_layer_b}' (FORMAT PARQUET)
    """)

    terrio.convert(str(pq_single), str(gpkg_path), nln="country_region")
    terrio.convert(str(pq_layer_a), str(gpkg_path), append=True, nln="county")
    terrio.convert(str(pq_layer_b), str(gpkg_path), append=True, nln="district_borough_unitary")

    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        f"""
[[enrichments]]
domain = "country"
name = "GB Countries"
source_type = "gpkg"
source = "{gpkg_path}"
layer = "country_region"
raw_parquet = "{tmp_path / "raw_country.parquet"}"
cache_parquet = "{snapshots_dir / "country_subdivided.parquet"}"
code_column = "Census_Code"
name_column = "Name"
where = "lower(Name) = 'england'"
licence = "OGL v3.0"

[[enrichments]]
domain = "county_unitary"
name = "Upper-Tier Authorities"
source_type = "gpkg"
source = "{gpkg_path}"
layers = ["county", "district_borough_unitary"]
raw_parquet = "{tmp_path / "raw_ctyua.parquet"}"
cache_parquet = "{snapshots_dir / "county_unitary_subdivided.parquet"}"
code_column = "Census_Code"
name_column = "Name"
where = "Area_Code IN ('CTY', 'LBO')"
licence = "OGL v3.0"
""".strip()
        + "\n"
    )

    enrichments = fetch_enrichments.load_enrichments(toml_path)
    index = fetch_enrichments.ingest_enrichments(enrichments, snapshots_index_path=index_path)

    assert index_path.exists()
    persisted = json.loads(index_path.read_text())
    assert persisted == index
    assert set(index["domains"]) == {"country", "county_unitary"}

    for domain, expected_entities in [
        ("country", [("E92000001", "England")]),
        ("county_unitary", [("E09000001", "City of London"), ("E10000003", "Cambridgeshire")]),
    ]:
        intact_pq = snapshots_dir / f"{domain}.parquet"
        sub_pq = snapshots_dir / f"{domain}_subdivided.parquet"
        assert intact_pq.exists()
        assert sub_pq.exists()

        _assert_epsg_27700_crs(con, intact_pq)
        _assert_epsg_27700_crs(con, sub_pq)

        intact_cols = [
            r[0]
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{intact_pq}')").fetchall()
        ]
        assert intact_cols == ["entity_code", "entity_name", "geometry"]

        intact_rows = con.execute(
            f"SELECT entity_code, entity_name FROM read_parquet('{intact_pq}') ORDER BY entity_code"
        ).fetchall()
        assert intact_rows == expected_entities

        sub_stats = con.execute(
            f"SELECT COUNT(*), MAX(ST_NPoints(geom)) FROM read_parquet('{sub_pq}')"
        ).fetchone()
        assert sub_stats is not None
        frags, max_verts = sub_stats
        assert frags >= len(expected_entities)
        assert max_verts <= 256

        entry = index["domains"][domain]
        assert entry["licence"] == "OGL v3.0"
        assert entry["attribution"] == fetch_enrichments.DEFAULT_OGL_ATTRIBUTION
        assert entry["entity_count"] == len(expected_entities)
        assert entry["fragments"] == frags
        assert entry["max_vertices"] == max_verts
        assert entry["fetched_at"].endswith("+00:00") or entry["fetched_at"].endswith("Z")
        assert entry["intact"]["filename"] == f"{domain}.parquet"
        assert entry["intact"]["size_bytes"] == intact_pq.stat().st_size
        assert entry["intact"]["sha256"] == _sha256(intact_pq)
        assert entry["subdivided"]["filename"] == f"{domain}_subdivided.parquet"
        assert entry["subdivided"]["size_bytes"] == sub_pq.stat().st_size
        assert entry["subdivided"]["sha256"] == _sha256(sub_pq)

    # Verify multi-ring/subdivided Hilbert ordering on country_subdivided
    hilbert_vals = [
        r[0]
        for r in con.execute(
            f"""
            SELECT ST_Hilbert(geom, {fetch_enrichments.BNG_BOUNDS_SQL})
            FROM read_parquet('{snapshots_dir / "country_subdivided.parquet"}')
            """
        ).fetchall()
    ]
    assert hilbert_vals == sorted(hilbert_vals)
    assert index["domains"]["country"]["fragments"] > 1


class _FakeResponse:
    def __init__(self, payload: bytes):
        self._buf = io.BytesIO(payload)

    def read(self, size: int = -1) -> bytes:
        return self._buf.read(size)

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def test_ingest_featureserver_and_composite_builds_dual_snapshots_and_provenance(
    con, tmp_path: Path, monkeypatch
):
    itl1_url = "https://services1.arcgis.com/example/ITL1/FeatureServer/0/query"
    england_url = "https://services.arcgis.com/example/England_AONB/FeatureServer/0/query"
    scotland_url = "https://maps.gov.scot/example/ProtectedSites/MapServer/3/query"

    def _poly(x0: float, y0: float, x1: float, y1: float) -> dict:
        return {
            "type": "Polygon",
            "coordinates": [[[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]],
        }

    geojson_by_url_oid = {
        (itl1_url, "1"): {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"ITL121CD": "TLC", "ITL121NM": "North East (England)"},
                    "geometry": _poly(400000, 550000, 410000, 560000),
                }
            ],
        },
        (itl1_url, "2"): {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"ITL121CD": "TLI", "ITL121NM": "London"},
                    "geometry": _poly(520000, 175000, 540000, 190000),
                }
            ],
        },
        (england_url, "1"): {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"CODE": "1", "NAME": "Arnside & Silverdale"},
                    "geometry": _poly(345000, 475000, 350000, 480000),
                }
            ],
        },
        (scotland_url, "1"): {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"nsacode": 1, "nsaname": "Shetland"},
                    "geometry": _poly(430000, 1140000, 440000, 1150000),
                }
            ],
        },
    }
    oids_by_url = {
        itl1_url: [2, 1],
        england_url: [1],
        scotland_url: [1],
    }
    seen_wheres: list[tuple[str, str]] = []

    def _fake_urlopen(url: str, timeout: int = 30):
        base, _, query = url.partition("?")
        qs = urllib.parse.parse_qs(query)
        if qs.get("returnIdsOnly") == ["true"]:
            seen_wheres.append((base, qs["where"][0]))
            return _FakeResponse(json.dumps({"objectIds": oids_by_url[base]}).encode())
        assert qs.get("outSR") == ["27700"]
        oid = qs["objectIds"][0]
        return _FakeResponse(json.dumps(geojson_by_url_oid[(base, oid)]).encode())

    monkeypatch.setattr(fetch_enrichments.urllib.request, "urlopen", _fake_urlopen)

    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        f"""
[[enrichments]]
domain = "itl1"
name = "ITL1 Regions"
source_type = "featureserver"
source = "{itl1_url}"
raw_parquet = "{tmp_path / "raw_itl1.parquet"}"
cache_parquet = "{snapshots_dir / "itl1_subdivided.parquet"}"
code_column = "ITL121CD"
name_column = "ITL121NM"
where = "ITL121CD <> 'TLN'"

[[enrichments]]
domain = "national_landscape"
name = "National Landscapes & Scottish NSAs"
source_type = "composite"
raw_parquet = "{tmp_path / "raw_nl.parquet"}"
cache_parquet = "{snapshots_dir / "national_landscape_subdivided.parquet"}"

[[enrichments.sources]]
source = "{england_url}"
code_column = "CODE"
name_column = "NAME"
code_prefix = "ENL-"

[[enrichments.sources]]
source = "{scotland_url}"
code_column = "nsacode"
name_column = "nsaname"
where = "nsacode > 0"
code_prefix = "SNSA-"
""".strip()
        + "\n"
    )

    enrichments = fetch_enrichments.load_enrichments(toml_path)
    index = fetch_enrichments.ingest_enrichments(enrichments, snapshots_index_path=index_path)

    assert seen_wheres == [
        (itl1_url, "ITL121CD <> 'TLN'"),
        (england_url, "1=1"),
        (scotland_url, "nsacode > 0"),
    ]
    assert index["domains"]["itl1"]["entity_count"] == 2
    assert index["domains"]["itl1"]["sources"] == [
        {"source": itl1_url, "where": "ITL121CD <> 'TLN'"}
    ]
    assert index["domains"]["national_landscape"]["entity_count"] == 2
    assert index["domains"]["national_landscape"]["sources"] == [
        {"source": england_url, "code_prefix": "ENL-"},
        {"source": scotland_url, "where": "nsacode > 0", "code_prefix": "SNSA-"},
    ]

    itl1_rows = con.execute(
        f"SELECT entity_code, entity_name FROM read_parquet('{snapshots_dir / 'itl1.parquet'}') ORDER BY entity_code"
    ).fetchall()
    assert itl1_rows == [("TLC", "North East (England)"), ("TLI", "London")]
    nl_rows = con.execute(
        f"SELECT entity_code, entity_name FROM read_parquet('{snapshots_dir / 'national_landscape.parquet'}') ORDER BY entity_code"
    ).fetchall()
    assert nl_rows == [("ENL-1", "Arnside & Silverdale"), ("SNSA-1", "Shetland")]
    _assert_epsg_27700_crs(con, snapshots_dir / "itl1.parquet")
    _assert_epsg_27700_crs(con, snapshots_dir / "itl1_subdivided.parquet")
    _assert_epsg_27700_crs(con, snapshots_dir / "national_landscape.parquet")
    _assert_epsg_27700_crs(con, snapshots_dir / "national_landscape_subdivided.parquet")


def test_ingest_remote_shapefile_downloads_sidecars_and_filters_where(
    con, tmp_path: Path, monkeypatch
):
    src_pq = tmp_path / "vc_src.parquet"
    shp_dir = tmp_path / "remote_shp"
    shp_dir.mkdir()
    shp_path = shp_dir / "County_Coastal_Terrestrial_region.shp"
    con.execute(f"""
        COPY (
            SELECT 21 AS VCNUMBER, 'Middlesex' AS VCNAME,
                   ST_SetCRS(ST_MakeEnvelope(520000, 180000, 535000, 195000), 'EPSG:27700') AS geometry
            UNION ALL
            SELECT 71 AS VCNUMBER, 'Isle of Man' AS VCNAME,
                   ST_SetCRS(ST_MakeEnvelope(220000, 470000, 240000, 490000), 'EPSG:27700') AS geometry
        ) TO '{src_pq}' (FORMAT PARQUET)
    """)
    terrio.convert(str(src_pq), str(shp_path))

    base_url = "https://raw.githubusercontent.com/BiologicalRecordsCentre/vice-counties/deadbeef/MLWM/County_Coastal_Terrestrial_region"
    sidecars = {
        f"{base_url}{ext}": shp_path.with_suffix(ext).read_bytes()
        for ext in (".shp", ".shx", ".dbf", ".prj")
    }
    fetched_urls: list[str] = []

    def fake_urlopen(url: str, timeout: int = 30) -> _FakeResponse:
        fetched_urls.append(url)
        if url in sidecars:
            return _FakeResponse(sidecars[url])
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(fetch_enrichments.urllib.request, "urlopen", fake_urlopen)

    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        f"""
[[enrichments]]
domain = "vice_county"
name = "Watsonian Vice-Counties (BRC / NBN MLWM)"
source_type = "shapefile"
source = "{base_url}.shp"
raw_parquet = "{tmp_path / "raw_vc.parquet"}"
cache_parquet = "{snapshots_dir / "vice_county_subdivided.parquet"}"
code_column = "VCNUMBER"
name_column = "VCNAME"
where = "VCNUMBER <> 71"
licence = "GPL-3.0"
attribution = "Watsonian Vice-County boundaries maintained by BRC (GPL-3.0)."
""".strip()
        + "\n"
    )

    enrichments = fetch_enrichments.load_enrichments(toml_path)
    index = fetch_enrichments.ingest_enrichments(enrichments, snapshots_index_path=index_path)

    assert fetched_urls == [f"{base_url}{ext}" for ext in (".shp", ".shx", ".dbf", ".prj")]
    intact_pq = snapshots_dir / "vice_county.parquet"
    sub_pq = snapshots_dir / "vice_county_subdivided.parquet"
    _assert_epsg_27700_crs(con, intact_pq)
    _assert_epsg_27700_crs(con, sub_pq)

    rows = con.execute(
        f"SELECT entity_code, entity_name FROM read_parquet('{intact_pq}') ORDER BY entity_code"
    ).fetchall()
    assert rows == [("21", "Middlesex")]

    vc_meta = index["domains"]["vice_county"]
    assert vc_meta["entity_count"] == 1
    assert vc_meta["licence"] == "GPL-3.0"
    assert vc_meta["attribution"] == "Watsonian Vice-County boundaries maintained by BRC (GPL-3.0)."
    assert vc_meta["sources"] == [{"source": f"{base_url}.shp", "where": "VCNUMBER <> 71"}]


def test_ingest_repairs_invalid_multipolygon_enclave_before_dump(con, tmp_path: Path):
    raw_pq = tmp_path / "enclave.parquet"
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"

    # Invalid MultiPolygon: 2km x 2km outer polygon plus an interior 1km x 1km enclave part
    con.execute(f"""
        COPY (
            SELECT 'E1' AS code, 'Enclave Park' AS label,
                   ST_SetCRS(
                       ST_GeomFromText(
                           'MULTIPOLYGON (((0 0, 2000 0, 2000 2000, 0 2000, 0 0)), ((500 500, 1500 500, 1500 1500, 500 1500, 500 500)))'
                       ),
                       'EPSG:27700'
                   ) AS geometry
        ) TO '{raw_pq}' (FORMAT PARQUET)
    """)

    enrichment = fetch_enrichments.Enrichment(
        domain="enclave_park",
        name="Enclave Park",
        source_type="parquet",
        source=str(raw_pq),
        raw_parquet=raw_pq,
        cache_parquet=snapshots_dir / "enclave_park_subdivided.parquet",
        code_column="code",
        name_column="label",
    )
    fetch_enrichments.ingest_enrichments([enrichment], snapshots_index_path=index_path)

    intact_pq = snapshots_dir / "enclave_park.parquet"
    sub_pq = snapshots_dir / "enclave_park_subdivided.parquet"
    intact_row = con.execute(
        f"SELECT BOOL_AND(ST_IsValid(geometry)), ROUND(SUM(ST_Area(geometry)), 3) FROM read_parquet('{intact_pq}')"
    ).fetchone()
    assert intact_row == (True, 3_000_000.0)
    sub_area = con.execute(
        f"SELECT ROUND(SUM(ST_Area(geom)), 3) FROM read_parquet('{sub_pq}')"
    ).fetchone()
    assert sub_area == (3_000_000.0,)


def test_cli_domain_targeting_force_and_index_preservation(con, tmp_path: Path):
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"

    raw_a = tmp_path / "a.parquet"
    raw_b = tmp_path / "b.parquet"
    raw_c = tmp_path / "c.parquet"
    for pq, code, name, x0 in [
        (raw_a, "A1", "Alpha", 0),
        (raw_b, "B1", "Beta", 2000),
        (raw_c, "C1", "Gamma", 4000),
    ]:
        con.execute(f"""
            COPY (
                SELECT '{code}' AS code, '{name}' AS name,
                       ST_SetCRS(ST_MakeEnvelope({x0}, 0, {x0 + 1000}, 1000), 'EPSG:27700') AS geometry
            ) TO '{pq}' (FORMAT PARQUET)
        """)

    toml_path.write_text(
        f"""
[[enrichments]]
domain = "dom_a"
name = "Domain A"
source_type = "parquet"
source = "{raw_a}"
cache_parquet = "{snapshots_dir / "dom_a_subdivided.parquet"}"
code_column = "code"
name_column = "name"

[[enrichments]]
domain = "dom_b"
name = "Domain B"
source_type = "parquet"
source = "{raw_b}"
cache_parquet = "{snapshots_dir / "dom_b_subdivided.parquet"}"
code_column = "code"
name_column = "name"

[[enrichments]]
domain = "dom_c"
name = "Domain C"
source_type = "parquet"
source = "{raw_c}"
cache_parquet = "{snapshots_dir / "dom_c_subdivided.parquet"}"
code_column = "code"
name_column = "name"
""".strip()
        + "\n"
    )

    # First run targets only dom_a and dom_c via repeatable --domain
    fetch_enrichments.main(
        [
            "--registry",
            str(toml_path),
            "--snapshots-index",
            str(index_path),
            "--domain",
            "dom_a",
            "--domain",
            "dom_c",
        ]
    )
    index_1 = json.loads(index_path.read_text())
    assert set(index_1["domains"]) == {"dom_a", "dom_c"}
    assert (snapshots_dir / "dom_a.parquet").exists()
    assert not (snapshots_dir / "dom_b.parquet").exists()
    assert (snapshots_dir / "dom_c.parquet").exists()
    a_fetched_1 = index_1["domains"]["dom_a"]["fetched_at"]
    a_sha_1 = index_1["domains"]["dom_a"]["intact"]["sha256"]

    # Mutate raw_a, then run targeting only dom_b: dom_a and dom_c stay untouched in index and on disk
    con.execute(f"""
        COPY (
            SELECT 'A2' AS code, 'Alpha Updated' AS name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{raw_a}' (FORMAT PARQUET)
    """)

    fetch_enrichments.main(
        [
            "--registry",
            str(toml_path),
            "--snapshots-index",
            str(index_path),
            "--domain",
            "dom_b",
        ]
    )
    index_2 = json.loads(index_path.read_text())
    assert set(index_2["domains"]) == {"dom_a", "dom_b", "dom_c"}
    assert index_2["domains"]["dom_a"]["fetched_at"] == a_fetched_1
    assert index_2["domains"]["dom_a"]["intact"]["sha256"] == a_sha_1

    # Running dom_a without --force keeps existing snapshots; --force rebuilds from mutated raw_a
    fetch_enrichments.main(
        [
            "--registry",
            str(toml_path),
            "--snapshots-index",
            str(index_path),
            "--domain",
            "dom_a",
        ]
    )
    index_3 = json.loads(index_path.read_text())
    assert index_3["domains"]["dom_a"]["intact"]["sha256"] == a_sha_1
    assert index_3["domains"]["dom_a"]["fetched_at"] == a_fetched_1

    fetch_enrichments.main(
        [
            "--registry",
            str(toml_path),
            "--snapshots-index",
            str(index_path),
            "--domain",
            "dom_a",
            "--force",
        ]
    )
    index_4 = json.loads(index_path.read_text())
    assert index_4["domains"]["dom_a"]["intact"]["sha256"] != a_sha_1
    assert index_4["domains"]["dom_a"]["fetched_at"] != a_fetched_1
    assert (
        index_4["domains"]["dom_c"]["intact"]["sha256"]
        == index_1["domains"]["dom_c"]["intact"]["sha256"]
    )

    rows = con.execute(
        f"SELECT entity_code, entity_name FROM read_parquet('{snapshots_dir / 'dom_a.parquet'}')"
    ).fetchall()
    assert rows == [("A2", "Alpha Updated")]

    with pytest.raises(ValueError, match="Unknown domain\\(s\\) \\['bogus'\\]"):
        fetch_enrichments.main(
            [
                "--registry",
                str(toml_path),
                "--snapshots-index",
                str(index_path),
                "--domain",
                "bogus",
            ]
        )


def test_validation_failure_preserves_prior_snapshots_and_index(con, tmp_path: Path):
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    raw_pq = tmp_path / "guard.parquet"

    con.execute(f"""
        COPY (
            SELECT 'G1' AS code, 'Guardia' AS name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{raw_pq}' (FORMAT PARQUET)
    """)

    enrichment = fetch_enrichments.Enrichment(
        domain="dom_guard",
        name="Guard Domain",
        source_type="parquet",
        source=str(raw_pq),
        raw_parquet=raw_pq,
        cache_parquet=snapshots_dir / "dom_guard_subdivided.parquet",
        code_column="code",
        name_column="name",
        where="code = 'G1'",
    )
    first_index = fetch_enrichments.ingest_enrichments(
        [enrichment], snapshots_index_path=index_path
    )
    intact_pq = snapshots_dir / "dom_guard.parquet"
    sub_pq = snapshots_dir / "dom_guard_subdivided.parquet"
    prior_intact_sha = _sha256(intact_pq)
    prior_sub_sha = _sha256(sub_pq)
    prior_entry = first_index["domains"]["dom_guard"]

    # Mutate source so `where` matches zero rows -> validation must fail and preserve prior files
    con.execute(f"""
        COPY (
            SELECT 'OTHER' AS code, 'Other' AS name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{raw_pq}' (FORMAT PARQUET)
    """)

    with pytest.raises(ValueError, match="empty|0"):
        fetch_enrichments.build_domain_snapshots(con, enrichment, force=True)

    assert _sha256(intact_pq) == prior_intact_sha
    assert _sha256(sub_pq) == prior_sub_sha
    assert json.loads(index_path.read_text())["domains"]["dom_guard"] == prior_entry


def test_validate_domain_snapshots_rejects_bad_crs_empty_and_over_256_vertices(con, tmp_path: Path):
    intact_ok = tmp_path / "ok.parquet"
    sub_ok = tmp_path / "ok_sub.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{intact_ok}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        ) TO '{sub_ok}' (FORMAT PARQUET)
    """)
    assert fetch_enrichments.validate_domain_snapshots(con, intact_ok, sub_ok) == (1, 1, 5)

    # Missing EPSG:27700 CRS
    bad_crs = tmp_path / "bad_crs.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_MakeEnvelope(0, 0, 1000, 1000) AS geometry
        ) TO '{bad_crs}' (FORMAT PARQUET)
    """)
    with pytest.raises(ValueError, match="27700|CRS"):
        fetch_enrichments.validate_domain_snapshots(con, bad_crs, sub_ok)

    # Empty table (0 rows)
    empty_pq = tmp_path / "empty.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
            WHERE FALSE
        ) TO '{empty_pq}' (FORMAT PARQUET)
    """)
    with pytest.raises(ValueError, match="empty|0"):
        fetch_enrichments.validate_domain_snapshots(con, empty_pq, sub_ok)

    # >256 vertices in subdivided parquet
    pts = ", ".join(
        f"{400000 + 5000 * math.cos(2 * math.pi * i / 300):.2f} "
        f"{300000 + 5000 * math.sin(2 * math.pi * i / 300):.2f}"
        for i in range(300)
    )
    first_pt = f"{400000 + 5000:.2f} {300000:.2f}"
    over_256 = tmp_path / "over_256.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_SetCRS(ST_GeomFromText('POLYGON (({pts}, {first_pt}))'), 'EPSG:27700') AS geom
        ) TO '{over_256}' (FORMAT PARQUET)
    """)
    with pytest.raises(ValueError, match="256"):
        fetch_enrichments.validate_domain_snapshots(con, intact_ok, over_256)


def test_partial_failure_isolation_preserves_prior_snapshot_and_emits_failure_summary(
    con, tmp_path: Path, monkeypatch, capsys
):
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"

    raw_a = tmp_path / "a.parquet"
    raw_c = tmp_path / "c.parquet"
    fs_url = "https://services1.arcgis.com/example/Flaky/FeatureServer/0/query"

    for pq, code, name, x0 in [
        (raw_a, "A1", "Alpha", 0),
        (raw_c, "C1", "Gamma", 4000),
    ]:
        con.execute(f"""
            COPY (
                SELECT '{code}' AS code, '{name}' AS name,
                       ST_SetCRS(ST_MakeEnvelope({x0}, 0, {x0 + 1000}, 1000), 'EPSG:27700') AS geometry
            ) TO '{pq}' (FORMAT PARQUET)
        """)

    geojson_v1 = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {"CODE": "B1", "NAME": "Beta"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[2000, 0], [3000, 0], [3000, 1000], [2000, 1000], [2000, 0]]],
                },
            }
        ],
    }

    fail_fs = False

    def _fake_urlopen(url: str, timeout: int = 30):
        if fail_fs:
            raise urllib.error.URLError("SSL: CERTIFICATE_VERIFY_FAILED")
        base, _, query = url.partition("?")
        qs = urllib.parse.parse_qs(query)
        assert base == fs_url
        if qs.get("returnIdsOnly") == ["true"]:
            return _FakeResponse(json.dumps({"objectIds": [1]}).encode())
        return _FakeResponse(json.dumps(geojson_v1).encode())

    monkeypatch.setattr(fetch_enrichments.urllib.request, "urlopen", _fake_urlopen)

    toml_path.write_text(
        f"""
[[enrichments]]
domain = "dom_a"
name = "Domain A"
source_type = "parquet"
source = "{raw_a}"
cache_parquet = "{snapshots_dir / "dom_a_subdivided.parquet"}"
code_column = "code"
name_column = "name"

[[enrichments]]
domain = "dom_b"
name = "Domain B"
source_type = "featureserver"
source = "{fs_url}"
raw_parquet = "{tmp_path / "raw_b.parquet"}"
cache_parquet = "{snapshots_dir / "dom_b_subdivided.parquet"}"
code_column = "CODE"
name_column = "NAME"

[[enrichments]]
domain = "dom_c"
name = "Domain C"
source_type = "parquet"
source = "{raw_c}"
cache_parquet = "{snapshots_dir / "dom_c_subdivided.parquet"}"
code_column = "code"
name_column = "name"
""".strip()
        + "\n"
    )

    rc_initial = fetch_enrichments.main(
        ["--registry", str(toml_path), "--snapshots-index", str(index_path)]
    )
    assert rc_initial == 0
    capsys.readouterr()

    initial_index = json.loads(index_path.read_text())
    b_intact = snapshots_dir / "dom_b.parquet"
    b_sub = snapshots_dir / "dom_b_subdivided.parquet"
    b_intact_sha = _sha256(b_intact)
    b_sub_sha = _sha256(b_sub)
    b_entry = initial_index["domains"]["dom_b"]
    a_sha_before = initial_index["domains"]["dom_a"]["intact"]["sha256"]
    c_sha_before = initial_index["domains"]["dom_c"]["intact"]["sha256"]

    # Mutate dom_a and dom_c sources, and make dom_b's upstream SSL fail
    con.execute(f"""
        COPY (
            SELECT 'A2' AS code, 'Alpha v2' AS name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{raw_a}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'C2' AS code, 'Gamma v2' AS name,
                   ST_SetCRS(ST_MakeEnvelope(4000, 0, 5000, 1000), 'EPSG:27700') AS geometry
        ) TO '{raw_c}' (FORMAT PARQUET)
    """)
    fail_fs = True

    rc_partial = fetch_enrichments.main(
        ["--registry", str(toml_path), "--snapshots-index", str(index_path), "--force"]
    )
    assert rc_partial == 1

    captured = capsys.readouterr()
    assert "dom_b" in captured.err
    assert "URLError" in captured.err
    summary_lines = [
        line for line in captured.err.splitlines() if line.startswith("FAILURE_SUMMARY_JSON=")
    ]
    assert len(summary_lines) == 1
    summary = json.loads(summary_lines[0].removeprefix("FAILURE_SUMMARY_JSON="))
    assert summary["succeeded"] == ["dom_a", "dom_c"]
    assert len(summary["failed"]) == 1
    assert summary["failed"][0]["domain"] == "dom_b"
    assert summary["failed"][0]["stage"] == "ingest"
    assert "URLError" in summary["failed"][0]["error"]

    updated_index = json.loads(index_path.read_text())
    assert updated_index["domains"]["dom_a"]["intact"]["sha256"] != a_sha_before
    assert updated_index["domains"]["dom_c"]["intact"]["sha256"] != c_sha_before
    assert updated_index["domains"]["dom_b"] == b_entry
    assert _sha256(b_intact) == b_intact_sha
    assert _sha256(b_sub) == b_sub_sha


def test_all_failed_fresh_run_returns_nonzero_and_writes_no_partial_index_entry(
    tmp_path: Path, monkeypatch, capsys
):
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"
    fs_url = "https://services1.arcgis.com/example/Down/FeatureServer/0/query"

    def _always_fail(url: str, timeout: int = 30):
        raise urllib.error.URLError("HTTP 503 Service Unavailable")

    monkeypatch.setattr(fetch_enrichments.urllib.request, "urlopen", _always_fail)

    toml_path.write_text(
        f"""
[[enrichments]]
domain = "dom_down"
name = "Down Domain"
source_type = "featureserver"
source = "{fs_url}"
raw_parquet = "{tmp_path / "raw_down.parquet"}"
cache_parquet = "{snapshots_dir / "dom_down_subdivided.parquet"}"
code_column = "CODE"
name_column = "NAME"
""".strip()
        + "\n"
    )

    rc = fetch_enrichments.main(
        ["--registry", str(toml_path), "--snapshots-index", str(index_path)]
    )
    assert rc == 1
    assert not (snapshots_dir / "dom_down.parquet").exists()
    assert not (snapshots_dir / "dom_down_subdivided.parquet").exists()
    assert not index_path.exists()
    captured = capsys.readouterr()
    assert "dom_down" in captured.err
    assert "FAILURE_SUMMARY_JSON=" in captured.err


def test_publish_release_assets_uses_gh_and_http11_curl_for_large_assets(
    tmp_path: Path, monkeypatch
):
    small_json = tmp_path / "enrichment_snapshots.json"
    small_json.write_text('{"schema_version": 1}\n')
    large_pq = tmp_path / "westminster_const.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 4096)

    # Set threshold between small_json and large_pq so both <= and > threshold paths run
    threshold = small_json.stat().st_size + 100
    assert small_json.stat().st_size <= threshold < large_pq.stat().st_size
    monkeypatch.setattr(fetch_enrichments, "LARGE_ASSET_THRESHOLD_BYTES", threshold)

    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == [
            "gh",
            "api",
            "repos/charlesroper/OSGB_Grids_Plus/releases/tags/boundaries-cache",
        ]:
            payload = {
                "id": 12345,
                "assets": [
                    {"id": 999, "name": "westminster_const.parquet"},
                    {"id": 888, "name": "unrelated.parquet"},
                ],
            }
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="secret-test-token\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(fetch_enrichments.subprocess, "run", _fake_run)

    fetch_enrichments.publish_release_assets([small_json, large_pq])

    assert [
        "gh",
        "release",
        "upload",
        "boundaries-cache",
        str(small_json),
        "--repo",
        "charlesroper/OSGB_Grids_Plus",
        "--clobber",
    ] in recorded_cmds
    assert [
        "gh",
        "api",
        "-X",
        "DELETE",
        "repos/charlesroper/OSGB_Grids_Plus/releases/assets/999",
    ] in recorded_cmds
    assert [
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
        "Authorization: Bearer secret-test-token",
        "-H",
        "Content-Type: application/octet-stream",
        "--data-binary",
        f"@{large_pq}",
        "https://uploads.github.com/repos/charlesroper/OSGB_Grids_Plus/releases/12345/assets?name=westminster_const.parquet",
    ] in recorded_cmds


def test_publish_release_assets_skips_upload_when_remote_digest_matches(
    tmp_path: Path, monkeypatch
):
    large_pq = tmp_path / "vice_county.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 512)
    monkeypatch.setattr(fetch_enrichments, "LARGE_ASSET_THRESHOLD_BYTES", 10)
    expected_digest = f"sha256:{_sha256(large_pq)}"

    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == [
            "gh",
            "api",
            "repos/charlesroper/OSGB_Grids_Plus/releases/tags/boundaries-cache",
        ]:
            payload = {
                "id": 12345,
                "assets": [{"id": 777, "name": "vice_county.parquet", "digest": expected_digest}],
            }
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="secret-test-token\n", stderr="")
        raise AssertionError(f"Unexpected upload/delete command: {cmd}")

    monkeypatch.setattr(fetch_enrichments.subprocess, "run", _fake_run)

    fetch_enrichments.publish_release_assets([large_pq])
    assert all(cmd[0] != "curl" and "-X" not in cmd for cmd in recorded_cmds)


def test_build_domain_snapshots_prunes_stale_stage_dirs(con, tmp_path: Path):
    raw_pq = tmp_path / "src.parquet"
    snapshots_dir = tmp_path / "snapshots"
    snapshots_dir.mkdir()
    stale_dir = snapshots_dir / "stage_dom_a_leftover"
    stale_dir.mkdir()
    (stale_dir / "partial.parquet").write_bytes(b"partial")

    con.execute(f"""
        COPY (
            SELECT 'E1' AS code, 'Entity 1' AS name,
                   ST_SetCRS(ST_MakeEnvelope(530000, 180000, 531000, 181000), 'EPSG:27700') AS geometry
        ) TO '{raw_pq}' (FORMAT PARQUET)
    """)

    enrichment = fetch_enrichments.Enrichment(
        domain="dom_a",
        name="Domain A",
        source_type="parquet",
        source=str(raw_pq),
        raw_parquet=raw_pq,
        cache_parquet=snapshots_dir / "dom_a_subdivided.parquet",
        code_column="code",
        name_column="name",
    )
    fetch_enrichments.build_domain_snapshots(con, enrichment)
    assert not stale_dir.exists()


def test_publish_skips_failed_domains_and_publishes_succeeded_plus_index(
    con, tmp_path: Path, monkeypatch
):
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"

    raw_ok = tmp_path / "ok.parquet"
    con.execute(f"""
        COPY (
            SELECT 'OK1' AS code, 'Good Domain' AS name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{raw_ok}' (FORMAT PARQUET)
    """)
    fs_url = "https://services1.arcgis.com/example/Broken/FeatureServer/0/query"

    def _always_fail(url: str, timeout: int = 30):
        raise urllib.error.URLError("HTTP 500 Internal Server Error")

    monkeypatch.setattr(fetch_enrichments.urllib.request, "urlopen", _always_fail)

    uploaded_files: list[str] = []

    def _fake_run(cmd: list[str], **kwargs):
        if cmd[:3] == ["gh", "release", "upload"]:
            uploaded_files.append(Path(cmd[4]).name)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(fetch_enrichments.subprocess, "run", _fake_run)

    toml_path.write_text(
        f"""
[[enrichments]]
domain = "dom_ok"
name = "Good Domain"
source_type = "parquet"
source = "{raw_ok}"
cache_parquet = "{snapshots_dir / "dom_ok_subdivided.parquet"}"
code_column = "code"
name_column = "name"

[[enrichments]]
domain = "dom_bad"
name = "Bad Domain"
source_type = "featureserver"
source = "{fs_url}"
raw_parquet = "{tmp_path / "raw_bad.parquet"}"
cache_parquet = "{snapshots_dir / "dom_bad_subdivided.parquet"}"
code_column = "CODE"
name_column = "NAME"
""".strip()
        + "\n"
    )

    rc = fetch_enrichments.main(
        ["--registry", str(toml_path), "--snapshots-index", str(index_path), "--publish"]
    )
    assert rc == 1
    assert uploaded_files == [
        "dom_ok.parquet",
        "dom_ok_subdivided.parquet",
        "enrichment_snapshots.json",
    ]


def test_publish_release_assets_never_leaks_auth_token_on_curl_failure(tmp_path: Path, monkeypatch):
    large_pq = tmp_path / "big.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 512)
    monkeypatch.setattr(fetch_enrichments, "LARGE_ASSET_THRESHOLD_BYTES", 10)
    secret_token = "gho_super_secret_token_value_12345"

    def _fake_run(cmd: list[str], **kwargs):
        if cmd[:2] == ["gh", "api"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"id": 77, "assets": []}), stderr=""
            )
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{secret_token}\n", stderr="")
        if cmd[0] == "curl":
            raise subprocess.CalledProcessError(
                returncode=22,
                cmd=cmd,
                output="",
                stderr="curl: (22) The requested URL returned error: 502",
            )
        raise AssertionError(f"Unexpected command: {cmd}")

    monkeypatch.setattr(fetch_enrichments.subprocess, "run", _fake_run)

    with pytest.raises(RuntimeError, match="HTTP/1.1 upload failed for big.parquet") as exc_info:
        fetch_enrichments.publish_release_assets([large_pq])

    assert secret_token not in str(exc_info.value)


def test_ensure_release_exists_creates_prerelease_only_when_missing(monkeypatch):
    recorded_cmds: list[list[str]] = []
    missing_state = True

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "release", "view"]:
            return subprocess.CompletedProcess(
                cmd,
                1 if missing_state else 0,
                stdout="",
                stderr="release not found" if missing_state else "",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(fetch_enrichments.subprocess, "run", _fake_run)

    fetch_enrichments.ensure_release_exists(
        "boundaries-cache-staging", repo="owner/repo", prerelease=True
    )
    assert any(
        cmd[:4] == ["gh", "release", "create", "boundaries-cache-staging"]
        and "--prerelease" in cmd
        and "--latest=false" in cmd
        for cmd in recorded_cmds
    )

    recorded_cmds.clear()
    missing_state = False
    fetch_enrichments.ensure_release_exists(
        "boundaries-cache-staging", repo="owner/repo", prerelease=True
    )
    assert len(recorded_cmds) == 1
    assert recorded_cmds[0][:4] == ["gh", "release", "view", "boundaries-cache-staging"]


def test_snapshot_index_uses_string_schema_version_and_authoritative_os_url(tmp_path: Path):
    missing_index = tmp_path / "enrichment_snapshots.json"
    loaded = fetch_enrichments.load_snapshot_index(missing_index)
    assert loaded["schema_version"] == "1.0"

    enrichment = fetch_enrichments.Enrichment(
        domain="country",
        name="GB Countries",
        source_type="gpkg",
        source="data/raw/bdline_gb.gpkg",
        raw_parquet=tmp_path / "raw.parquet",
        cache_parquet=tmp_path / "country_subdivided.parquet",
        code_column="Census_Code",
        name_column="Name",
        layer="country_region",
    )
    described = fetch_enrichments._describe_sources(enrichment)
    assert described == [
        {
            "source": "https://api.os.uk/downloads/v1/products/BoundaryLine/downloads?area=GB&format=GeoPackage",
            "layers": ["country_region"],
        }
    ]
