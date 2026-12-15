"""Seam 1 unit and integration tests for standalone enrichment ingestion (`fetch_enrichments.py`)."""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import subprocess
import urllib.parse
from pathlib import Path

import pytest

import fetch_enrichments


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
    ]
    for entry in entries:
        assert entry.attribution == fetch_enrichments.DEFAULT_OGL_ATTRIBUTION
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
    ],
)
def test_load_enrichments_rejects_unsupported_or_mismatched_keys(
    tmp_path: Path, body: str, match: str
):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(body.strip() + "\n")
    with pytest.raises(ValueError, match=match):
        fetch_enrichments.load_enrichments(toml_path)


def test_ingest_single_and_multilayer_gpkg_builds_dual_snapshots_and_index(tmp_path: Path):
    gpkg_path = tmp_path / "bdline.gpkg"
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"

    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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

    subprocess.run(
        ["terrio", "convert", str(pq_single), str(gpkg_path), "--nln", "country_region"],
        check=True,
    )
    subprocess.run(
        ["terrio", "convert", str(pq_layer_a), str(gpkg_path), "--append", "--nln", "county"],
        check=True,
    )
    subprocess.run(
        [
            "terrio",
            "convert",
            str(pq_layer_b),
            str(gpkg_path),
            "--append",
            "--nln",
            "district_borough_unitary",
        ],
        check=True,
    )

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

    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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
                for r in con.execute(
                    f"DESCRIBE SELECT * FROM read_parquet('{intact_pq}')"
                ).fetchall()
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
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def test_ingest_featureserver_and_composite_builds_dual_snapshots_and_provenance(
    tmp_path: Path, monkeypatch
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

    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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


def test_ingest_repairs_invalid_multipolygon_enclave_before_dump(tmp_path: Path):
    raw_pq = tmp_path / "enclave.parquet"
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"

    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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
    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
        intact_row = con.execute(
            f"SELECT BOOL_AND(ST_IsValid(geometry)), ROUND(SUM(ST_Area(geometry)), 3) FROM read_parquet('{intact_pq}')"
        ).fetchone()
        assert intact_row == (True, 3_000_000.0)
        sub_area = con.execute(
            f"SELECT ROUND(SUM(ST_Area(geom)), 3) FROM read_parquet('{sub_pq}')"
        ).fetchone()
        assert sub_area == (3_000_000.0,)


def test_cli_domain_targeting_force_and_index_preservation(tmp_path: Path):
    snapshots_dir = tmp_path / "snapshots"
    index_path = tmp_path / "enrichment_snapshots.json"
    toml_path = tmp_path / "enrichments.toml"

    raw_a = tmp_path / "a.parquet"
    raw_b = tmp_path / "b.parquet"
    raw_c = tmp_path / "c.parquet"
    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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
    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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

    with contextlib.closing(fetch_enrichments.open_duckdb()) as con:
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
