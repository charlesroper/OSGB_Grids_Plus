"""Unit tests for the Boundary Snapshot store and WorkspacePaths."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any, cast

import pytest

from boundary_snapshots import DEFAULT_OGL_ATTRIBUTION, BoundarySnapshotStore, Enrichment
from pipeline_common import WorkspacePaths


@pytest.fixture(scope="module")
def con():
    from pipeline_common import open_duckdb

    conn = open_duckdb()
    yield conn
    conn.close()


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_workspace_paths_derives_canonical_paths_and_resolves_relative(tmp_path: Path):
    default = WorkspacePaths()
    assert default.enrichments_path == Path("enrichments.toml")
    assert default.snapshots_index_path == Path("enrichment_snapshots.json")
    assert default.boundary_cache == Path("data/cache/gb_12nm_subdivided.parquet")
    assert default.dist_dir == Path("dist")
    assert default.bridge_parquet == Path("dist/bng_admin_bridge.parquet")
    assert default.gpkg_path == Path("dist/osgb_grids.gpkg")
    assert default.manifest_path == Path("manifest.json")

    rooted = WorkspacePaths(tmp_path)
    assert rooted.bridge_parquet == tmp_path / "dist" / "bng_admin_bridge.parquet"
    assert rooted.resolve_path(Path("data/cache/x.parquet")) == tmp_path / "data/cache/x.parquet"
    assert rooted.resolve_path(tmp_path / "abs.parquet") == tmp_path / "abs.parquet"


def test_store_resolves_registry_paths_against_workspace_base(tmp_path: Path):
    toml_path = tmp_path / "enrichments.toml"
    toml_path.write_text(
        """
[[enrichments]]
domain = "country"
name = "Countries"
source_type = "gpkg"
source = "data/raw/bdline_gb.gpkg"
layer = "country_region"
raw_parquet = "data/raw/country_region.parquet"
cache_parquet = "data/cache/enrichments/country_subdivided.parquet"
code_column = "Census_Code"
name_column = "Name"
""".strip()
        + "\n"
    )

    store = BoundarySnapshotStore(WorkspacePaths(tmp_path))
    entries = store.load_enrichments()
    assert store.load_enrichments(Path("enrichments.toml")) == entries
    assert len(entries) == 1
    entry = entries[0]
    assert isinstance(entry, Enrichment)
    assert entry.raw_parquet == tmp_path / "data/raw/country_region.parquet"
    assert entry.cache_parquet == tmp_path / "data/cache/enrichments/country_subdivided.parquet"
    assert entry.source == "data/raw/bdline_gb.gpkg"


def test_store_load_index_strict_and_create_missing(tmp_path: Path):
    store = BoundarySnapshotStore(WorkspacePaths(tmp_path))
    missing = store.workspace.snapshots_index_path
    with pytest.raises(FileNotFoundError, match="Missing snapshot index"):
        store.load_index(missing)

    fresh = store.load_index(missing, create=True)
    assert fresh == {"schema_version": "1.0", "updated_at": None, "domains": {}}

    missing.write_text(json.dumps({"schema_version": 1, "domains": {}}))
    with pytest.raises(ValueError, match="schema_version"):
        store.load_index(missing)

    missing.write_text(json.dumps({"schema_version": "1.0"}))
    with pytest.raises(ValueError, match="domains"):
        store.load_index(missing)

    store.save_index(fresh, missing)
    assert json.loads(missing.read_text())["schema_version"] == "1.0"

    relative = Path("enrichment_snapshots.json")
    assert store.load_index(relative)["schema_version"] == "1.0"
    store.save_index(fresh, relative)
    assert missing.exists()


def test_store_hydrates_snapshot_with_injected_downloader(tmp_path: Path):
    payload = b"subdivided-parquet-bytes"
    expected_sha = hashlib.sha256(payload).hexdigest()
    workspace = WorkspacePaths(tmp_path)
    cache_pq = workspace.base_dir / "data/cache/enrichments/dom_subdivided.parquet"
    enrichment = Enrichment(
        domain="dom",
        name="Dom",
        source_type="parquet",
        source=str(cache_pq),
        raw_parquet=cache_pq,
        cache_parquet=cache_pq,
        code_column="entity_code",
        name_column="entity_name",
    )
    index = {
        "schema_version": "1.0",
        "domains": {
            "dom": {
                "fragments": 1,
                "max_vertices": 5,
                "subdivided": {"filename": cache_pq.name, "sha256": expected_sha},
            }
        },
    }
    seen: list[tuple[str, Path]] = []

    def downloader(url: str, dest: Path) -> None:
        seen.append((url, dest))
        assert url == f"https://example.test/releases/{cache_pq.name}"
        dest.write_bytes(payload)

    store = BoundarySnapshotStore(
        workspace,
        release_base_url="https://example.test/releases",
        downloader=downloader,
    )

    class _Con:
        def execute(self, _sql: str):  # pragma: no cover - stats come from the index
            raise AssertionError("should not query DuckDB when index carries stats")

    meta = store.ensure_subdivided_snapshot(cast(Any, _Con()), enrichment, snapshot_index=index)
    assert cache_pq.read_bytes() == payload
    assert meta["cache_sha256"] == expected_sha
    assert meta["hydrated"] is True
    assert len(seen) == 1


def test_store_resolves_relative_index_paths_against_workspace(tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    intact_pq = workspace.base_dir / "data/cache/enrichments/dom.parquet"
    intact_pq.parent.mkdir(parents=True)
    intact_pq.write_bytes(b"intact")
    envelope_pq = workspace.base_dir / "data/cache/enrichments/dom_subdivided.parquet"
    enrichment = Enrichment(
        domain="dom",
        name="Dom",
        source_type="parquet",
        source=str(envelope_pq),
        raw_parquet=envelope_pq,
        cache_parquet=envelope_pq,
        code_column="entity_code",
        name_column="entity_name",
    )
    index = {
        "schema_version": "1.0",
        "domains": {
            "dom": {
                "intact": {
                    "path": "data/cache/enrichments/dom.parquet",
                    "sha256": _sha256(intact_pq),
                }
            }
        },
    }
    store = BoundarySnapshotStore(workspace)

    assert store.ensure_intact_snapshot(enrichment, snapshot_index=index) == intact_pq


def test_store_subdivided_hydration_honours_relative_index_path(tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    target = workspace.base_dir / "data/cache/enrichments/dom_subdivided.parquet"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"subdivided")
    enrichment = Enrichment(
        domain="dom",
        name="Dom",
        source_type="parquet",
        source=str(tmp_path / "other.parquet"),
        raw_parquet=tmp_path / "other.parquet",
        cache_parquet=tmp_path / "other.parquet",
        code_column="entity_code",
        name_column="entity_name",
    )
    index = {
        "schema_version": "1.0",
        "domains": {
            "dom": {
                "fragments": 1,
                "max_vertices": 5,
                "subdivided": {
                    "path": "data/cache/enrichments/dom_subdivided.parquet",
                    "filename": target.name,
                    "sha256": _sha256(target),
                },
            }
        },
    }

    class _NoQuery:
        def execute(self, _sql: str):
            raise AssertionError("should not query DuckDB when index carries stats")

    meta = BoundarySnapshotStore(workspace).ensure_subdivided_snapshot(
        cast(Any, _NoQuery()), enrichment, snapshot_index=index
    )
    assert meta["cache_parquet"] == str(target)


def test_store_validates_crs_and_subdivided_vertex_cap(con, tmp_path: Path):
    store = BoundarySnapshotStore(WorkspacePaths(tmp_path))
    ok = tmp_path / "ok.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        ) TO '{ok}' (FORMAT PARQUET)
    """)
    assert store.validate_subdivided_snapshot(con, ok) == 5

    bad_crs = tmp_path / "bad_crs.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_MakeEnvelope(0, 0, 1000, 1000) AS geom
        ) TO '{bad_crs}' (FORMAT PARQUET)
    """)
    with pytest.raises(ValueError, match="PROJJSON CRS|27700|CRS"):
        store.validate_subdivided_snapshot(con, bad_crs)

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
        store.validate_subdivided_snapshot(con, over_256)

    index = {
        "schema_version": "1.0",
        "domains": {"dom": {"subdivided": {"sha256": _sha256(ok)}}},
    }
    with pytest.raises(ValueError, match="missing intact"):
        store.ensure_intact_snapshot(
            Enrichment(
                domain="dom",
                name="Dom",
                source_type="parquet",
                source=str(ok),
                raw_parquet=ok,
                cache_parquet=ok,
                code_column="entity_code",
                name_column="entity_name",
            ),
            snapshot_index=index,
        )


def test_real_enrichments_toml_is_valid():
    repo_toml = Path(__file__).resolve().parent.parent / "enrichments.toml"
    entries = BoundarySnapshotStore(WorkspacePaths(repo_toml.parent)).load_enrichments(repo_toml)
    assert {
        "country",
        "county_unitary",
        "itl1",
        "westminster_const",
        "national_park",
        "national_landscape",
        "vice_county",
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

    entries = BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)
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

    entries = BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)
    assert len(entries) == 2

    ctyua, itl1 = entries
    assert ctyua.gpkg_layers == ("county", "district_borough_unitary")
    assert ctyua.source == "data/raw/bdline_gb.gpkg"

    assert itl1.source_type == "featureserver"
    assert itl1.source == "https://services1.arcgis.com/example/FeatureServer/0/query"
    assert itl1.raw_parquet == tmp_path / "data/raw/itl1.parquet"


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

    entries = BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)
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
source_type = "wfs"
source = "https://example.com/wfs"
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
cache_parquet = "c1.parquet"
code_column = "code"
name_column = "name"

[[enrichments]]
domain = "dup"
name = "Two"
source_type = "parquet"
source = "b.parquet"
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
        BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)


def test_ensure_intact_snapshot_verifies_local_and_hydrates(tmp_path: Path):
    payload = b"intact-parquet-bytes"
    expected_sha = hashlib.sha256(payload).hexdigest()
    workspace = WorkspacePaths(tmp_path)
    local_intact = tmp_path / "vice_county.parquet"
    sub_pq = tmp_path / "vice_county_subdivided.parquet"
    enrichment = Enrichment(
        domain="vice_county",
        name="Vice County",
        source_type="parquet",
        source=str(sub_pq),
        raw_parquet=sub_pq,
        cache_parquet=sub_pq,
        code_column="entity_code",
        name_column="entity_name",
        licence="GPL-3.0",
    )
    snapshot_index = {
        "schema_version": "1.0",
        "domains": {
            "vice_county": {
                "intact": {
                    "filename": "vice_county.parquet",
                    "path": str(local_intact),
                    "sha256": expected_sha,
                }
            }
        },
    }

    seen_urls: list[str] = []

    def _fake_download(url: str, dest: Path):
        seen_urls.append(url)
        dest.write_bytes(payload)

    store = BoundarySnapshotStore(
        workspace,
        release_base_url="https://example.test/boundaries-cache",
        downloader=_fake_download,
    )
    resolved = store.ensure_intact_snapshot(enrichment, snapshot_index=snapshot_index)
    assert resolved == local_intact
    assert local_intact.read_bytes() == payload
    assert seen_urls == ["https://example.test/boundaries-cache/vice_county.parquet"]

    # Local SHA-256 verification succeeds without network call
    seen_urls.clear()
    resolved2 = store.ensure_intact_snapshot(enrichment, snapshot_index=snapshot_index)
    assert resolved2 == local_intact
    assert seen_urls == []

    # Corrupted local file raises ValueError
    local_intact.write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        store.ensure_intact_snapshot(enrichment, snapshot_index=snapshot_index)


def test_real_enrichments_toml_passes_strict_validation():
    repo_toml = Path(__file__).resolve().parent.parent / "enrichments.toml"
    entries = BoundarySnapshotStore(WorkspacePaths(repo_toml.parent)).load_enrichments(repo_toml)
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
            assert entry.attribution == DEFAULT_OGL_ATTRIBUTION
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
    entries = BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)
    assert len(entries) == 1
    assert entries[0].attribution == "Contains Ordnance Survey data (c) Crown copyright."
    assert entries[0].intact_parquet == tmp_path / "data/cache/enrichments/custom.parquet"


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
    entries = BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)
    assert len(entries) == 1
    vc = entries[0]
    assert vc.domain == "vice_county"
    assert vc.source_type == "shapefile"
    assert vc.source.endswith(".shp")
    assert vc.raw_parquet == tmp_path / "data/raw/vice_county.parquet"
    assert vc.cache_parquet == tmp_path / "data/cache/enrichments/vice_county_subdivided.parquet"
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
        BoundarySnapshotStore(WorkspacePaths(tmp_path)).load_enrichments(toml_path)


def test_validate_domain_snapshots_rejects_bad_crs_empty_and_over_256_vertices(con, tmp_path: Path):
    store = BoundarySnapshotStore(WorkspacePaths(tmp_path))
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
    assert store.validate_domain_snapshots(con, intact_ok, sub_ok) == (1, 1, 5)

    # Missing EPSG:27700 CRS
    bad_crs = tmp_path / "bad_crs.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'One' AS entity_name,
                   ST_MakeEnvelope(0, 0, 1000, 1000) AS geometry
        ) TO '{bad_crs}' (FORMAT PARQUET)
    """)
    with pytest.raises(ValueError, match="27700|CRS"):
        store.validate_domain_snapshots(con, bad_crs, sub_ok)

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
        store.validate_domain_snapshots(con, empty_pq, sub_ok)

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
        store.validate_domain_snapshots(con, intact_ok, over_256)
