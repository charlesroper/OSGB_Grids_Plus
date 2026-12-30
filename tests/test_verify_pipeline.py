"""Fast synthetic unit tests for verify_pipeline snapshot and manifest gates."""

from __future__ import annotations

import contextlib
import hashlib
import json
import sqlite3
import tomllib
from pathlib import Path

import pytest
import terrio

import verify_pipeline
from geopackage import GeoPackageBuilder
from pipeline_common import WorkspacePaths


@pytest.fixture(scope="module")
def con():
    conn = verify_pipeline.open_duckdb()
    yield conn
    conn.close()


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_main_help_exits_zero(capsys):
    with pytest.raises(SystemExit) as excinfo:
        verify_pipeline.main(["--help"])
    assert excinfo.value.code == 0
    assert "usage:" in capsys.readouterr().out


def _write_snapshot(con, path: Path, crs: str | None = "EPSG:27700") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    geom_expr = "ST_MakeEnvelope(0, 0, 1000, 1000)"
    if crs is not None:
        geom_expr = f"ST_SetCRS({geom_expr}, '{crs}')"
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'Entity 1' AS entity_name, {geom_expr} AS geom
        ) TO '{path}' (FORMAT PARQUET)
    """)


def test_check_boundary_snapshots_passes_and_rejects_hash_mismatch(
    con, tmp_path: Path, monkeypatch
):
    sub_pq = tmp_path / "dom_a_subdivided.parquet"
    intact_pq = tmp_path / "dom_a.parquet"
    _write_snapshot(con, sub_pq)
    _write_snapshot(con, intact_pq)

    index_path = tmp_path / "enrichment_snapshots.json"
    index_data = {
        "schema_version": "1.0",
        "domains": {
            "dom_a": {
                "sources": [{"source": "https://example.test/dom_a"}],
                "subdivided": {"path": str(sub_pq), "sha256": _sha256(sub_pq)},
                "intact": {"path": str(intact_pq), "sha256": _sha256(intact_pq)},
            }
        },
    }
    index_path.write_text(json.dumps(index_data))
    workspace = WorkspacePaths(tmp_path)

    verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Mismatched subdivided hash fails fast
    index_data["domains"]["dom_a"]["subdivided"]["sha256"] = "0" * 64
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Integer schema_version must fail
    index_data["domains"]["dom_a"]["subdivided"]["sha256"] = _sha256(sub_pq)
    index_data["schema_version"] = 1
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="schema_version"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Local scratch path source must fail
    index_data["schema_version"] = "1.0"
    index_data["domains"]["dom_a"]["sources"] = [{"source": "data/raw/bdline_gb.gpkg"}]
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="authoritative"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)


def test_check_boundary_snapshots_requires_valid_intact_snapshot(con, tmp_path: Path):
    sub_pq = tmp_path / "dom_a_subdivided.parquet"
    intact_pq = tmp_path / "dom_a.parquet"
    _write_snapshot(con, sub_pq)
    _write_snapshot(con, intact_pq)

    index_path = tmp_path / "enrichment_snapshots.json"
    index_data = {
        "schema_version": "1.0",
        "domains": {
            "dom_a": {
                "sources": [{"source": "https://example.test/dom_a"}],
                "subdivided": {"path": str(sub_pq), "sha256": _sha256(sub_pq)},
                "intact": {"path": str(intact_pq), "sha256": _sha256(intact_pq)},
            }
        },
    }
    index_path.write_text(json.dumps(index_data))
    workspace = WorkspacePaths(tmp_path)

    # Valid intact + subdivided snapshots pass
    verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Mismatched intact SHA-256 fails
    index_data["domains"]["dom_a"]["intact"]["sha256"] = "0" * 64
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)
    index_data["domains"]["dom_a"]["intact"]["sha256"] = _sha256(intact_pq)
    index_path.write_text(json.dumps(index_data))

    # Corrupt non-Parquet bytes with wrong SHA-256 fail cleanly as SHA-256 mismatch
    intact_pq.write_bytes(b"<html>502 Bad Gateway</html>")
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Missing intact snapshot fails
    intact_pq.unlink()
    with pytest.raises(AssertionError, match="missing on disk"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Zero-byte intact snapshot fails
    intact_pq.write_bytes(b"")
    index_data["domains"]["dom_a"]["intact"]["sha256"] = _sha256(intact_pq)
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="missing or empty"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Empty (0-row) intact GeoParquet snapshot fails
    geo_meta = json.dumps(
        {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "geometry_types": ["Polygon"],
                    "crs": {"id": {"authority": "EPSG", "code": 27700}},
                }
            },
        }
    )
    con.execute(f"""
        COPY (
            SELECT 'E1' AS entity_code, 'Entity 1' AS entity_name,
                   CAST(NULL AS BLOB) AS geometry
            WHERE FALSE
        ) TO '{intact_pq}' (FORMAT PARQUET, KV_METADATA {{'geo': '{geo_meta}'}})
    """)
    index_data["domains"]["dom_a"]["intact"]["sha256"] = _sha256(intact_pq)
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="intact snapshot is empty"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)

    # Missing PROJJSON CRS on intact snapshot fails
    _write_snapshot(con, intact_pq, crs=None)
    index_data["domains"]["dom_a"]["intact"]["sha256"] = _sha256(intact_pq)
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="no PROJJSON CRS"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"], workspace=workspace)


def test_check_boundary_snapshots_rejects_missing_domain_and_bad_crs(
    con, tmp_path: Path, monkeypatch
):
    sub_pq = tmp_path / "bad_crs_subdivided.parquet"
    _write_snapshot(con, sub_pq, crs=None)

    index_path = tmp_path / "enrichment_snapshots.json"
    index_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0",
                "domains": {
                    "bad_crs": {
                        "sources": [{"source": "https://example.test/bad_crs"}],
                        "subdivided": {"path": str(sub_pq), "sha256": _sha256(sub_pq)},
                        "intact": {"path": str(tmp_path / "missing_intact.parquet"), "sha256": ""},
                    }
                },
            }
        )
    )
    workspace = WorkspacePaths(tmp_path)

    with pytest.raises(AssertionError, match="missing configured domain"):
        verify_pipeline.check_boundary_snapshots(con, ["unindexed"], workspace=workspace)

    with pytest.raises(AssertionError, match="no PROJJSON CRS"):
        verify_pipeline.check_boundary_snapshots(con, ["bad_crs"], workspace=workspace)


def test_check_manifest_hashes_verifies_outputs_and_requires_snapshot_index_sha256(
    tmp_path: Path, monkeypatch
):
    out_pq = tmp_path / "out.parquet"
    out_pq.write_bytes(b"parquet-bytes")
    cache_pq = tmp_path / "gb_12nm_subdivided.parquet"
    cache_pq.write_bytes(b"cache-bytes")
    raw_meta = tmp_path / "boundary_sources.json"
    raw_meta.write_text('{"os_boundary_line": {}}\n')
    snap_idx = tmp_path / "enrichment_snapshots.json"
    snap_idx.write_text("{}\n")
    reg_toml = tmp_path / "enrichments.toml"
    reg_toml.write_text("enrichments = []\n")

    from pipeline_common import DEFAULT_DATA_LICENCE, RELEASE_ASSETS, VICE_COUNTY_LICENCE

    manifest_path = tmp_path / "manifest.json"
    manifest_data = {
        "schema_version": "1.0",
        "extent": "gb_12nm",
        "release_tag": "latest",
        "download_url": "https://github.com/owner/repo/releases/latest/download/",
        "crs": "EPSG:27700",
        "licence": "CC-BY-4.0",
        "boundary_cache": {
            "path": str(cache_pq),
            "sha256": _sha256(cache_pq),
            "boundary_sources_path": str(raw_meta),
            "boundary_sources_sha256": _sha256(raw_meta),
        },
        "outputs": {
            spec.key: {
                "path": str(out_pq),
                "sha256": _sha256(out_pq),
                "licence": (
                    VICE_COUNTY_LICENCE
                    if spec.licences == (VICE_COUNTY_LICENCE,)
                    else DEFAULT_DATA_LICENCE
                ),
            }
            for spec in RELEASE_ASSETS
            if spec.location == "dist"
        },
        "enrichments": {
            "registry": str(reg_toml),
            "registry_sha256": _sha256(reg_toml),
            "snapshot_index": str(snap_idx),
            "snapshot_index_sha256": _sha256(snap_idx),
        },
    }
    manifest_path.write_text(json.dumps(manifest_data))
    workspace = WorkspacePaths(tmp_path)

    verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Missing or invalid enriched fields must fail
    for field, bad_value, match in (
        ("schema_version", 1, "schema_version"),
        ("release_tag", "", "release_tag"),
        ("download_url", "http://insecure.test/", "https://"),
        ("crs", "EPSG:4326", "EPSG:27700"),
        ("licence", "", "licence"),
    ):
        bad_manifest = {**manifest_data, field: bad_value}
        manifest_path.write_text(json.dumps(bad_manifest))
        with pytest.raises(AssertionError, match=match):
            verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Missing required outputs in manifest must fail
    missing_outputs = json.loads(json.dumps(manifest_data))
    del missing_outputs["outputs"]["bng_admin_bridge_vice_county"]
    manifest_path.write_text(json.dumps(missing_outputs))
    with pytest.raises(AssertionError, match="bng_admin_bridge_vice_county"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Missing or empty output licence must fail for both vice-county and permissive outputs
    for output_key in (
        "bng_admin_bridge_vice_county",
        "osgb_vice_counties_gpkg",
        "bng_grid_100km",
    ):
        missing_licence = json.loads(json.dumps(manifest_data))
        del missing_licence["outputs"][output_key]["licence"]
        manifest_path.write_text(json.dumps(missing_licence))
        with pytest.raises(AssertionError, match=rf"{output_key}.*licence"):
            verify_pipeline.check_manifest_hashes(workspace=workspace)

    empty_licence = json.loads(json.dumps(manifest_data))
    empty_licence["outputs"]["bng_grid_100km"]["licence"] = "   "
    manifest_path.write_text(json.dumps(empty_licence))
    with pytest.raises(AssertionError, match=r"bng_grid_100km.*licence"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Bad vice_county output licence must fail
    bad_vc_licence = json.loads(json.dumps(manifest_data))
    bad_vc_licence["outputs"]["bng_admin_bridge_vice_county"]["licence"] = "CC-BY-4.0"
    manifest_path.write_text(json.dumps(bad_vc_licence))
    with pytest.raises(AssertionError, match="GPL-3.0-only"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    bad_vc_gpkg_licence = json.loads(json.dumps(manifest_data))
    bad_vc_gpkg_licence["outputs"]["osgb_vice_counties_gpkg"]["licence"] = "CC-BY-4.0"
    manifest_path.write_text(json.dumps(bad_vc_gpkg_licence))
    with pytest.raises(AssertionError, match="GPL-3.0-only"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Permissive output declaring GPL-3.0-only (including whitespace-padded) must fail
    for gpl_value in ("GPL-3.0-only", " GPL-3.0-only "):
        gpl_on_permissive = json.loads(json.dumps(manifest_data))
        gpl_on_permissive["outputs"]["bng_admin_bridge"]["licence"] = gpl_value
        manifest_path.write_text(json.dumps(gpl_on_permissive))
        with pytest.raises(
            AssertionError, match=r"bng_admin_bridge.*must not declare 'GPL-3\.0-only'"
        ):
            verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Missing snapshot_index_sha256 must fail
    del manifest_data["enrichments"]["snapshot_index_sha256"]
    manifest_path.write_text(json.dumps(manifest_data))
    with pytest.raises(AssertionError, match="missing snapshot_index_sha256"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    # Boundary cache and boundary source metadata digests are required and checked
    manifest_data["enrichments"]["snapshot_index_sha256"] = _sha256(snap_idx)
    manifest_path.write_text(json.dumps({**manifest_data, "boundary_cache": {}}))
    with pytest.raises(AssertionError, match="boundary_cache"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    missing_source_digest = json.loads(json.dumps(manifest_data))
    missing_source_digest["boundary_cache"].pop("boundary_sources_sha256")
    manifest_path.write_text(json.dumps(missing_source_digest))
    with pytest.raises(AssertionError, match="boundary_sources_sha256"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    missing_cache_digest = json.loads(json.dumps(manifest_data))
    missing_cache_digest["boundary_cache"].pop("sha256")
    manifest_path.write_text(json.dumps(missing_cache_digest))
    with pytest.raises(AssertionError, match="sha256"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    manifest_path.write_text(json.dumps(manifest_data))
    raw_meta.write_text('{"tampered": true}\n')
    with pytest.raises(AssertionError, match="SHA-256 mismatch.*boundary_sources"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)

    raw_meta.write_text('{"os_boundary_line": {}}\n')
    cache_pq.write_bytes(b"tampered-cache")
    with pytest.raises(AssertionError, match="SHA-256 mismatch.*boundary_cache"):
        verify_pipeline.check_manifest_hashes(workspace=workspace)


def test_configured_domains_indexed_and_covered_by_verify_invariants():
    repo_root = Path(__file__).resolve().parent.parent
    configured = [
        entry["domain"]
        for entry in tomllib.loads((repo_root / "enrichments.toml").read_text())["enrichments"]
    ]
    snapshots = json.loads((repo_root / "enrichment_snapshots.json").read_text())["domains"]
    assert set(configured) == set(snapshots), (
        "enrichments.toml domains and enrichment_snapshots.json domains must match"
    )

    covered = {"country"} | {domain for domain, *_ in verify_pipeline.DOMAIN_INVARIANTS}
    missing_invariants = sorted(set(configured) - covered)
    assert not missing_invariants, (
        f"Configured domains missing from verify_pipeline.DOMAIN_INVARIANTS: {missing_invariants}"
    )


def test_check_bridge_parquet_and_domain_routing(con, tmp_path: Path):
    default_workspace = WorkspacePaths()
    assert verify_pipeline.target_bridge_file("country") == default_workspace.bridge_parquet.name
    assert (
        verify_pipeline.target_bridge_file("vice_county")
        == default_workspace.vice_county_bridge_parquet.name
    )

    clean_pq = tmp_path / "bridge_clean.parquet"
    con.execute(f"""
        COPY (
            SELECT
                'TQ3080' AS bng_ref,
                '1km' AS resolution,
                'country' AS domain,
                'E92000001' AS entity_code,
                'England' AS entity_name,
                500000.0 AS intersection_area_m2,
                50.0 AS coverage_pct
        ) TO '{clean_pq}' (FORMAT PARQUET)
    """)
    assert (
        verify_pipeline._check_bridge_parquet(
            con,
            clean_pq,
            forbidden_domain_sql="domain = 'vice_county'",
            forbidden_label="leaked vice_county",
        )
        == 1
    )

    with pytest.raises(AssertionError, match="leaked country"):
        verify_pipeline._check_bridge_parquet(
            con,
            clean_pq,
            forbidden_domain_sql="domain <> 'vice_county'",
            forbidden_label="leaked country",
        )

    sliver_pq = tmp_path / "bridge_sliver.parquet"
    con.execute(f"""
        COPY (
            SELECT
                'TQ3080' AS bng_ref,
                '1km' AS resolution,
                'country' AS domain,
                'E92000001' AS entity_code,
                'England' AS entity_name,
                0.5 AS intersection_area_m2,
                0.00005 AS coverage_pct
        ) TO '{sliver_pq}' (FORMAT PARQUET)
    """)
    with pytest.raises(AssertionError, match="sliver"):
        verify_pipeline._check_bridge_parquet(
            con,
            sliver_pq,
            forbidden_domain_sql="domain = 'vice_county'",
            forbidden_label="leaked vice_county",
        )


def test_check_parquet_kv_metadata_and_gpkg_bridge_indexes(con, tmp_path: Path):
    pq_ok = tmp_path / "ok.parquet"
    con.execute(f"""
        COPY (SELECT 1 AS a) TO '{pq_ok}' (
            FORMAT PARQUET,
            KV_METADATA {{
                'title': 'OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) Test',
                'licence': 'GPL-3.0-only',
                'attribution': 'BRC',
                'version': '2026.12'
            }}
        )
    """)
    verify_pipeline.check_parquet_kv_metadata(con, pq_ok, expected_licence="GPL-3.0-only")

    with pytest.raises(AssertionError, match="licence"):
        verify_pipeline.check_parquet_kv_metadata(con, pq_ok, expected_licence="CC-BY-4.0")

    pq_missing = tmp_path / "missing.parquet"
    con.execute(f"COPY (SELECT 1 AS a) TO '{pq_missing}' (FORMAT PARQUET)")
    with pytest.raises(AssertionError, match="missing Parquet metadata"):
        verify_pipeline.check_parquet_kv_metadata(con, pq_missing)

    pq_dup_geo = tmp_path / "dup_geo.parquet"
    geo_stub = json.dumps({"version": "1.1.0", "primary_column": "geometry", "columns": {}})
    con.execute(f"""
        COPY (SELECT ST_SetCRS(ST_MakeEnvelope(0, 0, 1, 1), 'EPSG:27700') AS geometry)
        TO '{pq_dup_geo}' (FORMAT PARQUET, KV_METADATA {{'geo': '{geo_stub}'}})
    """)
    with pytest.raises(AssertionError, match="duplicate Parquet metadata key"):
        verify_pipeline.check_parquet_kv_metadata(con, pq_dup_geo)

    gpkg_path = tmp_path / "bridge.gpkg"
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute(
            "CREATE TABLE bng_admin_bridge (domain TEXT, resolution TEXT, bng_ref TEXT, entity_code TEXT)"
        )
        with pytest.raises(AssertionError, match="missing SQLite index"):
            verify_pipeline.check_gpkg_bridge_indexes(gcon)

        for col in ("domain", "resolution", "bng_ref", "entity_code"):
            gcon.execute(f'CREATE INDEX "idx_bng_admin_bridge_{col}" ON bng_admin_bridge ("{col}")')
        verify_pipeline.check_gpkg_bridge_indexes(gcon)


def test_check_datapackage_and_sha256sums_consistency(tmp_path: Path, monkeypatch):
    from ci_helpers.release_packaging import generate_datapackage, generate_sha256sums
    from pipeline_common import core_release_assets

    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    for layer_name, _, _ in verify_pipeline.LAYERS:
        (dist_dir / f"{layer_name}.parquet").write_bytes(b"grid")
    for extra in (
        "bng_admin_bridge.parquet",
        "bng_admin_bridge_vice_county.parquet",
        "bng_entities.parquet",
        "osgb_grids.gpkg",
        "osgb_vice_counties.gpkg",
    ):
        (dist_dir / extra).write_bytes(b"data")

    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text('{"schema_version": "1.0"}\n')
    snapshots_path = tmp_path / "enrichment_snapshots.json"
    snapshots_path.write_text('{"schema_version": "1.0", "domains": {}}\n')
    dp_path = tmp_path / "datapackage.json"
    sums_path = dist_dir / "SHA256SUMS"

    generate_datapackage(
        dist_dir=dist_dir,
        manifest_path=manifest_path,
        snapshots_path=snapshots_path,
        out_path=dp_path,
    )
    core_assets = core_release_assets(dist_dir, manifest_path, snapshots_path)
    generate_sha256sums([*core_assets, dp_path], sums_path)

    workspace = WorkspacePaths(tmp_path)

    # Empty manifest/snapshots lack upstream_sources/domains, so add one source to pass package check
    dp_obj = json.loads(dp_path.read_text())
    dp_obj["sources"] = [{"title": "OS", "path": "https://example.test/os"}]
    dp_path.write_text(json.dumps(dp_obj))
    generate_sha256sums([*core_assets, dp_path], sums_path)

    verify_pipeline.check_datapackage(workspace=workspace)
    verify_pipeline.check_sha256sums(workspace=workspace)

    # GPL-3.0-only on permissive resource fails check_datapackage
    dp_bad_lic = json.loads(dp_path.read_text())
    dp_bad_lic["resources"][0]["licenses"].append({"name": "GPL-3.0-only"})
    dp_path.write_text(json.dumps(dp_bad_lic))
    with pytest.raises(AssertionError, match="must not declare GPL-3.0-only"):
        verify_pipeline.check_datapackage(workspace=workspace)

    # Tampering with a resource hash fails check_datapackage
    dp = json.loads(dp_path.read_text())
    dp["resources"][0]["hash"] = "sha256:" + "0" * 64
    dp_path.write_text(json.dumps(dp))
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_datapackage(workspace=workspace)

    # Duplicate or unexpected entries fail check_sha256sums
    orig_sums = sums_path.read_text()
    sums_path.write_text(orig_sums + f"{'a' * 64}  SHA256SUMS\n")
    with pytest.raises(AssertionError, match="unexpected checksum entry"):
        verify_pipeline.check_sha256sums(workspace=workspace)

    first_line = orig_sums.splitlines()[0]
    sums_path.write_text(orig_sums + first_line + "\n")
    with pytest.raises(AssertionError, match="duplicate checksum entry"):
        verify_pipeline.check_sha256sums(workspace=workspace)

    # Tampering with SHA256SUMS fails check_sha256sums
    sums_path.write_text(orig_sums.replace(_sha256(dp_path), "f" * 64))
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_sha256sums(workspace=workspace)

    # Missing upstream source URL in datapackage.json fails check_datapackage
    manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0",
                "upstream_sources": {
                    "os_boundary_line": {"api_url": "https://example.test/missing-os"}
                },
            }
        )
    )
    dp_path.write_text(json.dumps(dp_obj))
    with pytest.raises(AssertionError, match="missing upstream source URL"):
        verify_pipeline.check_datapackage(workspace=workspace)

    # Mismatched Parquet columns vs schema.fields fails check_datapackage(con)
    manifest_path.write_text('{"schema_version": "1.0"}\n')
    con_pq = verify_pipeline.open_duckdb()
    try:
        con_pq.execute(
            f"COPY (SELECT 'TQ' AS wrong_col) TO '{dist_dir / 'bng_grid_100km.parquet'}' (FORMAT PARQUET)"
        )
        dp_cols = json.loads(dp_path.read_text())
        grid_path = dist_dir / "bng_grid_100km.parquet"
        for res in dp_cols["resources"]:
            if res["name"] == "bng_grid_100km":
                res["bytes"] = grid_path.stat().st_size
                res["hash"] = f"sha256:{_sha256(grid_path)}"
        dp_path.write_text(json.dumps(dp_cols))
        with pytest.raises(AssertionError, match="schema.fields"):
            verify_pipeline.check_datapackage(con_pq, workspace=workspace)
    finally:
        con_pq.close()


def test_committed_manifests_and_datapackage_stay_aligned():
    from pipeline_common import DATASET_CRS, VICE_COUNTY_LICENCE, collect_upstream_sources

    repo_root = Path(__file__).resolve().parent.parent
    manifest = json.loads((repo_root / "manifest.json").read_text())
    snapshots = json.loads((repo_root / "enrichment_snapshots.json").read_text())
    datapackage = json.loads((repo_root / "datapackage.json").read_text())

    assert manifest["schema_version"] == "1.0"
    for field in ("release_tag", "download_url", "crs", "licence"):
        assert isinstance(manifest.get(field), str) and manifest[field]
    assert manifest["download_url"].startswith("https://")
    assert manifest["crs"] == DATASET_CRS
    assert {
        "bng_admin_bridge_vice_county",
        "bng_entities",
        "osgb_vice_counties_gpkg",
    } <= set(manifest["outputs"])
    assert manifest["outputs"]["bng_admin_bridge_vice_county"]["licence"] == VICE_COUNTY_LICENCE
    assert manifest["outputs"]["osgb_vice_counties_gpkg"]["licence"] == VICE_COUNTY_LICENCE

    assert snapshots["schema_version"] == "1.0"
    for domain_name, entry in snapshots["domains"].items():
        sources = entry.get("sources")
        assert isinstance(sources, list) and sources, f"{domain_name} missing sources"
        for src in sources:
            assert str(src.get("source", "")).startswith("https://"), (
                f"{domain_name}: non-HTTPS source {src.get('source')!r}"
            )

    expected_urls = {s["path"] for s in collect_upstream_sources(manifest, snapshots)}
    dp_urls = {s.get("path") for s in datapackage["sources"]}
    assert expected_urls <= dp_urls, f"datapackage.json missing {sorted(expected_urls - dp_urls)}"
    for res in datapackage["resources"]:
        licences = [lic["name"] for lic in res["licenses"]]
        if res["name"] in ("bng_admin_bridge_vice_county", "osgb_vice_counties_gpkg"):
            assert licences == [VICE_COUNTY_LICENCE]
        else:
            assert VICE_COUNTY_LICENCE not in licences


def test_datapackage_validates_against_frictionless_v2_schema():
    import copy

    import jsonschema

    repo_root = Path(__file__).resolve().parent.parent
    # Vendored from https://datapackage.org/profiles/2.0/datapackage.json (Unlicense / public domain).
    schema = json.loads(
        (repo_root / "tests" / "fixtures" / "frictionless_datapackage_v2.json").read_text()
    )
    datapackage = json.loads((repo_root / "datapackage.json").read_text())
    validator = jsonschema.Draft7Validator(schema)
    validator.validate(datapackage)

    bad_field_type = copy.deepcopy(datapackage)
    bad_field_type["resources"][0]["schema"]["fields"][0]["type"] = "not-a-valid-type"
    with pytest.raises(jsonschema.ValidationError):
        validator.validate(bad_field_type)

    bad_licence = copy.deepcopy(datapackage)
    bad_licence["resources"][0]["licenses"] = [{"title": "Missing name and path"}]
    with pytest.raises(jsonschema.ValidationError):
        validator.validate(bad_licence)


def test_check_gpkg_dataset_metadata_and_standard_validity(con, tmp_path: Path):
    layer_pq = tmp_path / "grid.parquet"
    con.execute(f"""
        COPY (
            SELECT 'TQ38' AS bng_ref,
                   ST_SetCRS(ST_MakeEnvelope(530000, 180000, 540000, 190000), 'EPSG:27700') AS geometry
        ) TO '{layer_pq}' (FORMAT PARQUET)
    """)
    gpkg_path = tmp_path / "osgb_grids.gpkg"
    with GeoPackageBuilder(gpkg_path) as pkg:
        pkg.add_layer(layer_pq, "bng_grid_10km")
        pkg.set_contents(
            "bng_grid_10km",
            identifier="British National Grid (EPSG:27700, OSGB36) 10km Grid Tiles",
            description="British National Grid (EPSG:27700, OSGB36) 10km Grid Tiles.",
        )
        pkg.set_metadata(
            {
                "title": "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) Test",
                "crs": "EPSG:27700",
                "licence": "CC-BY-4.0 + OGL-UK-3.0",
                "licence_url": "https://creativecommons.org/licenses/by/4.0/",
                "attribution": "Contains Ordnance Survey data licensed under OGL-UK-3.0.",
                "version": "2026.12",
            }
        )

    assert terrio.validate_gpkg(gpkg_path)["valid"]
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        md = verify_pipeline.check_gpkg_dataset_metadata(
            gcon,
            gpkg_path,
            expected_licence="CC-BY-4.0 + OGL-UK-3.0",
            expected_licence_url="https://creativecommons.org/licenses/by/4.0/",
            attribution_markers=("Ordnance Survey", "OGL-UK-3.0"),
        )
    assert md["licence"] == "CC-BY-4.0 + OGL-UK-3.0"
    verify_pipeline.check_gpkg_standard_validity(gpkg_path)
    assert "source" not in md

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute(
            "UPDATE gpkg_metadata SET metadata = replace(metadata, 'CC-BY-4.0 + OGL-UK-3.0', "
            "'CC-BY-4.0')"
        )
        gcon.commit()
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        with pytest.raises(AssertionError, match="licence"):
            verify_pipeline.check_gpkg_dataset_metadata(
                gcon,
                gpkg_path,
                expected_licence="CC-BY-4.0 + OGL-UK-3.0",
                expected_licence_url="https://creativecommons.org/licenses/by/4.0/",
                attribution_markers=("Ordnance Survey",),
            )

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute("DELETE FROM gpkg_extensions WHERE table_name = 'gpkg_metadata_reference'")
        gcon.commit()
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        with pytest.raises(AssertionError, match="extension"):
            verify_pipeline.check_gpkg_dataset_metadata(
                gcon,
                gpkg_path,
                expected_licence="CC-BY-4.0",
                expected_licence_url="https://creativecommons.org/licenses/by/4.0/",
                attribution_markers=("Ordnance Survey",),
            )
    with pytest.raises(AssertionError, match="invalid GeoPackage"):
        verify_pipeline.check_gpkg_standard_validity(gpkg_path)


def test_check_vice_county_gpkg_validates_layers_indexes_and_metadata(con, tmp_path: Path):
    import build_bridge

    boundaries_pq = tmp_path / "vice_county.parquet"
    bridge_pq = tmp_path / "bng_admin_bridge_vice_county.parquet"
    gpkg_path = tmp_path / "osgb_vice_counties.gpkg"

    con.execute(f"""
        COPY (
            SELECT '1' AS entity_code, 'West Cornwall' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(130000, 20000, 180000, 50000), 'EPSG:27700') AS geometry
        ) TO '{boundaries_pq}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'SW43' AS bng_ref, '10km' AS resolution, 'vice_county' AS domain,
                   '1' AS entity_code, 'West Cornwall' AS entity_name,
                   50000000.0 AS intersection_area_m2, 50.0 AS coverage_pct
        ) TO '{bridge_pq}' (FORMAT PARQUET)
    """)

    build_bridge.build_vice_county_gpkg(boundaries_pq, bridge_pq, gpkg_path)

    b_rows, br_rows = verify_pipeline.check_vice_county_gpkg(
        con,
        workspace=WorkspacePaths(tmp_path),
        gpkg_path=gpkg_path,
        boundaries_parquet=boundaries_pq,
        bridge_parquet=bridge_pq,
        expected_boundary_rows=1,
    )
    assert (b_rows, br_rows) == (1, 1)

    # Row count mismatch fails
    with pytest.raises(AssertionError, match="expected 2"):
        verify_pipeline.check_vice_county_gpkg(
            con,
            workspace=WorkspacePaths(tmp_path),
            gpkg_path=gpkg_path,
            boundaries_parquet=boundaries_pq,
            bridge_parquet=bridge_pq,
            expected_boundary_rows=2,
        )

    # Missing attribute index fails
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute('DROP INDEX "idx_bng_admin_bridge_vice_county_entity_code"')
        gcon.commit()
    with pytest.raises(AssertionError, match="missing SQLite index"):
        verify_pipeline.check_vice_county_gpkg(
            con,
            workspace=WorkspacePaths(tmp_path),
            gpkg_path=gpkg_path,
            boundaries_parquet=boundaries_pq,
            bridge_parquet=bridge_pq,
            expected_boundary_rows=1,
        )

    # Rebuild and drop metadata -> fails
    build_bridge.build_vice_county_gpkg(boundaries_pq, bridge_pq, gpkg_path)
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute("DELETE FROM gpkg_metadata_reference")
        gcon.commit()
    with pytest.raises(AssertionError, match="gpkg_metadata"):
        verify_pipeline.check_vice_county_gpkg(
            con,
            workspace=WorkspacePaths(tmp_path),
            gpkg_path=gpkg_path,
            boundaries_parquet=boundaries_pq,
            bridge_parquet=bridge_pq,
            expected_boundary_rows=1,
        )

    # Rebuild and drop rtree extension -> fails
    build_bridge.build_vice_county_gpkg(boundaries_pq, bridge_pq, gpkg_path)
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gcon.execute("DELETE FROM gpkg_extensions WHERE extension_name = 'gpkg_rtree_index'")
        gcon.commit()
    with pytest.raises(AssertionError, match="gpkg_rtree_index"):
        verify_pipeline.check_vice_county_gpkg(
            con,
            workspace=WorkspacePaths(tmp_path),
            gpkg_path=gpkg_path,
            boundaries_parquet=boundaries_pq,
            bridge_parquet=bridge_pq,
            expected_boundary_rows=1,
        )


def test_check_vice_county_gpkg_requires_boundaries_parquet_and_row_parity(con, tmp_path: Path):
    import build_bridge

    boundaries_pq = tmp_path / "vice_county.parquet"
    bridge_pq = tmp_path / "bng_admin_bridge_vice_county.parquet"
    gpkg_path = tmp_path / "osgb_vice_counties.gpkg"

    con.execute(f"""
        COPY (
            SELECT '1' AS entity_code, 'West Cornwall' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(130000, 20000, 180000, 50000), 'EPSG:27700') AS geometry
        ) TO '{boundaries_pq}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'SW43' AS bng_ref, '10km' AS resolution, 'vice_county' AS domain,
                   '1' AS entity_code, 'West Cornwall' AS entity_name,
                   50000000.0 AS intersection_area_m2, 50.0 AS coverage_pct
        ) TO '{bridge_pq}' (FORMAT PARQUET)
    """)
    build_bridge.build_vice_county_gpkg(boundaries_pq, bridge_pq, gpkg_path)

    # Missing boundaries Parquet must fail instead of skipping parity
    boundaries_pq.unlink()
    with pytest.raises(AssertionError, match=r"Missing.*vice_county\.parquet"):
        verify_pipeline.check_vice_county_gpkg(
            con,
            workspace=WorkspacePaths(tmp_path),
            gpkg_path=gpkg_path,
            boundaries_parquet=boundaries_pq,
            bridge_parquet=bridge_pq,
            expected_boundary_rows=1,
        )

    # Row count mismatch between GeoPackage and boundaries Parquet must fail
    con.execute(f"""
        COPY (
            SELECT '1' AS entity_code, 'West Cornwall' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(130000, 20000, 180000, 50000), 'EPSG:27700') AS geometry
            UNION ALL
            SELECT '2' AS entity_code, 'East Cornwall' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(180000, 20000, 220000, 60000), 'EPSG:27700') AS geometry
        ) TO '{boundaries_pq}' (FORMAT PARQUET)
    """)
    with pytest.raises(AssertionError, match=r"vice_county \(1\) !=.*\(2\)"):
        verify_pipeline.check_vice_county_gpkg(
            con,
            workspace=WorkspacePaths(tmp_path),
            gpkg_path=gpkg_path,
            boundaries_parquet=boundaries_pq,
            bridge_parquet=bridge_pq,
            expected_boundary_rows=1,
        )
