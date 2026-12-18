"""Fast synthetic unit tests for verify_pipeline snapshot and manifest gates."""

from __future__ import annotations

import contextlib
import hashlib
import json
import sqlite3
import tomllib
from pathlib import Path

import pytest

import verify_pipeline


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
        "schema_version": 1,
        "domains": {
            "dom_a": {
                "subdivided": {"path": str(sub_pq), "sha256": _sha256(sub_pq)},
                "intact": {"path": str(intact_pq), "sha256": _sha256(intact_pq)},
            }
        },
    }
    index_path.write_text(json.dumps(index_data))
    monkeypatch.setattr(verify_pipeline, "SNAPSHOTS_INDEX_PATH", index_path)

    verify_pipeline.check_boundary_snapshots(con, ["dom_a"])

    # Mismatched subdivided hash fails fast
    index_data["domains"]["dom_a"]["subdivided"]["sha256"] = "0" * 64
    index_path.write_text(json.dumps(index_data))
    with pytest.raises(AssertionError, match="SHA-256 mismatch"):
        verify_pipeline.check_boundary_snapshots(con, ["dom_a"])


def test_check_boundary_snapshots_rejects_missing_domain_and_bad_crs(
    con, tmp_path: Path, monkeypatch
):
    sub_pq = tmp_path / "bad_crs_subdivided.parquet"
    _write_snapshot(con, sub_pq, crs=None)

    index_path = tmp_path / "enrichment_snapshots.json"
    index_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "domains": {
                    "bad_crs": {
                        "subdivided": {"path": str(sub_pq), "sha256": _sha256(sub_pq)},
                        "intact": {"path": str(tmp_path / "missing_intact.parquet"), "sha256": ""},
                    }
                },
            }
        )
    )
    monkeypatch.setattr(verify_pipeline, "SNAPSHOTS_INDEX_PATH", index_path)

    with pytest.raises(AssertionError, match="missing configured domain"):
        verify_pipeline.check_boundary_snapshots(con, ["unindexed"])

    with pytest.raises(AssertionError, match="no PROJJSON CRS"):
        verify_pipeline.check_boundary_snapshots(con, ["bad_crs"])


def test_check_manifest_hashes_verifies_outputs_and_requires_snapshot_index_sha256(
    tmp_path: Path, monkeypatch
):
    out_pq = tmp_path / "out.parquet"
    out_pq.write_bytes(b"parquet-bytes")
    snap_idx = tmp_path / "enrichment_snapshots.json"
    snap_idx.write_text("{}\n")
    reg_toml = tmp_path / "enrichments.toml"
    reg_toml.write_text("enrichments = []\n")

    manifest_path = tmp_path / "manifest.json"
    manifest_data = {
        "outputs": {"grid": {"path": str(out_pq), "sha256": _sha256(out_pq)}},
        "enrichments": {
            "registry": str(reg_toml),
            "registry_sha256": _sha256(reg_toml),
            "snapshot_index": str(snap_idx),
            "snapshot_index_sha256": _sha256(snap_idx),
        },
    }
    manifest_path.write_text(json.dumps(manifest_data))
    monkeypatch.setattr(verify_pipeline, "MANIFEST_PATH", manifest_path)

    verify_pipeline.check_manifest_hashes()

    # Missing snapshot_index_sha256 must fail
    del manifest_data["enrichments"]["snapshot_index_sha256"]
    manifest_path.write_text(json.dumps(manifest_data))
    with pytest.raises(AssertionError, match="missing snapshot_index_sha256"):
        verify_pipeline.check_manifest_hashes()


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
    assert verify_pipeline._domain_bridge_path("country") == verify_pipeline.BRIDGE_PARQUET
    assert (
        verify_pipeline._domain_bridge_path("vice_county")
        == verify_pipeline.VICE_COUNTY_BRIDGE_PARQUET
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
