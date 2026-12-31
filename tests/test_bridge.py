"""Unit and integration tests for the Star Schema bridge engine and subdivide benchmark."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import terrio

import benchmark_subdivide
import build_bridge
import pipeline_common
import verify_pipeline
from boundary_snapshots import BoundarySnapshotStore, Enrichment
from pipeline_common import WorkspacePaths


@pytest.fixture(scope="module")
def con():
    conn = build_bridge.open_duckdb()
    yield conn
    conn.close()


def _write_subdivided_snapshot(con, path: Path, select_sql: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY ({select_sql}) TO '{path}' (FORMAT PARQUET)")


def _make_enrichment(
    domain: str,
    cache_pq: Path,
    name: str = "Test Domain",
    *,
    licence: str = "OGL v3.0",
) -> Enrichment:
    return Enrichment(
        domain=domain,
        name=name,
        source_type="parquet",
        source=str(cache_pq),
        raw_parquet=cache_pq,
        cache_parquet=cache_pq,
        code_column="entity_code",
        name_column="entity_name",
        licence=licence,
    )


def test_build_domain_bridge_sliver_filter_coverage_and_offshore(con, tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    store = BoundarySnapshotStore(workspace)
    grids_dir = workspace.dist_dir
    grids_dir.mkdir()
    cache_pq = tmp_path / "cache_entities.parquet"

    # Two adjacent subdivided snapshots:
    #   ENT_A: x in [0, 1600], y in [0, 1000], plus a 0.5 m^2 sliver jutting into [0, 1] x [1000, 1000.5]
    #   ENT_B: x in [1600, 2000], y in [0, 1000]
    _write_subdivided_snapshot(
        con,
        cache_pq,
        """
        SELECT 'A01' AS entity_code, 'Alpha' AS entity_name,
               ST_SetCRS(
                   ST_Union(
                       ST_MakeEnvelope(0, 0, 1600, 1000),
                       ST_MakeEnvelope(0, 1000, 1, 1000.5)
                   ),
                   'EPSG:27700'
               ) AS geom
        UNION ALL
        SELECT 'B02' AS entity_code, 'Beta' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(1600, 0, 2000, 1000), 'EPSG:27700') AS geom
        """,
    )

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

    enrichment = _make_enrichment("test_admin", cache_pq, "Test Admin")

    out_pq = workspace.bridge_parquet
    build_bridge.build_bridge_parquet(
        con,
        [enrichment],
        workspace=workspace,
        store=store,
        resolutions=[("1km", 1_000)],
    )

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


def test_build_bridge_parquet_reuses_per_domain_cache(con, tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    store = BoundarySnapshotStore(workspace)
    grids_dir = workspace.dist_dir
    grids_dir.mkdir()
    bridge_cache = workspace.bridge_cache_dir
    cache_a = tmp_path / "cache_a.parquet"
    cache_b = tmp_path / "cache_b.parquet"
    grid_1km = grids_dir / "bng_grid_1km.parquet"

    _write_subdivided_snapshot(
        con,
        cache_a,
        """
        SELECT 'A01' AS entity_code, 'Alpha' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    _write_subdivided_snapshot(
        con,
        cache_b,
        """
        SELECT 'B01' AS entity_code, 'Beta' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    con.execute(f"""
        COPY (
            SELECT 'T1' AS bng_ref,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{grid_1km}' (FORMAT PARQUET)
    """)

    dom_a = _make_enrichment("dom_a", cache_a, "Domain A")
    dom_b = _make_enrichment("dom_b", cache_b, "Domain B")

    t1 = build_bridge.build_bridge_parquet(
        con,
        [dom_a],
        workspace=workspace,
        store=store,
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
        workspace=workspace,
        store=store,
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
        workspace=workspace,
        store=store,
        resolutions=[("1km", 1_000)],
        bridge_cache_dir=bridge_cache,
        force=True,
    )
    assert t3["total_rows"] == 2
    assert cached_a.stat().st_mtime_ns > mtime_a


def test_build_bridge_splits_vice_county_and_writes_entities_lookup(con, tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    store = BoundarySnapshotStore(workspace)
    _setup_grid_1km(con, tmp_path)
    country_cache = tmp_path / "country_subdivided.parquet"
    vice_cache = tmp_path / "vice_county_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        country_cache,
        """
        SELECT 'E1' AS entity_code, 'England' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        UNION ALL
        SELECT 'W1' AS entity_code, 'Wales' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(5000, 5000, 6000, 6000), 'EPSG:27700') AS geom
        """,
    )
    _write_subdivided_snapshot(
        con,
        vice_cache,
        """
        SELECT 'VC1' AS entity_code, 'VC 1' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        UNION ALL
        SELECT 'VC2' AS entity_code, 'VC 2' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(5000, 5000, 6000, 6000), 'EPSG:27700') AS geom
        """,
    )
    country = _make_enrichment("country", country_cache, "Country")
    vice_county = _make_enrichment("vice_county", vice_cache, "Vice County", licence="GPL-3.0")

    primary_pq = workspace.bridge_parquet
    vice_pq = workspace.vice_county_bridge_parquet
    entities_pq = workspace.entities_parquet
    telemetry = build_bridge.build_bridge_parquet(
        con,
        [country, vice_county],
        workspace=workspace,
        store=store,
        vice_county_output_path=vice_pq,
        entities_output_path=entities_pq,
        resolutions=[("1km", 1_000)],
    )

    assert telemetry["total_rows"] == 1
    assert telemetry["vice_county_rows"] == 1
    assert telemetry["entities_rows"] == 4

    primary_rows = con.execute(f"""
        SELECT bng_ref, resolution, domain, entity_code, entity_name,
               ROUND(coverage_pct, 3)
        FROM read_parquet('{primary_pq}')
    """).fetchall()
    assert primary_rows == [("T1", "1km", "country", "E1", "England", 100.0)]

    primary_kv = verify_pipeline.check_parquet_kv_metadata(
        con, primary_pq, expected_licence="CC-BY-4.0"
    )
    assert "Ordnance Survey" in primary_kv["attribution"]
    assert "OGL-UK-3.0" in primary_kv["attribution"]

    vice_rows = con.execute(f"""
        SELECT bng_ref, resolution, domain, entity_code, entity_name,
               ROUND(coverage_pct, 3)
        FROM read_parquet('{vice_pq}')
    """).fetchall()
    assert vice_rows == [("T1", "1km", "vice_county", "VC1", "VC 1", 100.0)]

    vice_kv = verify_pipeline.check_parquet_kv_metadata(
        con, vice_pq, expected_licence="GPL-3.0-only"
    )
    assert "Biological Records Centre" in vice_kv["attribution"]
    assert "GPL-3.0-only" in vice_kv["attribution"]

    entity_cols = [
        r[0]
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{entities_pq}')").fetchall()
    ]
    assert entity_cols == [
        "domain",
        "entity_code",
        "entity_name",
        "licence",
        "target_bridge_file",
    ]
    entity_rows = con.execute(f"""
        SELECT domain, entity_code, entity_name, licence, target_bridge_file
        FROM read_parquet('{entities_pq}')
        ORDER BY domain, entity_code
    """).fetchall()
    assert entity_rows == [
        ("country", "E1", "England", "OGL-UK-3.0", "bng_admin_bridge.parquet"),
        ("country", "W1", "Wales", "OGL-UK-3.0", "bng_admin_bridge.parquet"),
        (
            "vice_county",
            "VC1",
            "VC 1",
            "GPL-3.0-only",
            "bng_admin_bridge_vice_county.parquet",
        ),
        (
            "vice_county",
            "VC2",
            "VC 2",
            "GPL-3.0-only",
            "bng_admin_bridge_vice_county.parquet",
        ),
    ]

    entities_kv = verify_pipeline.check_parquet_kv_metadata(
        con, entities_pq, expected_licence="CC-BY-4.0"
    )
    assert "OGL-UK-3.0" in entities_kv["attribution"]


def test_main_cli_splits_vice_county_and_keeps_gpkg_permissive(con, tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    grids_dir = workspace.dist_dir
    grids_dir.mkdir()
    for res_label, size in build_bridge.RESOLUTIONS:
        con.execute(f"""
            COPY (
                SELECT 'T1' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, {size}, {size}), 'EPSG:27700') AS geometry
            ) TO '{grids_dir / f"bng_grid_{res_label}.parquet"}' (FORMAT PARQUET)
        """)
    gpkg_path = grids_dir / "osgb_grids.gpkg"
    terrio.convert(str(grids_dir / "bng_grid_1km.parquet"), str(gpkg_path), nln="bng_grid_1km")

    cli_cache = tmp_path / "cli_dom_subdivided.parquet"
    vice_cache = tmp_path / "vice_county_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        cli_cache,
        """
        SELECT 'C01' AS entity_code, 'CLI Entity' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    _write_subdivided_snapshot(
        con,
        vice_cache,
        """
        SELECT 'V01' AS entity_code, 'VC 1' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    registry_path = tmp_path / "enrichments.toml"
    registry_path.write_text(
        f"""
[[enrichments]]
domain = "cli_dom"
name = "CLI Domain"
source_type = "parquet"
source = "{cli_cache}"
cache_parquet = "{cli_cache}"
code_column = "entity_code"
name_column = "entity_name"

[[enrichments]]
domain = "vice_county"
name = "Vice County"
source_type = "parquet"
source = "{vice_cache}"
cache_parquet = "{vice_cache}"
code_column = "entity_code"
name_column = "entity_name"
licence = "GPL-3.0"
attribution = "Watsonian Vice-County boundaries maintained by BRC (GPL-3.0)."
""".strip()
        + "\n"
    )
    snapshots_index_path = tmp_path / "enrichment_snapshots.json"
    snapshots_index_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0",
                "domains": {
                    "cli_dom": {
                        "fragments": 1,
                        "max_vertices": 5,
                        "subdivided": {
                            "filename": cli_cache.name,
                            "sha256": build_bridge.sha256_file(cli_cache),
                        },
                    },
                    "vice_county": {
                        "fragments": 1,
                        "max_vertices": 5,
                        "subdivided": {
                            "filename": vice_cache.name,
                            "sha256": build_bridge.sha256_file(vice_cache),
                        },
                    },
                },
            }
        )
    )
    vice_intact_pq = tmp_path / "vice_county.parquet"
    con.execute(f"""
        COPY (
            SELECT 'V01' AS entity_code, 'VC 1' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{vice_intact_pq}' (FORMAT PARQUET)
    """)
    snap_data = json.loads(snapshots_index_path.read_text())
    snap_data["domains"]["vice_county"]["intact"] = {
        "filename": vice_intact_pq.name,
        "path": str(vice_intact_pq),
        "sha256": build_bridge.sha256_file(vice_intact_pq),
    }
    snapshots_index_path.write_text(json.dumps(snap_data))
    workspace.manifest_path.write_text("{}\n")

    built_at = "2026-11-30T23:45:00+00:00"
    expected_ts = "2026-11-30T23:45:00.000Z"
    build_bridge.main(
        [
            "--registry",
            str(registry_path),
            "--snapshots-index",
            str(snapshots_index_path),
            "--built-at",
            built_at,
        ],
        workspace=workspace,
    )

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        gpkg_contents = dict(
            gcon.execute("SELECT table_name, data_type FROM gpkg_contents").fetchall()
        )
        assert gpkg_contents["bng_admin_bridge"] == "attributes"
        assert "bng_admin_bridge_vice_county" not in gpkg_contents
        assert "vice_county" not in gpkg_contents
        gpkg_rows = gcon.execute(
            "SELECT domain, COUNT(*) FROM bng_admin_bridge GROUP BY domain"
        ).fetchall()
        assert gpkg_rows == [("cli_dom", len(build_bridge.RESOLUTIONS))]

        bridge_id, bridge_desc = gcon.execute(
            "SELECT identifier, description FROM gpkg_contents WHERE table_name = ?",
            ["bng_admin_bridge"],
        ).fetchone()
        assert bridge_id == "British National Grid (EPSG:27700, OSGB36) Administrative Bridge"
        assert bridge_desc == (
            "British National Grid (EPSG:27700, OSGB36) Administrative Bridge linking Grid Tiles "
            "to six OGL-UK-3.0 Domains (excludes vice_county). "
            "Licence: CC-BY-4.0 + OGL-UK-3.0."
        )

        ext_rows = set(
            gcon.execute(
                "SELECT table_name, column_name, extension_name FROM gpkg_extensions "
                "WHERE extension_name = 'gpkg_metadata'"
            ).fetchall()
        )
        assert ext_rows == {
            ("gpkg_metadata", None, "gpkg_metadata"),
            ("gpkg_metadata_reference", None, "gpkg_metadata"),
        }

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
        assert standard_uri == "https://github.com/charlesroper/OSGB_Grids_Plus"
        assert mime_type == "application/json"
        md = json.loads(raw_md)
        assert md == {
            "title": (
                "OSGB Grids Plus: British National Grid (EPSG:27700, OSGB36) "
                "Grid Tiles & Administrative Bridge"
            ),
            "crs": "EPSG:27700",
            "licence": "CC-BY-4.0 + OGL-UK-3.0",
            "licence_url": "https://creativecommons.org/licenses/by/4.0/",
            "attribution": (
                "OSGB Grids Plus by Charles Roper "
                "(https://github.com/charlesroper/OSGB_Grids_Plus). "
                "Contains Ordnance Survey, Marine Management Organisation (MMO), "
                "Welsh National Marine Plan, Marine Scotland, Office for National Statistics "
                "(ONS), Natural England, Natural Resources Wales (NRW), and NatureScot data "
                "© Crown copyright and database right 2026, licensed under OGL-UK-3.0."
            ),
            "version": "2026.11",
        }
        bridge_time = gcon.execute(
            "SELECT last_change FROM gpkg_contents WHERE table_name = 'bng_admin_bridge'"
        ).fetchone()[0]
        assert bridge_time == expected_ts
        metadata_time = gcon.execute("SELECT timestamp FROM gpkg_metadata_reference").fetchone()[0]
        assert metadata_time == expected_ts
    assert terrio.validate_gpkg(gpkg_path)["valid"]

    bridge_kv = verify_pipeline.check_parquet_kv_metadata(
        con, workspace.bridge_parquet, expected_licence="CC-BY-4.0"
    )
    assert bridge_kv["version"] == "2026.11"

    vc_gpkg = workspace.vice_county_gpkg_path
    assert vc_gpkg.exists()
    with contextlib.closing(sqlite3.connect(vc_gpkg)) as vcon:
        vc_contents = dict(
            vcon.execute("SELECT table_name, data_type FROM gpkg_contents").fetchall()
        )
        assert vc_contents == {
            "vice_county": "features",
            "bng_admin_bridge_vice_county": "attributes",
        }
        assert vcon.execute('SELECT COUNT(*) FROM "vice_county"').fetchone()[0] == 1
        assert vcon.execute('SELECT COUNT(*) FROM "bng_admin_bridge_vice_county"').fetchone()[
            0
        ] == len(build_bridge.RESOLUTIONS)
        vc_times = {
            row[0] for row in vcon.execute("SELECT last_change FROM gpkg_contents").fetchall()
        }
        assert vc_times == {expected_ts}
        vc_metadata_time = vcon.execute("SELECT timestamp FROM gpkg_metadata_reference").fetchone()[
            0
        ]
        assert vc_metadata_time == expected_ts

    primary_rows = con.execute(
        f"SELECT domain, COUNT(*) FROM read_parquet('{workspace.bridge_parquet}') GROUP BY domain"
    ).fetchall()
    assert primary_rows == [("cli_dom", len(build_bridge.RESOLUTIONS))]

    vice_rows = con.execute(
        f"SELECT domain, COUNT(*) FROM read_parquet('{workspace.vice_county_bridge_parquet}') "
        "GROUP BY domain"
    ).fetchall()
    assert vice_rows == [("vice_county", len(build_bridge.RESOLUTIONS))]

    entity_rows = con.execute(f"""
        SELECT domain, entity_code, entity_name, licence, target_bridge_file
        FROM read_parquet('{workspace.entities_parquet}')
        ORDER BY domain
    """).fetchall()
    assert entity_rows == [
        ("cli_dom", "C01", "CLI Entity", "OGL-UK-3.0", "bng_admin_bridge.parquet"),
        (
            "vice_county",
            "V01",
            "VC 1",
            "GPL-3.0-only",
            "bng_admin_bridge_vice_county.parquet",
        ),
    ]

    manifest = json.loads(workspace.manifest_path.read_text())
    assert manifest["built_at"] == built_at
    assert manifest["outputs"]["bng_admin_bridge"]["rows"] == len(build_bridge.RESOLUTIONS)
    assert manifest["outputs"]["bng_admin_bridge_vice_county"]["rows"] == len(
        build_bridge.RESOLUTIONS
    )
    assert manifest["outputs"]["bng_entities"]["rows"] == 2
    vc_gpkg_meta = manifest["outputs"]["osgb_vice_counties_gpkg"]
    assert vc_gpkg_meta["licence"] == "GPL-3.0-only"
    assert vc_gpkg_meta["boundary_rows"] == 1
    assert vc_gpkg_meta["bridge_rows"] == len(build_bridge.RESOLUTIONS)
    assert vc_gpkg_meta["size_bytes"] == vc_gpkg.stat().st_size
    assert vc_gpkg_meta["sha256"] == build_bridge.sha256_file(vc_gpkg)
    assert vc_gpkg_meta["gpkg_registration_method"] in ("terrio", "sqlite3")
    assert "gpkg_build_seconds" not in vc_gpkg_meta
    assert "gpkg_registration_seconds" not in manifest["outputs"]["bng_admin_bridge"]
    for domain_meta in manifest["enrichments"]["domains"].values():
        assert "join_seconds" not in domain_meta
        assert "hydrate_seconds" not in domain_meta
        assert "hydrated" not in domain_meta

    first_manifest = workspace.manifest_path.read_bytes()
    first_gpkg = gpkg_path.read_bytes()
    first_vc_gpkg = vc_gpkg.read_bytes()
    build_bridge.main(
        [
            "--registry",
            str(registry_path),
            "--snapshots-index",
            str(snapshots_index_path),
            "--built-at",
            built_at,
        ],
        workspace=workspace,
    )
    assert workspace.manifest_path.read_bytes() == first_manifest
    assert gpkg_path.read_bytes() == first_gpkg
    assert vc_gpkg.read_bytes() == first_vc_gpkg

    next_year_ts = "2027-03-15T12:00:00+00:00"
    build_bridge.main(
        [
            "--registry",
            str(registry_path),
            "--snapshots-index",
            str(snapshots_index_path),
            "--built-at",
            next_year_ts,
        ],
        workspace=workspace,
    )
    bridge_kv_2027 = verify_pipeline.check_parquet_kv_metadata(
        con, workspace.bridge_parquet, expected_licence="CC-BY-4.0"
    )
    assert bridge_kv_2027["version"] == "2027.03"
    assert (
        "© Crown copyright and database right 2027, licensed under OGL-UK-3.0."
        in (bridge_kv_2027["attribution"])
    )
    assert "2026" not in bridge_kv_2027["attribution"]

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        md_2027 = json.loads(gcon.execute("SELECT metadata FROM gpkg_metadata").fetchone()[0])
    assert md_2027["version"] == "2027.03"
    assert (
        "© Crown copyright and database right 2027, licensed under OGL-UK-3.0."
        in (md_2027["attribution"])
    )
    assert "2026" not in md_2027["attribution"]

    first_2027_gpkg = gpkg_path.read_bytes()
    first_2027_bridge = workspace.bridge_parquet.read_bytes()
    build_bridge.main(
        [
            "--registry",
            str(registry_path),
            "--snapshots-index",
            str(snapshots_index_path),
            "--built-at",
            next_year_ts,
        ],
        workspace=workspace,
    )
    assert gpkg_path.read_bytes() == first_2027_gpkg
    assert workspace.bridge_parquet.read_bytes() == first_2027_bridge


def test_benchmark_subdivide_verifies_parity_and_computes_speedup(con, tmp_path: Path):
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


def test_benchmark_subdivide_derives_resolutions_from_grid_catalogue(
    con, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    expected = {spec.label: spec.size_m for spec in pipeline_common.GRID_RESOLUTIONS}
    assert benchmark_subdivide.RESOLUTION_SIZES == expected

    parser = benchmark_subdivide.build_parser()
    args = parser.parse_args([])
    assert args.resolutions == ["100km", "50km", "20km", "10km", "5km", "2km", "1km"]

    synthetic = (
        SimpleNamespace(label="40km", size_m=40_000),
        SimpleNamespace(label="4km", size_m=4_000),
    )
    monkeypatch.setattr(benchmark_subdivide, "GRID_RESOLUTIONS", synthetic)
    synth_parser = benchmark_subdivide.build_parser()
    assert synth_parser.parse_args([]).resolutions == ["40km", "4km"]
    assert synth_parser.parse_args(["--resolutions", "4km"]).resolutions == ["4km"]
    with pytest.raises(SystemExit):
        synth_parser.parse_args(["--resolutions", "100km"])

    raw_pq = tmp_path / "raw.parquet"
    sub_pq = tmp_path / "sub.parquet"
    dist_dir = tmp_path / "dist"
    dist_dir.mkdir()
    grid_pq = dist_dir / "bng_grid_4km.parquet"
    con.execute(f"""
        COPY (
            SELECT 'E92000001' AS Census_Code, 'England' AS Name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 4000, 4000), 'EPSG:27700') AS geometry
        ) TO '{raw_pq}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'E92000001' AS entity_code, 'England' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 4000, 4000), 'EPSG:27700') AS geom
        ) TO '{sub_pq}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'T1' AS bng_ref,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 4000, 4000), 'EPSG:27700') AS geometry
        ) TO '{grid_pq}' (FORMAT PARQUET)
    """)
    monkeypatch.setattr(benchmark_subdivide, "DIST_DIR", dist_dir)

    benchmark_subdivide.main(
        ["--raw", str(raw_pq), "--subdivided", str(sub_pq), "--resolutions", "4km"]
    )
    out = capsys.readouterr().out
    assert "| `4km` | 1 | 1 |" in out


def _setup_grid_1km(con, tmp_path: Path) -> WorkspacePaths:
    workspace = WorkspacePaths(tmp_path)
    grids_dir = workspace.dist_dir
    grids_dir.mkdir(exist_ok=True)
    grid_1km = grids_dir / "bng_grid_1km.parquet"
    con.execute(f"""
        COPY (
            SELECT 'T1' AS bng_ref,
                   ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geometry
        ) TO '{grid_1km}' (FORMAT PARQUET)
    """)
    return workspace


def test_build_bridge_offline_from_local_snapshots_makes_no_network_calls(con, tmp_path: Path):
    workspace = _setup_grid_1km(con, tmp_path)
    cache_pq = tmp_path / "cache" / "local_dom_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        cache_pq,
        """
        SELECT 'L01' AS entity_code, 'Local Entity' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    snapshot_index = {
        "schema_version": "1.0",
        "domains": {
            "local_dom": {
                "fragments": 1,
                "max_vertices": 5,
                "subdivided": {
                    "filename": cache_pq.name,
                    "sha256": build_bridge.sha256_file(cache_pq),
                },
            }
        },
    }

    def _fail_download(url: str, dest: Path):
        raise AssertionError("unexpected network call during offline local build")

    store = BoundarySnapshotStore(workspace, downloader=_fail_download)
    telemetry = build_bridge.build_bridge_parquet(
        con,
        [_make_enrichment("local_dom", cache_pq)],
        workspace=workspace,
        store=store,
        resolutions=[("1km", 1_000)],
        snapshot_index=snapshot_index,
    )
    assert telemetry["total_rows"] == 1
    meta = telemetry["domains"]["local_dom"]
    assert meta["hydrated"] is False
    assert meta["hydrate_seconds"] == 0.0
    assert meta["cache_sha256"] == snapshot_index["domains"]["local_dom"]["subdivided"]["sha256"]


def test_build_bridge_hydrates_missing_snapshot_from_release_and_verifies_sha256(
    con, tmp_path: Path
):
    workspace = _setup_grid_1km(con, tmp_path)
    upstream_pq = tmp_path / "upstream_hyd_dom_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        upstream_pq,
        """
        SELECT 'H01' AS entity_code, 'Hydrated Entity' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 500, 1000), 'EPSG:27700') AS geom
        """,
    )
    payload = upstream_pq.read_bytes()
    expected_sha = build_bridge.sha256_file(upstream_pq)

    cache_pq = tmp_path / "cache" / "hyd_dom_subdivided.parquet"
    snapshot_index = {
        "schema_version": "1.0",
        "domains": {
            "hyd_dom": {
                "fragments": 1,
                "max_vertices": 5,
                "subdivided": {
                    "filename": "hyd_dom_subdivided.parquet",
                    "sha256": expected_sha,
                },
            }
        },
    }

    requested_urls: list[str] = []
    base_url = "https://example.test/releases/download/boundaries-cache"

    def _fake_download(url: str, dest: Path):
        requested_urls.append(url)
        assert url == f"{base_url}/hyd_dom_subdivided.parquet"
        dest.write_bytes(payload)

    store = BoundarySnapshotStore(workspace, release_base_url=base_url, downloader=_fake_download)
    out_pq = workspace.bridge_parquet
    telemetry = build_bridge.build_bridge_parquet(
        con,
        [_make_enrichment("hyd_dom", cache_pq)],
        workspace=workspace,
        store=store,
        resolutions=[("1km", 1_000)],
        snapshot_index=snapshot_index,
    )

    assert requested_urls == [f"{base_url}/hyd_dom_subdivided.parquet"]
    assert cache_pq.exists()
    assert build_bridge.sha256_file(cache_pq) == expected_sha
    assert telemetry["total_rows"] == 1
    meta = telemetry["domains"]["hyd_dom"]
    assert meta["hydrated"] is True
    assert meta["hydrate_seconds"] >= 0.0
    rows = con.execute(
        f"SELECT bng_ref, entity_code, ROUND(coverage_pct, 3) FROM read_parquet('{out_pq}')"
    ).fetchall()
    assert rows == [("T1", "H01", 50.0)]


def test_build_bridge_rejects_sha256_mismatch_hydrated_and_local(con, tmp_path: Path):
    workspace = _setup_grid_1km(con, tmp_path)
    src_pq = tmp_path / "valid.parquet"
    _write_subdivided_snapshot(
        con,
        src_pq,
        """
        SELECT 'X01' AS entity_code, 'Valid' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    payload = src_pq.read_bytes()
    wrong_sha = "0" * 64

    # 1. Hydrated mismatch fails fast and cleans up temp/target files before join
    hyd_cache = tmp_path / "cache" / "bad_hyd_subdivided.parquet"
    hyd_index = {
        "schema_version": "1.0",
        "domains": {
            "bad_hyd": {
                "fragments": 1,
                "max_vertices": 5,
                "subdivided": {"filename": "bad_hyd_subdivided.parquet", "sha256": wrong_sha},
            }
        },
    }

    def _write_payload(url: str, dest: Path) -> None:
        dest.write_bytes(payload)

    store = BoundarySnapshotStore(workspace, downloader=_write_payload)
    out_pq = workspace.bridge_parquet
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        build_bridge.build_bridge_parquet(
            con,
            [_make_enrichment("bad_hyd", hyd_cache)],
            workspace=workspace,
            store=store,
            resolutions=[("1km", 1_000)],
            snapshot_index=hyd_index,
        )
    assert not hyd_cache.exists()
    assert not hyd_cache.with_suffix(".tmp.parquet").exists()
    assert not out_pq.exists()

    # 2. Local mismatch fails fast before any join runs
    local_cache = tmp_path / "cache" / "bad_local_subdivided.parquet"
    local_cache.parent.mkdir(parents=True, exist_ok=True)
    local_cache.write_bytes(payload)
    local_index = {
        "schema_version": "1.0",
        "domains": {
            "bad_local": {
                "fragments": 1,
                "max_vertices": 5,
                "subdivided": {"filename": local_cache.name, "sha256": wrong_sha},
            }
        },
    }

    def _fail_download(url: str, dest: Path):
        raise AssertionError("unexpected network call")

    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        build_bridge.build_bridge_parquet(
            con,
            [_make_enrichment("bad_local", local_cache)],
            workspace=workspace,
            store=BoundarySnapshotStore(workspace, downloader=_fail_download),
            resolutions=[("1km", 1_000)],
            snapshot_index=local_index,
        )
    assert not out_pq.exists()


def test_build_bridge_selective_domain_force_and_unknown_domain_validation(con, tmp_path: Path):
    workspace = _setup_grid_1km(con, tmp_path)
    store = BoundarySnapshotStore(workspace)
    bridge_cache = workspace.bridge_cache_dir
    cache_a = tmp_path / "cache_a.parquet"
    cache_b = tmp_path / "cache_b.parquet"
    _write_subdivided_snapshot(
        con,
        cache_a,
        """
        SELECT 'A01' AS entity_code, 'Alpha' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    _write_subdivided_snapshot(
        con,
        cache_b,
        """
        SELECT 'B01' AS entity_code, 'Beta' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    dom_a = _make_enrichment("dom_a", cache_a, "Domain A")
    dom_b = _make_enrichment("dom_b", cache_b, "Domain B")

    t1 = build_bridge.build_bridge_parquet(
        con,
        [dom_a, dom_b],
        workspace=workspace,
        store=store,
        resolutions=[("1km", 1_000)],
        bridge_cache_dir=bridge_cache,
    )
    assert t1["total_rows"] == 2
    mtime_a = (bridge_cache / "dom_a.parquet").stat().st_mtime_ns
    mtime_b = (bridge_cache / "dom_b.parquet").stat().st_mtime_ns

    t2 = build_bridge.build_bridge_parquet(
        con,
        [dom_a, dom_b],
        workspace=workspace,
        store=store,
        resolutions=[("1km", 1_000)],
        bridge_cache_dir=bridge_cache,
        domains=["dom_a"],
        force=True,
    )
    assert t2["total_rows"] == 2
    assert (bridge_cache / "dom_a.parquet").stat().st_mtime_ns > mtime_a
    assert (bridge_cache / "dom_b.parquet").stat().st_mtime_ns == mtime_b
    assert t2["domains"]["dom_b"]["join_seconds"] == 0.0

    with pytest.raises(ValueError, match="Unknown domain"):
        build_bridge.build_bridge_parquet(
            con,
            [dom_a, dom_b],
            workspace=workspace,
            store=store,
            resolutions=[("1km", 1_000)],
            bridge_cache_dir=bridge_cache,
            domains=["nonexistent"],
            force=True,
        )


def test_build_bridge_rejects_coverage_over_100_and_cached_slivers(con, tmp_path: Path):
    workspace = _setup_grid_1km(con, tmp_path)
    store = BoundarySnapshotStore(workspace)
    bridge_cache = workspace.bridge_cache_dir
    bridge_cache.mkdir(parents=True)

    # 1. Duplicate full-tile snapshot fragments produce coverage_pct = 200.0 -> fail fast
    dup_cache = tmp_path / "dup_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        dup_cache,
        """
        SELECT 'E1' AS entity_code, 'Overlap' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        UNION ALL
        SELECT 'E1' AS entity_code, 'Overlap' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    sentinel_pq = bridge_cache / "dup_dom.parquet"
    con.execute(f"""
        COPY (
            SELECT 'T1' AS bng_ref, '1km' AS resolution, 'dup_dom' AS domain,
                   'E1' AS entity_code, 'Overlap' AS entity_name,
                   1000000.0 AS intersection_area_m2, 100.0 AS coverage_pct
        ) TO '{sentinel_pq}' (FORMAT PARQUET)
    """)
    sentinel_mtime = sentinel_pq.stat().st_mtime_ns

    out_pq = workspace.bridge_parquet
    with pytest.raises(ValueError, match="coverage_pct"):
        build_bridge.build_bridge_parquet(
            con,
            [_make_enrichment("dup_dom", dup_cache)],
            workspace=workspace,
            store=store,
            resolutions=[("1km", 1_000)],
            bridge_cache_dir=bridge_cache,
            force=True,
        )
    assert sentinel_pq.stat().st_mtime_ns == sentinel_mtime
    assert not out_pq.exists()

    # 2. Cached per-domain bridge with a < 1.0 m^2 sliver -> fail fast before output assembly
    sliver_sub = tmp_path / "sliver_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        sliver_sub,
        """
        SELECT 'S1' AS entity_code, 'Sliver' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    sliver_bridge = bridge_cache / "sliver_dom.parquet"
    con.execute(f"""
        COPY (
            SELECT 'T1' AS bng_ref, '1km' AS resolution, 'sliver_dom' AS domain,
                   'S1' AS entity_code, 'Sliver' AS entity_name,
                   0.5 AS intersection_area_m2, 0.00005 AS coverage_pct
        ) TO '{sliver_bridge}' (FORMAT PARQUET)
    """)
    with pytest.raises(ValueError, match="intersection_area_m2"):
        build_bridge.build_bridge_parquet(
            con,
            [_make_enrichment("sliver_dom", sliver_sub)],
            workspace=workspace,
            store=store,
            resolutions=[("1km", 1_000)],
            bridge_cache_dir=bridge_cache,
            force=False,
        )
    assert not out_pq.exists()


def _setup_cli_workspace(con, tmp_path: Path) -> tuple[WorkspacePaths, Path, Path]:
    workspace = WorkspacePaths(tmp_path)
    grids_dir = workspace.dist_dir
    grids_dir.mkdir()
    for res_label, size in build_bridge.RESOLUTIONS:
        con.execute(f"""
            COPY (
                SELECT 'T1' AS bng_ref,
                       ST_SetCRS(ST_MakeEnvelope(0, 0, {size}, {size}), 'EPSG:27700') AS geometry
            ) TO '{grids_dir / f"bng_grid_{res_label}.parquet"}' (FORMAT PARQUET)
        """)

    terrio.convert(
        str(grids_dir / "bng_grid_1km.parquet"),
        str(grids_dir / "osgb_grids.gpkg"),
        nln="bng_grid_1km",
    )

    sub_pq = tmp_path / "cli_dom_subdivided.parquet"
    _write_subdivided_snapshot(
        con,
        sub_pq,
        """
        SELECT 'C01' AS entity_code, 'CLI Entity' AS entity_name,
               ST_SetCRS(ST_MakeEnvelope(0, 0, 1000, 1000), 'EPSG:27700') AS geom
        """,
    )
    registry_path = tmp_path / "enrichments.toml"
    registry_path.write_text(
        f"""
[[enrichments]]
domain = "cli_dom"
name = "CLI Domain"
source_type = "parquet"
source = "{sub_pq}"
cache_parquet = "{sub_pq}"
code_column = "entity_code"
name_column = "entity_name"
""".strip()
        + "\n"
    )
    snapshots_index_path = tmp_path / "enrichment_snapshots.json"
    snapshots_index_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0",
                "domains": {
                    "cli_dom": {
                        "fragments": 1,
                        "max_vertices": 5,
                        "subdivided": {
                            "filename": sub_pq.name,
                            "sha256": build_bridge.sha256_file(sub_pq),
                        },
                    }
                },
            }
        )
    )
    return workspace, registry_path, snapshots_index_path


def test_main_cli_parses_repeatable_domain_and_snapshots_index(con, tmp_path: Path):
    workspace, registry_path, snapshots_index_path = _setup_cli_workspace(con, tmp_path)
    workspace.manifest_path.write_text("{}\n")

    build_bridge.main(
        [
            "--registry",
            str(registry_path),
            "--snapshots-index",
            str(snapshots_index_path),
            "--release-base-url",
            "https://example.test/releases/download/boundaries-cache",
            "--domain",
            "cli_dom",
            "--force",
        ],
        workspace=workspace,
    )

    manifest = json.loads(workspace.manifest_path.read_text())
    assert manifest["schema_version"] == "1.0"
    assert manifest["release_tag"] == "latest"
    assert (
        manifest["download_url"]
        == "https://github.com/charlesroper/OSGB_Grids_Plus/releases/latest/download/"
    )
    assert manifest["crs"] == "EPSG:27700"
    assert manifest["licence"] == "CC-BY-4.0"
    assert manifest["enrichments"]["snapshot_index"] == str(snapshots_index_path)
    assert manifest["enrichments"]["snapshot_index_sha256"] == build_bridge.sha256_file(
        snapshots_index_path
    )
    assert manifest["outputs"]["bng_admin_bridge"]["rows"] == len(build_bridge.RESOLUTIONS)
    assert manifest["outputs"]["bng_admin_bridge"]["licence"] == "CC-BY-4.0"
    assert manifest["outputs"]["bng_admin_bridge_vice_county"]["licence"] == "GPL-3.0-only"
    assert manifest["outputs"]["bng_entities"]["licence"] == "CC-BY-4.0"
    assert manifest["outputs"]["osgb_grids_gpkg"]["licence"] == "CC-BY-4.0"


def test_build_vice_county_gpkg_builds_layers_indexes_and_metadata(con, tmp_path: Path):
    boundaries_pq = tmp_path / "vice_county.parquet"
    bridge_pq = tmp_path / "bng_admin_bridge_vice_county.parquet"
    gpkg_path = tmp_path / "osgb_vice_counties.gpkg"

    # Mixed POLYGON and MULTIPOLYGON in EPSG:27700
    con.execute(f"""
        COPY (
            SELECT '1' AS entity_code, 'West Cornwall' AS entity_name,
                   ST_SetCRS(ST_MakeEnvelope(130000, 20000, 180000, 50000), 'EPSG:27700') AS geometry
            UNION ALL
            SELECT '2' AS entity_code, 'East Cornwall' AS entity_name,
                   ST_SetCRS(
                       ST_Union(
                           ST_MakeEnvelope(180000, 20000, 220000, 60000),
                           ST_MakeEnvelope(225000, 20000, 230000, 25000)
                       ),
                       'EPSG:27700'
                   ) AS geometry
        ) TO '{boundaries_pq}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT 'SW43' AS bng_ref, '10km' AS resolution, 'vice_county' AS domain,
                   '1' AS entity_code, 'West Cornwall' AS entity_name,
                   50000000.0 AS intersection_area_m2, 50.0 AS coverage_pct
            UNION ALL
            SELECT 'SX15' AS bng_ref, '10km' AS resolution, 'vice_county' AS domain,
                   '2' AS entity_code, 'East Cornwall' AS entity_name,
                   100000000.0 AS intersection_area_m2, 100.0 AS coverage_pct
        ) TO '{bridge_pq}' (FORMAT PARQUET)
    """)

    built_at = datetime(2026, 11, 30, 23, 45, tzinfo=timezone.utc)
    method, boundary_rows = build_bridge.build_vice_county_gpkg(
        boundaries_pq,
        bridge_pq,
        gpkg_path,
        source_url="https://example.test/vice_county.shp",
        built_at=built_at,
    )
    assert method in ("terrio", "sqlite3")
    assert boundary_rows == 2
    assert gpkg_path.exists()

    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        srs_ids = {r[0] for r in gcon.execute("SELECT srs_id FROM gpkg_spatial_ref_sys").fetchall()}
        assert 27700 in srs_ids

        geom_cols = gcon.execute(
            "SELECT table_name, column_name, geometry_type_name, srs_id FROM gpkg_geometry_columns"
        ).fetchall()
        assert geom_cols == [("vice_county", "geom", "MULTIPOLYGON", 27700)]

        contents = {
            r[0]: r[1:]
            for r in gcon.execute(
                "SELECT table_name, data_type, identifier, description, "
                "min_x, min_y, max_x, max_y, srs_id FROM gpkg_contents"
            ).fetchall()
        }
        assert set(contents) == {"vice_county", "bng_admin_bridge_vice_county"}
        vc_type, vc_id, vc_desc, min_x, min_y, max_x, max_y, vc_srs = contents["vice_county"]
        assert vc_type == "features"
        assert vc_srs == 27700
        assert vc_id and vc_desc
        assert "GPL-3.0-only" in vc_desc
        assert min_x < max_x and min_y < max_y

        br_type, br_id, br_desc, *_ = contents["bng_admin_bridge_vice_county"]
        assert br_type == "attributes"
        assert br_id and br_desc
        assert "GPL-3.0-only" in br_desc

        exts = {
            (r[0], r[1], r[2])
            for r in gcon.execute(
                "SELECT table_name, column_name, extension_name FROM gpkg_extensions"
            ).fetchall()
        }
        assert ("vice_county", "geom", "gpkg_rtree_index") in exts
        assert ("gpkg_metadata", None, "gpkg_metadata") in exts
        assert ("gpkg_metadata_reference", None, "gpkg_metadata") in exts
        assert gcon.execute("SELECT COUNT(*) FROM rtree_vice_county_geom").fetchone()[0] == 2

        leading_cols = {
            info[2]
            for (_, idx_name, *_rest) in gcon.execute(
                'PRAGMA index_list("bng_admin_bridge_vice_county")'
            ).fetchall()
            if (info := gcon.execute(f'PRAGMA index_info("{idx_name}")').fetchone()) is not None
        }
        assert {"bng_ref", "resolution", "entity_code"} <= leading_cols

        md_rows = gcon.execute(
            """
            SELECT r.reference_scope, m.mime_type, m.metadata
            FROM gpkg_metadata_reference r
            JOIN gpkg_metadata m ON r.md_file_id = m.id
            """
        ).fetchall()
        assert len(md_rows) == 1
        scope, mime_type, raw_md = md_rows[0]
        assert scope == "geopackage"
        assert mime_type == "application/json"
        md = json.loads(raw_md)
        assert md["licence"] == "GPL-3.0-only"
        assert md["licence_url"] == "https://www.gnu.org/licenses/gpl-3.0.html"
        assert md["source"] == "https://example.test/vice_county.shp"
        assert "Biological Records Centre" in md["attribution"]
        assert md["crs"] == "EPSG:27700"
        assert md["version"] == "2026.11"
        contents_times = {
            row[0] for row in gcon.execute("SELECT last_change FROM gpkg_contents").fetchall()
        }
        assert contents_times == {"2026-11-30T23:45:00.000Z"}
        md_time = gcon.execute("SELECT timestamp FROM gpkg_metadata_reference").fetchone()[0]
        assert md_time == "2026-11-30T23:45:00.000Z"
    assert terrio.validate_gpkg(gpkg_path)["valid"]
    first_bytes = gpkg_path.read_bytes()
    build_bridge.build_vice_county_gpkg(
        boundaries_pq,
        bridge_pq,
        gpkg_path,
        source_url="https://example.test/vice_county.shp",
        built_at=built_at,
    )
    assert gpkg_path.read_bytes() == first_bytes


def test_update_manifest_uses_explicit_timestamp_and_omits_runtime_telemetry(tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    workspace.dist_dir.mkdir(parents=True)
    workspace.bridge_parquet.write_bytes(b"bridge")
    workspace.enrichments_path.write_text("enrichments = []\n")
    workspace.manifest_path.write_text("{}\n")
    built_at = datetime(2026, 11, 30, 23, 45, tzinfo=timezone.utc)

    telemetry = {
        "total_rows": 1,
        "vice_county_rows": 0,
        "entities_rows": 0,
        "domains": {
            "country": {
                "domain": "country",
                "cache_sha256": "abc123",
                "hydrated": True,
                "hydrate_seconds": 1.25,
                "join_seconds": 32.251,
            }
        },
    }
    build_bridge.update_manifest(
        telemetry,
        "terrio",
        workspace=workspace,
        registry_path=workspace.enrichments_path,
        snapshots_index_path=workspace.snapshots_index_path,
        built_at=built_at,
    )
    first = workspace.manifest_path.read_bytes()
    updated = json.loads(first.decode())
    assert updated["built_at"] == "2026-11-30T23:45:00+00:00"
    assert updated["enrichments"]["domains"]["country"] == {
        "domain": "country",
        "cache_sha256": "abc123",
    }
    assert "gpkg_registration_seconds" not in updated["outputs"]["bng_admin_bridge"]

    telemetry["domains"]["country"]["join_seconds"] = 0.0
    telemetry["domains"]["country"]["hydrate_seconds"] = 0.0
    build_bridge.update_manifest(
        telemetry,
        "terrio",
        workspace=workspace,
        registry_path=workspace.enrichments_path,
        snapshots_index_path=workspace.snapshots_index_path,
        built_at=built_at,
    )
    assert workspace.manifest_path.read_bytes() == first

    z_built_at = "2026-11-30T23:45:00Z"
    build_bridge.update_manifest(
        telemetry,
        "terrio",
        workspace=workspace,
        registry_path=workspace.enrichments_path,
        snapshots_index_path=workspace.snapshots_index_path,
        built_at=z_built_at,
    )
    assert json.loads(workspace.manifest_path.read_text())["built_at"] == z_built_at


def test_update_manifest_raises_when_manifest_missing(tmp_path: Path):
    workspace = WorkspacePaths(tmp_path)
    workspace.dist_dir.mkdir(parents=True)
    workspace.bridge_parquet.write_bytes(b"bridge")
    workspace.enrichments_path.write_text("enrichments = []\n")

    telemetry = {
        "total_rows": 1,
        "vice_county_rows": 0,
        "entities_rows": 0,
        "domains": {},
    }
    with pytest.raises(FileNotFoundError, match=r"manifest\.json"):
        build_bridge.update_manifest(
            telemetry,
            "terrio",
            workspace=workspace,
            registry_path=workspace.enrichments_path,
            snapshots_index_path=workspace.snapshots_index_path,
        )
    assert not workspace.manifest_path.exists()


def test_main_cli_fails_without_printing_updated_when_manifest_missing(con, tmp_path: Path, capsys):
    workspace, registry_path, snapshots_index_path = _setup_cli_workspace(con, tmp_path)

    with pytest.raises(FileNotFoundError, match=r"manifest\.json"):
        build_bridge.main(
            [
                "--registry",
                str(registry_path),
                "--snapshots-index",
                str(snapshots_index_path),
            ],
            workspace=workspace,
        )

    out = capsys.readouterr().out
    assert "Updated " not in out
    assert not workspace.manifest_path.exists()


def test_update_manifest_failed_write_preserves_prior_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    workspace = WorkspacePaths(tmp_path)
    workspace.dist_dir.mkdir(parents=True)
    workspace.bridge_parquet.write_bytes(b"bridge")
    workspace.enrichments_path.write_text("enrichments = []\n")
    prior_text = json.dumps({"schema_version": "1.0", "outputs": {}}) + "\n"
    workspace.manifest_path.write_text(prior_text)

    real_replace = Path.replace

    def _fail_manifest_replace(self: Path, target: Path) -> Path:
        if target == workspace.manifest_path:
            raise OSError("simulated bridge manifest replace failure")
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", _fail_manifest_replace)

    telemetry = {
        "total_rows": 1,
        "vice_county_rows": 0,
        "entities_rows": 0,
        "domains": {},
    }
    with pytest.raises(OSError, match="simulated bridge manifest replace failure"):
        build_bridge.update_manifest(
            telemetry,
            "terrio",
            workspace=workspace,
            registry_path=workspace.enrichments_path,
            snapshots_index_path=workspace.snapshots_index_path,
        )

    assert workspace.manifest_path.read_text() == prior_text
    assert [p for p in tmp_path.rglob("*") if ".tmp" in p.name] == []
