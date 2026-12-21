#!/usr/bin/env -S uv run
"""Verification gate for OSGB Grids Plus: osbng parity, DINTY/20km unit tests, GeoParquet CRS, and schema invariants."""

from __future__ import annotations

import argparse
import contextlib
import json
import sqlite3
import sys
import tempfile
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import duckdb
import osbng

import build_cartography
from pipeline_common import (
    DATASET_CRS,
    VICE_COUNTY_BRIDGE_ASSET_NAME,
    VICE_COUNTY_GPKG_ASSET_NAME,
    VICE_COUNTY_LICENCE,
    collect_upstream_sources,
    core_release_assets,
    open_duckdb,
    sha256_file,
)

ENRICHMENTS_PATH = Path("enrichments.toml")
SNAPSHOTS_INDEX_PATH = Path("enrichment_snapshots.json")
BOUNDARY_CACHE = Path("data/cache/gb_12nm_subdivided.parquet")
VICE_COUNTY_BOUNDARIES_CACHE = Path("data/cache/enrichments/vice_county.parquet")
DIST_DIR = Path("dist")
BRIDGE_PARQUET = DIST_DIR / "bng_admin_bridge.parquet"
VICE_COUNTY_BRIDGE_PARQUET = DIST_DIR / VICE_COUNTY_BRIDGE_ASSET_NAME
ENTITIES_PARQUET = DIST_DIR / "bng_entities.parquet"
GPKG_PATH = DIST_DIR / "osgb_grids.gpkg"
VICE_COUNTY_GPKG_PATH = DIST_DIR / VICE_COUNTY_GPKG_ASSET_NAME
MANIFEST_PATH = Path("manifest.json")
DATAPACKAGE_PATH = Path("datapackage.json")
SHA256SUMS_PATH = DIST_DIR / "SHA256SUMS"
REQUIRED_MANIFEST_FIELDS = (
    "schema_version",
    "extent",
    "release_tag",
    "download_url",
    "crs",
    "licence",
)

LAYERS: list[tuple[str, int, str | None]] = [
    ("bng_grid_100km", 100_000, "100km"),
    ("bng_grid_50km", 50_000, "50km"),
    ("bng_grid_20km", 20_000, None),
    ("bng_grid_10km", 10_000, "10km"),
    ("bng_grid_5km", 5_000, "5km"),
    ("bng_grid_2km", 2_000, None),
    ("bng_grid_1km", 1_000, "1km"),
]

EXPECTED_COLUMNS = [
    "bng_ref",
    "tile_100km",
    "tile_10km",
    "england",
    "wales",
    "scotland",
    "geometry",
]

EXPECTED_BRIDGE_COLUMNS = [
    "bng_ref",
    "resolution",
    "domain",
    "entity_code",
    "entity_name",
    "intersection_area_m2",
    "coverage_pct",
]

EXPECTED_ENTITIES_COLUMNS = [
    "domain",
    "entity_code",
    "entity_name",
    "licence",
    "target_bridge_file",
]
REQUIRED_KV_KEYS = ("title", "licence", "attribution", "version")
REQUIRED_BRIDGE_INDEX_COLUMNS = ("domain", "resolution", "bng_ref", "entity_code")
REQUIRED_VICE_COUNTY_BRIDGE_INDEX_COLUMNS = ("bng_ref", "resolution", "entity_code")

RESOLUTION_AREAS: dict[str, float] = {
    layer_name.removeprefix("bng_grid_"): float(size * size) for layer_name, size, _ in LAYERS
}

DOMAIN_INVARIANTS: list[tuple[str, int, str, list[tuple[str, str]]]] = [
    ("itl1", 11, "entity_code = 'TLN'", [("TQ38", "TLI")]),
    (
        "county_unitary",
        207,
        "entity_code = 'E61000001' OR entity_code LIKE 'E07%'",
        [("TQ38", "E09000001")],
    ),
    ("westminster_const", 632, "entity_code LIKE 'N%'", [("TQ38", "E14001172")]),
    (
        "national_park",
        15,
        "entity_code LIKE 'N%'",
        [("NY20", "E26000011"), ("SH65", "W18000003"), ("NN99", "S21000003")],
    ),
    (
        "national_landscape",
        78,
        "entity_code = 'WNL-2456'",
        [("SO50", "ENL-37"), ("SS48", "WNL-2455"), ("HU34", "SNSA-1")],
    ),
    (
        "vice_county",
        111,
        "entity_code = '71'",
        [("TQ38", "21"), ("TQ38", "17"), ("SH65", "49"), ("NT27", "83")],
    ),
]


def _one(
    con: duckdb.DuckDBPyConnection, sql: str, params: list[Any] | None = None
) -> tuple[Any, ...]:
    row = (con.execute(sql, params) if params is not None else con.execute(sql)).fetchone()
    assert row is not None, f"Query returned no rows: {sql}"
    return row


def _bridge_quality_stats(con: duckdb.DuckDBPyConnection, parquet_path: Path) -> tuple[Any, ...]:
    area_case = (
        "CASE resolution "
        + " ".join(f"WHEN '{res}' THEN {area}::DOUBLE" for res, area in RESOLUTION_AREAS.items())
        + " END"
    )
    valid_res_sql = ", ".join(f"'{r}'" for r in RESOLUTION_AREAS)
    return _one(
        con,
        f"""
        SELECT
            COUNT(*) AS total,
            COUNT(DISTINCT (bng_ref, resolution, domain, entity_code)) AS distinct_keys,
            COUNT(*) FILTER (
                WHERE bng_ref IS NULL OR resolution IS NULL OR domain IS NULL
                   OR entity_code IS NULL OR entity_name IS NULL
                   OR intersection_area_m2 IS NULL OR coverage_pct IS NULL
            ) AS bad_nulls,
            COUNT(*) FILTER (WHERE resolution NOT IN ({valid_res_sql})) AS bad_res,
            COUNT(*) FILTER (WHERE intersection_area_m2 < 1.0) AS slivers,
            COUNT(*) FILTER (
                WHERE coverage_pct <= 0 OR coverage_pct > 100.0001
                   OR ABS(coverage_pct - (intersection_area_m2 / ({area_case}) * 100.0)) > 1e-6
            ) AS bad_cov
        FROM read_parquet('{parquet_path}')
    """,
    )


def _domain_bridge_path(domain_name: str) -> Path:
    return VICE_COUNTY_BRIDGE_PARQUET if domain_name == "vice_county" else BRIDGE_PARQUET


def _check_bridge_parquet(
    con: duckdb.DuckDBPyConnection,
    parquet_path: Path,
    *,
    forbidden_domain_sql: str,
    forbidden_label: str,
) -> int:
    assert parquet_path.exists(), f"Missing {parquet_path}"
    cols = [
        r[0]
        for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()
    ]
    assert cols == EXPECTED_BRIDGE_COLUMNS, (
        f"{parquet_path}: schema {cols} != {EXPECTED_BRIDGE_COLUMNS}"
    )
    total, distinct_keys, bad_nulls, bad_res, slivers, bad_cov = _bridge_quality_stats(
        con, parquet_path
    )
    assert total > 0, f"{parquet_path}: empty bridge table"
    assert total == distinct_keys, (
        f"{parquet_path}: duplicate (bng_ref, resolution, domain, entity_code) keys "
        f"({total} != {distinct_keys})"
    )
    assert bad_nulls == 0, f"{parquet_path}: {bad_nulls} unexpected NULLs"
    assert bad_res == 0, f"{parquet_path}: {bad_res} invalid resolution strings"
    assert slivers == 0, f"{parquet_path}: {slivers} sliver rows (< 1.0 m^2)"
    assert bad_cov == 0, f"{parquet_path}: {bad_cov} invalid coverage_pct values"
    forbidden_rows = _one(
        con,
        f"SELECT COUNT(*) FROM read_parquet('{parquet_path}') WHERE {forbidden_domain_sql}",
    )[0]
    assert forbidden_rows == 0, f"{parquet_path}: {forbidden_rows} {forbidden_label}"
    return total


def _assert_sha256(path: Path, expected_sha256: str, label: str) -> None:
    assert path.exists(), f"{label} missing on disk: {path}"
    actual = sha256_file(path)
    assert actual == expected_sha256, (
        f"SHA-256 mismatch for {label} ({path}): expected={expected_sha256} != disk={actual}"
    )


def check_manifest_hashes() -> None:
    if not MANIFEST_PATH.exists():
        return
    manifest = json.loads(MANIFEST_PATH.read_text())
    missing_fields = [
        key
        for key in REQUIRED_MANIFEST_FIELDS
        if not isinstance(manifest.get(key), str) or not manifest[key]
    ]
    assert not missing_fields, f"manifest.json missing or empty required field(s): {missing_fields}"
    assert manifest["schema_version"] == "1.0", (
        f"manifest.json schema_version={manifest['schema_version']!r}; expected '1.0'"
    )
    assert manifest["download_url"].startswith("https://"), (
        f"manifest.json download_url must use https://, got {manifest['download_url']!r}"
    )
    assert manifest["crs"] == DATASET_CRS, (
        f"manifest.json crs={manifest['crs']!r}; expected {DATASET_CRS!r}"
    )
    extent = manifest["extent"]
    assert extent == "gb_12nm", (
        f"manifest.json extent={extent!r}; rebuild default GB 12NM extent before verify_pipeline.py"
    )
    outputs = manifest.get("outputs", {})
    for required_out in (
        "bng_admin_bridge_vice_county",
        "bng_entities",
        "osgb_vice_counties_gpkg",
    ):
        assert required_out in outputs, f"manifest.json outputs missing {required_out!r}"
    for gpl_out in ("bng_admin_bridge_vice_county", "osgb_vice_counties_gpkg"):
        if "licence" in outputs[gpl_out]:
            assert outputs[gpl_out]["licence"] == VICE_COUNTY_LICENCE, (
                f"manifest.json outputs.{gpl_out} licence must be {VICE_COUNTY_LICENCE!r}"
            )
    for name, entry in outputs.items():
        _assert_sha256(Path(entry["path"]), entry["sha256"], f"manifest.json output {name}")
    if "enrichments" in manifest:
        enrichments_meta = manifest["enrichments"]
        assert "snapshot_index_sha256" in enrichments_meta, (
            "manifest.json enrichments missing snapshot_index_sha256"
        )
        _assert_sha256(
            Path(enrichments_meta["snapshot_index"]),
            enrichments_meta["snapshot_index_sha256"],
            "manifest.json snapshot_index",
        )
        if "registry_sha256" in enrichments_meta:
            _assert_sha256(
                Path(enrichments_meta["registry"]),
                enrichments_meta["registry_sha256"],
                "manifest.json enrichments.registry",
            )


def _expected_release_asset_paths() -> dict[str, Path]:
    return {p.name: p for p in core_release_assets(DIST_DIR, MANIFEST_PATH, SNAPSHOTS_INDEX_PATH)}


def check_datapackage(con: duckdb.DuckDBPyConnection | None = None) -> None:
    assert DATAPACKAGE_PATH.exists(), f"Missing {DATAPACKAGE_PATH}"
    dp = json.loads(DATAPACKAGE_PATH.read_text())
    assert dp.get("$schema"), f"{DATAPACKAGE_PATH}: missing $schema"
    for pkg_key in ("name", "version", "licenses", "sources"):
        assert dp.get(pkg_key), f"{DATAPACKAGE_PATH}: missing or empty package field {pkg_key!r}"
    if MANIFEST_PATH.exists() and SNAPSHOTS_INDEX_PATH.exists():
        manifest = json.loads(MANIFEST_PATH.read_text())
        snapshots = json.loads(SNAPSHOTS_INDEX_PATH.read_text())
        expected_source_urls = {s["path"] for s in collect_upstream_sources(manifest, snapshots)}
        dp_source_urls = {s.get("path") for s in dp["sources"] if isinstance(s, dict)}
        missing_sources = sorted(expected_source_urls - dp_source_urls)
        assert not missing_sources, (
            f"{DATAPACKAGE_PATH}: missing upstream source URL(s): {missing_sources}"
        )
    resources = dp.get("resources")
    assert isinstance(resources, list) and resources, f"{DATAPACKAGE_PATH}: empty resources"
    expected_paths = _expected_release_asset_paths()
    seen_files: set[str] = set()
    for res in resources:
        path_url = str(res.get("path", ""))
        assert path_url.startswith("https://"), (
            f"{DATAPACKAGE_PATH}: resource {res.get('name')!r} path must be https:// URL"
        )
        filename = path_url.rsplit("/", 1)[-1]
        assert filename in expected_paths, f"{DATAPACKAGE_PATH}: unexpected resource {filename!r}"
        assert filename not in seen_files, f"{DATAPACKAGE_PATH}: duplicate resource {filename!r}"
        seen_files.add(filename)
        disk_path = expected_paths[filename]
        assert disk_path.exists(), f"{DATAPACKAGE_PATH}: asset missing on disk: {disk_path}"
        assert res.get("bytes") == disk_path.stat().st_size, (
            f"{DATAPACKAGE_PATH}: byte size mismatch for {filename}"
        )
        hash_val = str(res.get("hash", ""))
        assert hash_val.startswith("sha256:"), (
            f"{DATAPACKAGE_PATH}: hash for {filename} must use 'sha256:' prefix"
        )
        _assert_sha256(
            disk_path, hash_val.removeprefix("sha256:"), f"{DATAPACKAGE_PATH} {filename}"
        )
        licences = [lic.get("name") for lic in res.get("licenses", [])]
        assert licences, f"{DATAPACKAGE_PATH}: resource {filename!r} missing licenses"
        if filename in (VICE_COUNTY_BRIDGE_ASSET_NAME, VICE_COUNTY_GPKG_ASSET_NAME):
            assert licences == [VICE_COUNTY_LICENCE], (
                f"{DATAPACKAGE_PATH}: {filename} must declare {VICE_COUNTY_LICENCE}, got {licences}"
            )
        else:
            assert VICE_COUNTY_LICENCE not in licences, (
                f"{DATAPACKAGE_PATH}: permissive resource {filename!r} must not declare {VICE_COUNTY_LICENCE}"
            )
        if filename.endswith(".parquet"):
            fields = res.get("schema", {}).get("fields")
            assert fields, (
                f"{DATAPACKAGE_PATH}: Parquet resource {filename!r} missing schema.fields"
            )
            if con is not None:
                field_names = [f["name"] for f in fields]
                actual_cols = [
                    r[0]
                    for r in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet('{disk_path}')"
                    ).fetchall()
                ]
                assert field_names == actual_cols, (
                    f"{DATAPACKAGE_PATH}: {filename} schema.fields {field_names} != Parquet columns {actual_cols}"
                )
    missing = sorted(set(expected_paths) - seen_files)
    assert not missing, f"{DATAPACKAGE_PATH}: missing resource(s): {missing}"


def check_sha256sums() -> None:
    assert SHA256SUMS_PATH.exists(), f"Missing {SHA256SUMS_PATH}"
    expected_paths = {
        **_expected_release_asset_paths(),
        "datapackage.json": DATAPACKAGE_PATH,
    }
    sums: dict[str, str] = {}
    for lineno, line in enumerate(SHA256SUMS_PATH.read_text().splitlines(), start=1):
        if not line.strip():
            continue
        parts = line.split("  ", 1)
        assert len(parts) == 2 and len(parts[0]) == 64, (
            f"{SHA256SUMS_PATH}:{lineno}: invalid checksum line {line!r}"
        )
        assert parts[1] not in sums, (
            f"{SHA256SUMS_PATH}:{lineno}: duplicate checksum entry {parts[1]!r}"
        )
        assert parts[1] in expected_paths, (
            f"{SHA256SUMS_PATH}:{lineno}: unexpected checksum entry {parts[1]!r}"
        )
        sums[parts[1]] = parts[0]
    missing = sorted(set(expected_paths) - set(sums))
    assert not missing, f"{SHA256SUMS_PATH}: missing checksum entry/entries: {missing}"
    for filename, disk_path in expected_paths.items():
        _assert_sha256(disk_path, sums[filename], f"{SHA256SUMS_PATH} {filename}")


def check_boundary_snapshots(con: duckdb.DuckDBPyConnection, configured_domains: list[str]) -> None:
    assert SNAPSHOTS_INDEX_PATH.exists(), f"Missing {SNAPSHOTS_INDEX_PATH}"
    index = json.loads(SNAPSHOTS_INDEX_PATH.read_text())
    assert index.get("schema_version") == "1.0", (
        f"{SNAPSHOTS_INDEX_PATH}: schema_version={index.get('schema_version')!r}; expected '1.0'"
    )
    index_domains = index.get("domains", {})
    for domain_name in configured_domains:
        assert domain_name in index_domains, (
            f"{SNAPSHOTS_INDEX_PATH}: missing configured domain {domain_name!r}"
        )
        entry = index_domains[domain_name]
        sources = entry.get("sources")
        assert isinstance(sources, list) and sources, (
            f"{SNAPSHOTS_INDEX_PATH}: domain {domain_name!r} missing sources"
        )
        for src in sources:
            src_url = str(src.get("source", ""))
            assert src_url.startswith("https://"), (
                f"{SNAPSHOTS_INDEX_PATH}: domain {domain_name!r} source must be an authoritative https:// URL, got {src_url!r}"
            )
        sub_meta = entry["subdivided"]
        sub_path = Path(sub_meta["path"])
        assert sub_path.exists(), f"Missing subdivided Boundary Snapshot: {sub_path}"
        check_geoparquet_crs(con, sub_path)
        max_pts = _one(
            con,
            f"SELECT MAX(ST_NPoints(geom)) FROM read_parquet('{sub_path}')",
        )[0]
        assert max_pts <= 256, f"{sub_path}: fragment exceeds 256 vertices ({max_pts})"
        _assert_sha256(sub_path, sub_meta["sha256"], str(SNAPSHOTS_INDEX_PATH))

        intact_meta = entry["intact"]
        intact_path = Path(intact_meta["path"])
        if intact_path.exists():
            check_geoparquet_crs(con, intact_path)
            _assert_sha256(intact_path, intact_meta["sha256"], str(SNAPSHOTS_INDEX_PATH))
        print(
            f"  [PASS] {sub_path}: EPSG:27700 | max {max_pts} vertices/fragment | SHA-256 parity OK"
        )


def check_geoparquet_crs(con: duckdb.DuckDBPyConnection, path: Path) -> None:
    rows = con.execute(f"""
        SELECT decode(value) FROM parquet_kv_metadata('{path}')
        WHERE decode(key) = 'geo'
    """).fetchall()
    assert rows, f"{path}: missing GeoParquet 'geo' metadata footer"
    geo = json.loads(rows[0][0])
    geom_col = geo["columns"][geo["primary_column"]]
    crs = geom_col.get("crs")
    assert isinstance(crs, dict), (
        f"{path}: GeoParquet 'geo' metadata has no PROJJSON CRS (defaulted to OGC:CRS84)"
    )
    assert crs.get("id") == {"authority": "EPSG", "code": 27700}, (
        f"{path}: expected EPSG:27700 PROJJSON id, got {crs.get('id')}"
    )


def check_parquet_kv_metadata(
    con: duckdb.DuckDBPyConnection,
    path: Path,
    *,
    expected_licence: str | None = None,
) -> dict[str, str]:
    pairs = con.execute(
        f"SELECT decode(key), decode(value) FROM parquet_kv_metadata('{path}')"
    ).fetchall()
    keys = [k for k, _ in pairs]
    duplicates = sorted({k for k in keys if keys.count(k) > 1})
    assert not duplicates, f"{path}: duplicate Parquet metadata key(s): {duplicates}"
    kv = dict(pairs)
    missing = [key for key in REQUIRED_KV_KEYS if not kv.get(key)]
    assert not missing, f"{path}: missing Parquet metadata key(s): {missing}"
    assert "British National Grid" in kv["title"] and "EPSG:27700" in kv["title"], (
        f"{path}: title metadata must spell out 'British National Grid' and 'EPSG:27700'"
    )
    if expected_licence is not None:
        assert kv["licence"] == expected_licence, (
            f"{path}: expected licence={expected_licence!r}, got {kv['licence']!r}"
        )
    return kv


def check_gpkg_bridge_indexes(
    gcon: sqlite3.Connection,
    table_name: str = "bng_admin_bridge",
    required_columns: tuple[str, ...] = REQUIRED_BRIDGE_INDEX_COLUMNS,
) -> None:
    leading_cols = {
        info[2]
        for (_, idx_name, *_rest) in gcon.execute(f'PRAGMA index_list("{table_name}")').fetchall()
        if (info := gcon.execute(f'PRAGMA index_info("{idx_name}")').fetchone()) is not None
    }
    missing = [col for col in required_columns if col not in leading_cols]
    assert not missing, (
        f"{table_name}: missing SQLite index(es) led by {missing} (found {sorted(leading_cols)})"
    )


def check_vice_county_gpkg(
    con: duckdb.DuckDBPyConnection,
    *,
    gpkg_path: Path = VICE_COUNTY_GPKG_PATH,
    boundaries_parquet: Path = VICE_COUNTY_BOUNDARIES_CACHE,
    bridge_parquet: Path = VICE_COUNTY_BRIDGE_PARQUET,
    expected_boundary_rows: int = 111,
) -> tuple[int, int]:
    """Verify osgb_vice_counties.gpkg CRS, layers, row parity, indexes, and GPL metadata."""
    assert gpkg_path.exists(), f"Missing {gpkg_path}"
    with contextlib.closing(sqlite3.connect(gpkg_path)) as gcon:
        srs_ids = {r[0] for r in gcon.execute("SELECT srs_id FROM gpkg_spatial_ref_sys").fetchall()}
        assert 27700 in srs_ids, f"{gpkg_path}: gpkg_spatial_ref_sys missing EPSG:27700"

        geom_row = gcon.execute(
            "SELECT column_name, geometry_type_name, srs_id "
            "FROM gpkg_geometry_columns WHERE table_name = 'vice_county'"
        ).fetchone()
        assert geom_row is not None, f"{gpkg_path}: gpkg_geometry_columns missing vice_county"
        geom_col, geom_type, geom_srs = geom_row
        assert geom_srs == 27700, f"{gpkg_path}: vice_county srs_id={geom_srs} != 27700"
        assert geom_type in ("MULTIPOLYGON", "POLYGON"), (
            f"{gpkg_path}: unexpected vice_county geometry_type_name={geom_type!r}"
        )

        contents = {
            r[0]: r[1:]
            for r in gcon.execute(
                "SELECT table_name, data_type, identifier, description, "
                "min_x, min_y, max_x, max_y, srs_id FROM gpkg_contents"
            ).fetchall()
        }
        assert "vice_county" in contents, f"{gpkg_path}: missing vice_county in gpkg_contents"
        assert "bng_admin_bridge_vice_county" in contents, (
            f"{gpkg_path}: missing bng_admin_bridge_vice_county in gpkg_contents"
        )
        vc_type, vc_id, vc_desc, min_x, min_y, max_x, max_y, vc_srs = contents["vice_county"]
        assert vc_type == "features", f"{gpkg_path}: vice_county data_type={vc_type!r}"
        assert vc_srs == 27700, f"{gpkg_path}: vice_county contents srs_id={vc_srs} != 27700"
        assert vc_id and vc_desc, f"{gpkg_path}: vice_county missing identifier/description"
        assert (
            min_x is not None
            and max_x is not None
            and min_y is not None
            and max_y is not None
            and min_x < max_x
            and min_y < max_y
        ), f"{gpkg_path}: vice_county has invalid bbox ({min_x}, {min_y}, {max_x}, {max_y})"

        br_type, br_id, br_desc, *_ = contents["bng_admin_bridge_vice_county"]
        assert br_type == "attributes", (
            f"{gpkg_path}: bng_admin_bridge_vice_county data_type={br_type!r}"
        )
        assert br_id and br_desc, (
            f"{gpkg_path}: bng_admin_bridge_vice_county missing identifier/description"
        )

        has_rtree_ext = gcon.execute(
            "SELECT 1 FROM gpkg_extensions "
            "WHERE table_name = 'vice_county' AND column_name = ? "
            "AND extension_name = 'gpkg_rtree_index'",
            [geom_col],
        ).fetchone()
        assert has_rtree_ext is not None, (
            f"{gpkg_path}: missing gpkg_rtree_index extension for vice_county.{geom_col}"
        )
        vc_rows = int(gcon.execute('SELECT COUNT(*) FROM "vice_county"').fetchone()[0])
        rtree_rows = int(
            gcon.execute(f'SELECT COUNT(*) FROM "rtree_vice_county_{geom_col}"').fetchone()[0]
        )
        assert vc_rows == expected_boundary_rows, (
            f"{gpkg_path}: vice_county has {vc_rows} rows, expected {expected_boundary_rows}"
        )
        assert rtree_rows == vc_rows, (
            f"{gpkg_path}: rtree_vice_county_{geom_col} ({rtree_rows}) != vice_county ({vc_rows})"
        )
        if boundaries_parquet.exists():
            pq_vc_rows = int(
                _one(con, f"SELECT COUNT(*) FROM read_parquet('{boundaries_parquet}')")[0]
            )
            assert vc_rows == pq_vc_rows, (
                f"{gpkg_path}: vice_county ({vc_rows}) != {boundaries_parquet} ({pq_vc_rows})"
            )

        br_rows = int(
            gcon.execute('SELECT COUNT(*) FROM "bng_admin_bridge_vice_county"').fetchone()[0]
        )
        pq_br_rows = int(_one(con, f"SELECT COUNT(*) FROM read_parquet('{bridge_parquet}')")[0])
        assert br_rows == pq_br_rows, (
            f"{gpkg_path}: bng_admin_bridge_vice_county ({br_rows}) != {bridge_parquet} ({pq_br_rows})"
        )
        non_vc = int(
            gcon.execute(
                "SELECT COUNT(*) FROM \"bng_admin_bridge_vice_county\" WHERE domain <> 'vice_county'"
            ).fetchone()[0]
        )
        assert non_vc == 0, (
            f"{gpkg_path}: bng_admin_bridge_vice_county has {non_vc} non-vice_county rows"
        )
        check_gpkg_bridge_indexes(
            gcon,
            "bng_admin_bridge_vice_county",
            REQUIRED_VICE_COUNTY_BRIDGE_INDEX_COLUMNS,
        )

        tables = {
            r[0]
            for r in gcon.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        assert {"gpkg_metadata", "gpkg_metadata_reference"} <= tables, (
            f"{gpkg_path}: missing gpkg_metadata / gpkg_metadata_reference tables"
        )
        md_rows = gcon.execute(
            "SELECT m.metadata FROM gpkg_metadata_reference r "
            "JOIN gpkg_metadata m ON r.md_file_id = m.id"
        ).fetchall()
        assert md_rows, f"{gpkg_path}: no referenced gpkg_metadata rows found"
        combined_md = "\n".join(str(r[0]) for r in md_rows)
        assert VICE_COUNTY_LICENCE in combined_md, (
            f"{gpkg_path}: gpkg_metadata missing {VICE_COUNTY_LICENCE}"
        )
        assert "Biological Records Centre" in combined_md, (
            f"{gpkg_path}: gpkg_metadata missing Biological Records Centre attribution"
        )
    return vc_rows, br_rows


def check_dinty_and_20km_unit_tests(con: duckdb.DuckDBPyConnection) -> None:
    # 2km DINTY known vectors
    dinty_checks = [
        ("TQ38A", 530_000, 180_000),
        ("TQ38D", 530_000, 186_000),
        ("TQ38I", 532_000, 186_000),
        ("TQ38N", 534_000, 186_000),
        ("TQ38T", 536_000, 186_000),
        ("TQ38Y", 538_000, 186_000),
        ("TQ38Z", 538_000, 188_000),
    ]
    p2 = DIST_DIR / "bng_grid_2km.parquet"
    for ref, ex, ny in dinty_checks:
        row = con.execute(
            f"""
            SELECT ST_XMin(geometry), ST_YMin(geometry), ST_XMax(geometry), ST_YMax(geometry)
            FROM read_parquet('{p2}') WHERE bng_ref = ?
        """,
            [ref],
        ).fetchone()
        assert row == (ex, ny, ex + 2000, ny + 2000), f"DINTY mismatch for {ref}: got {row}"

    # Verify letter 'O' never appears as the DINTY tetrad suffix
    o_count = _one(
        con,
        f"SELECT COUNT(*) FROM read_parquet('{p2}') WHERE right(bng_ref, 1) = 'O'",
    )[0]
    assert o_count == 0, f"Found {o_count} invalid DINTY refs ending in 'O'"

    # 20km SW-corner even-digit hectad checks
    p20 = DIST_DIR / "bng_grid_20km.parquet"
    row20 = con.execute(f"""
        SELECT ST_XMin(geometry), ST_YMin(geometry), ST_XMax(geometry), ST_YMax(geometry)
        FROM read_parquet('{p20}') WHERE bng_ref = 'TQ28'
    """).fetchone()
    assert row20 == (520_000, 180_000, 540_000, 200_000), f"20km mismatch for TQ28: got {row20}"

    odd_20km = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{p20}')
        WHERE CAST(substr(bng_ref, 3, 1) AS INT) % 2 != 0
           OR CAST(substr(bng_ref, 4, 1) AS INT) % 2 != 0
    """,
    )[0]
    assert odd_20km == 0, f"Found {odd_20km} 20km refs with odd hectad digits"


def check_osbng_parity(
    con: duckdb.DuckDBPyConnection, layer_name: str, size: int, res_str: str
) -> int:
    path = DIST_DIR / f"{layer_name}.parquet"
    rows = con.execute(f"""
        SELECT bng_ref, CAST(ST_XMin(geometry) AS BIGINT), CAST(ST_YMin(geometry) AS BIGINT)
        FROM read_parquet('{path}')
    """).fetchall()
    for bng_ref, x, y in rows:
        expected = osbng.xy_to_bng(x + size // 2, y + size // 2, res_str).bng_ref_compact
        assert bng_ref == expected, (
            f"{layer_name}: parity mismatch at ({x}, {y}): got {bng_ref}, osbng={expected}"
        )
    return len(rows)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Verify OSGB Grids Plus CRS, schemas, parity, snapshots, and manifest hashes."
    )
    parser.parse_args(argv)
    with contextlib.closing(open_duckdb()) as con:
        _run_checks(con)


def _run_checks(con: duckdb.DuckDBPyConnection) -> None:
    # 0. Subdivided boundary cache checks (CRS + ST_Subdivide(256) cap)
    if BOUNDARY_CACHE.exists():
        check_geoparquet_crs(con, BOUNDARY_CACHE)
        max_pts = _one(
            con,
            f"SELECT MAX(ST_NPoints(geom)) FROM read_parquet('{BOUNDARY_CACHE}')",
        )[0]
        assert max_pts <= 256, f"{BOUNDARY_CACHE}: fragment exceeds 256 vertices ({max_pts})"
        print(f"  [PASS] {BOUNDARY_CACHE}: EPSG:27700 | max {max_pts} vertices/fragment")

    for layer_name, size, osbng_res in LAYERS:
        path = DIST_DIR / f"{layer_name}.parquet"
        assert path.exists(), f"Missing {path}"

        # 1. GeoParquet CRS & embedded Parquet key-value metadata checks
        check_geoparquet_crs(con, path)
        check_parquet_kv_metadata(con, path, expected_licence="CC-BY-4.0")

        # 2. Schema uniformity
        cols = [
            r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()
        ]
        assert cols == EXPECTED_COLUMNS, f"{layer_name}: schema {cols} != {EXPECTED_COLUMNS}"

        # 3. Null guards, uniqueness, and GB filter invariant
        stats = _one(
            con,
            f"""
            SELECT
                COUNT(*) AS total,
                COUNT(DISTINCT bng_ref) AS distinct_refs,
                COUNT(*) FILTER (WHERE bng_ref IS NULL OR tile_100km IS NULL
                                    OR england IS NULL OR wales IS NULL OR scotland IS NULL
                                    OR geometry IS NULL) AS bad_nulls,
                COUNT(*) FILTER (WHERE NOT (england OR wales OR scotland)) AS ocean_leaks,
                COUNT(*) FILTER (WHERE tile_10km IS NOT NULL) AS non_null_10km,
                COUNT(*) FILTER (WHERE tile_10km IS NULL) AS null_10km,
                COUNT(*) FILTER (WHERE CAST(ST_Area(geometry) AS BIGINT) != {size * size}) AS bad_area
            FROM read_parquet('{path}')
        """,
        )
        total, distinct_refs, bad_nulls, ocean_leaks, non_null_10km, null_10km, bad_area = stats
        assert total > 0, f"{layer_name}: empty layer"
        assert total == distinct_refs, (
            f"{layer_name}: duplicate bng_ref ({total} != {distinct_refs})"
        )
        assert bad_nulls == 0, f"{layer_name}: {bad_nulls} unexpected NULLs"
        assert ocean_leaks == 0, f"{layer_name}: {ocean_leaks} tiles with no GB country flag"
        assert bad_area == 0, f"{layer_name}: {bad_area} tiles with wrong area"
        if size > 10_000:
            assert non_null_10km == 0, f"{layer_name}: tile_10km must be NULL coarser than 10km"
        else:
            assert null_10km == 0, f"{layer_name}: tile_10km must be populated at {size}m"

        # 4. 100% mathematical parity against OS osbng
        if osbng_res is not None:
            checked = check_osbng_parity(con, layer_name, size, osbng_res)
            print(
                f"  [PASS] {layer_name:<16} {checked:>8,} tiles | 100% osbng parity | EPSG:27700 | schema OK"
            )
        else:
            print(f"  [PASS] {layer_name:<16} {total:>8,} tiles | EPSG:27700 | schema OK")

    # 5. DINTY 2km & 20km explicit unit tests
    check_dinty_and_20km_unit_tests(con)
    print("  [PASS] 2km DINTY & 20km unit tests")

    # 6. Isle of Man exclusion spot-check (Douglas SC3875 is in Isle of Man, must NOT be in 1km grid)
    iom = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{DIST_DIR / "bng_grid_1km.parquet"}')
        WHERE bng_ref IN ('SC3875', 'SC3775', 'SC3876')
    """,
    )[0]
    assert iom == 0, f"Isle of Man tiles leaked into 1km grid: {iom}"
    print("  [PASS] Isle of Man exclusion spot-check")

    # 7. GeoPackage multi-layer & CRS verification
    assert GPKG_PATH.exists(), f"Missing {GPKG_PATH}"
    with contextlib.closing(sqlite3.connect(GPKG_PATH)) as gcon:
        gpkg_layers = {
            row[0]: (row[1], row[2])
            for row in gcon.execute(
                "SELECT table_name, data_type, srs_id FROM gpkg_contents"
            ).fetchall()
        }
        for layer_name, _, _ in LAYERS:
            assert layer_name in gpkg_layers, f"{GPKG_PATH}: missing layer {layer_name}"
            dtype, srs_id = gpkg_layers[layer_name]
            assert dtype == "features", f"{layer_name}: unexpected gpkg_contents.data_type={dtype}"
            assert srs_id == 27700, f"{layer_name}: unexpected gpkg_contents.srs_id={srs_id}"
            g_count = gcon.execute(f'SELECT COUNT(*) FROM "{layer_name}"').fetchone()[0]
            p_count = _one(
                con,
                f"SELECT COUNT(*) FROM read_parquet('{DIST_DIR / (layer_name + '.parquet')}')",
            )[0]
            assert g_count == p_count, (
                f"{layer_name}: GPKG rows ({g_count}) != Parquet rows ({p_count})"
            )
    print(f"  [PASS] {GPKG_PATH}: all 7 layers verified (EPSG:27700, exact row parity)")

    # 8. Star Schema bridge verification (Boundary Snapshots + Parquet + GPKG attributes table)
    configured_domains = [
        entry["domain"] for entry in tomllib.loads(ENRICHMENTS_PATH.read_text())["enrichments"]
    ]
    check_boundary_snapshots(con, configured_domains)

    b_total = _check_bridge_parquet(
        con,
        BRIDGE_PARQUET,
        forbidden_domain_sql="domain = 'vice_county'",
        forbidden_label="vice_county rows leaked into permissive bridge",
    )
    check_parquet_kv_metadata(con, BRIDGE_PARQUET, expected_licence="CC-BY-4.0")
    vc_total = _check_bridge_parquet(
        con,
        VICE_COUNTY_BRIDGE_PARQUET,
        forbidden_domain_sql="domain <> 'vice_county'",
        forbidden_label="non-vice_county rows",
    )
    check_parquet_kv_metadata(con, VICE_COUNTY_BRIDGE_PARQUET, expected_licence="GPL-3.0-only")

    # Referential integrity: every (bng_ref, resolution) exists in its core grid layer
    for bridge_pq in (BRIDGE_PARQUET, VICE_COUNTY_BRIDGE_PARQUET):
        for res_label in RESOLUTION_AREAS:
            grid_pq = DIST_DIR / f"bng_grid_{res_label}.parquet"
            orphans = _one(
                con,
                f"""
                SELECT COUNT(*) FROM read_parquet('{bridge_pq}') b
                LEFT JOIN read_parquet('{grid_pq}') g ON b.bng_ref = g.bng_ref
                WHERE b.resolution = ? AND g.bng_ref IS NULL
                """,
                [res_label],
            )[0]
            assert orphans == 0, (
                f"{bridge_pq}: {orphans} orphan bng_ref rows at resolution={res_label}"
            )

    # Offshore invariant: 1km core grid includes offshore 0-12NM tiles with zero onshore country rows
    offshore_1km = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{DIST_DIR / "bng_grid_1km.parquet"}') g
        LEFT JOIN (
            SELECT DISTINCT bng_ref FROM read_parquet('{BRIDGE_PARQUET}')
            WHERE resolution = '1km' AND domain = 'country'
        ) b ON g.bng_ref = b.bng_ref
        WHERE b.bng_ref IS NULL
    """,
    )[0]
    assert offshore_1km > 0, "Expected offshore 1km tiles with zero onshore country bridge rows"

    # Domain coverage & spot-check invariants
    for domain_name in configured_domains:
        domain_bridge = _domain_bridge_path(domain_name)
        res_cnt = _one(
            con,
            f"""
            SELECT COUNT(DISTINCT resolution) FROM read_parquet('{domain_bridge}')
            WHERE domain = ?
            """,
            [domain_name],
        )[0]
        assert res_cnt == len(RESOLUTION_AREAS), (
            f"{domain_bridge}: domain={domain_name} present in {res_cnt}/{len(RESOLUTION_AREAS)} resolutions"
        )

    for domain_name, expected_count, excluded_sql, spot_checks in DOMAIN_INVARIANTS:
        domain_bridge = _domain_bridge_path(domain_name)
        stats = _one(
            con,
            f"""
            SELECT
                COUNT(DISTINCT entity_code),
                COUNT(*) FILTER (WHERE {excluded_sql})
            FROM read_parquet('{domain_bridge}')
            WHERE domain = ?
            """,
            [domain_name],
        )
        assert stats == (expected_count, 0), (
            f"{domain_bridge}: {domain_name} stats {stats} != ({expected_count}, 0)"
        )
        for ref_10km, expected_code in spot_checks:
            tile_codes = {
                r[0]
                for r in con.execute(
                    f"""
                    SELECT entity_code FROM read_parquet('{domain_bridge}')
                    WHERE domain = ? AND resolution = '10km' AND bng_ref = ?
                    """,
                    [domain_name, ref_10km],
                ).fetchall()
            }
            assert expected_code in tile_codes, (
                f"{domain_bridge}: {ref_10km} 10km missing {expected_code} for {domain_name} ({tile_codes})"
            )

    assert ENTITIES_PARQUET.exists(), f"Missing {ENTITIES_PARQUET}"
    check_parquet_kv_metadata(con, ENTITIES_PARQUET, expected_licence="CC-BY-4.0")
    entity_cols = [
        r[0]
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{ENTITIES_PARQUET}')"
        ).fetchall()
    ]
    assert entity_cols == EXPECTED_ENTITIES_COLUMNS, (
        f"{ENTITIES_PARQUET}: schema {entity_cols} != {EXPECTED_ENTITIES_COLUMNS}"
    )
    e_stats = _one(
        con,
        f"""
        SELECT
            COUNT(*),
            COUNT(DISTINCT (domain, entity_code, entity_name)),
            COUNT(*) FILTER (
                WHERE domain IS NULL OR entity_code IS NULL OR entity_name IS NULL
                   OR licence IS NULL OR target_bridge_file IS NULL
            ),
            COUNT(DISTINCT domain),
            COUNT(*) FILTER (
                WHERE domain = 'vice_county'
                  AND (licence <> 'GPL-3.0-only'
                       OR target_bridge_file <> 'bng_admin_bridge_vice_county.parquet')
            ),
            COUNT(*) FILTER (
                WHERE domain <> 'vice_county'
                  AND (licence <> 'OGL-UK-3.0'
                       OR target_bridge_file <> 'bng_admin_bridge.parquet')
            )
        FROM read_parquet('{ENTITIES_PARQUET}')
    """,
    )
    e_total, e_distinct, e_nulls, e_domains, e_bad_vice, e_bad_bridge = e_stats
    snapshots = json.loads(SNAPSHOTS_INDEX_PATH.read_text())
    expected_entities = sum(
        int(snapshots["domains"][domain_name]["entity_count"]) for domain_name in configured_domains
    )
    assert e_total == expected_entities, (
        f"{ENTITIES_PARQUET}: {e_total} rows != snapshot entity total {expected_entities}"
    )
    assert e_total == e_distinct, (
        f"{ENTITIES_PARQUET}: duplicate (domain, entity_code, entity_name) rows "
        f"({e_total} != {e_distinct})"
    )
    assert e_nulls == 0, f"{ENTITIES_PARQUET}: {e_nulls} unexpected NULLs"
    assert e_domains == len(configured_domains), (
        f"{ENTITIES_PARQUET}: {e_domains} domains != {len(configured_domains)} configured"
    )
    assert e_bad_vice == 0, f"{ENTITIES_PARQUET}: {e_bad_vice} bad vice_county hints"
    assert e_bad_bridge == 0, (
        f"{ENTITIES_PARQUET}: {e_bad_bridge} bad licence or target_bridge_file hints"
    )
    for domain_name in configured_domains:
        expected_count = int(snapshots["domains"][domain_name]["entity_count"])
        actual_count = _one(
            con,
            f"SELECT COUNT(*) FROM read_parquet('{ENTITIES_PARQUET}') WHERE domain = ?",
            [domain_name],
        )[0]
        assert actual_count == expected_count, (
            f"{ENTITIES_PARQUET}: domain={domain_name} has {actual_count} entities, "
            f"expected {expected_count}"
        )

    with contextlib.closing(sqlite3.connect(GPKG_PATH)) as gcon:
        row = gcon.execute(
            "SELECT data_type FROM gpkg_contents WHERE table_name = 'bng_admin_bridge'"
        ).fetchone()
        assert row and row[0] == "attributes", (
            f"{GPKG_PATH}: bng_admin_bridge missing or not data_type='attributes' ({row})"
        )
        g_bridge_count = gcon.execute('SELECT COUNT(*) FROM "bng_admin_bridge"').fetchone()[0]
        assert g_bridge_count == b_total, (
            f"bng_admin_bridge: GPKG rows ({g_bridge_count}) != Parquet rows ({b_total})"
        )
        g_vice_count = gcon.execute(
            "SELECT COUNT(*) FROM \"bng_admin_bridge\" WHERE domain = 'vice_county'"
        ).fetchone()[0]
        assert g_vice_count == 0, (
            f"{GPKG_PATH}: bng_admin_bridge has {g_vice_count} leaked vice_county rows"
        )
        assert not gcon.execute(
            "SELECT 1 FROM gpkg_contents WHERE table_name IN ('bng_admin_bridge_vice_county', 'vice_county')"
        ).fetchone(), f"{GPKG_PATH}: vice_county layers must not be bundled in osgb_grids.gpkg"
        check_gpkg_bridge_indexes(gcon, "bng_admin_bridge")
    vc_gpkg_boundaries, vc_gpkg_bridge = check_vice_county_gpkg(con)
    print(
        f"  [PASS] {BRIDGE_PARQUET}: {b_total:,} rows | schema/sliver/coverage/FK OK | "
        f"{offshore_1km:,} offshore 1km tiles | GPKG attributes parity OK"
    )
    print(
        f"  [PASS] {VICE_COUNTY_BRIDGE_PARQUET}: {vc_total:,} rows | standalone GPL bridge OK | "
        f"{ENTITIES_PARQUET}: {e_total:,} entities with licence/bridge hints"
    )
    print(
        f"  [PASS] {VICE_COUNTY_GPKG_PATH}: {vc_gpkg_boundaries:,} polygons | "
        f"{vc_gpkg_bridge:,} bridge rows | EPSG:27700, R-tree, indexes & GPL-3.0-only metadata OK"
    )
    check_manifest_hashes()
    print("  [PASS] manifest.json: schema 1.0, enriched fields, and SHA-256 hashes verified")
    check_datapackage(con)
    print("  [PASS] datapackage.json: Frictionless schema, licences, URLs, and hashes verified")
    check_sha256sums()
    print("  [PASS] dist/SHA256SUMS: all release artifact checksums verified")
    check_cartography_outputs(con)
    print("ALL VERIFICATION CHECKS PASSED.")


def check_cartography_outputs(con: duckdb.DuckDBPyConnection) -> None:
    country_pq = Path("data/cache/enrichments/country.parquet")
    if not country_pq.exists():
        return
    sizes: dict[str, int] = {}
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        overview = build_cartography.generate_national_overview(
            con, DIST_DIR, country_pq, tmp / "gb_overview.svg"
        )
        inset = build_cartography.generate_coastal_hectad_inset(
            con, DIST_DIR, country_pq, tmp / "coastal_hectad_inset.svg"
        )
        for svg_path in (overview, inset):
            size_bytes = svg_path.stat().st_size
            assert 1_000 < size_bytes < build_cartography.MAX_SVG_BYTES, (
                f"{svg_path.name}: size {size_bytes} bytes outside budget"
            )
            root = ET.fromstring(svg_path.read_text())
            assert root.attrib.get("viewBox"), f"{svg_path.name}: missing viewBox"
            sizes[svg_path.name] = size_bytes
    print(
        f"  [PASS] build_cartography: gb_overview ({sizes['gb_overview.svg']:,} B) "
        f"& coastal_hectad_inset ({sizes['coastal_hectad_inset.svg']:,} B) <100 KB"
    )


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
