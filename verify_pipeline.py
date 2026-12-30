#!/usr/bin/env -S uv run
"""Verification gate for OSGB Grids Plus: osbng parity, DINTY/20km unit tests, GeoParquet CRS, and schema invariants."""

from __future__ import annotations

import argparse
import contextlib
import json
import sqlite3
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import duckdb
import osbng
import terrio

import build_cartography
from boundary_snapshots import BoundarySnapshotStore
from pipeline_common import (
    BRIDGE_INDEX_COLUMNS,
    BRIDGE_SCHEMA,
    DATASET_CRS,
    DEFAULT_DATA_LICENCE,
    DEFAULT_REPO,
    ENTITIES_SCHEMA,
    GRID_GPKG_ASSET_NAME,
    GRID_RESOLUTIONS,
    GRID_SCHEMA,
    LICENCE_DEFS,
    OGL_UK_LICENCE,
    RELEASE_ASSETS,
    RELEASE_ASSETS_BY_NAME,
    UPSTREAM_PUBLISHERS,
    VICE_COUNTY_BRIDGE_INDEX_COLUMNS,
    VICE_COUNTY_LICENCE,
    WorkspacePaths,
    collect_upstream_sources,
    core_release_assets,
    open_duckdb,
    schema_field_names,
    sha256_file,
    target_bridge_file,
)

REQUIRED_MANIFEST_FIELDS = (
    "schema_version",
    "extent",
    "release_tag",
    "download_url",
    "crs",
    "licence",
)

LAYERS: list[tuple[str, int, str | None]] = [
    (spec.layer_name, spec.size_m, spec.osbng_resolution) for spec in GRID_RESOLUTIONS
]

EXPECTED_COLUMNS = schema_field_names(GRID_SCHEMA)
EXPECTED_BRIDGE_COLUMNS = schema_field_names(BRIDGE_SCHEMA)
EXPECTED_ENTITIES_COLUMNS = schema_field_names(ENTITIES_SCHEMA)
REQUIRED_KV_KEYS = ("title", "licence", "attribution", "version")
REQUIRED_BRIDGE_INDEX_COLUMNS = BRIDGE_INDEX_COLUMNS
REQUIRED_VICE_COUNTY_BRIDGE_INDEX_COLUMNS = VICE_COUNTY_BRIDGE_INDEX_COLUMNS
GRID_GPKG_ATTRIBUTION_MARKERS = (*UPSTREAM_PUBLISHERS.values(), OGL_UK_LICENCE)

RESOLUTION_AREAS: dict[str, float] = {spec.label: spec.area_m2 for spec in GRID_RESOLUTIONS}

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


def check_manifest_hashes(*, workspace: WorkspacePaths) -> None:
    manifest_path = workspace.manifest_path
    if not manifest_path.exists():
        return
    manifest = json.loads(manifest_path.read_text())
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
    boundary_cache = manifest.get("boundary_cache")
    assert isinstance(boundary_cache, dict), "manifest.json missing boundary_cache"
    for key in ("path", "sha256", "boundary_sources_path", "boundary_sources_sha256"):
        assert isinstance(boundary_cache.get(key), str) and boundary_cache[key], (
            f"manifest.json boundary_cache missing {key}"
        )
    _assert_sha256(
        workspace.resolve_path(Path(boundary_cache["path"])),
        boundary_cache["sha256"],
        "manifest.json boundary_cache",
    )
    _assert_sha256(
        workspace.resolve_path(Path(boundary_cache["boundary_sources_path"])),
        boundary_cache["boundary_sources_sha256"],
        "manifest.json boundary_cache.boundary_sources",
    )
    outputs = manifest.get("outputs", {})
    for spec in RELEASE_ASSETS:
        if spec.location == "dist":
            assert spec.key in outputs, f"manifest.json outputs missing {spec.key!r}"
    gpl_outputs = {a.key for a in RELEASE_ASSETS if a.licences == (VICE_COUNTY_LICENCE,)}
    for name, entry in outputs.items():
        licence = entry.get("licence")
        assert isinstance(licence, str) and licence.strip(), (
            f"manifest.json outputs.{name} missing or empty licence"
        )
        if name in gpl_outputs:
            assert licence == VICE_COUNTY_LICENCE, (
                f"manifest.json outputs.{name} licence must be {VICE_COUNTY_LICENCE!r}"
            )
        else:
            assert licence != VICE_COUNTY_LICENCE, (
                f"manifest.json outputs.{name} must not declare {VICE_COUNTY_LICENCE!r}"
            )
        _assert_sha256(
            workspace.resolve_path(Path(entry["path"])),
            entry["sha256"],
            f"manifest.json output {name}",
        )
    if "enrichments" in manifest:
        enrichments_meta = manifest["enrichments"]
        assert "snapshot_index_sha256" in enrichments_meta, (
            "manifest.json enrichments missing snapshot_index_sha256"
        )
        _assert_sha256(
            workspace.resolve_path(Path(enrichments_meta["snapshot_index"])),
            enrichments_meta["snapshot_index_sha256"],
            "manifest.json snapshot_index",
        )
        if "registry_sha256" in enrichments_meta:
            _assert_sha256(
                workspace.resolve_path(Path(enrichments_meta["registry"])),
                enrichments_meta["registry_sha256"],
                "manifest.json enrichments.registry",
            )


def _expected_release_asset_paths(workspace: WorkspacePaths) -> dict[str, Path]:
    return {
        p.name: p
        for p in core_release_assets(
            workspace.dist_dir,
            workspace.manifest_path,
            workspace.snapshots_index_path,
        )
    }


def check_datapackage(
    con: duckdb.DuckDBPyConnection | None = None, *, workspace: WorkspacePaths
) -> None:
    datapackage_path = workspace.datapackage_path
    assert datapackage_path.exists(), f"Missing {datapackage_path}"
    dp = json.loads(datapackage_path.read_text())
    assert dp.get("$schema"), f"{datapackage_path}: missing $schema"
    for pkg_key in ("name", "version", "licenses", "sources"):
        assert dp.get(pkg_key), f"{datapackage_path}: missing or empty package field {pkg_key!r}"
    if workspace.manifest_path.exists() and workspace.snapshots_index_path.exists():
        manifest = json.loads(workspace.manifest_path.read_text())
        snapshots = _assert_store_check(
            BoundarySnapshotStore(workspace).load_index,
            workspace.snapshots_index_path,
        )
        expected_source_urls = {s["path"] for s in collect_upstream_sources(manifest, snapshots)}
        dp_source_urls = {s.get("path") for s in dp["sources"] if isinstance(s, dict)}
        missing_sources = sorted(expected_source_urls - dp_source_urls)
        assert not missing_sources, (
            f"{datapackage_path}: missing upstream source URL(s): {missing_sources}"
        )
    resources = dp.get("resources")
    assert isinstance(resources, list) and resources, f"{datapackage_path}: empty resources"
    expected_paths = _expected_release_asset_paths(workspace)
    seen_files: set[str] = set()
    for res in resources:
        path_url = str(res.get("path", ""))
        assert path_url.startswith("https://"), (
            f"{datapackage_path}: resource {res.get('name')!r} path must be https:// URL"
        )
        filename = path_url.rsplit("/", 1)[-1]
        assert filename in expected_paths, f"{datapackage_path}: unexpected resource {filename!r}"
        assert filename not in seen_files, f"{datapackage_path}: duplicate resource {filename!r}"
        seen_files.add(filename)
        disk_path = expected_paths[filename]
        assert disk_path.exists(), f"{datapackage_path}: asset missing on disk: {disk_path}"
        assert res.get("bytes") == disk_path.stat().st_size, (
            f"{datapackage_path}: byte size mismatch for {filename}"
        )
        hash_val = str(res.get("hash", ""))
        assert hash_val.startswith("sha256:"), (
            f"{datapackage_path}: hash for {filename} must use 'sha256:' prefix"
        )
        _assert_sha256(
            disk_path, hash_val.removeprefix("sha256:"), f"{datapackage_path} {filename}"
        )
        licences = [lic.get("name") for lic in res.get("licenses", [])]
        assert licences, f"{datapackage_path}: resource {filename!r} missing licenses"
        expected_spec = RELEASE_ASSETS_BY_NAME[filename]
        if expected_spec.licences == (VICE_COUNTY_LICENCE,):
            assert licences == [VICE_COUNTY_LICENCE], (
                f"{datapackage_path}: {filename} must declare {VICE_COUNTY_LICENCE}, got {licences}"
            )
        else:
            assert VICE_COUNTY_LICENCE not in licences, (
                f"{datapackage_path}: permissive resource {filename!r} must not declare {VICE_COUNTY_LICENCE}"
            )
        if filename.endswith(".parquet"):
            fields = res.get("schema", {}).get("fields")
            assert fields, (
                f"{datapackage_path}: Parquet resource {filename!r} missing schema.fields"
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
                    f"{datapackage_path}: {filename} schema.fields {field_names} != Parquet columns {actual_cols}"
                )
    missing = sorted(set(expected_paths) - seen_files)
    assert not missing, f"{datapackage_path}: missing resource(s): {missing}"


def check_sha256sums(*, workspace: WorkspacePaths) -> None:
    sha256sums_path = workspace.sha256sums_path
    assert sha256sums_path.exists(), f"Missing {sha256sums_path}"
    expected_paths = {
        **_expected_release_asset_paths(workspace),
        "datapackage.json": workspace.datapackage_path,
    }
    sums: dict[str, str] = {}
    for lineno, line in enumerate(sha256sums_path.read_text().splitlines(), start=1):
        if not line.strip():
            continue
        parts = line.split("  ", 1)
        assert len(parts) == 2 and len(parts[0]) == 64, (
            f"{sha256sums_path}:{lineno}: invalid checksum line {line!r}"
        )
        assert parts[1] not in sums, (
            f"{sha256sums_path}:{lineno}: duplicate checksum entry {parts[1]!r}"
        )
        assert parts[1] in expected_paths, (
            f"{sha256sums_path}:{lineno}: unexpected checksum entry {parts[1]!r}"
        )
        sums[parts[1]] = parts[0]
    missing = sorted(set(expected_paths) - set(sums))
    assert not missing, f"{sha256sums_path}: missing checksum entry/entries: {missing}"
    for filename, disk_path in expected_paths.items():
        _assert_sha256(disk_path, sums[filename], f"{sha256sums_path} {filename}")


def _assert_store_check(fn: Any, *args: Any, **kwargs: Any) -> Any:
    try:
        return fn(*args, **kwargs)
    except (FileNotFoundError, ValueError) as exc:
        raise AssertionError(str(exc)) from exc


def check_boundary_snapshots(
    con: duckdb.DuckDBPyConnection,
    configured_domains: list[str],
    *,
    workspace: WorkspacePaths,
) -> None:
    store = BoundarySnapshotStore(workspace)
    index_path = workspace.snapshots_index_path
    index = _assert_store_check(store.load_index, index_path)
    index_domains = index.get("domains", {})
    for domain_name in configured_domains:
        assert domain_name in index_domains, (
            f"{index_path}: missing configured domain {domain_name!r}"
        )
        entry = _assert_store_check(store.domain_entry, index, domain_name)
        sources = entry.get("sources")
        assert isinstance(sources, list) and sources, (
            f"{index_path}: domain {domain_name!r} missing sources"
        )
        for src in sources:
            src_url = str(src.get("source", ""))
            assert src_url.startswith("https://"), (
                f"{index_path}: domain {domain_name!r} source must be an authoritative https:// URL, got {src_url!r}"
            )
        sub_meta = _assert_store_check(store.subdivided_meta, index, domain_name)
        sub_path = _assert_store_check(
            store.snapshot_path,
            sub_meta,
            domain=domain_name,
            kind="subdivided",
        )
        max_pts = _assert_store_check(store.validate_subdivided_snapshot, con, sub_path)
        _assert_sha256(
            sub_path,
            _assert_store_check(
                store.snapshot_sha256, sub_meta, domain=domain_name, kind="subdivided"
            ),
            str(index_path),
        )

        intact_meta = _assert_store_check(store.intact_meta, index, domain_name)
        intact_path = _assert_store_check(
            store.snapshot_path,
            intact_meta,
            domain=domain_name,
            kind="intact",
        )
        if intact_path.exists():
            _assert_store_check(store.validate_geoparquet_crs, con, intact_path)
            _assert_sha256(
                intact_path,
                _assert_store_check(
                    store.snapshot_sha256,
                    intact_meta,
                    domain=domain_name,
                    kind="intact",
                ),
                str(index_path),
            )
        print(
            f"  [PASS] {sub_path}: EPSG:27700 | max {max_pts} vertices/fragment | SHA-256 parity OK"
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


def check_gpkg_standard_validity(gpkg_path: Path) -> None:
    result = terrio.validate_gpkg(gpkg_path)
    assert result["valid"], f"{gpkg_path}: invalid GeoPackage: {result['errors']}"


def check_gpkg_dataset_metadata(
    gcon: sqlite3.Connection,
    gpkg_path: Path,
    *,
    expected_licence: str,
    expected_licence_url: str,
    attribution_markers: tuple[str, ...],
) -> dict[str, Any]:
    tables = {
        r[0] for r in gcon.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    assert {"gpkg_metadata", "gpkg_metadata_reference"} <= tables, (
        f"{gpkg_path}: missing gpkg_metadata / gpkg_metadata_reference tables"
    )
    extension_definition = "http://www.geopackage.org/spec120/#extension_metadata"
    expected_extensions = {
        ("gpkg_metadata", None, "read-write", extension_definition),
        ("gpkg_metadata_reference", None, "read-write", extension_definition),
    }
    ext_rows = gcon.execute(
        "SELECT table_name, column_name, scope, definition FROM gpkg_extensions "
        "WHERE extension_name = 'gpkg_metadata'"
    ).fetchall()
    assert len(ext_rows) == len(expected_extensions) and set(ext_rows) == expected_extensions, (
        f"{gpkg_path}: gpkg_metadata extension declarations incomplete: {ext_rows}"
    )

    md_rows = gcon.execute(
        """
        SELECT m.md_scope, m.md_standard_uri, m.mime_type, m.metadata
        FROM gpkg_metadata_reference r
        JOIN gpkg_metadata m ON r.md_file_id = m.id
        WHERE r.reference_scope = 'geopackage'
        """
    ).fetchall()
    assert len(md_rows) == 1, (
        f"{gpkg_path}: expected one referenced gpkg_metadata row, found {len(md_rows)}"
    )
    md_scope, standard_uri, mime_type, raw_md = md_rows[0]
    assert md_scope == "dataset", f"{gpkg_path}: md_scope={md_scope!r}"
    assert standard_uri == f"https://github.com/{DEFAULT_REPO}", (
        f"{gpkg_path}: unexpected md_standard_uri={standard_uri!r}"
    )
    assert mime_type == "application/json", f"{gpkg_path}: mime_type={mime_type!r}"
    metadata = json.loads(raw_md)
    assert isinstance(metadata, dict), f"{gpkg_path}: gpkg_metadata is not a JSON object"
    required_keys = ("title", "crs", "licence", "licence_url", "attribution", "version")
    missing = [key for key in required_keys if not metadata.get(key)]
    assert not missing, f"{gpkg_path}: gpkg_metadata missing key(s): {missing}"
    assert "British National Grid" in metadata["title"] and "EPSG:27700" in metadata["title"], (
        f"{gpkg_path}: metadata title must spell out 'British National Grid' and 'EPSG:27700'"
    )
    assert metadata["crs"] == DATASET_CRS, (
        f"{gpkg_path}: metadata crs={metadata['crs']!r} != {DATASET_CRS!r}"
    )
    assert metadata["licence"] == expected_licence, (
        f"{gpkg_path}: metadata licence={metadata['licence']!r} != {expected_licence!r}"
    )
    assert metadata["licence_url"] == expected_licence_url, (
        f"{gpkg_path}: metadata licence_url={metadata['licence_url']!r} != {expected_licence_url!r}"
    )
    for marker in attribution_markers:
        assert marker in metadata["attribution"], (
            f"{gpkg_path}: metadata attribution missing {marker!r}"
        )
    if "source" in metadata:
        assert isinstance(metadata["source"], str) and metadata["source"], (
            f"{gpkg_path}: metadata source must be a non-empty string when present"
        )
    return metadata


def check_vice_county_gpkg(
    con: duckdb.DuckDBPyConnection,
    *,
    workspace: WorkspacePaths,
    gpkg_path: Path | None = None,
    boundaries_parquet: Path | None = None,
    bridge_parquet: Path | None = None,
    expected_boundary_rows: int = 111,
) -> tuple[int, int]:
    """Verify osgb_vice_counties.gpkg CRS, layers, row parity, indexes, and GPL metadata."""
    gpkg_path = gpkg_path if gpkg_path is not None else workspace.vice_county_gpkg_path
    boundaries_parquet = (
        boundaries_parquet
        if boundaries_parquet is not None
        else workspace.vice_county_boundaries_cache
    )
    bridge_parquet = (
        bridge_parquet if bridge_parquet is not None else workspace.vice_county_bridge_parquet
    )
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

        check_gpkg_dataset_metadata(
            gcon,
            gpkg_path,
            expected_licence=VICE_COUNTY_LICENCE,
            expected_licence_url=LICENCE_DEFS[VICE_COUNTY_LICENCE]["path"],
            attribution_markers=("Biological Records Centre",),
        )
    check_gpkg_standard_validity(gpkg_path)
    return vc_rows, br_rows


def check_dinty_and_20km_unit_tests(
    con: duckdb.DuckDBPyConnection, workspace: WorkspacePaths
) -> None:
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
    p2 = workspace.dist_dir / "bng_grid_2km.parquet"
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
    p20 = workspace.dist_dir / "bng_grid_20km.parquet"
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
    con: duckdb.DuckDBPyConnection,
    layer_name: str,
    size: int,
    res_str: str,
    *,
    workspace: WorkspacePaths,
) -> int:
    path = workspace.dist_dir / f"{layer_name}.parquet"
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


def main(argv: list[str] | None = None, *, workspace: WorkspacePaths | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Verify OSGB Grids Plus CRS, schemas, parity, snapshots, and manifest hashes."
    )
    parser.parse_args(argv)
    workspace = workspace if workspace is not None else WorkspacePaths()
    with contextlib.closing(open_duckdb()) as con:
        _run_checks(con, workspace)


def _run_checks(con: duckdb.DuckDBPyConnection, workspace: WorkspacePaths) -> None:
    store = BoundarySnapshotStore(workspace)
    # 0. Subdivided boundary cache checks (CRS + ST_Subdivide(256) cap)
    if workspace.boundary_cache.exists():
        max_pts = _assert_store_check(
            store.validate_subdivided_snapshot, con, workspace.boundary_cache
        )
        print(f"  [PASS] {workspace.boundary_cache}: EPSG:27700 | max {max_pts} vertices/fragment")

    for layer_name, size, osbng_res in LAYERS:
        path = workspace.dist_dir / f"{layer_name}.parquet"
        assert path.exists(), f"Missing {path}"

        # 1. GeoParquet CRS & embedded Parquet key-value metadata checks
        _assert_store_check(store.validate_geoparquet_crs, con, path)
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
            checked = check_osbng_parity(con, layer_name, size, osbng_res, workspace=workspace)
            print(
                f"  [PASS] {layer_name:<16} {checked:>8,} tiles | 100% osbng parity | EPSG:27700 | schema OK"
            )
        else:
            print(f"  [PASS] {layer_name:<16} {total:>8,} tiles | EPSG:27700 | schema OK")

    # 5. DINTY 2km & 20km explicit unit tests
    check_dinty_and_20km_unit_tests(con, workspace)
    print("  [PASS] 2km DINTY & 20km unit tests")

    # 6. Isle of Man exclusion spot-check (Douglas SC3875 is in Isle of Man, must NOT be in 1km grid)
    iom = _one(
        con,
        f"""
        SELECT COUNT(*) FROM read_parquet('{workspace.dist_dir / "bng_grid_1km.parquet"}')
        WHERE bng_ref IN ('SC3875', 'SC3775', 'SC3876')
    """,
    )[0]
    assert iom == 0, f"Isle of Man tiles leaked into 1km grid: {iom}"
    print("  [PASS] Isle of Man exclusion spot-check")

    # 7. GeoPackage multi-layer & CRS verification
    assert workspace.gpkg_path.exists(), f"Missing {workspace.gpkg_path}"
    with contextlib.closing(sqlite3.connect(workspace.gpkg_path)) as gcon:
        gpkg_layers = {
            row[0]: (row[1], row[2], row[3], row[4])
            for row in gcon.execute(
                "SELECT table_name, data_type, srs_id, identifier, description FROM gpkg_contents"
            ).fetchall()
        }
        for layer_name, _, _ in LAYERS:
            assert layer_name in gpkg_layers, f"{workspace.gpkg_path}: missing layer {layer_name}"
            dtype, srs_id, identifier, description = gpkg_layers[layer_name]
            assert dtype == "features", f"{layer_name}: unexpected gpkg_contents.data_type={dtype}"
            assert srs_id == 27700, f"{layer_name}: unexpected gpkg_contents.srs_id={srs_id}"
            assert identifier and description, (
                f"{layer_name}: missing gpkg_contents identifier/description"
            )
            g_count = gcon.execute(f'SELECT COUNT(*) FROM "{layer_name}"').fetchone()[0]
            p_count = _one(
                con,
                f"SELECT COUNT(*) FROM read_parquet('{workspace.dist_dir / (layer_name + '.parquet')}')",
            )[0]
            assert g_count == p_count, (
                f"{layer_name}: GPKG rows ({g_count}) != Parquet rows ({p_count})"
            )
        grid_metadata = check_gpkg_dataset_metadata(
            gcon,
            workspace.gpkg_path,
            expected_licence=RELEASE_ASSETS_BY_NAME[GRID_GPKG_ASSET_NAME].licence_label,
            expected_licence_url=LICENCE_DEFS[DEFAULT_DATA_LICENCE]["path"],
            attribution_markers=GRID_GPKG_ATTRIBUTION_MARKERS,
        )
        assert "source" not in grid_metadata, (
            f"{workspace.gpkg_path}: multi-source package metadata must omit source"
        )
    check_gpkg_standard_validity(workspace.gpkg_path)
    print(
        f"  [PASS] {workspace.gpkg_path}: all 7 layers verified "
        "(EPSG:27700, exact row parity, metadata OK)"
    )

    # 8. Star Schema bridge verification (Boundary Snapshots + Parquet + GPKG attributes table)
    configured_domains = [
        e.domain for e in _assert_store_check(store.load_enrichments, workspace.enrichments_path)
    ]
    check_boundary_snapshots(con, configured_domains, workspace=workspace)

    b_total = _check_bridge_parquet(
        con,
        workspace.bridge_parquet,
        forbidden_domain_sql="domain = 'vice_county'",
        forbidden_label="vice_county rows leaked into permissive bridge",
    )
    check_parquet_kv_metadata(con, workspace.bridge_parquet, expected_licence="CC-BY-4.0")
    vc_total = _check_bridge_parquet(
        con,
        workspace.vice_county_bridge_parquet,
        forbidden_domain_sql="domain <> 'vice_county'",
        forbidden_label="non-vice_county rows",
    )
    check_parquet_kv_metadata(
        con, workspace.vice_county_bridge_parquet, expected_licence="GPL-3.0-only"
    )

    # Referential integrity: every (bng_ref, resolution) exists in its core grid layer
    for bridge_pq in (workspace.bridge_parquet, workspace.vice_county_bridge_parquet):
        for res_label in RESOLUTION_AREAS:
            grid_pq = workspace.dist_dir / f"bng_grid_{res_label}.parquet"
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
        SELECT COUNT(*) FROM read_parquet('{workspace.dist_dir / "bng_grid_1km.parquet"}') g
        LEFT JOIN (
            SELECT DISTINCT bng_ref FROM read_parquet('{workspace.bridge_parquet}')
            WHERE resolution = '1km' AND domain = 'country'
        ) b ON g.bng_ref = b.bng_ref
        WHERE b.bng_ref IS NULL
    """,
    )[0]
    assert offshore_1km > 0, "Expected offshore 1km tiles with zero onshore country bridge rows"

    # Domain coverage & spot-check invariants
    for domain_name in configured_domains:
        domain_bridge = workspace.dist_dir / target_bridge_file(domain_name)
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
        domain_bridge = workspace.dist_dir / target_bridge_file(domain_name)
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

    assert workspace.entities_parquet.exists(), f"Missing {workspace.entities_parquet}"
    check_parquet_kv_metadata(con, workspace.entities_parquet, expected_licence="CC-BY-4.0")
    entity_cols = [
        r[0]
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{workspace.entities_parquet}')"
        ).fetchall()
    ]
    assert entity_cols == EXPECTED_ENTITIES_COLUMNS, (
        f"{workspace.entities_parquet}: schema {entity_cols} != {EXPECTED_ENTITIES_COLUMNS}"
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
        FROM read_parquet('{workspace.entities_parquet}')
    """,
    )
    e_total, e_distinct, e_nulls, e_domains, e_bad_vice, e_bad_bridge = e_stats
    snapshots = _assert_store_check(store.load_index, workspace.snapshots_index_path)
    expected_entities = sum(
        int(snapshots["domains"][domain_name]["entity_count"]) for domain_name in configured_domains
    )
    assert e_total == expected_entities, (
        f"{workspace.entities_parquet}: {e_total} rows != snapshot entity total {expected_entities}"
    )
    assert e_total == e_distinct, (
        f"{workspace.entities_parquet}: duplicate (domain, entity_code, entity_name) rows "
        f"({e_total} != {e_distinct})"
    )
    assert e_nulls == 0, f"{workspace.entities_parquet}: {e_nulls} unexpected NULLs"
    assert e_domains == len(configured_domains), (
        f"{workspace.entities_parquet}: {e_domains} domains != {len(configured_domains)} configured"
    )
    assert e_bad_vice == 0, f"{workspace.entities_parquet}: {e_bad_vice} bad vice_county hints"
    assert e_bad_bridge == 0, (
        f"{workspace.entities_parquet}: {e_bad_bridge} bad licence or target_bridge_file hints"
    )
    for domain_name in configured_domains:
        expected_count = int(snapshots["domains"][domain_name]["entity_count"])
        actual_count = _one(
            con,
            f"SELECT COUNT(*) FROM read_parquet('{workspace.entities_parquet}') WHERE domain = ?",
            [domain_name],
        )[0]
        assert actual_count == expected_count, (
            f"{workspace.entities_parquet}: domain={domain_name} has {actual_count} entities, "
            f"expected {expected_count}"
        )

    with contextlib.closing(sqlite3.connect(workspace.gpkg_path)) as gcon:
        row = gcon.execute(
            "SELECT data_type, identifier, description FROM gpkg_contents WHERE table_name = "
            "'bng_admin_bridge'"
        ).fetchone()
        assert row and row[0] == "attributes", (
            f"{workspace.gpkg_path}: bng_admin_bridge missing or not data_type='attributes' ({row})"
        )
        assert row[1] and row[2] and "Administrative Bridge" in row[2], (
            f"{workspace.gpkg_path}: bng_admin_bridge missing human-readable identifier/description"
        )
        g_bridge_count = gcon.execute('SELECT COUNT(*) FROM "bng_admin_bridge"').fetchone()[0]
        assert g_bridge_count == b_total, (
            f"bng_admin_bridge: GPKG rows ({g_bridge_count}) != Parquet rows ({b_total})"
        )
        g_vice_count = gcon.execute(
            "SELECT COUNT(*) FROM \"bng_admin_bridge\" WHERE domain = 'vice_county'"
        ).fetchone()[0]
        assert g_vice_count == 0, (
            f"{workspace.gpkg_path}: bng_admin_bridge has {g_vice_count} leaked vice_county rows"
        )
        assert not gcon.execute(
            "SELECT 1 FROM gpkg_contents WHERE table_name IN ('bng_admin_bridge_vice_county', 'vice_county')"
        ).fetchone(), (
            f"{workspace.gpkg_path}: vice_county layers must not be bundled in osgb_grids.gpkg"
        )
        check_gpkg_bridge_indexes(gcon, "bng_admin_bridge")
    vc_gpkg_boundaries, vc_gpkg_bridge = check_vice_county_gpkg(con, workspace=workspace)
    print(
        f"  [PASS] {workspace.bridge_parquet}: {b_total:,} rows | schema/sliver/coverage/FK OK | "
        f"{offshore_1km:,} offshore 1km tiles | GPKG attributes parity OK"
    )
    print(
        f"  [PASS] {workspace.vice_county_bridge_parquet}: {vc_total:,} rows | standalone GPL bridge OK | "
        f"{workspace.entities_parquet}: {e_total:,} entities with licence/bridge hints"
    )
    print(
        f"  [PASS] {workspace.vice_county_gpkg_path}: {vc_gpkg_boundaries:,} polygons | "
        f"{vc_gpkg_bridge:,} bridge rows | EPSG:27700, R-tree, indexes & GPL-3.0-only metadata OK"
    )
    check_manifest_hashes(workspace=workspace)
    print("  [PASS] manifest.json: schema 1.0, enriched fields, and SHA-256 hashes verified")
    check_datapackage(con, workspace=workspace)
    print("  [PASS] datapackage.json: Frictionless schema, licences, URLs, and hashes verified")
    check_sha256sums(workspace=workspace)
    print("  [PASS] dist/SHA256SUMS: all release artifact checksums verified")
    check_cartography_outputs(con, workspace)
    print("ALL VERIFICATION CHECKS PASSED.")


def check_cartography_outputs(con: duckdb.DuckDBPyConnection, workspace: WorkspacePaths) -> None:
    country_pq = workspace.country_boundaries_cache
    if not country_pq.exists():
        return
    sizes: dict[str, int] = {}
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        overview = build_cartography.generate_national_overview(
            con, workspace.dist_dir, country_pq, tmp / "gb_overview.svg"
        )
        inset = build_cartography.generate_coastal_hectad_inset(
            con, workspace.dist_dir, country_pq, tmp / "coastal_hectad_inset.svg"
        )
        bridge = build_cartography.generate_national_parks_bridge(
            con, workspace.dist_dir, country_pq, tmp / "national_parks_bridge.svg"
        )
        for svg_path in (overview, inset, bridge):
            size_bytes = svg_path.stat().st_size
            assert 1_000 < size_bytes < build_cartography.MAX_SVG_BYTES, (
                f"{svg_path.name}: size {size_bytes} bytes outside budget"
            )
            try:
                root = ET.fromstring(svg_path.read_text())
            except ET.ParseError as exc:
                raise AssertionError(f"{svg_path.name}: invalid XML: {exc}") from exc
            assert root.attrib.get("viewBox"), f"{svg_path.name}: missing viewBox"
            sizes[svg_path.name] = size_bytes
    print(
        f"  [PASS] build_cartography: gb_overview ({sizes['gb_overview.svg']:,} B), "
        f"coastal_hectad_inset ({sizes['coastal_hectad_inset.svg']:,} B) "
        f"& national_parks_bridge ({sizes['national_parks_bridge.svg']:,} B) <100 KB"
    )


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
