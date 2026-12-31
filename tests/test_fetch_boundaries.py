"""Unit tests for fetch_boundaries.py CLI publishing, MD5 verification, and atomic writes."""

from __future__ import annotations

import hashlib
import io
import json
import subprocess
import zipfile
from pathlib import Path
from typing import Any

import pytest

import fetch_boundaries
from tests.github_fake import FakeGitHubAdapter


def _make_os_zip_bytes(gpkg_bytes: bytes = b"GPKG-DATA") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("Data/bdline_gb.gpkg", gpkg_bytes)
    return buf.getvalue()


def _leftover_temps(directory: Path) -> list[Path]:
    return [p for p in directory.rglob("*") if ".tmp" in p.name]


def _stub_fetch_pipeline(monkeypatch, tmp_path: Path) -> tuple[Path, Path]:
    cache_pq = tmp_path / "gb_12nm_subdivided.parquet"
    meta_json = tmp_path / "boundary_sources.json"
    cache_pq.write_bytes(b"PAR1stub")

    monkeypatch.setattr(fetch_boundaries, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(fetch_boundaries, "CACHE_PARQUET", cache_pq)
    monkeypatch.setattr(fetch_boundaries, "META_JSON", meta_json)
    monkeypatch.setattr(
        fetch_boundaries, "fetch_os_boundary_line", lambda force: {"upstream_md5": "abc"}
    )
    monkeypatch.setattr(fetch_boundaries, "fetch_marine_sources", lambda force: ([], {}))
    monkeypatch.setattr(
        fetch_boundaries,
        "build_subdivided_cache",
        lambda marine_parquets: {"subdivided_fragments": 1},
    )
    return cache_pq, meta_json


def test_main_without_publish_skips_release_upload(tmp_path: Path, monkeypatch):
    _stub_fetch_pipeline(monkeypatch, tmp_path)
    fake = FakeGitHubAdapter()
    monkeypatch.setattr(fetch_boundaries, "GitHubCLIAdapter", lambda **_kw: fake)

    fetch_boundaries.main([])
    assert fake.calls == []


def test_main_with_publish_stages_cache_and_metadata(tmp_path: Path, monkeypatch):
    cache_pq, meta_json = _stub_fetch_pipeline(monkeypatch, tmp_path)
    fake = FakeGitHubAdapter()
    seen_repo: dict[str, str] = {}

    def _factory(*, repo: str):
        seen_repo["repo"] = repo
        return fake

    monkeypatch.setattr(fetch_boundaries, "GitHubCLIAdapter", _factory)

    fetch_boundaries.main(
        ["--publish", "--release-tag", "boundaries-cache-staging", "--repo", "owner/repo"]
    )
    assert seen_repo == {"repo": "owner/repo"}
    assert fake.calls == [
        (
            "upload_release_assets",
            {
                "paths": [cache_pq, meta_json],
                "release_tag": "boundaries-cache-staging",
                "large_asset_threshold": None,
                "create_if_missing": True,
            },
        )
    ]


def test_fetch_os_boundary_line_verifies_md5_and_uses_temp_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    monkeypatch.setattr(fetch_boundaries, "RAW_DIR", raw_dir)

    zip_bytes = _make_os_zip_bytes(b"NEW-GPKG")
    expected_md5 = hashlib.md5(zip_bytes).hexdigest()
    api_payload = [
        {
            "fileName": "bdline_gpkg_gb.zip",
            "url": "https://example.test/bdline_gpkg_gb.zip",
            "md5": expected_md5,
            "size": len(zip_bytes),
        }
    ]
    monkeypatch.setattr(
        fetch_boundaries.urllib.request,
        "urlopen",
        lambda url, timeout=30: io.BytesIO(json.dumps(api_payload).encode()),
    )

    zip_path = raw_dir / "bdline_gpkg_gb.zip"
    gpkg_path = raw_dir / "bdline_gb.gpkg"
    country_pq = raw_dir / "country_region.parquet"
    zip_path.write_bytes(b"OLD-ZIP")
    gpkg_path.write_bytes(b"OLD-GPKG")
    country_pq.write_bytes(b"OLD-PARQUET")

    seen_curl_dests: list[Path] = []
    seen_terrio_dests: list[Path] = []

    def _fake_run(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        assert check is True
        if cmd[0] == "curl":
            dest = Path(cmd[cmd.index("-o") + 1])
            seen_curl_dests.append(dest)
            assert dest != zip_path
            dest.write_bytes(zip_bytes)
        elif cmd[0] == "terrio":
            dest = Path(cmd[3])
            seen_terrio_dests.append(dest)
            assert dest != country_pq
            dest.write_bytes(b"NEW-PARQUET")
        else:
            raise AssertionError(f"Unexpected command: {cmd}")
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _fake_run)

    meta = fetch_boundaries.fetch_os_boundary_line(force=True)
    assert meta["upstream_md5"] == expected_md5
    assert meta["file_name"] == "bdline_gpkg_gb.zip"
    assert meta["download_url"] == "https://example.test/bdline_gpkg_gb.zip"
    assert meta["size_bytes"] == len(zip_bytes)
    assert meta["country_region_sha256"] == hashlib.sha256(b"NEW-PARQUET").hexdigest()
    assert zip_path.read_bytes() == zip_bytes
    assert gpkg_path.read_bytes() == b"NEW-GPKG"
    assert country_pq.read_bytes() == b"NEW-PARQUET"
    assert len(seen_curl_dests) == 1
    assert len(seen_terrio_dests) == 1
    assert _leftover_temps(raw_dir) == []


def test_fetch_os_boundary_line_md5_mismatch_preserves_prior_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    monkeypatch.setattr(fetch_boundaries, "RAW_DIR", raw_dir)

    zip_path = raw_dir / "bdline_gpkg_gb.zip"
    zip_path.write_bytes(b"PRIOR-VALID-ZIP")

    api_payload = [
        {
            "fileName": "bdline_gpkg_gb.zip",
            "url": "https://example.test/bdline_gpkg_gb.zip",
            "md5": "0" * 32,
            "size": 123,
        }
    ]
    monkeypatch.setattr(
        fetch_boundaries.urllib.request,
        "urlopen",
        lambda url, timeout=30: io.BytesIO(json.dumps(api_payload).encode()),
    )

    def _corrupt_curl(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        dest = Path(cmd[cmd.index("-o") + 1])
        dest.write_bytes(_make_os_zip_bytes(b"CORRUPT"))
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _corrupt_curl)

    with pytest.raises(ValueError, match="MD5 mismatch"):
        fetch_boundaries.fetch_os_boundary_line(force=True)

    assert zip_path.read_bytes() == b"PRIOR-VALID-ZIP"
    assert _leftover_temps(raw_dir) == []


def test_fetch_os_boundary_line_failures_preserve_prior_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    monkeypatch.setattr(fetch_boundaries, "RAW_DIR", raw_dir)

    zip_path = raw_dir / "bdline_gpkg_gb.zip"
    gpkg_path = raw_dir / "bdline_gb.gpkg"
    country_pq = raw_dir / "country_region.parquet"
    zip_path.write_bytes(b"PRIOR-ZIP")
    gpkg_path.write_bytes(b"PRIOR-GPKG")
    country_pq.write_bytes(b"PRIOR-PARQUET")

    # 1. Download failure (curl exits non-zero after writing partial temp data).
    api_payload = [
        {
            "fileName": "bdline_gpkg_gb.zip",
            "url": "https://example.test/bdline_gpkg_gb.zip",
            "md5": "a" * 32,
            "size": 123,
        }
    ]
    monkeypatch.setattr(
        fetch_boundaries.urllib.request,
        "urlopen",
        lambda url, timeout=30: io.BytesIO(json.dumps(api_payload).encode()),
    )

    def _failing_curl(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        dest = Path(cmd[cmd.index("-o") + 1])
        dest.write_bytes(b"PARTIAL")
        raise subprocess.CalledProcessError(18, cmd)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _failing_curl)
    with pytest.raises(subprocess.CalledProcessError):
        fetch_boundaries.fetch_os_boundary_line(force=True)
    assert zip_path.read_bytes() == b"PRIOR-ZIP"
    assert _leftover_temps(raw_dir) == []

    # 2. Extraction failure (zip missing Data/bdline_gb.gpkg) leaves prior gpkg intact.
    bad_zip_buf = io.BytesIO()
    with zipfile.ZipFile(bad_zip_buf, "w") as zf:
        zf.writestr("Data/other.txt", b"nope")
    bad_zip = bad_zip_buf.getvalue()
    api_payload[0]["md5"] = hashlib.md5(bad_zip).hexdigest()

    def _write_bad_zip(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        dest = Path(cmd[cmd.index("-o") + 1])
        dest.write_bytes(bad_zip)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _write_bad_zip)
    with pytest.raises(KeyError):
        fetch_boundaries.fetch_os_boundary_line(force=True)
    assert gpkg_path.read_bytes() == b"PRIOR-GPKG"
    assert _leftover_temps(raw_dir) == []

    # 3. Terrio conversion failure leaves prior country_region.parquet intact.
    good_zip = _make_os_zip_bytes(b"VALID-GPKG")
    api_payload[0]["md5"] = hashlib.md5(good_zip).hexdigest()

    def _fail_terrio(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        if cmd[0] == "curl":
            Path(cmd[cmd.index("-o") + 1]).write_bytes(good_zip)
            return subprocess.CompletedProcess(cmd, 0)
        dest = Path(cmd[3])
        dest.write_bytes(b"HALF-PARQUET")
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _fail_terrio)
    with pytest.raises(subprocess.CalledProcessError):
        fetch_boundaries.fetch_os_boundary_line(force=True)
    assert country_pq.read_bytes() == b"PRIOR-PARQUET"
    assert _leftover_temps(raw_dir) == []


def test_fetch_marine_sources_failures_preserve_prior_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marine_dir = tmp_path / "marine"
    marine_dir.mkdir()
    monkeypatch.setattr(fetch_boundaries, "MARINE_DIR", marine_dir)
    monkeypatch.setattr(
        fetch_boundaries,
        "MARINE_SOURCES",
        {
            "england": {
                "name": "England 12NM",
                "query_url": "https://example.test/england/query",
                "where": "1=1",
                "chunked": False,
            }
        },
    )
    gj_path = marine_dir / "england_12nm.geojson"
    pq_path = marine_dir / "england_12nm.parquet"
    gj_path.write_bytes(b"PRIOR-GEOJSON")
    pq_path.write_bytes(b"PRIOR-PARQUET")

    # Download failure preserves prior geojson.
    def _fail_urlopen(url: str, timeout: int = 120) -> Any:
        raise OSError("network dropped")

    monkeypatch.setattr(fetch_boundaries.urllib.request, "urlopen", _fail_urlopen)
    with pytest.raises(OSError, match="network dropped"):
        fetch_boundaries.fetch_marine_sources(force=True)
    assert gj_path.read_bytes() == b"PRIOR-GEOJSON"
    assert _leftover_temps(marine_dir) == []

    # Conversion failure preserves prior parquet.
    monkeypatch.setattr(
        fetch_boundaries.urllib.request,
        "urlopen",
        lambda url, timeout=120: io.BytesIO(b'{"type":"FeatureCollection","features":[]}'),
    )

    def _fail_terrio(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        dest = Path(cmd[3])
        assert dest != pq_path
        dest.write_bytes(b"PARTIAL-PQ")
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _fail_terrio)
    with pytest.raises(subprocess.CalledProcessError):
        fetch_boundaries.fetch_marine_sources(force=True)
    assert pq_path.read_bytes() == b"PRIOR-PARQUET"
    assert _leftover_temps(marine_dir) == []


def test_build_subdivided_cache_failure_preserves_prior_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    cache_dir = tmp_path / "cache"
    raw_dir.mkdir()
    cache_dir.mkdir()
    cache_pq = cache_dir / "gb_12nm_subdivided.parquet"
    cache_pq.write_bytes(b"PRIOR-CACHE")

    monkeypatch.setattr(fetch_boundaries, "RAW_DIR", raw_dir)
    monkeypatch.setattr(fetch_boundaries, "CACHE_DIR", cache_dir)
    monkeypatch.setattr(fetch_boundaries, "CACHE_PARQUET", cache_pq)

    # Create valid input parquet, then fail during COPY TO temp file.
    con = fetch_boundaries.open_duckdb()
    try:
        con.execute(f"""
            COPY (
                SELECT 'England' AS Name,
                       ST_SetCRS(ST_MakeEnvelope(520000, 170000, 530000, 180000), 'EPSG:27700') AS geometry
            ) TO '{raw_dir / "country_region.parquet"}' (FORMAT PARQUET)
        """)
    finally:
        con.close()

    real_open = fetch_boundaries.open_duckdb

    class _FailingCopyCon:
        def __init__(self) -> None:
            self._con = real_open()

        def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
            if "COPY (" in sql:
                # Extract target path to simulate partial write before failure
                target = Path(sql.split("TO '", 1)[1].split("'", 1)[0])
                assert target != cache_pq
                target.write_bytes(b"PARTIAL-CACHE")
                raise RuntimeError("simulated DuckDB copy crash")
            return self._con.execute(sql, *args, **kwargs)

        def close(self) -> None:
            self._con.close()

    monkeypatch.setattr(fetch_boundaries, "open_duckdb", _FailingCopyCon)

    with pytest.raises(RuntimeError, match="simulated DuckDB copy crash"):
        fetch_boundaries.build_subdivided_cache([])

    assert cache_pq.read_bytes() == b"PRIOR-CACHE"
    assert _leftover_temps(cache_dir) == []


def test_main_metadata_write_failure_preserves_prior_meta_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _cache_pq, meta_json = _stub_fetch_pipeline(monkeypatch, tmp_path)
    meta_json.write_text('{"prior": true}\n')

    real_replace = Path.replace

    def _fail_replace(self: Path, target: Path) -> Path:
        if target == meta_json:
            raise OSError("simulated replace error")
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", _fail_replace)

    with pytest.raises(OSError, match="simulated replace error"):
        fetch_boundaries.main([])

    assert meta_json.read_text() == '{"prior": true}\n'
    assert _leftover_temps(tmp_path) == []


def test_fetch_marine_sources_fetches_converts_and_records_sha256(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marine_dir = tmp_path / "marine"
    chunk_dir = marine_dir / "scotland_chunks"
    chunk_dir.mkdir(parents=True)
    monkeypatch.setattr(fetch_boundaries, "MARINE_DIR", marine_dir)
    monkeypatch.setattr(
        fetch_boundaries,
        "MARINE_SOURCES",
        {
            "england": {
                "name": "England 12NM",
                "query_url": "https://example.test/england/query",
                "where": "regionref LIKE '%_i'",
                "chunked": False,
            },
            "scotland": {
                "name": "Scotland 12NM",
                "query_url": "https://example.test/scotland/query",
                "where": "entitycode = 'S41'",
                "chunked": True,
            },
        },
    )

    # Pre-populate stale files to verify force=True refreshes every file.
    eng_gj = marine_dir / "england_12nm.geojson"
    eng_pq = marine_dir / "england_12nm.parquet"
    eng_gj.write_bytes(b"STALE-ENG-GJ")
    eng_pq.write_bytes(b"STALE-ENG-PQ")
    sc10_pq = chunk_dir / "scotland_10.parquet"
    sc10_pq.write_bytes(b"STALE-SC10-PQ")

    seen_urls: list[str] = []

    def _fake_urlopen(url: str, timeout: int = 120) -> io.BytesIO:
        seen_urls.append(url)
        if "england/query" in url:
            return io.BytesIO(b'{"type":"FeatureCollection","name":"eng","features":[]}')
        if "scotland/query" in url and "returnIdsOnly=true" in url:
            return io.BytesIO(json.dumps({"objectIds": [20, 10]}).encode())
        if "scotland/query" in url and "objectIds=10" in url:
            return io.BytesIO(b'{"type":"FeatureCollection","name":"sc10","features":[]}')
        if "scotland/query" in url and "objectIds=20" in url:
            return io.BytesIO(b'{"type":"FeatureCollection","name":"sc20","features":[]}')
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(fetch_boundaries.urllib.request, "urlopen", _fake_urlopen)

    converted_targets: list[Path] = []

    def _fake_terrio(cmd: list[str], *, check: bool) -> subprocess.CompletedProcess[str]:
        assert check is True
        assert cmd[:2] == ["terrio", "convert"]
        assert cmd[4:] == ["--a-srs", "EPSG:27700"]
        src_gj = Path(cmd[2])
        dest_pq = Path(cmd[3])
        assert ".tmp" in dest_pq.name
        converted_targets.append(dest_pq)
        dest_pq.write_bytes(b"PARQ:" + src_gj.read_bytes())
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(fetch_boundaries.subprocess, "run", _fake_terrio)

    parquet_inputs, meta_out = fetch_boundaries.fetch_marine_sources(force=True)

    sc20_pq = chunk_dir / "scotland_20.parquet"
    assert parquet_inputs == [
        ("england", eng_pq),
        ("scotland", sc10_pq),
        ("scotland", sc20_pq),
    ]
    assert len(seen_urls) == 4
    assert len(converted_targets) == 3

    expected_eng_pq = b'PARQ:{"type":"FeatureCollection","name":"eng","features":[]}'
    expected_sc10_pq = b'PARQ:{"type":"FeatureCollection","name":"sc10","features":[]}'
    expected_sc20_pq = b'PARQ:{"type":"FeatureCollection","name":"sc20","features":[]}'
    assert eng_pq.read_bytes() == expected_eng_pq
    assert sc10_pq.read_bytes() == expected_sc10_pq
    assert sc20_pq.read_bytes() == expected_sc20_pq

    assert meta_out["england"]["parquet_sha256"] == hashlib.sha256(expected_eng_pq).hexdigest()
    assert meta_out["scotland"]["object_ids"] == [10, 20]
    assert meta_out["scotland"]["chunk_parquet_sha256"] == {
        "10": hashlib.sha256(expected_sc10_pq).hexdigest(),
        "20": hashlib.sha256(expected_sc20_pq).hexdigest(),
    }
    assert _leftover_temps(marine_dir) == []


def test_build_subdivided_cache_repairs_subdivides_drops_zero_area_and_tags_crs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_dir = tmp_path / "raw"
    cache_dir = tmp_path / "cache"
    raw_dir.mkdir()
    cache_pq = cache_dir / "gb_12nm_subdivided.parquet"
    marine_pq = raw_dir / "scotland_marine.parquet"

    monkeypatch.setattr(fetch_boundaries, "RAW_DIR", raw_dir)
    monkeypatch.setattr(fetch_boundaries, "CACHE_DIR", cache_dir)
    monkeypatch.setattr(fetch_boundaries, "CACHE_PARQUET", cache_pq)

    con = fetch_boundaries.open_duckdb()
    try:
        # Onshore fixtures:
        # - England: self-intersecting bowtie (invalid geometry requiring ST_MakeValid)
        # - Wales: 401-vertex buffered circle (>256 vertices, requiring ST_Subdivide)
        # - Scotland: degenerate zero-area collinear polygon (must be dropped)
        # - Northern Ireland: valid polygon outside GB (must be filtered out)
        con.execute(f"""
            COPY (
                SELECT 'England' AS Name,
                       ST_GeomFromText(
                           'POLYGON((500000 170000, 510000 180000, 510000 170000, 500000 180000, 500000 170000))'
                       ) AS geometry
                UNION ALL
                SELECT 'Wales' AS Name,
                       ST_Buffer(ST_Point(300000, 200000), 10000, 100) AS geometry
                UNION ALL
                SELECT 'Scotland' AS Name,
                       ST_GeomFromText(
                           'POLYGON((250000 650000, 260000 650000, 270000 650000, 250000 650000))'
                       ) AS geometry
                UNION ALL
                SELECT 'Northern Ireland' AS Name,
                       ST_MakeEnvelope(100000, 500000, 110000, 510000) AS geometry
            ) TO '{raw_dir / "country_region.parquet"}' (FORMAT PARQUET)
        """)
        # Marine fixture: one valid polygon + one zero-area linestring (must be dropped)
        con.execute(f"""
            COPY (
                SELECT ST_MakeEnvelope(240000, 640000, 250000, 650000) AS geometry
                UNION ALL
                SELECT ST_GeomFromText('LINESTRING(240000 640000, 250000 650000)') AS geometry
            ) TO '{marine_pq}' (FORMAT PARQUET)
        """)
    finally:
        con.close()

    telemetry = fetch_boundaries.build_subdivided_cache([("scotland", marine_pq)])

    assert cache_pq.exists()
    assert telemetry["invalid_geoms_repaired"] >= 1
    assert telemetry["max_vertices_per_fragment"] <= 256
    assert telemetry["cache_size_bytes"] == cache_pq.stat().st_size
    assert telemetry["cache_sha256"] == hashlib.sha256(cache_pq.read_bytes()).hexdigest()
    assert _leftover_temps(cache_dir) == []

    con = fetch_boundaries.open_duckdb()
    try:
        rows = con.execute(f"""
            SELECT
                country,
                COUNT(*) AS frags,
                BOOL_AND(ST_IsValid(geom)) AS all_valid,
                MIN(ST_Area(geom)) AS min_area,
                MAX(ST_NPoints(geom)) AS max_pts
            FROM read_parquet('{cache_pq}')
            GROUP BY country
            ORDER BY country
        """).fetchall()
        by_country = {r[0]: r[1:] for r in rows}
        assert set(by_country) == {"england", "wales", "scotland"}
        for country, (frags, all_valid, min_area, max_pts) in by_country.items():
            assert all_valid is True, f"{country} has invalid geometry"
            assert min_area > 0, f"{country} kept zero-area fragment"
            assert max_pts <= 256, f"{country} exceeded 256 vertices: {max_pts}"
            assert frags >= 1

        # Wales 401-vertex circle was subdivided into multiple fragments.
        assert by_country["wales"][0] > 1
        # Scotland kept only the valid marine polygon (degenerate onshore + marine line dropped).
        assert by_country["scotland"][0] == 1

        geo_row = con.execute(f"""
            SELECT decode(value)
            FROM parquet_kv_metadata('{cache_pq}')
            WHERE decode(key) = 'geo'
        """).fetchone()
        assert geo_row is not None
        geo_meta = json.loads(geo_row[0])
        assert geo_meta["columns"]["geom"]["crs"]["id"] == {"authority": "EPSG", "code": 27700}
    finally:
        con.close()
