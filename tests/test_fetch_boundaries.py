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


def _no_leftover_temps(directory: Path) -> list[Path]:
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
    assert zip_path.read_bytes() == zip_bytes
    assert gpkg_path.read_bytes() == b"NEW-GPKG"
    assert country_pq.read_bytes() == b"NEW-PARQUET"
    assert len(seen_curl_dests) == 1
    assert len(seen_terrio_dests) == 1
    assert _no_leftover_temps(raw_dir) == []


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
    assert _no_leftover_temps(raw_dir) == []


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
    assert _no_leftover_temps(raw_dir) == []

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
    assert _no_leftover_temps(raw_dir) == []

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
    assert _no_leftover_temps(raw_dir) == []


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
    assert _no_leftover_temps(marine_dir) == []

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
    assert _no_leftover_temps(marine_dir) == []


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
    assert _no_leftover_temps(cache_dir) == []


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
    assert _no_leftover_temps(tmp_path) == []
