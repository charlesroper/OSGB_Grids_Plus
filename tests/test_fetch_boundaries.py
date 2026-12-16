"""Unit tests for fetch_boundaries.py CLI publishing flags."""

from __future__ import annotations

from pathlib import Path

import fetch_boundaries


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
    publish_calls: list[dict] = []

    def _fake_publish(paths: list[Path], **kwargs):
        publish_calls.append({"paths": paths, **kwargs})

    monkeypatch.setattr(fetch_boundaries, "publish_release_assets", _fake_publish)

    fetch_boundaries.main([])
    assert publish_calls == []


def test_main_with_publish_stages_cache_and_metadata(tmp_path: Path, monkeypatch):
    cache_pq, meta_json = _stub_fetch_pipeline(monkeypatch, tmp_path)
    publish_calls: list[dict] = []

    def _fake_publish(paths: list[Path], **kwargs):
        publish_calls.append({"paths": paths, **kwargs})

    monkeypatch.setattr(fetch_boundaries, "publish_release_assets", _fake_publish)

    fetch_boundaries.main(
        ["--publish", "--release-tag", "boundaries-cache-staging", "--repo", "owner/repo"]
    )
    assert len(publish_calls) == 1
    assert publish_calls[0] == {
        "paths": [cache_pq, meta_json],
        "release_tag": "boundaries-cache-staging",
        "repo": "owner/repo",
        "create_if_missing": True,
    }
