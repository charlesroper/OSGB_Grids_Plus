"""Unit tests for fetch_boundaries.py CLI publishing flags."""

from __future__ import annotations

from pathlib import Path

import fetch_boundaries
from tests.github_fake import FakeGitHubAdapter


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
