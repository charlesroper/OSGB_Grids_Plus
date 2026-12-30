"""Promotion allowlist, cleanup, and unmerged sync PR workflow tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

import ci_sync
from tests.ci_fixtures import setup_promotion_metadata
from tests.github_fake import FakeGitHubAdapter


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _seed_assets(
    fake: FakeGitHubAdapter,
    release_tag: str,
    contents: dict[str, bytes],
) -> None:
    for name, data in contents.items():
        fake.add_release_asset(
            release_tag,
            name,
            content=data,
            digest=f"sha256:{_sha256(data)}",
        )


def _promote(
    fake: FakeGitHubAdapter,
    manifest_path: Path,
    snapshots_path: Path,
    json_out: Path,
) -> int:
    return ci_sync.main(
        [
            "promote-staging",
            "--repo",
            "owner/repo",
            "--manifest",
            str(manifest_path),
            "--snapshots",
            str(snapshots_path),
            "--json-out",
            str(json_out),
        ],
        adapter=fake,
    )


def _call_names(fake: FakeGitHubAdapter, call_name: str) -> list[dict[str, Any]]:
    return [payload for name, payload in fake.calls if name == call_name]


def test_promotion_validates_allowlist_skips_unchanged_and_cleans_staging(tmp_path: Path):
    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    all_expected = set(contents)
    changed = {
        "boundary_sources.json",
        "country_subdivided.parquet",
        "enrichment_snapshots.json",
    }
    unchanged = all_expected - changed

    fake = FakeGitHubAdapter()
    target_contents = {
        name: (b"old-" + name.encode() if name in changed else contents[name])
        for name in all_expected
    }
    _seed_assets(fake, "boundaries-cache", target_contents)
    _seed_assets(
        fake,
        "boundaries-cache-staging",
        {name: contents[name] for name in changed},
    )
    fake.add_release_asset(
        "boundaries-cache-staging",
        "stale.parquet",
        content=b"stale-bytes",
        digest=f"sha256:{_sha256(b'stale-bytes')}",
    )
    json_out = tmp_path / "promote.json"

    assert _promote(fake, manifest_path, snapshots_path, json_out) == 0
    assert json.loads(json_out.read_text()) == {
        "status": "ok",
        "promoted": sorted(changed),
        "skipped": sorted(unchanged),
        "ignored": ["stale.parquet"],
    }

    upload_calls = _call_names(fake, "upload_release_assets")
    assert len(upload_calls) == 1
    assert upload_calls[0]["release_tag"] == "boundaries-cache"
    assert {path.name for path in upload_calls[0]["paths"]} == changed
    assert "stale.parquet" not in {path.name for path in upload_calls[0]["paths"]}

    download_urls = {payload["url"] for payload in _call_names(fake, "download_release_asset")}
    assert download_urls == {
        f"https://example.test/boundaries-cache-staging/{name}" for name in changed
    }
    assert _call_names(fake, "delete_release") == [{"release_tag": "boundaries-cache-staging"}]
    assert "boundaries-cache-staging" not in fake.release_assets


def test_promotion_removes_extra_staging_release_assets_even_when_nothing_changed(
    tmp_path: Path,
):
    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    fake = FakeGitHubAdapter()
    _seed_assets(fake, "boundaries-cache", contents)
    fake.add_release_asset(
        "boundaries-cache-staging",
        "stale.parquet",
        content=b"stale-bytes",
        digest=f"sha256:{_sha256(b'stale-bytes')}",
    )
    json_out = tmp_path / "promote.json"

    assert _promote(fake, manifest_path, snapshots_path, json_out) == 0
    result = json.loads(json_out.read_text())
    assert result == {
        "status": "ok",
        "promoted": [],
        "skipped": sorted(contents),
        "ignored": ["stale.parquet"],
    }
    assert _call_names(fake, "upload_release_assets") == []
    assert _call_names(fake, "delete_release") == [{"release_tag": "boundaries-cache-staging"}]
    assert "boundaries-cache-staging" not in fake.release_assets


def test_promotion_aborts_without_uploads_when_expected_asset_missing_everywhere(
    tmp_path: Path,
):
    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    fake = FakeGitHubAdapter()
    target_contents = {
        name: data for name, data in contents.items() if name != "boundary_sources.json"
    }
    target_contents["country.parquet"] = b"old-country"
    _seed_assets(fake, "boundaries-cache", target_contents)
    _seed_assets(
        fake,
        "boundaries-cache-staging",
        {"country.parquet": contents["country.parquet"]},
    )
    json_out = tmp_path / "promote.json"

    with pytest.raises(
        RuntimeError, match=f"boundary_sources.json.*{_sha256(contents['boundary_sources.json'])}"
    ) as exc_info:
        _promote(fake, manifest_path, snapshots_path, json_out)
    assert "absent" in str(exc_info.value)
    assert _call_names(fake, "upload_release_assets") == []
    assert _call_names(fake, "delete_release") == []
    assert "boundaries-cache-staging" in fake.release_assets


def test_promotion_aborts_without_uploads_when_staging_missing_and_target_differs(
    tmp_path: Path,
):
    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    fake = FakeGitHubAdapter()
    target_contents = dict(contents)
    old_sources = b"old-boundary-sources"
    target_contents["boundary_sources.json"] = old_sources
    target_contents["country.parquet"] = b"old-country"
    _seed_assets(fake, "boundaries-cache", target_contents)
    _seed_assets(
        fake,
        "boundaries-cache-staging",
        {"country.parquet": contents["country.parquet"]},
    )
    json_out = tmp_path / "promote.json"

    expected_sources = _sha256(contents["boundary_sources.json"])
    with pytest.raises(RuntimeError, match=expected_sources) as exc_info:
        _promote(fake, manifest_path, snapshots_path, json_out)
    message = str(exc_info.value)
    assert "boundary_sources.json" in message
    assert _sha256(old_sources) in message
    assert _call_names(fake, "upload_release_assets") == []
    assert _call_names(fake, "delete_release") == []


def test_promotion_aborts_without_uploads_on_staged_digest_mismatch(tmp_path: Path):
    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    fake = FakeGitHubAdapter()
    target_contents = dict(contents)
    target_contents["boundary_sources.json"] = b"old-boundary-sources"
    target_contents["country.parquet"] = b"old-country"
    _seed_assets(fake, "boundaries-cache", target_contents)
    wrong_digest = "sha256:" + "0" * 64
    fake.add_release_asset(
        "boundaries-cache-staging",
        "boundary_sources.json",
        content=contents["boundary_sources.json"],
        digest=wrong_digest,
    )
    _seed_assets(
        fake,
        "boundaries-cache-staging",
        {"country.parquet": contents["country.parquet"]},
    )
    json_out = tmp_path / "promote.json"

    expected_sources = _sha256(contents["boundary_sources.json"])
    with pytest.raises(RuntimeError, match="boundary_sources.json") as exc_info:
        _promote(fake, manifest_path, snapshots_path, json_out)
    message = str(exc_info.value)
    assert expected_sources in message
    assert wrong_digest.removeprefix("sha256:") in message
    assert _call_names(fake, "upload_release_assets") == []
    assert _call_names(fake, "delete_release") == []


def test_promotion_aborts_without_uploads_when_downloaded_digest_mismatches(tmp_path: Path):
    manifest_path, snapshots_path, contents = setup_promotion_metadata(tmp_path)
    fake = FakeGitHubAdapter()
    target_contents = dict(contents)
    target_contents["country.parquet"] = b"old-country"
    _seed_assets(fake, "boundaries-cache", target_contents)
    corrupt = b"corrupt-country"
    fake.add_release_asset(
        "boundaries-cache-staging",
        "country.parquet",
        content=corrupt,
        digest=f"sha256:{_sha256(contents['country.parquet'])}",
    )
    json_out = tmp_path / "promote.json"

    expected = _sha256(contents["country.parquet"])
    with pytest.raises(RuntimeError, match="country.parquet") as exc_info:
        _promote(fake, manifest_path, snapshots_path, json_out)
    message = str(exc_info.value)
    assert expected in message
    assert _sha256(corrupt) in message
    assert _call_names(fake, "upload_release_assets") == []
    assert _call_names(fake, "delete_release") == []


def test_cleanup_staging_deletes_release_through_adapter(tmp_path: Path, capsys):
    fake = FakeGitHubAdapter()
    fake.add_release_asset(
        "boundaries-cache-staging",
        "stale.parquet",
        content=b"stale",
        digest=f"sha256:{_sha256(b'stale')}",
    )

    assert ci_sync.main(["cleanup-staging", "--repo", "owner/repo"], adapter=fake) == 0
    assert json.loads(capsys.readouterr().out) == {
        "status": "deleted",
        "staging_tag": "boundaries-cache-staging",
    }
    assert _call_names(fake, "delete_release") == [{"release_tag": "boundaries-cache-staging"}]
    assert "boundaries-cache-staging" not in fake.release_assets

    assert ci_sync.main(["cleanup-staging", "--repo", "owner/repo"], adapter=fake) == 0
    assert json.loads(capsys.readouterr().out) == {
        "status": "no_staging_release",
        "staging_tag": "boundaries-cache-staging",
    }
