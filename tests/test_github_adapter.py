"""Unit tests for the shared GitHub Releases and Issues adapter."""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

import pytest

import github_adapter


def test_ensure_release_creates_prerelease_only_when_missing():
    recorded_cmds: list[list[str]] = []
    missing_state = True

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "release", "view"]:
            return subprocess.CompletedProcess(
                cmd,
                1 if missing_state else 0,
                stdout="",
                stderr="release not found" if missing_state else "",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    adapter.ensure_release("boundaries-cache-staging", prerelease=True)
    assert any(
        cmd[:4] == ["gh", "release", "create", "boundaries-cache-staging"]
        and "--prerelease" in cmd
        and "--latest=false" in cmd
        for cmd in recorded_cmds
    )

    recorded_cmds.clear()
    missing_state = False
    adapter.ensure_release("boundaries-cache-staging", prerelease=True)
    assert len(recorded_cmds) == 1
    assert recorded_cmds[0][:4] == ["gh", "release", "view", "boundaries-cache-staging"]


def test_upload_release_assets_create_if_missing_creates_prerelease(tmp_path: Path):
    asset = tmp_path / "snapshot.json"
    asset.write_text("{}\n")
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "release", "view"]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="missing")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    adapter.upload_release_assets(
        [asset], release_tag="boundaries-cache-staging", create_if_missing=True
    )
    assert any(
        cmd[:4] == ["gh", "release", "create", "boundaries-cache-staging"] and "--prerelease" in cmd
        for cmd in recorded_cmds
    )
    assert any(
        cmd[:3] == ["gh", "release", "upload"] and str(asset) in cmd for cmd in recorded_cmds
    )


def test_upload_release_assets_uses_gh_and_http11_curl_for_large_assets(tmp_path: Path):
    small_json = tmp_path / "enrichment_snapshots.json"
    small_json.write_text('{"schema_version": 1}\n')
    large_pq = tmp_path / "westminster_const.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 4096)
    threshold = small_json.stat().st_size + 100
    assert small_json.stat().st_size <= threshold < large_pq.stat().st_size

    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == [
            "gh",
            "api",
            "repos/charlesroper/OSGB_Grids_Plus/releases/tags/boundaries-cache",
        ]:
            payload = {
                "id": 12345,
                "assets": [
                    {"id": 999, "name": "westminster_const.parquet"},
                    {"id": 888, "name": "unrelated.parquet"},
                ],
            }
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="secret-test-token\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(runner=_fake_run)
    adapter.upload_release_assets([small_json, large_pq], large_asset_threshold=threshold)

    assert [
        "gh",
        "release",
        "upload",
        "boundaries-cache",
        str(small_json),
        "--repo",
        "charlesroper/OSGB_Grids_Plus",
        "--clobber",
    ] in recorded_cmds
    assert [
        "gh",
        "api",
        "-X",
        "DELETE",
        "repos/charlesroper/OSGB_Grids_Plus/releases/assets/999",
    ] in recorded_cmds
    assert [
        "curl",
        "--http1.1",
        "-fsSL",
        "--retry",
        "3",
        "--retry-delay",
        "5",
        "--speed-time",
        "60",
        "--speed-limit",
        "1024",
        "-X",
        "POST",
        "-H",
        "Authorization: Bearer secret-test-token",
        "-H",
        "Content-Type: application/octet-stream",
        "--data-binary",
        f"@{large_pq}",
        "https://uploads.github.com/repos/charlesroper/OSGB_Grids_Plus/releases/12345/assets?name=westminster_const.parquet",
    ] in recorded_cmds


def test_upload_release_assets_resolves_draft_release_by_database_id(tmp_path: Path):
    large_pq = tmp_path / "bng_grid_1km.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 512)
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == [
            "gh",
            "api",
            "repos/owner/repo/releases/tags/2026.12.2",
        ]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="not found")
        if cmd[:3] == ["gh", "release", "view"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"databaseId": 55}), stderr=""
            )
        if cmd[:3] == ["gh", "api", "repos/owner/repo/releases/55"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"id": 55, "assets": []}), stderr=""
            )
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="secret-token\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    adapter.upload_release_assets([large_pq], release_tag="2026.12.2", large_asset_threshold=10)
    upload_cmds = [cmd for cmd in recorded_cmds if cmd[0] == "curl"]
    assert len(upload_cmds) == 1
    assert upload_cmds[0][-1] == (
        "https://uploads.github.com/repos/owner/repo/releases/55/assets?name=bng_grid_1km.parquet"
    )


def test_upload_release_assets_skips_upload_when_remote_digest_matches(tmp_path: Path):
    large_pq = tmp_path / "vice_county.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 512)
    expected_digest = f"sha256:{hashlib.sha256(large_pq.read_bytes()).hexdigest()}"

    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == [
            "gh",
            "api",
            "repos/charlesroper/OSGB_Grids_Plus/releases/tags/boundaries-cache",
        ]:
            payload = {
                "id": 12345,
                "assets": [{"id": 777, "name": "vice_county.parquet", "digest": expected_digest}],
            }
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="secret-test-token\n", stderr="")
        raise AssertionError(f"Unexpected upload/delete command: {cmd}")

    adapter = github_adapter.GitHubCLIAdapter(runner=_fake_run)
    adapter.upload_release_assets([large_pq], large_asset_threshold=10)
    assert all(cmd[0] != "curl" and "-X" not in cmd for cmd in recorded_cmds)


def test_upload_release_assets_never_leaks_auth_token_on_curl_failure(tmp_path: Path):
    large_pq = tmp_path / "big.parquet"
    large_pq.write_bytes(b"PAR1" + b"\x00" * 512)
    secret_token = "gho_super_secret_token_value_12345"

    def _fake_run(cmd: list[str], **kwargs):
        if cmd[:2] == ["gh", "api"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps({"id": 77, "assets": []}), stderr=""
            )
        if cmd[:3] == ["gh", "auth", "token"]:
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{secret_token}\n", stderr="")
        if cmd[0] == "curl":
            raise subprocess.CalledProcessError(
                returncode=22,
                cmd=cmd,
                output="",
                stderr="curl: (22) The requested URL returned error: 502",
            )
        raise AssertionError(f"Unexpected command: {cmd}")

    adapter = github_adapter.GitHubCLIAdapter(runner=_fake_run)
    with pytest.raises(RuntimeError, match="HTTP/1.1 upload failed for big.parquet") as exc_info:
        adapter.upload_release_assets([large_pq], large_asset_threshold=10)
    assert secret_token not in str(exc_info.value)


def test_list_release_tags_returns_tag_names():
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        payload = [{"tagName": "boundaries-cache"}, {"tagName": "2026.12.0"}]
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    assert adapter.list_release_tags() == ["boundaries-cache", "2026.12.0"]
    assert recorded_cmds == [
        [
            "gh",
            "release",
            "list",
            "--repo",
            "owner/repo",
            "--limit",
            "100",
            "--json",
            "tagName",
        ]
    ]


def test_publish_latest_release_creates_draft_uploads_then_publishes_latest(tmp_path: Path):
    asset = tmp_path / "small.json"
    asset.write_text("{}\n")
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "release", "create"]:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout="https://github.com/owner/repo/releases/tag/2026.12.2\n",
                stderr="",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    url = adapter.publish_latest_release(tag="2026.12.2", notes="Release notes", assets=[asset])
    assert url == "https://github.com/owner/repo/releases/tag/2026.12.2"
    assert recorded_cmds[0] == [
        "gh",
        "release",
        "create",
        "2026.12.2",
        "--repo",
        "owner/repo",
        "--draft",
        "--title",
        "2026.12.2",
        "--notes",
        "Release notes",
    ]
    assert recorded_cmds[1] == [
        "gh",
        "release",
        "upload",
        "2026.12.2",
        str(asset),
        "--repo",
        "owner/repo",
        "--clobber",
    ]
    assert recorded_cmds[2] == [
        "gh",
        "release",
        "edit",
        "2026.12.2",
        "--repo",
        "owner/repo",
        "--draft=false",
        "--latest",
    ]
    assert recorded_cmds[3] == [
        "gh",
        "release",
        "edit",
        "boundaries-cache",
        "--repo",
        "owner/repo",
        "--latest=false",
    ]


def test_publish_latest_release_upload_failure_deletes_draft_and_preserves_latest(
    tmp_path: Path,
):
    asset = tmp_path / "small.json"
    asset.write_text("{}\n")
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "release", "create"]:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout="https://github.com/owner/repo/releases/tag/2026.12.2\n",
                stderr="",
            )
        if cmd[:3] == ["gh", "release", "upload"]:
            raise subprocess.CalledProcessError(1, cmd, stderr="upload failed")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    with pytest.raises(subprocess.CalledProcessError):
        adapter.publish_latest_release(tag="2026.12.2", notes="Release notes", assets=[asset])

    assert [
        "gh",
        "release",
        "delete",
        "2026.12.2",
        "--repo",
        "owner/repo",
        "--yes",
        "--cleanup-tag",
    ] in recorded_cmds
    assert not any(cmd[:3] == ["gh", "release", "edit"] for cmd in recorded_cmds)


def test_list_release_assets_returns_assets_or_none_for_missing_release():
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[2].endswith("/missing"):
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="not found")
        payload = {
            "assets": [
                {
                    "name": "changed.parquet",
                    "digest": "sha256:new",
                    "browser_download_url": "https://example.test/changed.parquet",
                }
            ]
        }
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    assert adapter.list_release_assets("missing") is None
    assert adapter.list_release_assets("boundaries-cache-staging") == [
        {
            "name": "changed.parquet",
            "digest": "sha256:new",
            "browser_download_url": "https://example.test/changed.parquet",
        }
    ]
    assert recorded_cmds[0] == [
        "gh",
        "api",
        "repos/owner/repo/releases/tags/missing",
    ]


def test_download_release_asset_uses_curl(tmp_path: Path):
    recorded_cmds: list[list[str]] = []
    destination = tmp_path / "staged.parquet"

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    adapter.download_release_asset("https://example.test/staged.parquet", destination)
    assert recorded_cmds == [
        [
            "curl",
            "-fsSL",
            "-o",
            str(destination),
            "https://example.test/staged.parquet",
        ]
    ]


def test_delete_release_deletes_existing_with_cleanup_tag_and_skips_missing():
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "release", "view"]:
            exists = cmd[3] == "boundaries-cache-staging"
            return subprocess.CompletedProcess(
                cmd, 0 if exists else 1, stdout="", stderr="" if exists else "not found"
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    assert adapter.delete_release("boundaries-cache-staging") is True
    assert recorded_cmds[1] == [
        "gh",
        "release",
        "delete",
        "boundaries-cache-staging",
        "--repo",
        "owner/repo",
        "--yes",
        "--cleanup-tag",
    ]
    recorded_cmds.clear()
    assert adapter.delete_release("missing") is False
    assert recorded_cmds == [["gh", "release", "view", "missing", "--repo", "owner/repo"]]


@pytest.mark.parametrize(
    "stderr",
    ["HTTP 500: Internal Server Error", ""],
)
def test_delete_release_raises_on_unexpected_view_failure(stderr: str):
    def _fake_run(cmd: list[str], **kwargs):
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=stderr)

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    with pytest.raises(RuntimeError, match="boundaries-cache-staging") as exc_info:
        adapter.delete_release("boundaries-cache-staging")
    assert "exit 1" in str(exc_info.value)
    if stderr:
        assert "Internal Server Error" in str(exc_info.value)


def test_delete_release_asset_looks_up_id_and_deletes_through_api():
    recorded_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs):
        recorded_cmds.append(list(cmd))
        if cmd[:3] == ["gh", "api", "repos/owner/repo/releases/tags/boundaries-cache-staging"]:
            payload = {
                "assets": [
                    {"id": 123, "name": "dom_a.parquet"},
                    {"id": 456, "name": "enrichment_snapshots.json"},
                ]
            }
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    assert adapter.delete_release_asset("boundaries-cache-staging", "dom_a.parquet") is True
    assert [
        "gh",
        "api",
        "-X",
        "DELETE",
        "repos/owner/repo/releases/assets/123",
    ] in recorded_cmds
    delete_cmds = [cmd for cmd in recorded_cmds if "-X" in cmd]
    assert len(delete_cmds) == 1

    assert adapter.delete_release_asset("boundaries-cache-staging", "missing.parquet") is False
    assert len([cmd for cmd in recorded_cmds if "-X" in cmd]) == 1


def test_publish_latest_release_cleanup_failure_reports_upload_and_cleanup_errors(
    tmp_path: Path,
):
    asset = tmp_path / "small.json"
    asset.write_text("{}\n")

    def _fake_run(cmd: list[str], **kwargs):
        if cmd[:3] == ["gh", "release", "create"]:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout="https://github.com/owner/repo/releases/tag/2026.12.2\n",
                stderr="",
            )
        if cmd[:3] == ["gh", "release", "upload"]:
            raise subprocess.CalledProcessError(1, cmd, stderr="upload boom")
        if cmd[:3] == ["gh", "release", "delete"]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="delete boom")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    with pytest.raises(RuntimeError) as exc_info:
        adapter.publish_latest_release(tag="2026.12.2", notes="Release notes", assets=[asset])
    message = str(exc_info.value)
    assert "upload boom" in message
    assert "delete boom" in message
    assert "2026.12.2" in message


def test_upsert_pipeline_alert_creates_once_and_comments_on_repeat():
    cmds: list[list[str]] = []
    existing_issues: list[dict[str, object]] = []
    has_label = False

    def _fake_run(cmd: list[str], **kwargs):
        nonlocal has_label
        cmds.append(list(cmd))
        if cmd[:3] == ["gh", "label", "list"]:
            payload = [{"name": "pipeline-alert"}] if has_label else []
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
        if cmd[:3] == ["gh", "label", "create"]:
            has_label = True
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[:3] == ["gh", "issue", "list"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=json.dumps(existing_issues), stderr=""
            )
        if cmd[:3] == ["gh", "issue", "create"]:
            body_idx = cmd.index("--body") + 1
            existing_issues.append(
                {
                    "number": 42,
                    "url": "https://github.com/owner/repo/issues/42",
                    "body": cmd[body_idx],
                }
            )
            return subprocess.CompletedProcess(
                cmd, 0, stdout="https://github.com/owner/repo/issues/42\n", stderr=""
            )
        if cmd[:3] == ["gh", "issue", "comment"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        raise AssertionError(f"Unexpected gh call: {cmd}")

    adapter = github_adapter.GitHubCLIAdapter(repo="owner/repo", runner=_fake_run)
    body = "<!-- pipeline-alert-key: domain:itl1 -->\n\n## [pipeline-alert] Upstream fetch failed"
    url1 = adapter.upsert_pipeline_alert(
        alert_key="domain:itl1",
        title="[pipeline-alert] Upstream fetch failed for itl1",
        body=body,
    )
    assert url1 == "https://github.com/owner/repo/issues/42"
    assert any(c[:3] == ["gh", "label", "create"] for c in cmds)
    assert sum(1 for c in cmds if c[:3] == ["gh", "issue", "create"]) == 1

    url2 = adapter.upsert_pipeline_alert(
        alert_key="domain:itl1",
        title="[pipeline-alert] Upstream fetch failed for itl1",
        body=body,
    )
    assert url2 == "https://github.com/owner/repo/issues/42"
    assert sum(1 for c in cmds if c[:3] == ["gh", "issue", "create"]) == 1
    assert sum(1 for c in cmds if c[:3] == ["gh", "issue", "comment"]) == 1
